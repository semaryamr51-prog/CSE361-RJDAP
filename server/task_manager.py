
import enum
import random
import struct
import threading
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from protocol.messages import OP_SUM_RANGE, pack_dispatch

TASK_PAYLOAD_FMT = "!BQQQ"
TASK_PAYLOAD_SIZE = struct.calcsize(TASK_PAYLOAD_FMT)

DEFAULT_TASK_COUNT = 1000
DEFAULT_SEED = 361
MAX_RANGE_LEN = 50_000


class TaskState(enum.Enum):
    PENDING = "PENDING"
    IN_PROGRESS = "IN_PROGRESS"
    DONE = "DONE"
    FAILED = "FAILED"


FAILED = TaskState.FAILED
PENDING = TaskState.PENDING
IN_PROGRESS = TaskState.IN_PROGRESS
DONE = TaskState.DONE


# Holds all data for ONE single task (problem inputs, current state, and full retry history).
@dataclass
class Task:
    task_id: int
    op_type: int
    start: int
    end: int
    expected: int
    state: TaskState = TaskState.PENDING
    worker_id: Optional[int] = None
    attempt_num: int = 0
    result: Optional[int] = None
    result_correct: Optional[bool] = None
    dispatch_count: int = 0
    done_count: int = 0
    prev_workers: List[int] = field(default_factory=list)
    requeue_reason: Optional[str] = None
    timeouts: int = 0
    reassigned: bool = False
    first_dispatch_ts: Optional[float] = None
    done_ts: Optional[float] = None
    done_by_worker: Optional[int] = None
    attempt_history: Dict[int, int] = field(default_factory=dict)
    arg3: int = 0

    # Converts this task's numbers into 25 raw bytes ready to put inside a UDP packet.
    def encode_payload(self) -> bytes:
        return pack_dispatch(self.op_type, self.start, self.end, self.arg3)

    # Checks if this exact worker was officially given this exact attempt number.
    def was_dispatched(self, worker_id: int, attempt_num: int) -> bool:
        return self.attempt_history.get(attempt_num) == worker_id


# [EXTRA - duplicates protocol/messages.py] Unpacks 25 raw bytes back into (op_type, start, end).
def decode_task_payload(data: bytes):
    if len(data) < TASK_PAYLOAD_SIZE:
        raise ValueError("task payload too short")
    op_type, start, end, _arg3 = struct.unpack(TASK_PAYLOAD_FMT, data[:TASK_PAYLOAD_SIZE])
    return op_type, start, end


# Computes the exact ground-truth answer (sum of start..end) in O(1) using Gauss's formula.
def compute_expected(op_type: int, start: int, end: int) -> int:
    if op_type != OP_SUM_RANGE:
        raise ValueError(f"unknown op_type {op_type}")
    return (start + end) * (end - start + 1) // 2


# Generates 1,000 identical tasks every run using a fixed random seed (361).
def generate_workload(count: int = DEFAULT_TASK_COUNT, seed: int = DEFAULT_SEED) -> List[Task]:
    rng = random.Random(seed)
    tasks = []
    for tid in range(1, count + 1):
        start = rng.randint(0, 1_000_000)
        end = start + rng.randint(0, MAX_RANGE_LEN)
        tasks.append(Task(tid, OP_SUM_RANGE, start, end,
                          compute_expected(OP_SUM_RANGE, start, end)))
    return tasks


class TaskManager:

    # Stores all 1,000 tasks in RAM, sets up the normal queue (_order) and priority retry queue (_retry).
    def __init__(self, tasks: Optional[List[Task]] = None):
        tasks = tasks if tasks is not None else generate_workload()
        ids = [t.task_id for t in tasks]
        if len(set(ids)) != len(ids):
            raise ValueError("Task_IDs must be unique")
        self._lock = threading.RLock()
        self._tasks: Dict[int, Task] = {t.task_id: t for t in tasks}
        self._order: List[int] = sorted(self._tasks)
        self._cursor = 0
        self._retry: List[int] = []
        self.dispatched = 0
        self.erroneous = 0
        self.failed = 0

    # Simple lock-safe read helpers (get 1 task, list IDs by state, count DONE/FAILED, check if queues empty).
    def get(self, task_id: int) -> Optional[Task]:
        with self._lock:
            return self._tasks.get(task_id)

    @property
    def total(self) -> int:
        return len(self._tasks)

    def ids_in_state(self, state: TaskState) -> List[int]:
        with self._lock:
            return [i for i in self._order if self._tasks[i].state == state]

    def completed_ids(self) -> List[int]:
        return self.ids_in_state(TaskState.DONE)

    def in_progress_ids(self) -> List[int]:
        return self.ids_in_state(TaskState.IN_PROGRESS)

    def failed_ids(self) -> List[int]:
        return self.ids_in_state(TaskState.FAILED)

    def all_tasks(self) -> List[Task]:
        with self._lock:
            return [self._tasks[i] for i in self._order]

    @property
    def terminal_count(self) -> int:
        with self._lock:
            return sum(1 for t in self._tasks.values()
                       if t.state in (TaskState.DONE, TaskState.FAILED))

    def queue_exhausted(self) -> bool:
        with self._lock:
            return not self._retry and self._cursor >= len(self._order)

    # Picks the next PENDING task: ALWAYS checks _retry (failed tasks) first, then _order (new tasks 1..1000).
    def take_next_pending(self) -> Optional[Task]:
        with self._lock:
            while self._retry:
                task_id = self._retry.pop(0)
                t = self._tasks.get(task_id)
                if t is not None and t.state == TaskState.PENDING:
                    return t
            while self._cursor < len(self._order):
                t = self._tasks[self._order[self._cursor]]
                self._cursor += 1
                if t.state == TaskState.PENDING:
                    return t
            return None

    # Moves PENDING -> IN_PROGRESS, assigns worker, increments attempt_num, records attempt_history.
    # Refuses to re-run any DONE or FAILED task (raises RuntimeError).
    def mark_in_progress(self, task_id: int, worker_id: int) -> Task:
        with self._lock:
            t = self._tasks[task_id]
            if t.state in (TaskState.DONE, TaskState.FAILED):
                raise RuntimeError(f"task {task_id} is terminal; refusing re-dispatch")
            t.state = TaskState.IN_PROGRESS
            t.worker_id = worker_id
            t.prev_workers.append(worker_id)
            t.attempt_num += 1
            t.attempt_history[t.attempt_num] = worker_id
            t.dispatch_count += 1
            self.dispatched += 1
            return t

    # Moves IN_PROGRESS -> DONE (locked forever), verifies result == expected; returns False on duplicates.
    def mark_done(self, task_id: int, result: int) -> bool:
        with self._lock:
            t = self._tasks.get(task_id)
            if t is None or t.state in (TaskState.DONE, TaskState.FAILED):
                return False
            t.state = TaskState.DONE
            t.done_count += 1
            t.result = result
            t.result_correct = (result == t.expected)
            if not t.result_correct:
                self.erroneous += 1
            return True

    # Moves IN_PROGRESS -> PENDING (back into priority _retry queue) ONLY if still owned by worker_id.
    def requeue(self, task_id: int, worker_id: int, reason: str = "",
                now: Optional[float] = None) -> bool:
        with self._lock:
            t = self._tasks.get(task_id)
            if t is None or t.state != TaskState.IN_PROGRESS or t.worker_id != worker_id:
                return False
            t.state = TaskState.PENDING
            t.worker_id = None
            t.requeue_reason = reason
            if reason == "timeout":
                t.timeouts += 1
            if task_id not in self._retry:
                self._retry.append(task_id)
            return True

    # Permanently marks a task FAILED after hitting max_attempts (5).
    def mark_failed(self, task_id: int, reason: str = "") -> bool:
        with self._lock:
            t = self._tasks.get(task_id)
            if t is None or t.state in (TaskState.DONE, TaskState.FAILED):
                return False
            t.state = TaskState.FAILED
            t.requeue_reason = reason
            self.failed += 1
            self.erroneous += 1
            return True

    def counters(self) -> dict:
        with self._lock:
            done = sum(1 for t in self._tasks.values() if t.state == TaskState.DONE)
            active = sum(1 for t in self._tasks.values() if t.state == TaskState.IN_PROGRESS)
            failed = sum(1 for t in self._tasks.values() if t.state == TaskState.FAILED)
            return {"total": self.total, "dispatched": self.dispatched,
                    "active": active, "completed": done, "failed": failed,
                    "terminal": done + failed, "erroneous": self.erroneous}
