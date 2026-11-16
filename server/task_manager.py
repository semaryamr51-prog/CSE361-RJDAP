"""Member 4 - Task registry and deterministic workload (Phase 1).

Workload: every task asks a worker to compute the sum of the integers in
[start, end] (inclusive). Inputs are generated from a fixed seed, so every run
is identical and the expected answer is known in closed form.

The payload is packed with Member 1's *frozen* TASK_DISPATCH layout
(``protocol.messages.pack_dispatch``): ``"!BQQQ"`` = op, arg1, arg2, arg3.
For ``OP_SUM_RANGE`` arg1/arg2 are the inclusive range and arg3 is unused (0).
That makes the body 25 bytes, well under the 488-byte ceiling.

The result value itself is a u64 carried inside Member 1's TASK_RESULT payload
(``pack_result(status, value, exec_time_us)``), not a bare u64 datagram.
"""
import enum
import random
import struct
import threading
from dataclasses import dataclass
from typing import Dict, List, Optional

# Operation codes and the dispatch layout are owned by Member 1 (frozen wire
# contract). Import them instead of re-declaring a second source of truth.
from protocol.messages import OP_SUM_RANGE, pack_dispatch

TASK_PAYLOAD_FMT = "!BQQQ"
TASK_PAYLOAD_SIZE = struct.calcsize(TASK_PAYLOAD_FMT)  # 25 bytes, well under 488

DEFAULT_TASK_COUNT = 1000
DEFAULT_SEED = 361
MAX_RANGE_LEN = 50_000


class TaskState(enum.Enum):
    PENDING = "PENDING"
    IN_PROGRESS = "IN_PROGRESS"
    DONE = "DONE"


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
    done_count: int = 0  # must never exceed 1

    def encode_payload(self) -> bytes:
        return pack_dispatch(self.op_type, self.start, self.end)


def decode_task_payload(data: bytes):
    """Used by Member 3's executor. Returns (op_type, start, end)."""
    if len(data) < TASK_PAYLOAD_SIZE:
        raise ValueError("task payload too short")
    op_type, start, end, _arg3 = struct.unpack(TASK_PAYLOAD_FMT, data[:TASK_PAYLOAD_SIZE])
    return op_type, start, end


def compute_expected(op_type: int, start: int, end: int) -> int:
    if op_type != OP_SUM_RANGE:
        raise ValueError(f"unknown op_type {op_type}")
    return (start + end) * (end - start + 1) // 2


def generate_workload(count: int = DEFAULT_TASK_COUNT, seed: int = DEFAULT_SEED) -> List[Task]:
    """Task_IDs are 1..count (unique). Fixed seed => identical workload each run."""
    rng = random.Random(seed)
    tasks = []
    for tid in range(1, count + 1):
        start = rng.randint(0, 1_000_000)
        end = start + rng.randint(0, MAX_RANGE_LEN)
        tasks.append(Task(tid, OP_SUM_RANGE, start, end,
                          compute_expected(OP_SUM_RANGE, start, end)))
    return tasks


class TaskManager:
    """Thread-safe task registry: states, assignment, counters."""

    def __init__(self, tasks: Optional[List[Task]] = None):
        tasks = tasks if tasks is not None else generate_workload()
        ids = [t.task_id for t in tasks]
        if len(set(ids)) != len(ids):
            raise ValueError("Task_IDs must be unique")
        self._lock = threading.RLock()
        self._tasks: Dict[int, Task] = {t.task_id: t for t in tasks}
        self._order: List[int] = sorted(self._tasks)
        self._cursor = 0
        self.dispatched = 0
        self.erroneous = 0

    # -- queries ---------------------------------------------------------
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

    def queue_exhausted(self) -> bool:
        with self._lock:
            return self._cursor >= len(self._order)

    # -- transitions -----------------------------------------------------
    def take_next_pending(self) -> Optional[Task]:
        """Next never-dispatched PENDING task, or None. Never returns DONE."""
        with self._lock:
            while self._cursor < len(self._order):
                t = self._tasks[self._order[self._cursor]]
                self._cursor += 1
                if t.state == TaskState.PENDING:
                    return t
            return None

    def mark_in_progress(self, task_id: int, worker_id: int) -> Task:
        with self._lock:
            t = self._tasks[task_id]
            if t.state == TaskState.DONE:
                raise RuntimeError(f"task {task_id} already DONE; refusing re-dispatch")
            t.state = TaskState.IN_PROGRESS
            t.worker_id = worker_id
            t.attempt_num += 1
            t.dispatch_count += 1
            self.dispatched += 1
            return t

    def mark_done(self, task_id: int, result: int) -> bool:
        """PENDING/IN_PROGRESS -> DONE. Returns False if unknown or already DONE
        (a repeat never changes state or counters)."""
        with self._lock:
            t = self._tasks.get(task_id)
            if t is None or t.state == TaskState.DONE:
                return False
            t.state = TaskState.DONE
            t.done_count += 1
            t.result = result
            t.result_correct = (result == t.expected)
            if not t.result_correct:
                self.erroneous += 1
            return True

    def counters(self) -> dict:
        with self._lock:
            done = sum(1 for t in self._tasks.values() if t.state == TaskState.DONE)
            active = sum(1 for t in self._tasks.values() if t.state == TaskState.IN_PROGRESS)
            return {"total": self.total, "dispatched": self.dispatched,
                    "active": active, "completed": done, "erroneous": self.erroneous}
