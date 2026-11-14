"""Member 4 - Baseline sequential scheduler (Phase 1).

Policy (documented in README): exactly ONE task is outstanding globally. Task
N+1 is released only after Member 5 reports task N as accepted. Successive
tasks go round-robin over the registered workers (1,2,3,4,1,2,...).

The scheduler does NOT own transport: it calls the injected ``send`` function
(Member 2's ``send_to_worker(worker_id, packet_bytes)``) with a packet built by
the injected ``encode`` function (Member 1's codec wrapper). ``next_dispatch()``
returns ``(worker_id, task_id, attempt_num, payload_bytes)`` or ``None``.
"""
import threading
import time
from collections import Counter
from typing import Callable, List, Optional, Tuple

from server.task_manager import TaskManager

# encode(task_id, worker_id, attempt_num, payload_bytes) -> bytes (TASK_DISPATCH packet)
EncodeFn = Callable[[int, int, int, bytes], bytes]
SendFn = Callable[[int, bytes], None]


def protocol_encoder() -> EncodeFn:
    """Convenience adapter for Member 1's frozen codec.

    Returns an ``encode`` callable with the signature the scheduler expects, so
    the wire header is built by ``protocol.messages.encode_message`` and never
    duplicated here. Member 2 can pass ``protocol_encoder()`` straight in.
    """
    from protocol.header import MsgType
    from protocol.messages import encode_message

    def encode(task_id: int, worker_id: int, attempt_num: int, payload: bytes) -> bytes:
        return encode_message(
            MsgType.TASK_DISPATCH,
            payload,
            task_id=task_id,
            worker_id=worker_id,
            attempt_num=attempt_num,
        )

    return encode


class Scheduler:
    def __init__(self, tasks: Optional[TaskManager] = None,
                 send: Optional[SendFn] = None,
                 encode: Optional[EncodeFn] = None,
                 logger=None):
        self.tasks = tasks or TaskManager()
        self._send = send
        self._encode = encode
        self._log = logger
        self._lock = threading.RLock()
        self._workers: List[int] = []
        self._rr = 0
        self._outstanding: Optional[int] = None
        self.per_worker_dispatches = Counter()
        self.per_worker_completions = Counter()
        self.start_time: Optional[float] = None
        self.end_time: Optional[float] = None
        self.finished = threading.Event()

    # -- worker pool (fed by Member 2 on successful WORKER_JOIN) ----------
    def add_worker(self, worker_id: int) -> None:
        with self._lock:
            if worker_id not in self._workers:
                self._workers.append(worker_id)
                self._workers.sort()

    def registered_workers(self) -> List[int]:
        with self._lock:
            return list(self._workers)

    def _pick_worker(self) -> Optional[int]:
        if not self._workers:
            return None
        w = self._workers[self._rr % len(self._workers)]
        self._rr += 1
        return w

    # -- dispatch ----------------------------------------------------------
    def next_dispatch(self) -> Optional[Tuple[int, int, int, bytes]]:
        """Select the next task + worker and mark it IN_PROGRESS.

        Returns ``(worker_id, task_id, attempt_num, payload_bytes)`` or ``None``
        if nothing can be released now (a task is outstanding, there are no
        workers, or the queue is exhausted)."""
        with self._lock:
            if self._outstanding is not None or not self._workers:
                return None
            task = self.tasks.take_next_pending()
            if task is None:
                return None
            worker = self._pick_worker()
            assert worker is not None, "worker pool was checked non-empty"
            self.tasks.mark_in_progress(task.task_id, worker)
            self._outstanding = task.task_id
            self.per_worker_dispatches[worker] += 1
            if self.start_time is None:
                self.start_time = time.monotonic()
            return worker, task.task_id, task.attempt_num, task.encode_payload()

    def dispatch_next(self) -> bool:
        """next_dispatch() + hand the packet to Member 2's transport."""
        item = self.next_dispatch()
        if item is None:
            return False
        worker, task_id, attempt, payload = item
        if self._send and self._encode:
            self._send(worker, self._encode(task_id, worker, attempt, payload))
        if self._log:
            self._log(f"DISPATCH task={task_id} worker={worker} attempt={attempt}")
        return True

    # -- completion (called by Member 5 after the ledger accepts a result) --
    def mark_completed(self, task_id: int, result: int) -> bool:
        """Advance only on first accepted completion. Repeats return False and
        change nothing. Alias: record_completion."""
        with self._lock:
            t = self.tasks.get(task_id)
            worker = t.worker_id if t else None
            if not self.tasks.mark_done(task_id, result):
                return False
            if worker is not None:
                self.per_worker_completions[worker] += 1
            if self._outstanding == task_id:
                self._outstanding = None
            if self.tasks.counters()["completed"] == self.tasks.total:
                self.end_time = time.monotonic()
                self.finished.set()
        if not self.finished.is_set():
            self.dispatch_next()   # release the next task
        return True

    record_completion = mark_completed

    # -- status export -----------------------------------------------------
    def status(self) -> dict:
        with self._lock:
            c = self.tasks.counters()
            c.update({
                "completed_unique_ids": len(self.tasks.completed_ids()),
                "in_progress_ids": self.tasks.in_progress_ids(),
                "queue_exhausted": self.tasks.queue_exhausted(),
                "finished": self.finished.is_set(),
                "workers_used": sorted(self.per_worker_completions),
                "per_worker_dispatches": dict(self.per_worker_dispatches),
                "per_worker_completions": dict(self.per_worker_completions),
                "elapsed_s": (None if self.start_time is None else
                              (self.end_time or time.monotonic()) - self.start_time),
            })
            return c
