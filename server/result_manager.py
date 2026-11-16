"""Member 5 - idempotent result ledger and result validation (Phase 1).

The server (Member 2) decodes a datagram and calls ``handle_result(msg, addr)``.
That method returns a ``ReceiptStatus`` value; Member 2 puts it in the
``Receipt_Status`` header field of ``ACK_RESULT``.  The server never decides
whether a result is new or a duplicate.

Guarantee: **exactly-once result registration**, not exactly-once computation.
A task may be executed more than once by a worker, but its first valid result is
registered once and every later result for the same Task_ID is acknowledged as
DUPLICATE (or CONFLICT / STALE_ATTEMPT) without touching the completion count.

Validation performed here (the codec has already checked length + CRC32):

* message type is TASK_RESULT and the payload has the frozen "!BQI" shape;
* Task_ID, Worker_ID and Attempt_Num are valid for a task result;
* the Task_ID exists in Member 4's task registry;
* the task is still in progress and the sender is the worker it was assigned to;
* the worker reported RESULT_OK (not RESULT_FAILED);
* the result value fits the protocol's unsigned 64-bit field;
* the receipt verdict is derived from the ledger, never from transport state.
"""

from __future__ import annotations

import struct
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, Optional

from protocol.header import MsgType, ReceiptStatus
from protocol.messages import RESULT_OK
from server.task_manager import TaskState

UINT64_MAX = (1 << 64) - 1
RESULT_PAYLOAD_FMT = "!BQI"
RESULT_PAYLOAD_SIZE = struct.calcsize(RESULT_PAYLOAD_FMT)  # 13 bytes


@dataclass
class ResultRecord:
    """The first accepted result for one Task_ID."""

    task_id: int
    worker_id: int
    attempt_num: int
    value: int
    exec_time_us: int
    correct: bool
    accepted_at: float
    duplicates: int = 0

    def as_dict(self) -> dict:
        return {
            "task_id": self.task_id,
            "worker_id": self.worker_id,
            "attempt_num": self.attempt_num,
            "value": self.value,
            "exec_time_us": self.exec_time_us,
            "correct": self.correct,
            "accepted_at": self.accepted_at,
            "duplicates": self.duplicates,
        }


@dataclass
class ResultDecision:
    """Rich decision object used by tests and the baseline runner.

    ``receipt`` is the value Member 2 needs for the ACK header.  The other
    fields make the decision auditable without re-parsing packets.
    """

    receipt: ReceiptStatus
    newly_completed: bool = False
    reason: str = ""
    value: Optional[int] = None
    expected: Optional[int] = None
    correct: Optional[bool] = None
    record: Optional[ResultRecord] = None


class ResultManager:
    """Validate results and register the first accepted result per Task_ID.

    ``tasks`` is Member 4's ``TaskManager`` (source of truth for task state and
    expected answers).  ``on_completed(task_id, value)`` is called exactly once
    for a newly accepted result; it is normally
    ``Scheduler.mark_completed(task_id, value)`` and returns ``True`` on the
    first completion.  If the callback returns ``False`` the result is not
    registered as a new completion.
    """

    def __init__(self, tasks, on_completed: Optional[Callable[[int, int], bool]] = None,
                 logger=None, clock: Callable[[], float] = time.time):
        self.tasks = tasks
        self._on_completed = on_completed
        self._logger = logger
        self._clock = clock
        self._lock = threading.RLock()
        self._records: Dict[int, ResultRecord] = {}
        self._duplicate_arrivals = 0
        self._conflicts = 0
        self._stale = 0
        self._rejected = 0
        self._completion_events = 0

    # ---------------------------------------------------------------- logging
    def _log(self, msg: str, **fields) -> None:
        if self._logger is None:
            return
        record = {
            "timestamp": "%.6f" % time.time(),
            "mono": "%.6f" % time.monotonic(),
            "endpoint": "result_manager",
            "direction": "DECIDE",
            "msg_type": "TASK_RESULT",
            "status": msg,
        }
        record.update(fields)
        try:
            self._logger(record)
        except Exception:
            # Logging must never take down the result path.
            pass

    # ---------------------------------------------------------------- helpers
    def _reject(self, reason: str, value=None, expected=None) -> ResultDecision:
        self._rejected += 1
        self._log("REJECTED", status=reason)
        return ResultDecision(ReceiptStatus.REJECTED, reason=reason,
                              value=value, expected=expected)

    def _duplicate_decision(self, existing: ResultRecord, value: int,
                            attempt_num: int) -> ResultDecision:
        """Classify a repeat for an already-registered Task_ID."""
        existing.duplicates += 1
        self._duplicate_arrivals += 1
        if attempt_num < existing.attempt_num:
            self._stale += 1
            self._log("STALE_ATTEMPT", task_id=existing.task_id,
                      worker_id=existing.worker_id, attempt_num=attempt_num,
                      receipt_status=int(ReceiptStatus.STALE_ATTEMPT))
            return ResultDecision(ReceiptStatus.STALE_ATTEMPT,
                                  reason="attempt is older than the accepted attempt",
                                  value=value, record=existing)
        if value != existing.value:
            self._conflicts += 1
            self._log("CONFLICT", task_id=existing.task_id,
                      worker_id=existing.worker_id, attempt_num=attempt_num,
                      receipt_status=int(ReceiptStatus.CONFLICT))
            return ResultDecision(ReceiptStatus.CONFLICT,
                                  reason="same Task_ID with a different value",
                                  value=value, record=existing)
        self._log("DUPLICATE", task_id=existing.task_id,
                  worker_id=existing.worker_id, attempt_num=attempt_num,
                  receipt_status=int(ReceiptStatus.DUPLICATE))
        return ResultDecision(ReceiptStatus.DUPLICATE,
                              reason="result already registered",
                              value=value, expected=existing.value,
                              correct=existing.correct, record=existing)

    # ---------------------------------------------------------------- public
    def process(self, msg, addr=None) -> ResultDecision:
        """Validate one decoded TASK_RESULT and decide its receipt status."""
        h = getattr(msg, "header", None)
        fields = getattr(msg, "fields", None) or {}
        if h is None:
            return self._reject("message has no header")

        try:
            msg_type = MsgType(h.msg_type)
        except (ValueError, TypeError):
            return self._reject("unknown message type")
        if msg_type != MsgType.TASK_RESULT:
            return self._reject("not a TASK_RESULT")

        task_id = int(h.task_id)
        worker_id = int(h.worker_id)
        attempt_num = int(h.attempt_num)

        if task_id == 0:
            return self._reject("Task_ID must be non-zero")
        if worker_id == 0:
            return self._reject("Worker_ID must be non-zero")
        if attempt_num == 0:
            return self._reject("Attempt_Num must be >= 1")
        if len(getattr(msg, "payload", b"")) != RESULT_PAYLOAD_SIZE:
            return self._reject("TASK_RESULT payload must be %d bytes" % RESULT_PAYLOAD_SIZE)

        for key in ("status", "value", "exec_time_us"):
            if key not in fields:
                return self._reject("missing TASK_RESULT field: %s" % key)

        result_status = int(fields["status"])
        value = int(fields["value"])
        exec_time_us = int(fields["exec_time_us"])
        if result_status != RESULT_OK:
            return self._reject("worker reported RESULT_FAILED", value=value)
        if not 0 <= value <= UINT64_MAX:
            return self._reject("result value does not fit unsigned 64-bit", value=value)
        if not 0 <= exec_time_us <= 0xFFFFFFFF:
            return self._reject("exec_time_us does not fit unsigned 32-bit")

        task = self.tasks.get(task_id)
        if task is None:
            return self._reject("unknown Task_ID")

        expected = task.expected
        correct = expected is None or value == expected

        with self._lock:
            existing = self._records.get(task_id)
            if existing is not None:
                return self._duplicate_decision(existing, value, attempt_num)

            # A task the scheduler already marked DONE but that is not in this
            # ledger is still a repeat from the caller's point of view.
            if task.state == TaskState.DONE:
                self._duplicate_arrivals += 1
                self._log("DUPLICATE", task_id=task_id, worker_id=worker_id,
                          attempt_num=attempt_num,
                          receipt_status=int(ReceiptStatus.DUPLICATE))
                return ResultDecision(ReceiptStatus.DUPLICATE,
                                      reason="task already DONE in the scheduler",
                                      value=value, expected=task.result,
                                      correct=correct)

            if attempt_num < task.attempt_num:
                self._stale += 1
                self._log("STALE_ATTEMPT", task_id=task_id, worker_id=worker_id,
                          attempt_num=attempt_num,
                          receipt_status=int(ReceiptStatus.STALE_ATTEMPT))
                return ResultDecision(ReceiptStatus.STALE_ATTEMPT,
                                      reason="result is from an older attempt",
                                      value=value, expected=expected)
            if attempt_num > task.attempt_num:
                return self._reject("Attempt_Num is ahead of the scheduler", value=value,
                                    expected=expected)
            if task.worker_id is not None and task.worker_id != worker_id:
                return self._reject("Worker_ID does not match the assigned worker",
                                    value=value, expected=expected)

            # Notify the scheduler exactly once.  Do it before publishing the
            # ledger record while holding the lock, so a concurrent duplicate
            # cannot slip through between the two operations.
            if self._on_completed is not None:
                try:
                    accepted = self._on_completed(task_id, value)
                except Exception as exc:
                    self._log("CALLBACK_ERROR", task_id=task_id, worker_id=worker_id,
                              attempt_num=attempt_num, status=repr(exc))
                    return self._reject("completion callback failed: %r" % (exc,),
                                        value=value, expected=expected)
                if accepted is False:
                    self._duplicate_arrivals += 1
                    self._log("DUPLICATE", task_id=task_id, worker_id=worker_id,
                              attempt_num=attempt_num,
                              receipt_status=int(ReceiptStatus.DUPLICATE))
                    return ResultDecision(ReceiptStatus.DUPLICATE,
                                          reason="scheduler already completed this task",
                                          value=value, expected=expected,
                                          correct=correct)

            record = ResultRecord(
                task_id=task_id,
                worker_id=worker_id,
                attempt_num=attempt_num,
                value=value,
                exec_time_us=exec_time_us,
                correct=correct,
                accepted_at=self._clock(),
            )
            self._records[task_id] = record
            self._completion_events += 1
            self._log("ACCEPTED", task_id=task_id, worker_id=worker_id,
                      attempt_num=attempt_num, size=RESULT_PAYLOAD_SIZE,
                      receipt_status=int(ReceiptStatus.ACCEPTED))
            return ResultDecision(ReceiptStatus.ACCEPTED, newly_completed=True,
                                  reason="first valid result registered", value=value,
                                  expected=expected, correct=correct, record=record)

    def handle_result(self, msg, addr=None) -> ReceiptStatus:
        """Member 2's result-handler callback.

        Returns the ReceiptStatus that goes into ACK_RESULT.  It never raises:
        an unexpected failure becomes REJECTED so the server loop stays alive.
        """
        try:
            return self.process(msg, addr).receipt
        except Exception as exc:  # pragma: no cover - defensive last resort
            self._log("HANDLER_ERROR", status=repr(exc))
            self._rejected += 1
            return ReceiptStatus.REJECTED

    # ---------------------------------------------------------------- queries
    def get(self, task_id: int) -> Optional[ResultRecord]:
        with self._lock:
            return self._records.get(task_id)

    def accepted_ids(self) -> list:
        with self._lock:
            return sorted(self._records)

    def stats(self) -> dict:
        with self._lock:
            return {
                "accepted_results": len(self._records),
                "completion_events": self._completion_events,
                "duplicate_results_dropped": self._duplicate_arrivals,
                "conflicts": self._conflicts,
                "stale_results": self._stale,
                "rejected_results": self._rejected,
                "correct_results": sum(1 for r in self._records.values() if r.correct),
                "incorrect_results": sum(1 for r in self._records.values() if not r.correct),
            }

    def records(self) -> list:
        with self._lock:
            return [r.as_dict() for r in sorted(self._records.values(), key=lambda r: r.task_id)]

    def summary(self) -> dict:
        out = self.stats()
        out["accepted_ids"] = self.accepted_ids()
        out["workers_used"] = sorted({r.worker_id for r in self._records.values()})
        return out
