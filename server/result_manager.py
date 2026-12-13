
from __future__ import annotations

import struct
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, Optional

from protocol.header import MsgType, ReceiptStatus
from protocol.messages import RESULT_OK
from server.duplicate_detector import DuplicateDetector, ResultDecision
from server.scheduler import Scheduler
from server.task_manager import TaskState

UINT64_MAX = (1 << 64) - 1
RESULT_PAYLOAD_FMT = "!BQI"
RESULT_PAYLOAD_SIZE = struct.calcsize(RESULT_PAYLOAD_FMT)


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


class ResultManager:
    """Validate results and register the first accepted result per Task_ID.

    A first result is only registered when its ``(Attempt_Num, Worker_ID)`` was
    actually issued and, when the task exposes an expected answer, the value is
    correct.  Incorrect first results are rejected without completing the task.

    ``tasks`` is scheduler's ``TaskManager`` (source of truth for task state and
    expected answers).  ``on_completed(task_id, value)`` is called exactly once
    for a newly accepted result; it is normally
    ``Scheduler.mark_completed(task_id, value)`` and returns ``True`` on the
    first completion.  If the callback returns ``False`` the result is not
    registered as a new completion.
    """

    def __init__(self, tasks, on_completed: Optional[Callable[[int, int], bool]] = None,
                 logger=None, clock: Callable[[], float] = time.time,
                 detector: Optional[DuplicateDetector] = None,
                 scenario: str = "", run_id: str = ""):
        self.tasks = tasks
        self._on_completed = on_completed
        self._logger = logger
        self._clock = clock
        self._detector = detector or DuplicateDetector()
        self._scenario = scenario
        self._run_id = run_id
        completion_owner = getattr(on_completed, "__self__", None)
        # Validation and completion must share the scheduler's lock: a timeout
        # cannot replace the current attempt between these two operations.
        self._lock = (completion_owner._lock
                      if isinstance(completion_owner, Scheduler)
                      and completion_owner.tasks is tasks else threading.RLock())
        self._records: Dict[int, ResultRecord] = {}
        self._duplicate_arrivals = 0
        self._conflicts = 0
        self._stale = 0
        self._rejected = 0
        self._incorrect_rejections = 0
        self._completion_events = 0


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
            "scenario": self._scenario,
            "run_id": self._run_id,
        }
        record.update(fields)
        try:
            self._logger(record)
        except Exception:
            pass


    def _reject(self, reason: str, value=None, expected=None, task_id=None,
                worker_id=None, attempt_num=None) -> ResultDecision:
        self._rejected += 1
        self._log("REJECTED", status=reason, task_id=task_id, worker_id=worker_id,
                  attempt_num=attempt_num, verdict="REJECTED")
        return ResultDecision(ReceiptStatus.REJECTED, reason=reason,
                              value=value, expected=expected)

    def _apply_decision_counters(self, decision: ResultDecision, existing: Optional[ResultRecord]) -> None:
        if decision.receipt == ReceiptStatus.ACCEPTED:
            return
        # ``duplicate_results_dropped`` means same-value replays only.  Conflicts
        # and stale attempts have their own counters and must not inflate it.
        if decision.receipt == ReceiptStatus.DUPLICATE:
            if existing is not None:
                existing.duplicates += 1
            self._duplicate_arrivals += 1
        if decision.conflict:
            self._conflicts += 1
        if decision.stale:
            self._stale += 1
        if decision.incorrect:
            self._incorrect_rejections += 1
        if decision.receipt == ReceiptStatus.REJECTED:
            self._rejected += 1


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
            return self._reject("Task_ID must be non-zero", task_id=task_id,
                                worker_id=worker_id, attempt_num=attempt_num)
        if worker_id == 0:
            return self._reject("Worker_ID must be non-zero", task_id=task_id,
                                worker_id=worker_id, attempt_num=attempt_num)
        if attempt_num == 0:
            return self._reject("Attempt_Num must be >= 1", task_id=task_id,
                                worker_id=worker_id, attempt_num=attempt_num)
        if len(getattr(msg, "payload", b"")) != RESULT_PAYLOAD_SIZE:
            return self._reject("TASK_RESULT payload must be %d bytes" % RESULT_PAYLOAD_SIZE,
                                task_id=task_id, worker_id=worker_id,
                                attempt_num=attempt_num)

        for key in ("status", "value", "exec_time_us"):
            if key not in fields:
                return self._reject("missing TASK_RESULT field: %s" % key,
                                    task_id=task_id, worker_id=worker_id,
                                    attempt_num=attempt_num)

        result_status = int(fields["status"])
        value = int(fields["value"])
        exec_time_us = int(fields["exec_time_us"])
        if result_status != RESULT_OK:
            return self._reject("worker reported RESULT_FAILED", value=value,
                                task_id=task_id, worker_id=worker_id,
                                attempt_num=attempt_num)
        if not 0 <= value <= UINT64_MAX:
            return self._reject("result value does not fit unsigned 64-bit", value=value,
                                task_id=task_id, worker_id=worker_id,
                                attempt_num=attempt_num)
        if not 0 <= exec_time_us <= 0xFFFFFFFF:
            return self._reject("exec_time_us does not fit unsigned 32-bit",
                                task_id=task_id, worker_id=worker_id,
                                attempt_num=attempt_num)

        with self._lock:
            # The bound scheduler callback shares this lock, keeping the task
            # attempt stable through validation and the completion callback.
            task = self.tasks.get(task_id)
            expected = getattr(task, "expected", None)
            correct = (expected is None or value == expected)
            existing = self._records.get(task_id)
            decision = self._detector.classify(
                task=task, existing=existing, task_id=task_id, worker_id=worker_id,
                attempt_num=attempt_num, value=value, expected=expected,
                correct=correct)

            if decision.receipt != ReceiptStatus.ACCEPTED:
                self._apply_decision_counters(decision, existing)
                self._log(decision.receipt.name, task_id=task_id, worker_id=worker_id,
                          attempt_num=attempt_num,
                          receipt_status=int(decision.receipt),
                          verdict=decision.receipt.name,
                          status=decision.reason)
                return decision


            if self._on_completed is not None:
                try:
                    accepted = self._on_completed(task_id, value)
                except Exception as exc:
                    self._log("CALLBACK_ERROR", task_id=task_id, worker_id=worker_id,
                              attempt_num=attempt_num, status=repr(exc),
                              verdict="CALLBACK_ERROR")
                    return self._reject("completion callback failed: %r" % (exc,),
                                        value=value, expected=expected,
                                        task_id=task_id, worker_id=worker_id,
                                        attempt_num=attempt_num)
                if accepted is False:
                    dup = ResultDecision(ReceiptStatus.DUPLICATE, duplicate=True,
                                         reason="scheduler already completed this task",
                                         value=value, expected=expected,
                                         correct=correct)

                    self._duplicate_arrivals += 1
                    self._log("DUPLICATE", task_id=task_id, worker_id=worker_id,
                              attempt_num=attempt_num,
                              receipt_status=int(ReceiptStatus.DUPLICATE),
                              verdict="DUPLICATE", status=dup.reason)
                    return dup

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
            decision.record = record
            self._log("ACCEPTED", task_id=task_id, worker_id=worker_id,
                      attempt_num=attempt_num, size=RESULT_PAYLOAD_SIZE,
                      receipt_status=int(ReceiptStatus.ACCEPTED),
                      verdict="ACCEPTED", status=decision.reason)
            return decision

    def handle_result(self, msg, addr=None) -> ReceiptStatus:
        """coordinator's result-handler callback.

        Returns the ReceiptStatus that goes into ACK_RESULT.  It never raises:
        an unexpected failure becomes REJECTED so the server loop stays alive.
        """
        try:
            return self.process(msg, addr).receipt
        except Exception as exc:
            self._log("HANDLER_ERROR", status=repr(exc))
            self._rejected += 1
            return ReceiptStatus.REJECTED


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
                # Operational count: incorrect first results rejected by policy.
                "incorrect_results": self._incorrect_rejections,
                # Ledger inspection count; normally 0 because incorrect results
                # are not registered, but kept for persisted/legacy ledgers.
                "accepted_incorrect_results": sum(
                    1 for r in self._records.values() if not r.correct),
            }

    def records(self) -> list:
        with self._lock:
            return [r.as_dict() for r in sorted(self._records.values(), key=lambda r: r.task_id)]

    def summary(self) -> dict:
        out = self.stats()
        out["accepted_ids"] = self.accepted_ids()
        out["workers_used"] = sorted({r.worker_id for r in self._records.values()})
        return out
