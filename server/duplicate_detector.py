from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

from protocol.header import ReceiptStatus
from server.task_manager import TaskState


@dataclass
class ResultDecision:
    """Classification/decision for one TASK_RESULT."""

    receipt: ReceiptStatus
    newly_completed: bool = False
    reason: str = ""
    value: Optional[int] = None
    expected: Optional[int] = None
    correct: Optional[bool] = None
    record: Any = None
    duplicate: bool = False
    conflict: bool = False
    stale: bool = False


class DuplicateDetector:
    """Classifies TASK_RESULT messages against task history and the ledger.

    This is the single policy point for duplicate/conflict/stale handling.
    ResultManager owns locking, persistence, and scheduler notification.
    """

    def classify(self, *, task, existing, task_id: int, worker_id: int,
                 attempt_num: int, value: int, expected: Optional[int],
                 correct: bool) -> ResultDecision:
        if existing is not None:
            return self._classify_existing(existing, task_id, worker_id,
                                           attempt_num, value)
        return self._classify_new(task, task_id, worker_id, attempt_num, value,
                                  expected, correct)

    def _classify_existing(self, existing, task_id: int, worker_id: int,
                           attempt_num: int, value: int) -> ResultDecision:
        if attempt_num < existing.attempt_num:
            return ResultDecision(
                ReceiptStatus.STALE_ATTEMPT, duplicate=True, stale=True,
                reason="attempt is older than the accepted attempt",
                value=value, expected=existing.value, correct=existing.correct,
                record=existing)
        if value != existing.value:
            return ResultDecision(
                ReceiptStatus.CONFLICT, duplicate=True, conflict=True,
                reason="same Task_ID with a different value",
                value=value, expected=existing.value, correct=existing.correct,
                record=existing)
        return ResultDecision(
            ReceiptStatus.DUPLICATE, duplicate=True,
            reason="result already registered",
            value=value, expected=existing.value, correct=existing.correct,
            record=existing)

    def _classify_new(self, task, task_id: int, worker_id: int, attempt_num: int,
                      value: int, expected: Optional[int], correct: bool) -> ResultDecision:
        if task is None:
            return ResultDecision(ReceiptStatus.REJECTED, reason="unknown Task_ID",
                                  value=value)


        if getattr(task, "state", None) == TaskState.DONE:
            return ResultDecision(
                ReceiptStatus.DUPLICATE, duplicate=True,
                reason="task already DONE in the scheduler",
                value=value, expected=getattr(task, "result", expected),
                correct=correct)

        current_attempt = int(getattr(task, "attempt_num", 0) or 0)
        assigned_worker = getattr(task, "worker_id", None)

        if attempt_num < current_attempt:
            return ResultDecision(
                ReceiptStatus.STALE_ATTEMPT, stale=True,
                reason="result is from an older attempt",
                value=value, expected=expected, correct=correct)
        if attempt_num > current_attempt:
            return ResultDecision(
                ReceiptStatus.REJECTED,
                reason="Attempt_Num is ahead of the scheduler",
                value=value, expected=expected, correct=correct)
        if assigned_worker is not None and int(assigned_worker) != int(worker_id):
            return ResultDecision(
                ReceiptStatus.REJECTED,
                reason="Worker_ID does not match the assigned worker",
                value=value, expected=expected, correct=correct)
        if getattr(task, "state", None) != TaskState.IN_PROGRESS:
            return ResultDecision(
                ReceiptStatus.REJECTED,
                reason="task is not IN_PROGRESS in scheduler history",
                value=value, expected=expected, correct=correct)

        return ResultDecision(
            ReceiptStatus.ACCEPTED, newly_completed=True,
            reason="first valid result registered",
            value=value, expected=expected, correct=correct)


__all__ = ["DuplicateDetector", "ResultDecision"]
