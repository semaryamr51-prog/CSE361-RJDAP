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
    incorrect: bool = False


class DuplicateDetector:
    """Classifies TASK_RESULT messages against task history and the ledger.

    This is the single policy point for duplicate/conflict/stale handling.
    ResultManager owns locking, persistence, and scheduler notification.

    Policy:
    * A result is only considered for registration if its ``(Attempt_Num,
      Worker_ID)`` pair matches a dispatch that was actually issued for the
      task (``Task.attempt_history``).  This check also applies to replays of
      already-completed tasks, so a spoofed worker or an attempt the scheduler
      never issued cannot be reported as DUPLICATE/CONFLICT.
    * An issued attempt older than the task's current attempt is a valid late
      attempt: it is classified STALE_ATTEMPT and never changes the ledger.
    * An attempt number that was never issued (including a future attempt) or
      a worker other than the one the attempt was issued to is REJECTED.
    * A correct first result for the current attempt is ACCEPTED.  If the
      expected answer is known and the first result is wrong, it is REJECTED
      instead of being registered as a completion.
    """

    def classify(self, *, task, existing, task_id: int, worker_id: int,
                 attempt_num: int, value: int, expected: Optional[int],
                 correct: bool) -> ResultDecision:
        if task is None:
            return ResultDecision(
                ReceiptStatus.REJECTED, reason="unknown Task_ID",
                value=value, expected=expected, correct=correct)

        invalid = self._validate_issued_attempt(
            task, worker_id=worker_id, attempt_num=attempt_num, value=value,
            expected=expected, correct=correct)
        if invalid is not None:
            return invalid

        if existing is not None:
            return self._classify_existing(existing, task_id, worker_id,
                                           attempt_num, value, expected, correct)
        return self._classify_new(task, task_id, worker_id, attempt_num, value,
                                  expected, correct)

    def _validate_issued_attempt(self, task, *, worker_id: int,
                                 attempt_num: int, value: int,
                                 expected: Optional[int],
                                 correct: bool) -> Optional[ResultDecision]:
        """Validate identity/attempt issuance before any duplicate handling."""
        current_attempt = int(getattr(task, "attempt_num", 0) or 0)
        history = getattr(task, "attempt_history", None)

        if history:
            issued_worker = history.get(attempt_num)
            if issued_worker is None:
                return ResultDecision(
                    ReceiptStatus.REJECTED,
                    reason="Attempt_Num %d was never issued" % attempt_num,
                    value=value, expected=expected, correct=correct)
            if int(issued_worker) != int(worker_id):
                return ResultDecision(
                    ReceiptStatus.REJECTED,
                    reason=("Worker_ID %d does not match worker %d for issued "
                            "attempt %d" % (worker_id, issued_worker, attempt_num)),
                    value=value, expected=expected, correct=correct)
        else:
            # Compatibility path for task objects that carry no dispatch
            # history: reject attempts the scheduler cannot have issued and
            # wrong workers for the current attempt.
            if attempt_num > current_attempt:
                return ResultDecision(
                    ReceiptStatus.REJECTED,
                    reason="Attempt_Num is ahead of the scheduler",
                    value=value, expected=expected, correct=correct)
            assigned_worker = getattr(task, "worker_id", None)
            if (attempt_num == current_attempt and assigned_worker is not None
                    and int(assigned_worker) != int(worker_id)):
                return ResultDecision(
                    ReceiptStatus.REJECTED,
                    reason="Worker_ID does not match the assigned worker",
                    value=value, expected=expected, correct=correct)

        if attempt_num < current_attempt:
            return ResultDecision(
                ReceiptStatus.STALE_ATTEMPT, stale=True,
                reason="attempt %d is older than current attempt %d"
                       % (attempt_num, current_attempt),
                value=value, expected=expected, correct=correct)
        if attempt_num > current_attempt:
            return ResultDecision(
                ReceiptStatus.REJECTED,
                reason="Attempt_Num is ahead of the scheduler",
                value=value, expected=expected, correct=correct)
        return None

    def _classify_existing(self, existing, task_id: int, worker_id: int,
                           attempt_num: int, value: int,
                           expected: Optional[int],
                           correct: bool) -> ResultDecision:
        if attempt_num < existing.attempt_num:
            return ResultDecision(
                ReceiptStatus.STALE_ATTEMPT, stale=True,
                reason="attempt is older than the accepted attempt",
                value=value, expected=expected, correct=correct,
                record=existing)
        if value != existing.value:
            return ResultDecision(
                ReceiptStatus.CONFLICT, conflict=True,
                reason="same Task_ID with a different value",
                value=value, expected=expected, correct=correct,
                record=existing)
        return ResultDecision(
            ReceiptStatus.DUPLICATE, duplicate=True,
            reason="result already registered",
            value=value, expected=expected, correct=correct,
            record=existing)

    def _classify_new(self, task, task_id: int, worker_id: int,
                      attempt_num: int, value: int,
                      expected: Optional[int], correct: bool) -> ResultDecision:
        state = getattr(task, "state", None)

        if state == TaskState.DONE:
            stored = getattr(task, "result", None)
            if stored is not None and value != stored:
                return ResultDecision(
                    ReceiptStatus.CONFLICT, conflict=True,
                    reason="task already DONE with a different result",
                    value=value, expected=stored, correct=correct)
            return ResultDecision(
                ReceiptStatus.DUPLICATE, duplicate=True,
                reason="task already DONE in the scheduler",
                value=value, expected=expected, correct=correct)

        if state != TaskState.IN_PROGRESS:
            return ResultDecision(
                ReceiptStatus.REJECTED,
                reason="task is not IN_PROGRESS in scheduler history",
                value=value, expected=expected, correct=correct)
        if not correct:
            return ResultDecision(
                ReceiptStatus.REJECTED, incorrect=True,
                reason="incorrect result: expected %r, got %r" % (expected, value),
                value=value, expected=expected, correct=correct)

        return ResultDecision(
            ReceiptStatus.ACCEPTED, newly_completed=True,
            reason="first valid result registered",
            value=value, expected=expected, correct=correct)


__all__ = ["DuplicateDetector", "ResultDecision"]
