
from dataclasses import dataclass
import math
import time


DEFAULT_ACK_TIMEOUT_S = 0.35
RETRY_BACKOFF_CAP_S = 1.0


@dataclass
class PendingResult:
    task_id: int
    attempt_num: int
    payload: bytes
    next_retry_at: float
    retries: int = 0


class ResultTracker:
    def __init__(
        self,
        ack_timeout: float = DEFAULT_ACK_TIMEOUT_S,
        max_retries: int = 7,
    ):
        if not math.isfinite(ack_timeout) or ack_timeout <= 0:
            raise ValueError("ack_timeout must be positive")

        if max_retries < 0:
            raise ValueError("max_retries cannot be negative")

        self.ack_timeout = ack_timeout
        self.max_retries = max_retries
        self.pending = {}

    def _retry_delay(self, retries: int) -> float:
        return min(self.ack_timeout * (2 ** retries), max(self.ack_timeout, RETRY_BACKOFF_CAP_S))

    @property
    def retry_window_s(self) -> float:
        return sum(self._retry_delay(retries) for retries in range(self.max_retries + 1))

    def track(
        self,
        task_id: int,
        attempt_num: int,
        payload: bytes,
    ) -> None:
        key = (task_id, attempt_num)

        self.pending[key] = PendingResult(
            task_id=task_id,
            attempt_num=attempt_num,
            payload=payload,
            next_retry_at=time.monotonic() + self.ack_timeout,
        )

    def acknowledge(
        self,
        task_id: int,
        attempt_num: int,
    ) -> bool:
        key = (task_id, attempt_num)

        if key not in self.pending:
            return False

        del self.pending[key]
        return True

    def due_retries(self, now: float = None):
        if now is None:
            now = time.monotonic()

        retries = []
        expired = []

        for key, result in list(self.pending.items()):
            if now < result.next_retry_at:
                continue

            if result.retries >= self.max_retries:
                expired.append(key)
                del self.pending[key]
                continue

            result.retries += 1

            result.next_retry_at = now + self._retry_delay(result.retries)

            retries.append(result)

        return retries, expired
