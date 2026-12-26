import csv
import json
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Dict, List, Optional

TASK_CSV_FIELDS = [
    "run_id", "scenario", "task_id", "state", "attempts", "timeouts",
    "reassigned", "workers_tried", "completed_by", "first_dispatch_s",
    "done_s", "latency_s", "result_correct",
]

METRICS_CSV_FIELDS = [
    "run_id", "scenario", "total_completion_time", "reassigned_task_count",
    "reassignment_dispatches", "retried_same_worker", "timeouts",
    "offline_requeues", "tasks_completed", "tasks_failed", "erroneous",
    "late_old_attempt_accepted", "stale_duplicates_ignored", "srtt_s",
    "success", "duplicate_results_dropped", "worker_idle_time_ms",
    "rejected", "conflict", "stale",
    "scheduler_observed_idle_time_ms", "measured_workers_idle_time_ms",
    "workers_with_idle_measurement", "impairment_mode", "max_outstanding",
    "scheduler_config",
]


# All timeout & concurrency knobs (loaded from config/scheduler_config.json or defaults).
@dataclass
class TimeoutConfig:
    initial_timeout_s: float = 1.0
    min_timeout_s: float = 0.65
    max_timeout_s: float = 8.0
    alpha: float = 0.125
    beta: float = 0.25
    k: float = 4.0
    backoff: float = 2.0
    max_attempts: int = 5
    tick_s: float = 0.05
    adaptive: bool = True
    max_outstanding: int = 1

    # Helper methods: from_dict(), from_file(), to_dict() load/save JSON safely.
    @classmethod
    def from_dict(cls, values=None) -> "TimeoutConfig":
        values = dict(values or {})
        known = {field for field in cls.__dataclass_fields__}
        return cls(**{k: v for k, v in values.items() if k in known})

    @classmethod
    def from_file(cls, path) -> "TimeoutConfig":
        with open(path, encoding="utf-8") as fh:
            return cls.from_dict(json.load(fh))

    def to_dict(self) -> dict:
        return {name: getattr(self, name) for name in self.__dataclass_fields__}


class RtoEstimator:
    # Starts with no RTT data yet (srtt = None, rttvar = None).
    def __init__(self, config: TimeoutConfig):
        self.config = config
        self.srtt: Optional[float] = None
        self.rttvar: Optional[float] = None

    # Feeds 1 new task's round-trip time into the Jacobson/Karels running average (srtt) & jitter (rttvar).
    def sample(self, rtt: float) -> None:
        if rtt < 0:
            raise ValueError("rtt must be non-negative")
        if self.srtt is None:
            self.srtt = rtt
            self.rttvar = rtt / 2.0
            return
        cfg = self.config
        self.rttvar = (1 - cfg.beta) * self.rttvar + cfg.beta * abs(self.srtt - rtt)
        self.srtt = (1 - cfg.alpha) * self.srtt + cfg.alpha * rtt

    # Computes Attempt-1 timeout: 1.0s if no samples yet, else SRTT + max(0.65s floor, 4 * jitter).
    def base_timeout(self) -> float:
        if self.srtt is None:
            return self.config.initial_timeout_s
        if not self.config.adaptive:
            return self.srtt
        return self.srtt + max(self.config.min_timeout_s, self.config.k * self.rttvar)

    # Doubles base_timeout for retries (2^(attempt-1)) and clamps between [0.65s, 8.0s].
    def rto(self, attempt: int) -> float:
        cfg = self.config
        value = self.base_timeout() * (cfg.backoff ** max(0, attempt - 1))
        return max(cfg.min_timeout_s, min(cfg.max_timeout_s, value))


# One entry in the live scoreboard of currently running tasks.
@dataclass
class InFlight:
    task_id: int
    worker_id: int
    attempt: int
    dispatched_at: float
    deadline: float


class ReassignmentManager:
    # Sets up the estimator, the live inflight dict, and all timeout/reassignment counters.
    def __init__(self, config: Optional[TimeoutConfig] = None,
                 clock: Callable[[], float] = time.monotonic):
        self.config = config or TimeoutConfig()
        self._clock = clock
        self.estimator = RtoEstimator(self.config)
        self.inflight: Dict[int, InFlight] = {}
        self._reassigned_ids = set()
        self._redispatch_dispatches = 0
        self.timeouts = 0
        self.offline_requeues = 0
        self.send_failures = 0
        self.late_old_attempt_accepted = 0
        self.stale_duplicates_ignored = 0

    @property
    def reassigned_task_count(self) -> int:
        return len(self._reassigned_ids)

    @property
    def reassignment_dispatches(self) -> int:
        return self._redispatch_dispatches

    @property
    def srtt_s(self) -> Optional[float]:
        return self.estimator.srtt

    # Starts the stopwatch for a dispatched task: deadline = now + rto(attempt), saves it in inflight.
    def track(self, task_id: int, worker_id: int, attempt: int,
              now: Optional[float] = None) -> float:
        now = self._clock() if now is None else now
        deadline = now + self.estimator.rto(attempt)
        self.inflight[task_id] = InFlight(task_id, worker_id, attempt, now, deadline)
        return deadline

    # Removes task from inflight. Applies KARN'S RULE: only samples RTT if sample_ok AND attempt == 1!
    def release(self, task_id: int, now: Optional[float] = None,
                sample_ok: bool = False) -> Optional[InFlight]:
        inf = self.inflight.pop(task_id, None)
        if inf is None:
            return None
        if sample_ok and inf.attempt == 1:
            now = self._clock() if now is None else now
            self.estimator.sample(now - inf.dispatched_at)
        return inf

    # Returns how many tasks are currently in-flight.
    def inflight_count(self) -> int:
        return len(self.inflight)

    # Returns all in-flight tasks whose deadline has passed (deadline <= now), sorted earliest first.
    def expired(self, now: Optional[float] = None) -> List[InFlight]:
        now = self._clock() if now is None else now
        return sorted((inf for inf in self.inflight.values() if inf.deadline <= now),
                      key=lambda inf: (inf.deadline, inf.task_id))

    # Returns ONLY the in-flight tasks owned by worker_id (used when a worker crashes or for idle check).
    def for_worker(self, worker_id: int) -> List[InFlight]:
        return sorted((inf for inf in self.inflight.values()
                       if inf.worker_id == worker_id),
                      key=lambda inf: inf.task_id)

    # Counts a successful retry dispatch; if sent to a DIFFERENT worker, adds task_id to unique reassigned set.
    def note_redispatch(self, task_id: int, prev_worker: Optional[int],
                        new_worker: int) -> bool:
        self._redispatch_dispatches += 1
        different = prev_worker is not None and prev_worker != new_worker
        if different:
            self._reassigned_ids.add(task_id)
        return different


# [EXTRA - UNUSED by experiment runners] Background thread calling tick() every 50ms.
class SchedulerTimer:
    def __init__(self, tick: Callable[[], None], config: Optional[TimeoutConfig] = None,
                 error_log: Optional[Callable[[str], None]] = None):
        self.tick = tick
        self.config = config or TimeoutConfig()
        self._error_log = error_log
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="rjdap-timeout", daemon=True)

    def start(self) -> "SchedulerTimer":
        self._stop.clear()
        if not self._thread.is_alive():
            self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        if self._thread.is_alive() and self._thread is not threading.current_thread():
            self._thread.join(timeout=max(0.05, self.config.tick_s * 4))

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.tick()
            except Exception as exc:
                if self._error_log is not None:
                    self._error_log(repr(exc))
            self._stop.wait(self.config.tick_s)


# [EXTRA - reporting helpers] Builds/writes tasks.csv and metrics.csv files.
def metrics_row(run_id: str, scenario: str, **values) -> dict:
    row = {name: "" for name in METRICS_CSV_FIELDS}
    row["run_id"] = run_id
    row["scenario"] = scenario
    for name in METRICS_CSV_FIELDS:
        if name in values:
            row[name] = values[name]
    return row


def export_task_csv(path, rows) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=TASK_CSV_FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow({name: row.get(name, "") for name in TASK_CSV_FIELDS})
    return path


def export_metrics_csv(path, rows) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=METRICS_CSV_FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow({name: row.get(name, "") for name in METRICS_CSV_FIELDS})
    return path
