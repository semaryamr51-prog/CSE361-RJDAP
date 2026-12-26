import threading
import time
from collections import Counter
from typing import Callable, List, Optional, Tuple, Union

from protocol.fragmentation import fragment_message
from protocol.header import MAX_BODY, MsgType
from server.reassignment import ReassignmentManager, TimeoutConfig
from server.task_manager import TaskManager

EncodeFn = Callable[[int, int, int, bytes], Union[bytes, List[bytes]]]
SendFn = Callable[[int, bytes], Optional[bool]]


# Turns (task_id, worker_id, attempt, 25B payload) into a full 49B TASK_DISPATCH packet (or fragments).
def protocol_encoder(fragment_size: int = MAX_BODY) -> EncodeFn:
    def encode(task_id: int, worker_id: int, attempt_num: int, payload: bytes):
        packets = fragment_message(
            MsgType.TASK_DISPATCH,
            payload,
            task_id=task_id,
            worker_id=worker_id,
            attempt_num=attempt_num,
            fragment_size=fragment_size,
        )
        return packets[0] if len(packets) == 1 else packets

    return encode


class Scheduler:
    # Creates TaskManager, ReassignmentManager, shared RLock (used by ResultManager too), and worker sets.
    def __init__(self, tasks: Optional[TaskManager] = None,
                 send: Optional[SendFn] = None,
                 encode: Optional[EncodeFn] = None,
                 logger=None,
                 config=None,
                 clock: Optional[Callable[[], float]] = None):
        self.tasks = tasks or TaskManager()
        self._send = send
        self._encode = encode
        self._log = logger
        self._lock = threading.RLock()
        self.cfg = (config if isinstance(config, TimeoutConfig)
                    else TimeoutConfig.from_dict(config))
        self._clock = clock or time.monotonic
        self.reassignment = ReassignmentManager(self.cfg, clock=self._clock)
        self._workers: List[int] = []
        self._online = set()
        self._rr = 0
        self.per_worker_dispatches = Counter()
        self.per_worker_completions = Counter()
        self._worker_idle_since = {}
        self._worker_idle_total = Counter()
        self._retried_same_worker = 0
        self._retry_contexts = {}
        self._peak_outstanding = 0
        self.start_time: Optional[float] = None
        self.end_time: Optional[float] = None
        self.finished = threading.Event()

    # Called when a worker joins: adds worker_id to _workers and _online, starts idle tracking if running.
    def add_worker(self, worker_id: int) -> None:
        with self._lock:
            if worker_id not in self._workers:
                self._workers.append(worker_id)
                self._workers.sort()
            self._online.add(worker_id)
            self._update_worker_idle(worker_id, self._clock())

    # [EXTRA cross-check metric] Tracks idle time for online workers with 0 tasks in-flight while running.
    def _update_worker_idle(self, worker_id: int, now: float) -> None:
        idle = (self.start_time is not None and self.end_time is None
                and worker_id in self._online
                and not self.reassignment.for_worker(worker_id))
        if idle:
            self._worker_idle_since.setdefault(worker_id, now)
        elif worker_id in self._worker_idle_since:
            since = self._worker_idle_since.pop(worker_id)
            self._worker_idle_total[worker_id] += max(0.0, now - since)

    def registered_workers(self) -> List[int]:
        with self._lock:
            return list(self._workers)

    def online_workers(self) -> List[int]:
        with self._lock:
            return sorted(self._online)

    # Picks the next _online worker via Round-Robin, skipping excluded worker (last failed owner) if possible.
    def _pick_worker(self, exclude=()) -> Optional[int]:
        candidates = sorted(w for w in self._online if w not in set(exclude))
        if not candidates:
            candidates = sorted(self._online)
        if not candidates:
            return None
        worker = candidates[self._rr % len(candidates)]
        self._rr += 1
        return worker

    # PHASE 1 (INSIDE LOCK): Claims pending tasks up to max_outstanding, picks workers, marks IN_PROGRESS,
    # starts RTO timers, remembers retry context, and returns items to send.
    def _prepare_items(self, limit=None) -> list:
        items = []
        while self.reassignment.inflight_count() < self.cfg.max_outstanding:
            if limit is not None and len(items) >= limit:
                break
            if self.finished.is_set() or not self._online:
                break
            task = self.tasks.take_next_pending()
            if task is None:
                break
            prev_worker = task.prev_workers[-1] if task.prev_workers else None
            reason = task.requeue_reason
            exclude = (prev_worker,) if reason and prev_worker is not None else ()
            worker = self._pick_worker(exclude)
            if worker is None:
                break
            task = self.tasks.mark_in_progress(task.task_id, worker)
            now = self._clock()
            if task.first_dispatch_ts is None:
                task.first_dispatch_ts = now
            self.reassignment.track(task.task_id, worker, task.attempt_num, now)
            self._peak_outstanding = max(self._peak_outstanding,
                                         self.reassignment.inflight_count())
            if reason:
                self._retry_contexts[task.task_id, task.attempt_num] = prev_worker
            self.per_worker_dispatches[worker] += 1
            if self.start_time is None:
                self.start_time = now
                for online_worker in self._online:
                    self._update_worker_idle(online_worker, now)
            self._update_worker_idle(worker, now)
            items.append((worker, task.task_id, task.attempt_num, task.encode_payload()))
        return items

    # Lock-safe wrapper that prepares at most 1 item (used by dispatch_next).
    def next_dispatch(self) -> Optional[Tuple[int, int, int, bytes]]:
        with self._lock:
            items = self._prepare_items(limit=1)
        return items[0] if items else None

    # PHASE 2 (OUTSIDE LOCK): Encodes & sends UDP packet(s); calls _record_redispatch if OK, _send_failed if not.
    def _transmit(self, item) -> bool:
        worker, task_id, attempt, payload = item
        encoded = self._encode(task_id, worker, attempt, payload) if self._encode else payload
        packets = (encoded,) if isinstance(encoded, bytes) else encoded
        ok = self._send is None or all(self._send(worker, packet) is not False for packet in packets)
        if self._log:
            self._log("DISPATCH task=%s worker=%s attempt=%s" % (task_id, worker, attempt))
        if ok:
            self._record_redispatch(task_id, worker, attempt)
        else:
            self._send_failed(task_id, worker, attempt)
        return ok

    # Re-acquires lock AFTER successful send to count reassignment (different worker) vs same-worker retry.
    def _record_redispatch(self, task_id: int, worker_id: int, attempt: int) -> None:
        with self._lock:
            previous = self._retry_contexts.pop((task_id, attempt), None)
            if previous is None:
                return
            different = self.reassignment.note_redispatch(task_id, previous, worker_id)
            task = self.tasks.get(task_id)
            if task is not None:
                task.reassigned |= different
                inf = self.reassignment.inflight.get(task_id)
                if inf is not None and inf.attempt == attempt:
                    task.requeue_reason = None
            if not different:
                self._retried_same_worker += 1

    # Convenience entry point: prepares 1 task and transmits it over UDP.
    def dispatch_next(self) -> bool:
        item = self.next_dispatch()
        if item is None:
            return False
        self._transmit(item)
        return True

    # Called if UDP send failed: drops from inflight (no reassignment counted!) and requeues/fails the task.
    def _send_failed(self, task_id: int, worker_id: int, attempt: int) -> None:
        with self._lock:
            now = self._clock()
            inf = self.reassignment.inflight.get(task_id)
            self._retry_contexts.pop((task_id, attempt), None)
            if inf is None or inf.worker_id != worker_id or inf.attempt != attempt:
                return
            self.reassignment.send_failures += 1
            self.reassignment.release(task_id, now)
            self._update_worker_idle(worker_id, now)
            self._fail_or_requeue(inf, "send_failed", now)
            self._check_finished(now)

    # Decides fate of a failed attempt: attempt >= 5 -> mark_failed(), else -> requeue() into priority _retry.
    def _fail_or_requeue(self, inf, reason: str, now: float) -> None:
        task = self.tasks.get(inf.task_id)
        if task is None:
            return
        if task.attempt_num >= self.cfg.max_attempts:
            self.tasks.mark_failed(inf.task_id, reason)
        else:
            self.tasks.requeue(inf.task_id, inf.worker_id, reason, now)

    # Finds overdue tasks via reassignment.expired(), requeues/fails them, and immediately sends replacements.
    def check_timeouts(self, now: Optional[float] = None) -> int:
        now = self._clock() if now is None else now
        with self._lock:
            expired = self.reassignment.expired(now)
            for inf in expired:
                self.reassignment.release(inf.task_id, now)
                self._update_worker_idle(inf.worker_id, now)
                self.reassignment.timeouts += 1
                self._fail_or_requeue(inf, "timeout", now)
            self._check_finished(now)
            items = [] if self.finished.is_set() else self._prepare_items()
        for item in items:
            self._transmit(item)
        return len(expired)

    # Called by HeartbeatMonitor on OFFLINE: removes worker from _online, rescues ONLY its tasks onto survivors.
    def worker_offline(self, worker_id: int, last_heartbeat=None) -> int:
        with self._lock:
            now = self._clock()
            self._online.discard(worker_id)
            self._update_worker_idle(worker_id, now)
            moved = self.reassignment.for_worker(worker_id)
            for inf in moved:
                self.reassignment.release(inf.task_id, now)
                self.reassignment.offline_requeues += 1
                self._fail_or_requeue(inf, "worker_offline", now)
            self._check_finished(now)
            items = [] if self.finished.is_set() else self._prepare_items()
        for item in items:
            self._transmit(item)
        return len(moved)

    # Called by ResultManager (holding the same shared RLock!): validates attempt, marks DONE, releases inflight
    # (Karn's Rule), checks if all 1,000 tasks finished, and dispatches the next task.
    def mark_completed(self, task_id: int, result: int,
                       worker_id: Optional[int] = None,
                       attempt_num: Optional[int] = None) -> bool:
        with self._lock:
            task = self.tasks.get(task_id)
            if task is None:
                return False
            now = self._clock()
            inf = self.reassignment.inflight.get(task_id)
            current = inf is not None and (attempt_num is None or attempt_num == inf.attempt)
            if attempt_num is not None:
                issued = task.attempt_history.get(attempt_num)
                if issued is None or (worker_id is not None and worker_id != issued) or inf is None:
                    self.reassignment.stale_duplicates_ignored += 1
                    return False
                worker_id = issued
            if not self.tasks.mark_done(task_id, result):
                self.reassignment.stale_duplicates_ignored += 1
                return False
            if not current and attempt_num is not None:
                self.reassignment.late_old_attempt_accepted += 1
            self.reassignment.release(task_id, now, sample_ok=current)
            if inf is not None:
                self._update_worker_idle(inf.worker_id, now)
            by_worker = worker_id if worker_id is not None else (
                inf.worker_id if inf is not None else task.worker_id)
            task.done_ts = now
            task.done_by_worker = by_worker
            if by_worker is not None:
                self.per_worker_completions[by_worker] += 1
            self._check_finished(now)
            finished = self.finished.is_set()
        if not finished:
            self.dispatch_next()
        return True

    record_completion = mark_completed

    # When all tasks are DONE or FAILED: records end_time, freezes all idle timers, and sets finished Event.
    def _check_finished(self, now: float) -> None:
        if self.tasks.terminal_count == self.tasks.total and not self.finished.is_set():
            if self.end_time is None:
                self.end_time = now
            for worker_id in list(self._worker_idle_since):
                self._update_worker_idle(worker_id, now)
            self.finished.set()

    # Builds one snapshot dictionary of all scheduler, task, RTT, reassignment, and idle-time stats.
    def status(self) -> dict:
        with self._lock:
            idle_until = self.end_time if self.end_time is not None else self._clock()
            idle_time = sum(self._worker_idle_total.values()) + sum(
                max(0.0, idle_until - since)
                for since in self._worker_idle_since.values())
            c = self.tasks.counters()
            c.update({
                "completed_unique_ids": len(self.tasks.completed_ids()),
                "in_progress_ids": self.tasks.in_progress_ids(),
                "failed_ids": self.tasks.failed_ids(),
                "queue_exhausted": self.tasks.queue_exhausted(),
                "finished": self.finished.is_set(),
                "workers_used": sorted(self.per_worker_completions),
                "online_workers": sorted(self._online),
                "per_worker_dispatches": dict(self.per_worker_dispatches),
                "per_worker_completions": dict(self.per_worker_completions),
                "reassigned_task_count": self.reassignment.reassigned_task_count,
                "reassignment_dispatches": self.reassignment.reassignment_dispatches - self._retried_same_worker,
                "retried_same_worker": self._retried_same_worker,
                "timeouts": self.reassignment.timeouts,
                "offline_requeues": self.reassignment.offline_requeues,
                "send_failures": self.reassignment.send_failures,
                "late_old_attempt_accepted": self.reassignment.late_old_attempt_accepted,
                "stale_duplicates_ignored": self.reassignment.stale_duplicates_ignored,
                "srtt_s": self.reassignment.srtt_s,
                "worker_idle_time_ms": idle_time * 1000.0,
                "duplicate_results_dropped": 0,
                "max_outstanding": self.cfg.max_outstanding,
                "peak_outstanding": self._peak_outstanding,
                "elapsed_s": (None if self.start_time is None else
                              (self.end_time or self._clock()) - self.start_time),
            })
            return c
