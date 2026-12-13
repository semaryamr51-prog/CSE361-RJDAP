import csv
import logging
import os
import threading
import time
from dataclasses import dataclass
from typing import Optional

from protocol.header import MsgType
from server.worker_registry import (
    ACTIVE, HB_OK, HB_RESTARTED, HB_STALE, HB_UNKNOWN, OFFLINE, REGISTERED, SUSPECT,
)

log = logging.getLogger("rjdap.liveness")

DEFAULT_INTERVAL_MS = 500
DEFAULT_SUSPECT_MISSES = 3
DEFAULT_OFFLINE_MISSES = 6


@dataclass
class OfflineEvent:
    worker_id: int
    reason: str
    detected_at: float
    last_heartbeat: Optional[float]
    last_seen: float
    silent_ms: int
    heartbeats: int


class TransitionLog:

    FIELDS = ["timestamp", "mono", "worker_id", "old_status", "new_status", "reason",
              "silent_ms", "last_heartbeat", "last_uptime_ms", "heartbeats", "peer"]

    def __init__(self, path=None):
        self._lock = threading.Lock()
        self._fh = None
        self._writer = None
        self.rows = []
        if path:
            folder = os.path.dirname(os.path.abspath(path))
            os.makedirs(folder, exist_ok=True)
            new_file = not os.path.exists(path)
            self._fh = open(path, "a", newline="", encoding="utf-8")
            self._writer = csv.DictWriter(self._fh, fieldnames=self.FIELDS)
            if new_file:
                self._writer.writeheader()
                self._fh.flush()

    def __call__(self, row):
        row = {k: row.get(k, "") for k in self.FIELDS}
        with self._lock:
            self.rows.append(row)
            if self._writer:
                self._writer.writerow(row)
                self._fh.flush()

    def close(self):
        if self._fh:
            self._fh.close()
            self._fh = None


class HeartbeatMonitor:
    def __init__(self, registry, interval_ms=DEFAULT_INTERVAL_MS,
                 suspect_misses=DEFAULT_SUSPECT_MISSES,
                 offline_misses=DEFAULT_OFFLINE_MISSES,
                 transition_log=None, event_logger=None, clock=time.monotonic):
        if interval_ms <= 0:
            raise ValueError("interval_ms must be > 0")
        if not 1 <= suspect_misses < offline_misses:
            raise ValueError("need 1 <= suspect_misses < offline_misses")
        self.registry = registry
        self.interval_ms = interval_ms
        self.suspect_after = suspect_misses * interval_ms / 1000.0
        self.offline_after = offline_misses * interval_ms / 1000.0
        self.check_period = interval_ms / 4000.0
        self.clock = clock
        self.transition_log = transition_log or TransitionLog()
        self.event_logger = event_logger

        self._offline_listeners = []
        self._offline_event_listeners = []
        self.offline_events = {}
        self._thread = None
        self._stop = threading.Event()
        self.stats = {"heartbeats": 0, "stale": 0, "restarted": 0, "bad_fields": 0,
                      "offline_events": 0, "suspect_events": 0, "recoveries": 0}

        registry.add_transition_listener(self._on_transition)


    def add_offline_listener(self, fn):
        self._offline_listeners.append(fn)

    def add_offline_event_listener(self, fn):
        self._offline_event_listeners.append(fn)

    def attach(self, server):
        server.set_handler(MsgType.HEARTBEAT, self.on_heartbeat)
        server.handler_refreshes_liveness(MsgType.HEARTBEAT)
        server.add_stop_listener(self.stop)
        if self.event_logger is None:
            self.event_logger = server.event_logger
        return self


    def on_heartbeat(self, msg, addr):
        h = msg.header
        if h.task_id != 0 or h.attempt_num != 0 or h.frag_count != 1:
            self.stats["bad_fields"] += 1
            self._event(h.worker_id, addr, "HEARTBEAT_BAD_FIELDS task=%d attempt=%d frag_count=%d"
                        % (h.task_id, h.attempt_num, h.frag_count))
            return
        verdict = self.registry.note_heartbeat(h.worker_id, msg.fields["uptime_ms"],
                                               msg.fields["tasks_completed"], mono=self.clock())
        if verdict in (HB_OK, HB_RESTARTED):
            self.registry.touch(h.worker_id, health=h.health, mono=self.clock())
        if verdict == HB_OK:
            self.stats["heartbeats"] += 1
        elif verdict == HB_STALE:
            self.stats["stale"] += 1
            self._event(h.worker_id, addr, "HEARTBEAT_STALE uptime_ms=%d" % msg.fields["uptime_ms"])
        elif verdict == HB_RESTARTED:
            self.stats["restarted"] += 1
            self._event(h.worker_id, addr, "HEARTBEAT_WORKER_RESTARTED uptime_ms=%d"
                        % msg.fields["uptime_ms"])
        elif verdict == HB_UNKNOWN:
            self._event(h.worker_id, addr, "HEARTBEAT_UNKNOWN_WORKER")


    def check(self, now=None):
        now = self.clock() if now is None else now
        went_offline = []
        for wid, status, heard in self.registry.liveness_view():
            if status == OFFLINE:
                continue
            silent = now - heard
            if silent >= self.offline_after:
                reason = "timeout:silent_%dms" % int(silent * 1000)
                if self.registry.mark_offline(wid, reason, if_heard_at=heard, mono=now):
                    went_offline.append(wid)
            elif silent >= self.suspect_after and status in (REGISTERED, ACTIVE):
                self.registry.mark_suspect(wid, "missed_heartbeats:silent_%dms" % int(silent * 1000),
                                           if_heard_at=heard)

        for wid in went_offline:
            self.stats["offline_events"] += 1
            event = self._build_event(wid, now)
            self.offline_events[wid] = event
            for fn in list(self._offline_listeners):
                try:
                    fn(wid)
                except Exception:
                    log.exception("offline listener failed for worker %d", wid)
            for fn in list(self._offline_event_listeners):
                try:
                    fn(event)
                except Exception:
                    log.exception("offline event listener failed for worker %d", wid)
        return went_offline

    def _build_event(self, wid, now):
        info = self.registry.get(wid)
        return OfflineEvent(
            worker_id=wid, reason=info.offline_reason, detected_at=time.time(),
            last_heartbeat=info.last_heartbeat_wall or None, last_seen=info.last_seen,
            silent_ms=int((now - info.last_heard) * 1000), heartbeats=info.heartbeats)

    def start(self):
        if self._thread and self._thread.is_alive():
            return self
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="rjdap-liveness", daemon=True)
        self._thread.start()
        log.info("liveness monitor: heartbeat %d ms, SUSPECT after %.1f s, OFFLINE after %.1f s",
                 self.interval_ms, self.suspect_after, self.offline_after)
        return self

    def stop(self):
        self._stop.set()
        if self._thread and self._thread is not threading.current_thread():
            self._thread.join(timeout=2)
        self._thread = None

    def _run(self):
        while not self._stop.wait(self.check_period):
            try:
                self.check()
            except Exception:
                log.exception("liveness check failed")


    def _on_transition(self, wid, old, new, reason):
        info = self.registry.get(wid)
        silent_ms = ""
        uptime = heartbeats = peer = last_hb = ""
        if info is not None:
            last_hb = "%.6f" % info.last_heartbeat_wall if info.last_heartbeat_wall else ""
            silent_ms = int((self.clock() - info.last_heard) * 1000) if new in (SUSPECT, OFFLINE) else 0
            uptime, heartbeats = info.last_uptime_ms, info.heartbeats
            peer = "%s:%d" % info.addr
        if new == SUSPECT:
            self.stats["suspect_events"] += 1
        elif old == SUSPECT and new == ACTIVE:
            self.stats["recoveries"] += 1

        self.transition_log({
            "timestamp": "%.6f" % time.time(), "mono": "%.6f" % self.clock(),
            "worker_id": wid, "old_status": old or "", "new_status": new, "reason": reason,
            "silent_ms": silent_ms, "last_heartbeat": last_hb, "last_uptime_ms": uptime, "heartbeats": heartbeats,
            "peer": peer,
        })
        level = logging.WARNING if new in (SUSPECT, OFFLINE) else logging.INFO
        log.log(level, "worker %d %s -> %s (%s)", wid, old, new, reason)
        self._event(wid, peer, "STATE %s->%s %s" % (old or "NEW", new, reason))

    def _event(self, wid, peer, status):
        if self.event_logger is None:
            return
        if isinstance(peer, tuple):
            peer = "%s:%d" % peer
        try:
            self.event_logger({"timestamp": "%.6f" % time.time(), "mono": "%.6f" % time.monotonic(),
                               "endpoint": "server", "direction": "STATE", "peer": peer,
                               "msg_type": "", "worker_id": wid, "status": status})
        except Exception:
            log.exception("event logger failed")

    def close(self):
        self.stop()
        self.transition_log.close()
