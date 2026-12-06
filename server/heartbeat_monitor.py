"""Worker liveness for the server (Member 2, Phase 2).

Timing (agreed values, also sent to workers in JOIN_ACK):
    heartbeat interval   500 ms
    SUSPECT after        3 missed intervals  = 1.5 s of silence
    OFFLINE after        6 missed intervals  = 3.0 s of silence

Any valid packet from a worker counts as proof of life, not only HEARTBEAT.
With 10% loss the chance of 6 heartbeats in a row being lost is 0.1^6 = 1e-6,
so ordinary loss gives at most a short SUSPECT, never a false OFFLINE.
The 150 ms delay test only delays server -> worker traffic, heartbeats travel
worker -> server, so it does not affect liveness at all.

The monitor runs in its own thread so a slow check never blocks the UDP
receive loop, and offline listeners (Member 4) are called from that thread,
outside every lock.
"""

import csv
import logging
import os
import threading
import time

from protocol.header import MsgType
from server.worker_registry import (
    ACTIVE, HB_OK, HB_RESTARTED, HB_STALE, HB_UNKNOWN, OFFLINE, REGISTERED, SUSPECT,
)

log = logging.getLogger("rjdap.liveness")

DEFAULT_INTERVAL_MS = 500
DEFAULT_SUSPECT_MISSES = 3
DEFAULT_OFFLINE_MISSES = 6


class TransitionLog:
    """CSV of every worker state change, one row per transition."""

    FIELDS = ["timestamp", "mono", "worker_id", "old_status", "new_status", "reason",
              "silent_ms", "last_uptime_ms", "heartbeats", "peer"]

    def __init__(self, path=None):
        self._lock = threading.Lock()
        self._fh = None
        self._writer = None
        self.rows = []  # kept in memory too, handy for tests and summaries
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
        self._thread = None
        self._stop = threading.Event()
        self.stats = {"heartbeats": 0, "stale": 0, "restarted": 0, "bad_fields": 0,
                      "offline_events": 0, "suspect_events": 0, "recoveries": 0}

        registry.add_transition_listener(self._on_transition)

    # ---- hooks ----

    def add_offline_listener(self, fn):
        """Member 4. fn(worker_id), called exactly once per OFFLINE transition."""
        self._offline_listeners.append(fn)

    def attach(self, server):
        """Route HEARTBEAT packets here and stop together with the server."""
        server.set_handler(MsgType.HEARTBEAT, self.on_heartbeat)
        server.add_stop_listener(self.stop)
        if self.event_logger is None:
            self.event_logger = server.event_logger
        return self

    # ---- heartbeat input (called from the server receive loop) ----

    def on_heartbeat(self, msg, addr):
        """The server already decoded/validated the packet (version, CRC, size)
        and checked the sender is this registered, non-offline worker, and it
        already refreshed last_heard. Here we check the HEARTBEAT itself."""
        h = msg.header
        if h.task_id != 0 or h.attempt_num != 0 or h.frag_count != 1:
            self.stats["bad_fields"] += 1
            self._event(h.worker_id, addr, "HEARTBEAT_BAD_FIELDS task=%d attempt=%d frag_count=%d"
                        % (h.task_id, h.attempt_num, h.frag_count))
            return
        verdict = self.registry.note_heartbeat(h.worker_id, msg.fields["uptime_ms"],
                                               msg.fields["tasks_completed"], mono=self.clock())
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

    # ---- periodic check ----

    def check(self, now=None):
        """One pass over all workers. Returns the worker ids that went OFFLINE in
        this pass. Safe to call from tests with a fake 'now'."""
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
            for fn in list(self._offline_listeners):
                try:
                    fn(wid)
                except Exception:
                    log.exception("offline listener failed for worker %d", wid)
        return went_offline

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

    # ---- logging ----

    def _on_transition(self, wid, old, new, reason):
        info = self.registry.get(wid)
        silent_ms = ""
        uptime = heartbeats = peer = ""
        if info is not None:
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
            "silent_ms": silent_ms, "last_uptime_ms": uptime, "heartbeats": heartbeats,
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
