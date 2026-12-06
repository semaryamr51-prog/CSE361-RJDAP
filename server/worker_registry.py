import logging
import threading
import time
from dataclasses import dataclass, field

log = logging.getLogger("rjdap.registry")

ACCEPTED = 0
ALREADY_REGISTERED = 1
REJOINED = 2
ID_IN_USE = 3
INVALID_ID = 4
REGISTRY_FULL = 5

STATUS_NAMES = {
    ACCEPTED: "ACCEPTED",
    ALREADY_REGISTERED: "ALREADY_REGISTERED",
    REJOINED: "REJOINED",
    ID_IN_USE: "ID_IN_USE",
    INVALID_ID: "INVALID_ID",
    REGISTRY_FULL: "REGISTRY_FULL",
}

OK_STATUSES = (ACCEPTED, ALREADY_REGISTERED, REJOINED)

# worker states
# REGISTERED -> ACTIVE      first packet after the join
# ACTIVE     -> SUSPECT     silent for suspect timeout (heartbeat_monitor)
# SUSPECT    -> ACTIVE      any valid packet arrives again
# any        -> OFFLINE     silent for offline timeout (heartbeat_monitor)
# OFFLINE    -> REGISTERED  only through a new WORKER_JOIN (rejoin)
REGISTERED = "REGISTERED"
ACTIVE = "ACTIVE"
SUSPECT = "SUSPECT"
OFFLINE = "OFFLINE"

# sender_status() results
SENDER_OK = "OK"
SENDER_UNKNOWN = "UNREGISTERED_SENDER"
SENDER_OFFLINE = "OFFLINE_SENDER"
SENDER_BAD_ADDR = "ADDRESS_MISMATCH"

# note_heartbeat() results
HB_OK = "OK"
HB_STALE = "STALE"
HB_RESTARTED = "RESTARTED"
HB_UNKNOWN = "UNKNOWN"

MIN_WORKER_ID = 1
MAX_WORKER_ID = 0xFFFF


@dataclass
class WorkerInfo:
    worker_id: int
    ip: str
    port: int              # where the server sends to (listen_port from WORKER_JOIN)
    src_port: int
    registered_at: float
    last_seen: float       # wall clock, for logs
    last_heard: float = 0.0  # monotonic, used for liveness decisions
    status: str = REGISTERED
    health: int = 0        # last health byte seen in any header
    join_count: int = 1
    packets_in: int = 0
    packets_out: int = 0
    heartbeats: int = 0
    last_heartbeat: float = 0.0   # monotonic time of last valid HEARTBEAT
    last_uptime_ms: int = -1      # uptime_ms from the last valid HEARTBEAT
    tasks_completed: int = 0      # as reported by the worker's heartbeat
    offline_reason: str = ""
    offline_at: float = 0.0

    @property
    def addr(self):
        return (self.ip, self.port)


@dataclass
class WorkerRegistry:
    max_workers: int = 16
    _workers: dict = field(default_factory=dict)
    _lock: threading.RLock = field(default_factory=threading.RLock)
    _transition_listeners: list = field(default_factory=list)

    # ---- transitions ----

    def add_transition_listener(self, fn):
        """fn(worker_id, old_status, new_status, reason). Called outside the lock."""
        self._transition_listeners.append(fn)

    def _emit(self, events):
        for ev in events:
            for fn in list(self._transition_listeners):
                try:
                    fn(*ev)
                except Exception:
                    log.exception("transition listener failed")

    # ---- registration ----

    def register(self, worker_id, addr, listen_port=0, now=None, mono=None):
        now = time.time() if now is None else now
        mono = time.monotonic() if mono is None else mono
        ip, src_port = addr[0], addr[1]
        port = listen_port or src_port
        events = []
        with self._lock:
            if not isinstance(worker_id, int) or not MIN_WORKER_ID <= worker_id <= MAX_WORKER_ID:
                return INVALID_ID, None

            existing = self._workers.get(worker_id)
            if existing is None:
                if len(self._workers) >= self.max_workers:
                    return REGISTRY_FULL, None
                info = WorkerInfo(worker_id, ip, port, src_port, registered_at=now,
                                  last_seen=now, last_heard=mono)
                self._workers[worker_id] = info
                events.append((worker_id, None, REGISTERED, "join"))
                result = (ACCEPTED, info)

            elif existing.addr == (ip, port):
                existing.src_port = src_port
                existing.last_seen = now
                existing.last_heard = mono
                existing.join_count += 1
                if existing.status == OFFLINE:
                    self._reset_after_rejoin(existing)
                    events.append((worker_id, OFFLINE, REGISTERED, "rejoin"))
                    result = (REJOINED, existing)
                else:
                    if existing.status == SUSPECT:
                        existing.status = ACTIVE
                        events.append((worker_id, SUSPECT, ACTIVE, "recovered:join"))
                    result = (ALREADY_REGISTERED, existing)

            elif existing.status == OFFLINE:
                # restarted worker on a new address, the old entry is dead
                existing.ip, existing.port, existing.src_port = ip, port, src_port
                existing.last_seen = now
                existing.last_heard = mono
                existing.join_count += 1
                self._reset_after_rejoin(existing)
                events.append((worker_id, OFFLINE, REGISTERED, "rejoin:new_address"))
                result = (REJOINED, existing)

            else:
                return ID_IN_USE, None

        self._emit(events)
        return result

    @staticmethod
    def _reset_after_rejoin(info):
        info.status = REGISTERED
        info.last_uptime_ms = -1
        info.offline_reason = ""
        info.offline_at = 0.0

    # ---- lookups ----

    def get(self, worker_id):
        with self._lock:
            return self._workers.get(worker_id)

    def get_addr(self, worker_id):
        with self._lock:
            info = self._workers.get(worker_id)
            return info.addr if info else None

    def sender_status(self, worker_id, addr):
        """Why a datagram from addr claiming worker_id is or isn't accepted."""
        with self._lock:
            info = self._workers.get(worker_id)
            if info is None:
                return SENDER_UNKNOWN
            if info.ip != addr[0] or addr[1] not in (info.port, info.src_port):
                return SENDER_BAD_ADDR
            if info.status == OFFLINE:
                return SENDER_OFFLINE
            return SENDER_OK

    def is_known_sender(self, worker_id, addr):
        """True only if this worker_id is registered, not offline, and the datagram
        came from its registered IP and one of its known ports."""
        return self.sender_status(worker_id, addr) == SENDER_OK

    def is_available(self, worker_id):
        """ACTIVE or REGISTERED. SUSPECT workers are still reachable but the
        scheduler may prefer not to give them new work."""
        with self._lock:
            info = self._workers.get(worker_id)
            return info is not None and info.status in (REGISTERED, ACTIVE)

    def status_of(self, worker_id):
        with self._lock:
            info = self._workers.get(worker_id)
            return info.status if info else None

    # ---- liveness updates ----

    def touch(self, worker_id, health=None, now=None, mono=None):
        """Any valid packet from the worker proves it is alive."""
        events = []
        with self._lock:
            info = self._workers.get(worker_id)
            if info is None or info.status == OFFLINE:
                return
            info.last_seen = time.time() if now is None else now
            info.last_heard = time.monotonic() if mono is None else mono
            info.packets_in += 1
            if health is not None:
                info.health = health
            if info.status == REGISTERED:
                info.status = ACTIVE
                events.append((worker_id, REGISTERED, ACTIVE, "first_packet"))
            elif info.status == SUSPECT:
                info.status = ACTIVE
                events.append((worker_id, SUSPECT, ACTIVE, "recovered"))
        self._emit(events)

    def note_heartbeat(self, worker_id, uptime_ms, tasks_completed, mono=None):
        """Record a HEARTBEAT payload. Returns HB_OK, HB_STALE (older than one we
        already processed, e.g. reordered), HB_RESTARTED (uptime went back a lot,
        the process restarted without rejoining) or HB_UNKNOWN."""
        mono = time.monotonic() if mono is None else mono
        with self._lock:
            info = self._workers.get(worker_id)
            if info is None or info.status == OFFLINE:
                return HB_UNKNOWN
            verdict = HB_OK
            if info.last_uptime_ms >= 0 and uptime_ms <= info.last_uptime_ms:
                # a reordered packet is a little older; a restart resets to ~0
                if info.last_uptime_ms - uptime_ms > 60_000 or uptime_ms < 5_000 < info.last_uptime_ms:
                    verdict = HB_RESTARTED
                else:
                    return HB_STALE
            info.heartbeats += 1
            info.last_heartbeat = mono
            info.last_uptime_ms = uptime_ms
            info.tasks_completed = tasks_completed
            return verdict

    def mark_suspect(self, worker_id, reason, if_heard_at=None):
        """ACTIVE/REGISTERED -> SUSPECT. if_heard_at guards against a packet that
        arrived after the monitor read last_heard. Returns True if it changed."""
        with self._lock:
            info = self._workers.get(worker_id)
            if info is None or info.status not in (REGISTERED, ACTIVE):
                return False
            if if_heard_at is not None and info.last_heard != if_heard_at:
                return False
            old = info.status
            info.status = SUSPECT
        self._emit([(worker_id, old, SUSPECT, reason)])
        return True

    def mark_offline(self, worker_id, reason, if_heard_at=None, mono=None):
        """Any state -> OFFLINE, exactly once. Returns True only for the call that
        actually made the transition, so callers can notify exactly once."""
        with self._lock:
            info = self._workers.get(worker_id)
            if info is None or info.status == OFFLINE:
                return False
            if if_heard_at is not None and info.last_heard != if_heard_at:
                return False
            old = info.status
            info.status = OFFLINE
            info.offline_reason = reason
            info.offline_at = time.monotonic() if mono is None else mono
        self._emit([(worker_id, old, OFFLINE, reason)])
        return True

    def liveness_view(self):
        """[(worker_id, status, last_heard)] for the monitor, one consistent read."""
        with self._lock:
            return [(i.worker_id, i.status, i.last_heard) for i in self._workers.values()]

    def count_sent(self, worker_id):
        with self._lock:
            info = self._workers.get(worker_id)
            if info:
                info.packets_out += 1

    def set_status(self, worker_id, status):
        """Low level override (tests, manual ops). Prefer mark_offline/mark_suspect."""
        with self._lock:
            info = self._workers.get(worker_id)
            if info is None:
                return None
            old = info.status
            info.status = status
        if old != status:
            self._emit([(worker_id, old, status, "manual")])
        return old

    def worker_ids(self, include_offline=False):
        with self._lock:
            return sorted(w for w, i in self._workers.items()
                          if include_offline or i.status != OFFLINE)

    def available_ids(self):
        """Workers the scheduler can safely give new work to (ACTIVE/REGISTERED)."""
        with self._lock:
            return sorted(w for w, i in self._workers.items()
                          if i.status in (REGISTERED, ACTIVE))

    def snapshot(self):
        """Plain dicts, safe to hand to other modules or dump to JSON."""
        with self._lock:
            return [
                {
                    "worker_id": i.worker_id, "ip": i.ip, "port": i.port,
                    "src_port": i.src_port, "status": i.status, "health": i.health,
                    "registered_at": i.registered_at, "last_seen": i.last_seen,
                    "join_count": i.join_count, "packets_in": i.packets_in,
                    "packets_out": i.packets_out, "heartbeats": i.heartbeats,
                    "last_uptime_ms": i.last_uptime_ms,
                    "tasks_completed": i.tasks_completed,
                    "offline_reason": i.offline_reason,
                }
                for i in sorted(self._workers.values(), key=lambda x: x.worker_id)
            ]

    def __len__(self):
        with self._lock:
            return len(self._workers)
