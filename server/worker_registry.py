"""
Worker registry: the one source of truth for which workers exist and where
they live. Thread safe, because the scheduler (Member 4) can call
send_to_worker from its own thread while the receive loop is registering.

Join policy (Phase 1):
  new valid ID                     -> ACCEPTED, added
  same ID, same address            -> ALREADY_REGISTERED (idempotent, no change)
  same ID, different address       -> ID_IN_USE, rejected, registry untouched
                                      (unless the old entry is OFFLINE, then the
                                       worker is treated as restarted and REJOINED)
  ID 0 or out of range             -> INVALID_ID
  registry full                    -> REGISTRY_FULL
"""

import threading
import time
from dataclasses import dataclass, field

# JOIN_ACK status codes (first byte of the JOIN_ACK payload)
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

# worker states. Phase 2 heartbeat monitor adds SUSPECT transitions.
REGISTERED = "REGISTERED"
ACTIVE = "ACTIVE"
SUSPECT = "SUSPECT"
OFFLINE = "OFFLINE"

MIN_WORKER_ID = 1
MAX_WORKER_ID = 0xFFFF


@dataclass
class WorkerInfo:
    worker_id: int
    ip: str
    port: int              # where the server sends to (listen_port from WORKER_JOIN)
    src_port: int          # port the JOIN actually came from (normally the same)
    registered_at: float
    last_seen: float
    status: str = REGISTERED
    health: int = 0        # last health byte seen in any header (mechanism #1)
    join_count: int = 1
    packets_in: int = 0
    packets_out: int = 0

    @property
    def addr(self):
        return (self.ip, self.port)


@dataclass
class WorkerRegistry:
    max_workers: int = 16
    _workers: dict = field(default_factory=dict)
    _lock: threading.RLock = field(default_factory=threading.RLock)

    def register(self, worker_id, addr, listen_port=0, now=None):
        """addr = (ip, source_port) of the JOIN datagram. listen_port comes from
        the WORKER_JOIN payload; 0 means "reply to the source port".
        Returns (status_code, WorkerInfo or None)."""
        now = time.time() if now is None else now
        ip, src_port = addr[0], addr[1]
        port = listen_port or src_port
        with self._lock:
            if not isinstance(worker_id, int) or not MIN_WORKER_ID <= worker_id <= MAX_WORKER_ID:
                return INVALID_ID, None

            existing = self._workers.get(worker_id)
            if existing is None:
                if len(self._workers) >= self.max_workers:
                    return REGISTRY_FULL, None
                info = WorkerInfo(worker_id, ip, port, src_port, registered_at=now, last_seen=now)
                self._workers[worker_id] = info
                return ACCEPTED, info

            if existing.addr == (ip, port):
                existing.src_port = src_port
                existing.last_seen = now
                existing.join_count += 1
                if existing.status == OFFLINE:
                    existing.status = REGISTERED
                    return REJOINED, existing
                return ALREADY_REGISTERED, existing

            if existing.status == OFFLINE:
                existing.ip, existing.port, existing.src_port = ip, port, src_port
                existing.status = REGISTERED
                existing.last_seen = now
                existing.join_count += 1
                return REJOINED, existing

            return ID_IN_USE, None

    def get(self, worker_id):
        with self._lock:
            return self._workers.get(worker_id)

    def get_addr(self, worker_id):
        with self._lock:
            info = self._workers.get(worker_id)
            return info.addr if info else None

    def is_known_sender(self, worker_id, addr):
        """True only if this worker_id is registered and the datagram came from
        its registered IP and one of its known ports."""
        with self._lock:
            info = self._workers.get(worker_id)
            return (info is not None and info.status != OFFLINE and info.ip == addr[0]
                    and addr[1] in (info.port, info.src_port))

    def touch(self, worker_id, health=None, now=None):
        with self._lock:
            info = self._workers.get(worker_id)
            if info:
                info.last_seen = time.time() if now is None else now
                info.packets_in += 1
                if health is not None:
                    info.health = health
                if info.status == REGISTERED:
                    info.status = ACTIVE

    def count_sent(self, worker_id):
        with self._lock:
            info = self._workers.get(worker_id)
            if info:
                info.packets_out += 1

    def set_status(self, worker_id, status):
        with self._lock:
            info = self._workers.get(worker_id)
            if info is None:
                return None
            old = info.status
            info.status = status
            return old

    def worker_ids(self, include_offline=False):
        with self._lock:
            return sorted(w for w, i in self._workers.items()
                          if include_offline or i.status != OFFLINE)

    def snapshot(self):
        """Plain dicts, safe to hand to other modules or dump to JSON."""
        with self._lock:
            return [
                {
                    "worker_id": i.worker_id, "ip": i.ip, "port": i.port,
                    "src_port": i.src_port, "status": i.status, "health": i.health, "registered_at": i.registered_at,
                    "last_seen": i.last_seen, "join_count": i.join_count,
                    "packets_in": i.packets_in, "packets_out": i.packets_out,
                }
                for i in sorted(self._workers.values(), key=lambda x: x.worker_id)
            ]

    def __len__(self):
        with self._lock:
            return len(self._workers)
