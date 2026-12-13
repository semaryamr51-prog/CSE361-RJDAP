import threading
import time

from protocol.header import MsgType
from server.worker_registry import OFFLINE


def check_worker_liveness(registry, scheduler, heartbeat_timeout_s=1.5, now=None):
    now = scheduler._clock() if now is None else now
    offline = []
    for info in registry.snapshot():
        if info["status"] == OFFLINE:
            continue
        heard = info.get("last_heard", info["last_seen"])
        if now - heard > heartbeat_timeout_s:
            offline.append((info["worker_id"], heard))
    moved = []
    for worker_id, heard in offline:
        if hasattr(registry, "mark_offline"):
            changed = registry.mark_offline(
                worker_id, "scheduler_liveness_timeout",
                if_heard_at=heard, mono=now)
        else:
            changed = registry.set_status(worker_id, OFFLINE) != OFFLINE
        if not changed:
            continue
        scheduler.worker_offline(worker_id, last_heartbeat=now)
        moved.append(worker_id)
    return moved


def wire_phase2(server, scheduler, ledger=None, heartbeat_timeout_s=1.5,
                install_tick=True):
    server.add_join_listener(scheduler.add_worker)

    # Reuse Jana's heartbeat monitor if it is already attached. Otherwise
    # retain Member 4's standalone fallback behavior.
    handlers = getattr(server, "_handlers", getattr(server, "handlers", {}))
    existing = handlers.get(int(MsgType.HEARTBEAT))
    monitor = getattr(existing, "__self__", None)
    if monitor is not None and hasattr(monitor, "add_offline_listener"):
        monitor.add_offline_listener(scheduler.worker_offline)
    elif install_tick:
        server.add_tick_listener(
            lambda: check_worker_liveness(server.registry, scheduler, heartbeat_timeout_s))

    if existing is None:
        def on_heartbeat(message, addr):
            return None
        server.set_handler(MsgType.HEARTBEAT, on_heartbeat)
    if ledger is not None:
        handler = getattr(ledger, "handle_result", ledger)
        server.set_result_handler(handler)
    return server


class HeartbeatMonitor(threading.Thread):
    def __init__(self, registry, scheduler, heartbeat_timeout_s=1.5,
                 tick_s=None, error_log=None):
        super().__init__(name="rjdap-heartbeat", daemon=True)
        self.registry = registry
        self.scheduler = scheduler
        self.heartbeat_timeout_s = heartbeat_timeout_s
        self.tick_s = tick_s or getattr(scheduler.cfg, "tick_s", 0.05)
        self.error_log = error_log
        self._stop_event = threading.Event()

    def run(self):
        while not self._stop_event.is_set():
            try:
                check_worker_liveness(self.registry, self.scheduler,
                                      self.heartbeat_timeout_s)
            except Exception as exc:
                if self.error_log is not None:
                    self.error_log(repr(exc))
            self._stop_event.wait(self.tick_s)

    def stop(self):
        self._stop_event.set()
        if self.is_alive() and self is not threading.current_thread():
            self.join(timeout=max(0.05, self.tick_s * 4))
