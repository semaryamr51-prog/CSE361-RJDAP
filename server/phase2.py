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
        if now - info["last_seen"] > heartbeat_timeout_s:
            offline.append(info["worker_id"])
    for worker_id in offline:
        old_status = registry.set_status(worker_id, OFFLINE)
        if old_status == OFFLINE:
            continue
        scheduler.worker_offline(worker_id, last_heartbeat=now)
    return offline


def wire_phase2(server, scheduler, ledger=None, heartbeat_timeout_s=1.5,
                install_tick=True):
    server.add_join_listener(scheduler.add_worker)

    if install_tick:
        server.add_tick_listener(
            lambda: check_worker_liveness(server.registry, scheduler, heartbeat_timeout_s))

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
        self._stop = threading.Event()

    def run(self):
        while not self._stop.is_set():
            try:
                check_worker_liveness(self.registry, self.scheduler,
                                      self.heartbeat_timeout_s)
            except Exception as exc:
                if self.error_log is not None:
                    self.error_log(repr(exc))
            self._stop.wait(self.tick_s)

    def stop(self):
        self._stop.set()
        if self.is_alive() and self is not threading.current_thread():
            self.join(timeout=max(0.05, self.tick_s * 4))
