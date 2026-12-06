"""Member 3's WorkerClient plus a heartbeat thread.

Only used by the liveness demo until Member 3's own heartbeat sending is
merged into client/worker.py. Heartbeats go out from their own thread, so
they keep flowing while the worker is busy executing a long task.

python -m experiments.heartbeat_worker --worker-id 1 --server-port 9000
"""

import argparse
import logging
import threading
import time

from client.worker import LOG, WorkerClient
from protocol.header import MsgType
from protocol.messages import pack_heartbeat


class HeartbeatWorker(WorkerClient):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._send_lock = threading.Lock()
        self._started = time.monotonic()
        self._hb_stop = threading.Event()

    def _send(self, msg_type, payload, **header_fields):
        with self._send_lock:   # main thread and heartbeat thread share the socket
            super()._send(msg_type, payload, **header_fields)

    def _heartbeat_loop(self):
        while not self._hb_stop.is_set():
            interval = (self.heartbeat_interval_ms or 500) / 1000.0
            if self.registered:
                uptime = int((time.monotonic() - self._started) * 1000)
                try:
                    self._send(MsgType.HEARTBEAT, pack_heartbeat(uptime, self.tasks_completed))
                except OSError:
                    return
            self._hb_stop.wait(interval)

    def run(self, stop_event=None, join_timeout_seconds=5.0):
        t = threading.Thread(target=self._heartbeat_loop, name="heartbeat", daemon=True)
        t.start()
        try:
            super().run(stop_event, join_timeout_seconds)
        finally:
            self._hb_stop.set()


def main():
    p = argparse.ArgumentParser(description="RJDAP worker with heartbeats (demo)")
    p.add_argument("--worker-id", type=int, required=True)
    p.add_argument("--server-host", default="127.0.0.1")
    p.add_argument("--server-port", type=int, default=9000)
    p.add_argument("--listen-port", type=int, default=0)
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    w = HeartbeatWorker(args.worker_id, args.server_host, args.server_port, args.listen_port)
    try:
        w.run()
    except KeyboardInterrupt:
        LOG.info("worker stopped by user")


if __name__ == "__main__":
    main()
