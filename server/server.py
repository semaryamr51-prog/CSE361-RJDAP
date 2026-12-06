
import argparse
import csv
import logging
import os
import queue
import socket
import threading
import time

from protocol.header import MAX_DATAGRAM, MsgType, ProtocolError
from protocol.messages import (
    JOIN_ALREADY, JOIN_OK, JOIN_REJECTED, decode_message, encode_message,
    pack_ack, pack_join_ack,
)
from server.worker_registry import (
    ACCEPTED, ALREADY_REGISTERED, OFFLINE, REJOINED, SENDER_OK, STATUS_NAMES, WorkerRegistry,
)

log = logging.getLogger("rjdap.server")

RECV_BUFFER = 2048  # bigger than 512so oversize datagrams are seen and rejected

# mem. 1's codes
JOIN_WIRE_STATUS = {ACCEPTED: JOIN_OK, REJOINED: JOIN_OK, ALREADY_REGISTERED: JOIN_ALREADY}


def type_name(code):
    try:
        return MsgType(code).name
    except ValueError:
        return "UNKNOWN(%s)" % code


class CsvEventLog:

    FIELDS = ["timestamp", "mono", "endpoint", "direction", "peer", "msg_type",
              "task_id", "worker_id", "attempt_num", "msg_seq", "retransmission",
              "receipt_status", "size", "status"]

    def __init__(self, path=None):
        self._lock = threading.Lock()
        self._fh = None
        self._writer = None
        if path:
            folder = os.path.dirname(path)
            if folder:
                os.makedirs(folder, exist_ok=True)
            new_file = not os.path.exists(path)
            self._fh = open(path, "a", newline="")
            self._writer = csv.DictWriter(self._fh, fieldnames=self.FIELDS)
            if new_file:
                self._writer.writeheader()

    def __call__(self, record):
        log.debug("%s %s task=%s worker=%s attempt=%s size=%s status=%s",
                  record.get("direction"), record.get("msg_type"), record.get("task_id"),
                  record.get("worker_id"), record.get("attempt_num"),
                  record.get("size"), record.get("status"))
        if self._writer:
            with self._lock:
                self._writer.writerow({k: record.get(k, "") for k in self.FIELDS})
                self._fh.flush()

    def close(self):
        if self._fh:
            self._fh.close()


class RJDAPServer:
    def __init__(self, host="127.0.0.1", port=9000, registry=None,
                 event_logger=None, recv_timeout=0.5, heartbeat_interval_ms=500,
                 outbound_delay_ms=0):
        self.host = host
        self.port = port
        # `registry or ...` would be wrong: an empty registry has len 0 and is falsy
        self.registry = registry if registry is not None else WorkerRegistry()
        self.event_logger = event_logger or CsvEventLog()
        self.recv_timeout = recv_timeout
        self.heartbeat_interval_ms = heartbeat_interval_ms
        # app level fallback for the delayed ACK test on machines without netem.
        # the official run uses Linux netem (experiments/netem_server_delay.sh).
        self.outbound_delay = max(0, outbound_delay_ms) / 1000.0
        self._delay_q = None
        self._delay_thread = None

        self._sock = None
        self._thread = None
        self._running = threading.Event()
        self._send_lock = threading.Lock()
        self._seq = 0

        self._result_handler = None
        self._handlers = {}
        self._join_listeners = []
        self._tick_listeners = []
        self._stop_listeners = []

        self.stats = {"rx": 0, "tx": 0, "malformed": 0, "dropped": 0, "handler_errors": 0}

    # ---- hooks other members plug into ---

    def set_result_handler(self, fn):
        """Member 5. fn(msg, addr) -> decision, where msg is protocol.messages.Message
        and decision is one of:
            None            send nothing
            int             a ReceiptStatus value; the server builds ACK_RESULT
            bytes           a fully encoded packet, sent as is"""
        self._result_handler = fn

    def set_handler(self, msg_type, fn):
        """Generic route for other message types, e.g. HEARTBEAT in Phase 2. fn(msg, addr)."""
        self._handlers[int(msg_type)] = fn

    def add_join_listener(self, fn):
        """Member 4. fn(worker_id) is called when a worker becomes usable
        (fresh join or rejoin), so the scheduler knows who it can dispatch to."""
        self._join_listeners.append(fn)

    def add_tick_listener(self, fn):
        """Called roughly every recv_timeout seconds, even with no traffic.
        The Phase 2 heartbeat monitor hangs off this."""
        self._tick_listeners.append(fn)

    def add_stop_listener(self, fn):
        """fn() is called when the server stops (the liveness monitor uses it)."""
        self._stop_listeners.append(fn)

    def next_seq(self):
        """Server-side Msg_Seq counter, wraps at 65536. Member 4 can use it too."""
        with self._send_lock:
            self._seq = (self._seq + 1) & 0xFFFF
            return self._seq

    # ---- lifecycle -----

    def bind(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((self.host, self.port))
        self._sock.settimeout(self.recv_timeout)
        self.port = self._sock.getsockname()[1]  #real port if 0 was passed
        log.info("FleetPulse-RJDAP server listening on %s:%d", self.host, self.port)
        return self.port

    def start(self):
        """Non-blocking: bind and run the receive loop in a background thread."""
        if self._sock is None:
            self.bind()
        self._running.set()
        self._start_delay_thread()
        self._thread = threading.Thread(target=self._loop, name="rjdap-server", daemon=True)
        self._thread.start()
        return self

    def serve_forever(self):
        """Blocking version for the command line."""
        if self._sock is None:
            self.bind()
        self._running.set()
        self._start_delay_thread()
        try:
            self._loop()
        except KeyboardInterrupt:
            log.info("stopping (Ctrl+C)")
        finally:
            self.stop()

    def stop(self):
        self._running.clear()
        for fn in self._stop_listeners:
            try:
                fn()
            except Exception:
                log.exception("stop listener failed")
        if self._thread and self._thread is not threading.current_thread():
            self._thread.join(timeout=2)
        if self._delay_thread:
            self._delay_q.put(None)
            self._delay_thread.join(timeout=2)
            self._delay_thread = None
        if self._sock:
            self._sock.close()
            self._sock = None
        if hasattr(self.event_logger, "close"):
            self.event_logger.close()

    # ---- outbound ------

    def send_to_worker(self, worker_id, packet):
        """The single outbound API. Returns True if the datagram was handed to
        the OS, False if the worker is unknown/offline or the packet is invalid."""
        info = self.registry.get(worker_id)
        if info is None or info.status == OFFLINE:
            self._log_out(packet, None, "UNKNOWN_WORKER", fallback_worker=worker_id)
            self.stats["dropped"] += 1
            return False
        if len(packet) > MAX_DATAGRAM:
            self._log_out(packet, info.addr, "OVERSIZE")
            self.stats["dropped"] += 1
            return False
        return self._sendto(packet, info.addr, worker_id)

    send_packet = send_to_worker  #in plan's handoff note

    def _sendto(self, packet, addr, worker_id=None):
        if self._delay_q is not None:
            self._delay_q.put((time.monotonic() + self.outbound_delay, packet, addr, worker_id))
            return True
        return self._sendto_now(packet, addr, worker_id)

    def _start_delay_thread(self):
        if self.outbound_delay <= 0 or self._delay_thread is not None:
            return
        self._delay_q = queue.Queue()
        self._delay_thread = threading.Thread(target=self._delay_loop,
                                              name="rjdap-outbound-delay", daemon=True)
        self._delay_thread.start()
        log.info("app level outbound delay %.0f ms (use netem for the official test)",
                 self.outbound_delay * 1000)

    def _delay_loop(self):
        # constant delay, so FIFO order is also due-time order
        while True:
            item = self._delay_q.get()
            if item is None:
                return
            due, packet, addr, worker_id = item
            wait = due - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            if self._sock is None:
                return
            self._sendto_now(packet, addr, worker_id)

    def _sendto_now(self, packet, addr, worker_id=None):
        try:
            with self._send_lock:
                self._sock.sendto(packet, addr)
        except OSError as exc:
            self._log_out(packet, addr, "SEND_ERROR:%s" % exc.__class__.__name__)
            return False
        self.stats["tx"] += 1
        if worker_id is not None:
            self.registry.count_sent(worker_id)
        self._log_out(packet, addr, "SENT")
        return True

    # ---- receive loop ----
    def _loop(self):
        last_tick = time.monotonic()
        while self._running.is_set():
            try:
                data, addr = self._sock.recvfrom(RECV_BUFFER)
            except socket.timeout:
                data = None
            except ConnectionResetError:
                # Windows reports ICMP port-unreachable from an earlier sendto here
                continue
            except OSError:
                if not self._running.is_set():
                    break
                log.exception("socket error, continuing")
                continue

            if data is not None:
                self._on_datagram(data, addr)

            now = time.monotonic()
            if now - last_tick >= self.recv_timeout:
                last_tick = now
                for fn in self._tick_listeners:
                    try:
                        fn()
                    except Exception:
                        log.exception("tick listener failed")

    def _on_datagram(self, data, addr):
        self.stats["rx"] += 1
        try:
            msg = decode_message(data)
        except (ProtocolError, ValueError) as exc:
            self.stats["malformed"] += 1
            self._log(direction="RX", peer=addr, size=len(data),
                      status="MALFORMED:%s:%s" % (exc.__class__.__name__, exc))
            return

        h = msg.header
        if h.msg_type == MsgType.WORKER_JOIN:
            self._handle_join(msg, addr, len(data))
            return

        verdict = self.registry.sender_status(h.worker_id, addr)
        if verdict != SENDER_OK:
            # unknown id, wrong address for that id, or a worker we already declared
            # OFFLINE (it has to send WORKER_JOIN again to come back)
            self.stats["dropped"] += 1
            self._log_in(msg, addr, len(data), verdict)
            return

        self.registry.touch(h.worker_id, health=h.health)

        if h.msg_type == MsgType.TASK_RESULT:
            self._log_in(msg, addr, len(data), "RECEIVED")
            self._handle_result(msg, addr)
        elif h.msg_type in self._handlers:
            self._log_in(msg, addr, len(data), "RECEIVED")
            try:
                self._handlers[h.msg_type](msg, addr)
            except Exception:
                self.stats["handler_errors"] += 1
                log.exception("handler for %s failed", type_name(h.msg_type))
        else:
            self._log_in(msg, addr, len(data), "NO_ROUTE")

    def _handle_join(self, msg, addr, size):
        wid = msg.header.worker_id
        listen_port = msg.fields.get("listen_port", 0)
        status, info = self.registry.register(wid, addr, listen_port=listen_port)
        self._log_in(msg, addr, size, "JOIN_" + STATUS_NAMES[status])

        wire_status = JOIN_WIRE_STATUS.get(status, JOIN_REJECTED)
        reply = encode_message(MsgType.JOIN_ACK,
                               pack_join_ack(wire_status, self.heartbeat_interval_ms),
                               worker_id=wid, msg_seq=self.next_seq())
      
        self._sendto(reply, addr, wid if info is not None else None)

        if status in (ACCEPTED, REJOINED):
            log.info("worker %d registered at %s:%d (%d total)",
                     wid, info.ip, info.port, len(self.registry))
            for fn in self._join_listeners:
                try:
                    fn(wid)
                except Exception:
                    log.exception("join listener failed")

    def _handle_result(self, msg, addr):
        h = msg.header
        if self._result_handler is None:
            self._log_in(msg, addr, len(msg.payload), "NO_RESULT_HANDLER")
            return
        try:
            decision = self._result_handler(msg, addr)
        except Exception:
            self.stats["handler_errors"] += 1
            log.exception("result handler failed for task %s", h.task_id)
            return
        if decision is None:
            return

        if isinstance(decision, (bytes, bytearray)):
            packet = bytes(decision)
        elif isinstance(decision, int):
            packet = encode_message(MsgType.ACK_RESULT, pack_ack(h.task_id, h.attempt_num),
                                    task_id=h.task_id, worker_id=h.worker_id,
                                    attempt_num=h.attempt_num, receipt_status=int(decision),
                                    msg_seq=self.next_seq())
        else:
            log.error("unsupported ACK decision type %r", type(decision))
            return
        self._sendto(packet, addr, h.worker_id)

    # ---- logging helpers ----

    def _log(self, **rec):
        rec.setdefault("timestamp", "%.6f" % time.time())
        rec.setdefault("mono", "%.6f" % time.monotonic())
        rec.setdefault("endpoint", "server")
        peer = rec.get("peer")
        if isinstance(peer, tuple):
            rec["peer"] = "%s:%d" % peer
        try:
            self.event_logger(rec)
        except Exception:
            log.exception("event logger failed")

    def _header_fields(self, h):
        return dict(msg_type=type_name(h.msg_type), task_id=h.task_id,
                    worker_id=h.worker_id, attempt_num=h.attempt_num, msg_seq=h.msg_seq,
                    retransmission=int(bool(h.flags & 0x01)),
                    receipt_status=h.receipt_status)

    def _log_in(self, msg, addr, size, status):
        self._log(direction="RX", peer=addr, size=size, status=status,
                  **self._header_fields(msg.header))

    def _log_out(self, packet, addr, status, fallback_worker=None):
        try:
            fields = self._header_fields(decode_message(packet).header)
        except (ProtocolError, ValueError):
            fields = dict(msg_type="UNDECODABLE", worker_id=fallback_worker)
        self._log(direction="TX", peer=addr or "", size=len(packet), status=status, **fields)


def main():
    p = argparse.ArgumentParser(description="FleetPulse-RJDAP UDP server")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9000)
    p.add_argument("--max-workers", type=int, default=16)
    p.add_argument("--heartbeat-ms", type=int, default=500)
    p.add_argument("--suspect-misses", type=int, default=3,
                   help="missed heartbeat intervals before SUSPECT")
    p.add_argument("--offline-misses", type=int, default=6,
                   help="missed heartbeat intervals before OFFLINE")
    p.add_argument("--no-liveness", action="store_true",
                   help="disable the heartbeat monitor")
    p.add_argument("--outbound-delay-ms", type=int, default=0,
                   help="app level delay on every server send (netem fallback)")
    p.add_argument("--log-file", default="results/server_events.csv")
    p.add_argument("--transitions-file", default="results/worker_transitions.csv")
    p.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    srv = RJDAPServer(args.host, args.port,
                      registry=WorkerRegistry(max_workers=args.max_workers),
                      event_logger=CsvEventLog(args.log_file),
                      heartbeat_interval_ms=args.heartbeat_ms,
                      outbound_delay_ms=args.outbound_delay_ms)
    if not args.no_liveness:
        from server.heartbeat_monitor import HeartbeatMonitor, TransitionLog
        monitor = HeartbeatMonitor(srv.registry, interval_ms=args.heartbeat_ms,
                                   suspect_misses=args.suspect_misses,
                                   offline_misses=args.offline_misses,
                                   transition_log=TransitionLog(args.transitions_file))
        monitor.attach(srv)
        monitor.add_offline_listener(lambda wid: log.warning("worker %d is OFFLINE", wid))
        monitor.start()
    srv.serve_forever()


if __name__ == "__main__":
    main()
