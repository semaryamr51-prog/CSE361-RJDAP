import argparse
import logging
import socket
import threading
import time

from protocol.header import MsgType, ProtocolError, ReceiptStatus
from protocol.messages import (
    JOIN_ALREADY,
    JOIN_OK,
    RESULT_FAILED,
    RESULT_OK,
    decode_message,
    encode_message,
    pack_join,
    pack_result,
)
from client.task_executor import TaskExecutionError, execute_task

LOG = logging.getLogger("rjdap.worker")


class WorkerClient:
    def __init__(self, worker_id: int, server_host: str = "127.0.0.1",
                 server_port: int = 9000, listen_port: int = 0,
                 retransmit_interval_s: float = 0.25):
        if not 1 <= worker_id <= 65535:
            raise ValueError("worker_id must be in 1..65535")
        if not 1 <= server_port <= 65535:
            raise ValueError("server_port must be in 1..65535")
        self.worker_id = worker_id
        self.server_address = (socket.gethostbyname(server_host), server_port)
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind(("0.0.0.0", listen_port))
        self.socket.settimeout(0.25)
        self.listen_port = self.socket.getsockname()[1]
        self.registered = False
        self.heartbeat_interval_ms = None
        self._seq = 0
        self._results = {}
        self._pending_acks = {}
        self.retransmit_interval_s = retransmit_interval_s
        self.execution_counts = {}
        self.tasks_completed = 0

    def _send(self, msg_type, payload: bytes, **header_fields) -> None:
        self._seq = (self._seq + 1) & 0xFFFF
        packet = encode_message(
            msg_type, payload, worker_id=self.worker_id, msg_seq=self._seq,
            **header_fields,
        )
        self.socket.sendto(packet, self.server_address)
        LOG.info("TX %-14s worker=%s task=%s attempt=%s bytes=%s",
                 MsgType(msg_type).name, self.worker_id, header_fields.get("task_id", 0),
                 header_fields.get("attempt_num", 0), len(packet))

    def _send_result(self, task_id: int, attempt: int, cached) -> None:
        status, value, elapsed_us = cached
        self._send(
            MsgType.TASK_RESULT,
            pack_result(status, value, elapsed_us),
            task_id=task_id,
            attempt_num=attempt,
        )

    def send_join(self) -> None:
        self._send(MsgType.WORKER_JOIN, pack_join(self.listen_port, capabilities=0))

    def _on_dispatch(self, message) -> None:
        header = message.header
        if not self.registered:
            LOG.warning("Ignoring TASK_DISPATCH before successful JOIN_ACK")
            return
        if header.worker_id != self.worker_id:
            LOG.warning("Ignoring dispatch addressed to worker=%s", header.worker_id)
            return
        if header.task_id == 0 or header.attempt_num == 0:
            LOG.warning("Ignoring invalid task_id or attempt_num")
            return
        if header.frag_count != 1:
            LOG.warning("Cannot process fragmented TASK_DISPATCH")
            return

        cached = self._results.get(header.task_id)
        if cached is None:
            start = time.perf_counter_ns()
            try:
                value = execute_task(message.fields)
                status = RESULT_OK
            except TaskExecutionError as exc:
                LOG.warning("Task %s failed: %s", header.task_id, exc)
                status, value = RESULT_FAILED, 0
            elapsed_us = min((time.perf_counter_ns() - start) // 1000, 0xFFFFFFFF)
            cached = (status, value, elapsed_us)
            self._results[header.task_id] = cached
            self.execution_counts[header.task_id] = (
                self.execution_counts.get(header.task_id, 0) + 1
            )
            self.tasks_completed += (status == RESULT_OK)
        else:
            LOG.info("Duplicate dispatch for task %s: reusing cached result", header.task_id)

        self._pending_acks[header.task_id] = {
            "attempt": header.attempt_num,
            "result": cached,
            "next_send": time.monotonic() + self.retransmit_interval_s,
        }
        self._send_result(header.task_id, header.attempt_num, cached)

    def _on_ack(self, message) -> None:
        task_id = message.fields["acked_task_id"]
        attempt = message.fields["acked_attempt"]
        pending = self._pending_acks.get(task_id)
        if pending is None or pending["attempt"] != attempt or message.header.task_id != task_id:
            LOG.warning("Ignoring unmatched ACK for task=%s attempt=%s", task_id, attempt)
            return
        status = message.header.receipt_status
        LOG.info("ACK task=%s attempt=%s receipt_status=%s", task_id, attempt,
                 ReceiptStatus(status).name if status in ReceiptStatus._value2member_map_
                 else status)
        if status == ReceiptStatus.NONE:
            pending["next_send"] = time.monotonic()
            return
        self._pending_acks.pop(task_id, None)

    def retransmit_pending(self, now: float = None) -> int:
        now = time.monotonic() if now is None else now
        count = 0
        for task_id, pending in list(self._pending_acks.items()):
            if now >= pending["next_send"]:
                self._send_result(task_id, pending["attempt"], pending["result"])
                pending["next_send"] = now + self.retransmit_interval_s
                count += 1
        return count

    def _process(self, packet: bytes, source: tuple) -> None:
        if source != self.server_address:
            LOG.warning("Ignoring packet from unexpected address %s", source)
            return
        try:
            message = decode_message(packet)
        except ProtocolError as exc:
            LOG.warning("RX invalid packet: %s", exc)
            return
        LOG.info("RX %s", message.header.summary())
        if message.type == MsgType.JOIN_ACK:
            if message.header.worker_id != self.worker_id:
                LOG.warning("Ignoring JOIN_ACK for different worker")
                return
            if message.fields["status"] not in (JOIN_OK, JOIN_ALREADY):
                raise RuntimeError("Server rejected worker registration")
            self.registered = True
            self.heartbeat_interval_ms = message.fields["heartbeat_interval_ms"]
            LOG.info("Worker %s registered", self.worker_id)
        elif message.type == MsgType.TASK_DISPATCH:
            self._on_dispatch(message)
        elif message.type == MsgType.ACK_RESULT:
            self._on_ack(message)
        elif message.type == MsgType.ERROR:
            LOG.warning("Server ERROR: %s", message.fields)
        else:
            LOG.info("Ignoring unexpected message type: %s", message.type.name)

    def run(self, stop_event: threading.Event = None,
            join_timeout_seconds: float = 5.0) -> None:
        stop_event = stop_event or threading.Event()
        self.send_join()
        join_deadline = time.monotonic() + join_timeout_seconds
        try:
            while not stop_event.is_set():
                self.retransmit_pending()
                if not self.registered and time.monotonic() >= join_deadline:
                    raise TimeoutError("Registration timed out waiting for JOIN_ACK")
                try:
                    packet, source = self.socket.recvfrom(512)
                except socket.timeout:
                    continue
                self._process(packet, source)
        finally:
            self.socket.close()


def main():
    parser = argparse.ArgumentParser(description="FleetPulse-RJDAP worker")
    parser.add_argument("--worker-id", type=int, required=True)
    parser.add_argument("--server-host", default="127.0.0.1")
    parser.add_argument("--server-port", type=int, default=9000)
    parser.add_argument("--listen-port", type=int, default=0)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    worker = WorkerClient(args.worker_id, args.server_host, args.server_port, args.listen_port)
    try:
        worker.run()
    except KeyboardInterrupt:
        LOG.info("Worker stopped by user")


if __name__ == "__main__":
    main()
