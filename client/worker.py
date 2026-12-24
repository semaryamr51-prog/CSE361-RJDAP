

import argparse
import logging
import signal
import socket
import threading
import time

from protocol.fragmentation import Reassembler, fragment_message
from protocol.header import MsgType, ProtocolError, ReceiptStatus
from protocol.messages import (
    JOIN_ALREADY,
    JOIN_OK,
    RESULT_FAILED,
    RESULT_OK,
    decode_message,
    pack_heartbeat,
    pack_join,
    pack_result,
)
from client.task_executor import TaskExecutionError, execute_task
from client.client_reliability import DEFAULT_ACK_TIMEOUT_S, ResultTracker


LOG = logging.getLogger("rjdap.worker")
RECEIVE_POLL_S = 0.25


class WorkerClient:
    def __init__(
        self,
        worker_id: int,
        server_host: str = "127.0.0.1",
        server_port: int = 9000,
        listen_port: int = 0,
        retransmit_interval_s: float = DEFAULT_ACK_TIMEOUT_S,
    ):
        if not 1 <= worker_id <= 65535:
            raise ValueError("worker_id must be in 1..65535")

        if not 1 <= server_port <= 65535:
            raise ValueError("server_port must be in 1..65535")

        self._result_tracker = ResultTracker(ack_timeout=retransmit_interval_s)
        self.worker_id = worker_id
        self.server_address = (
            socket.gethostbyname(server_host),
            server_port,
        )

        self.socket = socket.socket(
            socket.AF_INET,
            socket.SOCK_DGRAM,
        )
        self.socket.bind(("0.0.0.0", listen_port))
        self.socket.settimeout(RECEIVE_POLL_S)

        self.listen_port = self.socket.getsockname()[1]
        self.registered = False
        self.heartbeat_interval_ms = None

        self._seq = 0
        self._results = {}
        self._pending_acks = {}
        self._acknowledged_results = set()
        self._exhausted_results = set()
        self._reassembler = Reassembler(structured_types=(
            MsgType.JOIN_ACK, MsgType.TASK_DISPATCH, MsgType.ACK_RESULT,
        ))
        self.retransmit_interval_s = retransmit_interval_s

        self.execution_counts = {}
        self.tasks_completed = 0

        self._started_at = time.monotonic()
        self._send_lock = threading.Lock()
        self._heartbeat_stop = threading.Event()
        self._heartbeat_thread = None

        self._idle_since = None
        self._idle_accumulated_seconds = 0.0

    def _send(
        self,
        msg_type,
        payload: bytes,
        **header_fields,
    ) -> None:
        with self._send_lock:
            self._seq = (self._seq + 1) & 0xFFFF

            packets = fragment_message(
                msg_type,
                payload,
                worker_id=self.worker_id,
                msg_seq=self._seq,
                **header_fields,
            )

            for packet in packets:
                self.socket.sendto(packet, self.server_address)
                LOG.info(
                    "TX %-14s worker=%s task=%s attempt=%s bytes=%s",
                    MsgType(msg_type).name,
                    self.worker_id,
                    header_fields.get("task_id", 0),
                    header_fields.get("attempt_num", 0),
                    len(packet),
                )

    def send_join(self) -> None:
        self._send(
            MsgType.WORKER_JOIN,
            pack_join(self.listen_port, capabilities=0),
        )

    def send_heartbeat(self) -> None:
        if not self.registered:
            return

        uptime_ms = int(
            (time.monotonic() - self._started_at) * 1000
        )

        self._send(
            MsgType.HEARTBEAT,
            pack_heartbeat(
                uptime_ms,
                self.tasks_completed,
            ),
        )

    def _heartbeat_loop(self) -> None:
        interval = self.heartbeat_interval_ms / 1000.0

        while not self._heartbeat_stop.is_set():
            try:
                self.send_heartbeat()

            except OSError as exc:
                LOG.warning(
                    "Heartbeat send failed: %s",
                    exc,
                )

            if self._heartbeat_stop.wait(interval):
                break

    def _start_heartbeat(self) -> None:
        if self._heartbeat_thread is not None:
            return

        if not self.registered:
            return

        if (
            not self.heartbeat_interval_ms
            or self.heartbeat_interval_ms <= 0
        ):
            LOG.warning("Invalid heartbeat interval")
            return

        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            name=f"worker-{self.worker_id}-heartbeat",
            daemon=True,
        )

        self._heartbeat_thread.start()

    @property
    def worker_idle_time_ms(self) -> int:
        total = self._idle_accumulated_seconds

        if self._idle_since is not None:
            total += (
                time.monotonic() - self._idle_since
            )

        return int(total * 1000)

    def _begin_execution(self) -> float:
        now = time.monotonic()
        if self._idle_since is not None:
            self._idle_accumulated_seconds += now - self._idle_since
            self._idle_since = None
        return now

    def _finish_execution(self) -> float:
        now = time.monotonic()
        if self._idle_since is None:
            self._idle_since = now
        return now

    def _stop_idle_timer(self) -> float:
        return self._begin_execution()

    def _on_dispatch(self, message) -> None:
        header = message.header

        if not self.registered:
            LOG.warning(
                "Ignoring TASK_DISPATCH before successful JOIN_ACK"
            )
            return

        if header.worker_id != self.worker_id:
            LOG.warning(
                "Ignoring dispatch addressed to worker=%s",
                header.worker_id,
            )
            return

        if header.task_id == 0 or header.attempt_num == 0:
            LOG.warning(
                "Ignoring invalid task_id or attempt_num"
            )
            return

        cached = self._results.get(header.task_id)

        if cached is None:
            execution_started = self._begin_execution()
            start = time.perf_counter_ns()

            def log_start():
                LOG.info(
                    "EXECUTION_START worker=%s task=%s attempt=%s mono_ns=%s busy_mono_ns=%s",
                    self.worker_id,
                    header.task_id,
                    header.attempt_num,
                    time.monotonic_ns(),
                    round(execution_started * 1e9),
                )

            try:
                try:
                    value = execute_task(message.fields, on_start=log_start)
                    status = RESULT_OK

                except TaskExecutionError as exc:
                    LOG.warning(
                        "Task %s failed: %s",
                        header.task_id,
                        exc,
                    )
                    status, value = RESULT_FAILED, 0

            finally:
                elapsed_us = min(
                    (time.perf_counter_ns() - start) // 1000,
                    0xFFFFFFFF,
                )

                execution_finished = self._finish_execution()

                LOG.info(
                    "EXECUTION_FINISH worker=%s task=%s "
                    "attempt=%s elapsed_us=%s mono_ns=%s",
                    self.worker_id,
                    header.task_id,
                    header.attempt_num,
                    elapsed_us,
                    round(execution_finished * 1e9),
                )

            cached = (status, value, elapsed_us)
            self._results[header.task_id] = cached

            self.execution_counts[header.task_id] = (
                self.execution_counts.get(
                    header.task_id, 0
                ) + 1
            )

            self.tasks_completed += (status == RESULT_OK)

        else:
            LOG.info(
                "Duplicate dispatch for task %s: "
                "reusing cached result",
                header.task_id,
            )

        status, value, elapsed_us = cached
        payload = pack_result(
            status,
            value,
            elapsed_us,
        )

        key = (
            header.task_id,
            header.attempt_num,
        )

        if key in self._acknowledged_results:
            LOG.info(
                "Duplicate dispatch for acknowledged result "
                "task=%s attempt=%s",
                header.task_id,
                header.attempt_num,
            )
            return
        if key in self._exhausted_results:
            return

        if key not in self._result_tracker.pending:
            self._result_tracker.track(
                header.task_id,
                header.attempt_num,
                payload,
            )

        self._pending_acks[header.task_id] = (
            header.attempt_num
        )

        self._send(
            MsgType.TASK_RESULT,
            payload,
            task_id=header.task_id,
            attempt_num=header.attempt_num,
        )

    def _on_ack(self, message) -> None:
        task_id = message.fields["acked_task_id"]
        attempt = message.fields["acked_attempt"]

        key = (task_id, attempt)

        if message.header.worker_id != self.worker_id:
            LOG.warning(
                "Ignoring ACK addressed to worker=%s",
                message.header.worker_id,
            )
            return

        if message.header.task_id != task_id:
            LOG.warning(
                "Ignoring ACK with mismatched task ID: %s",
                task_id,
            )
            return

        if message.header.attempt_num != attempt:
            LOG.warning(
                "Ignoring ACK with mismatched attempt: %s",
                attempt,
            )
            return

        if key not in self._result_tracker.pending:
            LOG.warning(
                "Ignoring unmatched or duplicate ACK "
                "task=%s attempt=%s",
                task_id,
                attempt,
            )
            return

        status = message.header.receipt_status

        if status not in (
            ReceiptStatus.ACCEPTED,
            ReceiptStatus.DUPLICATE,
            ReceiptStatus.STALE_ATTEMPT,
            ReceiptStatus.CONFLICT,
            ReceiptStatus.REJECTED,
        ):
            LOG.warning(
                "Ignoring invalid ACK status=%s "
                "task=%s attempt=%s",
                status,
                task_id,
                attempt,
            )
            return

        self._result_tracker.acknowledge(
            task_id,
            attempt,
        )

        self._acknowledged_results.add(key)

        if self._pending_acks.get(task_id) == attempt:
            self._pending_acks.pop(
                task_id,
                None,
            )

        LOG.info(
            "ACK task=%s attempt=%s receipt_status=%s",
            task_id,
            attempt,
            ReceiptStatus(status).name,
        )

    def retransmit_pending(self, now: float = None) -> int:
        if now is None:
            retries, expired = self._result_tracker.due_retries()
        else:
            retries, expired = self._result_tracker.due_retries(now=now)

        for result in retries:
            LOG.info(
                "Retry TASK_RESULT task=%s attempt=%s retry=%s",
                result.task_id,
                result.attempt_num,
                result.retries,
            )
            self._send(
                MsgType.TASK_RESULT,
                result.payload,
                task_id=result.task_id,
                attempt_num=result.attempt_num,
                retransmission=True,
            )

        for task_id, attempt_num in expired:
            self._exhausted_results.add((task_id, attempt_num))
            LOG.warning(
                "ACK retry limit reached task=%s attempt=%s",
                task_id, attempt_num,
            )
            if self._pending_acks.get(task_id) == attempt_num:
                self._pending_acks.pop(task_id, None)
        return len(retries)

    def _check_retries(self) -> None:
        self.retransmit_pending()

    def _process(
        self,
        packet: bytes,
        source: tuple,
    ) -> None:
        if source != self.server_address:
            LOG.warning(
                "Ignoring packet from unexpected "
                "address %s",
                source,
            )
            return

        try:
            message = decode_message(packet)

        except ProtocolError as exc:
            LOG.warning(
                "RX invalid packet: %s",
                exc,
            )
            return

        LOG.info(
            "RX %s",
            message.header.summary(),
        )

        if message.header.frag_count != 1:
            if message.header.worker_id != self.worker_id:
                return
            if message.type == MsgType.TASK_DISPATCH and (
                not self.registered or not message.header.task_id or not message.header.attempt_num
            ):
                return
            try:
                message = self._reassembler.add_decoded(message, source)
            except ProtocolError as exc:
                LOG.warning("RX invalid fragment group: %s", exc)
                return
            if message is None:
                return

        if message.type == MsgType.JOIN_ACK:
            if message.header.worker_id != self.worker_id:
                LOG.warning(
                    "Ignoring JOIN_ACK for different worker"
                )
                return

            if message.fields["status"] not in (
                JOIN_OK,
                JOIN_ALREADY,
            ):
                raise RuntimeError(
                    "Server rejected worker registration"
                )

            if not self.registered:
                self._idle_since = time.monotonic()
                LOG.info("WORKER_IDLE_START worker=%s mono_ns=%s",
                         self.worker_id, round(self._idle_since * 1e9))

            self.registered = True

            self.heartbeat_interval_ms = (
                message.fields["heartbeat_interval_ms"]
            )

            LOG.info(
                "Worker %s registered",
                self.worker_id,
            )

        elif message.type == MsgType.TASK_DISPATCH:
            self._on_dispatch(message)

        elif message.type == MsgType.ACK_RESULT:
            self._on_ack(message)

        elif message.type == MsgType.ERROR:
            LOG.warning(
                "Server ERROR: %s",
                message.fields,
            )

        else:
            LOG.info(
                "Ignoring unexpected message type: %s",
                message.type.name,
            )

    def run(
        self,
        stop_event: threading.Event = None,
        join_timeout_seconds: float = 5.0,
    ) -> None:
        stop_event = stop_event or threading.Event()

        try:
            self.send_join()

            join_deadline = (
                time.monotonic()
                + join_timeout_seconds
            )
            next_join_retry_at = time.monotonic() + 0.5

            while not stop_event.is_set():
                self._reassembler.expire()
                self._check_retries()

                if (
                    not self.registered
                    and time.monotonic() >= join_deadline
                ):
                    raise TimeoutError(
                        "Registration timed out "
                        "waiting for JOIN_ACK"
                    )

                if not self.registered and time.monotonic() >= next_join_retry_at:
                    self.send_join()
                    next_join_retry_at = time.monotonic() + 0.5

                try:
                    packet, source = (
                        self.socket.recvfrom(65535)
                    )

                except socket.timeout:
                    continue

                self._process(packet, source)

                if self.registered:
                    self._start_heartbeat()

        finally:
            LOG.info("ACK_SHUTDOWN worker=%s pending=%s",
                     self.worker_id, len(self._result_tracker.pending))
            self._heartbeat_stop.set()

            if self._heartbeat_thread is not None:
                self._heartbeat_thread.join(
                    timeout=2.0
                )

            stopped = self._stop_idle_timer()

            LOG.info(
                "WORKER_IDLE_TIME worker=%s idle_ms=%s mono_ns=%s",
                self.worker_id,
                self.worker_idle_time_ms,
                round(stopped * 1e9),
            )

            self.socket.close()


def main():
    parser = argparse.ArgumentParser(
        description="FleetPulse-RJDAP worker"
    )

    parser.add_argument(
        "--worker-id",
        type=int,
        required=True,
    )

    parser.add_argument(
        "--server-host",
        default="127.0.0.1",
    )

    parser.add_argument(
        "--server-port",
        type=int,
        default=9000,
    )

    parser.add_argument(
        "--listen-port",
        type=int,
        default=0,
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    worker = WorkerClient(
        args.worker_id,
        args.server_host,
        args.server_port,
        args.listen_port,
    )

    stop_event = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop_event.set())
    try:
        worker.run(stop_event)

    except KeyboardInterrupt:
        LOG.info(
            "Worker stopped by user"
        )


if __name__ == "__main__":
    main()
