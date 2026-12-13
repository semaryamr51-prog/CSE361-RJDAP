import socket
import threading

import pytest

from client.worker import WorkerClient
from protocol.header import FLAG_RETRANSMISSION, MsgType, ReceiptStatus
from protocol.messages import (
    decode_message,
    encode_message,
    pack_ack,
    pack_join_ack,
    pack_result,
)


@pytest.mark.parametrize("msg_type,payload", [
    (MsgType.JOIN_ACK, pack_join_ack()),
    (MsgType.ACK_RESULT, pack_ack(42, 1)),
])
def test_fragmented_control_packet_is_dropped_without_crashing(msg_type, payload):
    worker = WorkerClient(1)
    try:
        packet = encode_message(
            msg_type, payload, worker_id=1, task_id=42, attempt_num=1,
            frag_count=2, frag_index=0,
        )
        worker._process(packet, worker.server_address)
        assert not worker.registered
    finally:
        worker.socket.close()


def test_ack_with_different_header_attempt_keeps_result_pending():
    worker = WorkerClient(1)
    try:
        worker._result_tracker.track(42, 1, pack_result(0, 10))
        packet = encode_message(
            MsgType.ACK_RESULT, pack_ack(42, 1), worker_id=1, task_id=42,
            attempt_num=2, receipt_status=ReceiptStatus.ACCEPTED,
        )
        worker._on_ack(decode_message(packet))
        assert (42, 1) in worker._result_tracker.pending
        assert (42, 1) not in worker._acknowledged_results
    finally:
        worker.socket.close()


def test_worker_registration_recovers_after_lost_join_or_ack():
    server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    server.bind(("127.0.0.1", 0))
    server.settimeout(1.0)
    worker = WorkerClient(1, server_port=server.getsockname()[1])
    stop = threading.Event()
    errors = []

    def run_worker():
        try:
            worker.run(stop_event=stop, join_timeout_seconds=2.0)
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=run_worker)
    thread.start()
    try:
        first_packet, address = server.recvfrom(512)
        assert decode_message(first_packet).type == MsgType.WORKER_JOIN
        # The first request or its reply is lost; only the retry receives an ACK.
        retry_packet, retry_address = server.recvfrom(512)
        assert retry_address == address
        assert decode_message(retry_packet).type == MsgType.WORKER_JOIN
        server.sendto(
            encode_message(MsgType.JOIN_ACK, pack_join_ack(), worker_id=1), address,
        )
        heartbeat, _ = server.recvfrom(512)
        assert decode_message(heartbeat).type == MsgType.HEARTBEAT
        assert worker.registered
    finally:
        stop.set()
        thread.join(timeout=3)
        server.close()
    assert not thread.is_alive()
    assert errors == []


def test_result_retry_sets_protocol_retransmission_flag():
    server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    server.bind(("127.0.0.1", 0))
    server.settimeout(1.0)
    worker = WorkerClient(1, server_port=server.getsockname()[1])
    try:
        worker._result_tracker.track(42, 1, pack_result(0, 10))
        pending = worker._result_tracker.pending[(42, 1)]
        worker.retransmit_pending(now=pending.next_retry_at)
        packet, _ = server.recvfrom(512)
        assert decode_message(packet).header.flags & FLAG_RETRANSMISSION
    finally:
        worker.socket.close()
        server.close()
