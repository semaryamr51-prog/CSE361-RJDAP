
import socket
import time

from client.worker import WorkerClient
from protocol.header import MsgType, ReceiptStatus
from protocol.messages import (
    decode_message,
    encode_message,
    pack_ack,
    pack_dispatch,
)


def test_delayed_ack_150ms():
    server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    server.bind(("127.0.0.1", 0))
    server.settimeout(1.0)

    worker = WorkerClient(
        worker_id=1,
        server_host="127.0.0.1",
        server_port=server.getsockname()[1],
    )

    try:
        worker.registered = True

        dispatch_packet = encode_message(
            MsgType.TASK_DISPATCH,
            pack_dispatch(1, 1, 10, 0),
            worker_id=1,
            task_id=100,
            attempt_num=1,
        )

        worker._on_dispatch(
            decode_message(dispatch_packet)
        )

        packet, address = server.recvfrom(512)
        result = decode_message(packet)

        assert result.type == MsgType.TASK_RESULT
        assert result.header.task_id == 100
        assert result.header.attempt_num == 1
        assert result.fields["value"] == 55

        assert worker.execution_counts[100] == 1
        assert (100, 1) in worker._result_tracker.pending

        time.sleep(0.15)

        ack_packet = encode_message(
            MsgType.ACK_RESULT,
            pack_ack(100, 1),
            worker_id=1,
            task_id=100,
            attempt_num=1,
            receipt_status=ReceiptStatus.ACCEPTED,
        )

        server.sendto(
            ack_packet,
            ("127.0.0.1", worker.listen_port),
        )

        worker.socket.settimeout(1.0)

        received_ack, source = worker.socket.recvfrom(512)
        worker._process(received_ack, source)

        assert (100, 1) not in worker._result_tracker.pending
        assert worker.execution_counts[100] == 1

        time.sleep(0.25)
        worker._check_retries()

        server.settimeout(0.15)

        try:
            extra_packet, _ = server.recvfrom(512)
        except socket.timeout:
            extra_packet = None

        assert extra_packet is None

    finally:
        worker.socket.close()
        server.close()
