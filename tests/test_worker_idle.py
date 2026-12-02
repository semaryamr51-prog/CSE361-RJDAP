
from unittest.mock import patch

from client.worker import WorkerClient
from protocol.header import MsgType
from protocol.messages import (
    decode_message,
    encode_message,
    pack_join_ack,
)


def test_idle_time_zero_before_registration():
    worker = WorkerClient(worker_id=1)

    try:
        assert worker.worker_idle_time_ms == 0
        assert worker._idle_since is None
    finally:
        worker.socket.close()


def test_idle_timer_starts_after_join_ack():
    worker = WorkerClient(worker_id=1)

    try:
        packet = encode_message(
            MsgType.JOIN_ACK,
            pack_join_ack(heartbeat_interval_ms=500),
            worker_id=1,
        )

        with patch(
            "client.worker.time.monotonic",
            return_value=100.0,
        ):
            worker._process(
                packet,
                worker.server_address,
            )

        assert worker.registered is True
        assert worker._idle_since == 100.0

        with patch(
            "client.worker.time.monotonic",
            return_value=100.2,
        ):
            assert worker.worker_idle_time_ms == 200

    finally:
        worker.socket.close()


def test_execution_time_is_not_counted_as_idle():
    worker = WorkerClient(worker_id=1)

    try:
        worker.registered = True
        worker._idle_since = 100.0

        with patch(
            "client.worker.time.monotonic",
            return_value=100.2,
        ):
            worker._begin_execution()

        assert worker._idle_since is None

        with patch(
            "client.worker.time.monotonic",
            return_value=101.0,
        ):
            assert worker.worker_idle_time_ms == 200
            worker._finish_execution()

        with patch(
            "client.worker.time.monotonic",
            return_value=101.3,
        ):
            assert worker.worker_idle_time_ms == 500

    finally:
        worker.socket.close()


def test_idle_timer_stops_correctly():
    worker = WorkerClient(worker_id=1)

    try:
        worker.registered = True
        worker._idle_since = 100.0

        with patch(
            "client.worker.time.monotonic",
            return_value=100.5,
        ):
            worker._stop_idle_timer()

        assert worker.worker_idle_time_ms == 500
        assert worker._idle_since is None

        with patch(
            "client.worker.time.monotonic",
            return_value=200.0,
        ):
            assert worker.worker_idle_time_ms == 500

    finally:
        worker.socket.close()

