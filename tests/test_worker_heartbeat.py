
import time
from unittest.mock import patch

from client.worker import WorkerClient
from protocol.header import MsgType
from protocol.messages import decode_message, pack_dispatch, encode_message


def test_heartbeat_not_sent_before_registration():
    worker = WorkerClient(worker_id=1)

    try:
        with patch.object(worker, "_send") as mock_send:
            worker.send_heartbeat()
            mock_send.assert_not_called()
    finally:
        worker.socket.close()


def test_heartbeat_payload():
    worker = WorkerClient(worker_id=1)

    try:
        worker.registered = True
        worker.tasks_completed = 5

        with patch("client.worker.socket.socket.sendto") as mock_sendto:
            worker.send_heartbeat()

            mock_sendto.assert_called_once()

            packet = mock_sendto.call_args.args[0]
            message = decode_message(packet)

            assert message.type == MsgType.HEARTBEAT
            assert message.header.worker_id == 1
            assert message.fields["tasks_completed"] == 5
            assert message.fields["uptime_ms"] >= 0

    finally:
        worker.socket.close()


def test_heartbeat_is_periodic():
    worker = WorkerClient(worker_id=1)

    try:
        worker.registered = True
        worker.heartbeat_interval_ms = 40

        with patch.object(worker, "_send") as mock_send:
            worker._start_heartbeat()
            time.sleep(0.16)

            worker._heartbeat_stop.set()
            worker._heartbeat_thread.join(timeout=1)

            heartbeats = [
                call for call in mock_send.call_args_list
                if call.args[0] == MsgType.HEARTBEAT
            ]

            assert len(heartbeats) >= 3

    finally:
        worker._heartbeat_stop.set()

        if worker._heartbeat_thread is not None:
            worker._heartbeat_thread.join(timeout=1)

        worker.socket.close()


def test_heartbeat_during_long_execution():
    worker = WorkerClient(worker_id=1)

    try:
        worker.registered = True
        worker.heartbeat_interval_ms = 40

        packet = encode_message(
            MsgType.TASK_DISPATCH,
            pack_dispatch(1, 1, 10, 0),
            worker_id=1,
            task_id=300,
            attempt_num=1,
        )

        dispatch = decode_message(packet)

        with patch.object(worker, "_send") as mock_send:
            with patch(
                "client.worker.execute_task",
                side_effect=lambda fields, *, on_start: (
                    on_start() or time.sleep(0.16) or 55
                ),
            ):
                worker._start_heartbeat()
                worker._on_dispatch(dispatch)

            worker._heartbeat_stop.set()
            worker._heartbeat_thread.join(timeout=1)

            heartbeats = [
                call for call in mock_send.call_args_list
                if call.args[0] == MsgType.HEARTBEAT
            ]

            assert len(heartbeats) >= 3
            assert worker.execution_counts[300] == 1

    finally:
        worker._heartbeat_stop.set()

        if worker._heartbeat_thread is not None:
            worker._heartbeat_thread.join(timeout=1)

        worker.socket.close()
