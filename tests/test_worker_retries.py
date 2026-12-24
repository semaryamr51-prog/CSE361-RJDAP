
from unittest.mock import patch

import pytest

from client.client_reliability import ResultTracker
from client.worker import WorkerClient
from protocol.header import MsgType, ReceiptStatus
from protocol.messages import (
    decode_message,
    encode_message,
    pack_ack,
    pack_dispatch,
)


def test_track_pending_result():
    tracker = ResultTracker(ack_timeout=0.35, max_retries=4)

    tracker.track(10, 1, b"result-data")

    assert (10, 1) in tracker.pending
    assert tracker.pending[(10, 1)].payload == b"result-data"
    assert tracker.pending[(10, 1)].retries == 0


def test_acknowledge_pending_result():
    tracker = ResultTracker()

    tracker.track(10, 1, b"result-data")

    assert tracker.acknowledge(10, 1) is True
    assert (10, 1) not in tracker.pending
    assert tracker.acknowledge(10, 1) is False


def test_wrong_attempt_does_not_clear_result():
    tracker = ResultTracker()

    tracker.track(10, 2, b"result-data")

    assert tracker.acknowledge(10, 1) is False
    assert (10, 2) in tracker.pending


def test_retry_uses_cached_payload():
    tracker = ResultTracker(ack_timeout=0.35, max_retries=4)

    tracker.track(10, 1, b"cached-result")

    pending = tracker.pending[(10, 1)]

    retries, expired = tracker.due_retries(
        now=pending.next_retry_at + 0.001
    )

    assert len(retries) == 1
    assert expired == []
    assert retries[0].payload == b"cached-result"
    assert retries[0].retries == 1


def test_retry_limit_stops_retransmission():
    tracker = ResultTracker(ack_timeout=0.35, max_retries=2)

    tracker.track(10, 1, b"result-data")

    for expected_retry in (1, 2):
        pending = tracker.pending[(10, 1)]

        retries, expired = tracker.due_retries(
            now=pending.next_retry_at + 0.001
        )

        assert len(retries) == 1
        assert expired == []
        assert retries[0].retries == expected_retry

    pending = tracker.pending[(10, 1)]

    retries, expired = tracker.due_retries(
        now=pending.next_retry_at + 0.001
    )

    assert retries == []
    assert expired == [(10, 1)]
    assert (10, 1) not in tracker.pending


def test_default_retry_window_caps_waits_and_includes_final_ack():
    tracker = ResultTracker()
    with patch("client.client_reliability.time.monotonic", return_value=0.0):
        tracker.track(10, 1, b"result")
    deadlines = [0.35, 1.05, 2.05, 3.05, 4.05, 5.05, 6.05, 7.05]
    for retry, deadline in enumerate(deadlines[:-1], 1):
        pending = tracker.pending[(10, 1)]
        assert pending.next_retry_at == pytest.approx(deadline)
        assert tracker.due_retries(now=pending.next_retry_at) == ([pending], [])
        assert pending.retries == retry
    final = tracker.pending[(10, 1)].next_retry_at
    assert final == pytest.approx(deadlines[-1])
    assert tracker.retry_window_s == pytest.approx(final)
    assert tracker.due_retries(now=final - 0.001) == ([], [])
    assert tracker.due_retries(now=final) == ([], [(10, 1)])


def test_lost_ack_retransmits_without_reexecution():
    worker = WorkerClient(worker_id=1)

    try:
        worker.registered = True

        packet = encode_message(
            MsgType.TASK_DISPATCH,
            pack_dispatch(1, 1, 10, 0),
            worker_id=1,
            task_id=100,
            attempt_num=1,
        )

        dispatch = decode_message(packet)

        with patch.object(worker, "_send") as mock_send:
            worker._on_dispatch(dispatch)

            assert worker.execution_counts[100] == 1
            assert (100, 1) in worker._result_tracker.pending

            pending = worker._result_tracker.pending[(100, 1)]

            with patch(
                "client.client_reliability.time.monotonic",
                return_value=pending.next_retry_at + 0.001,
            ):
                worker._check_retries()

            assert worker.execution_counts[100] == 1
            assert mock_send.call_count == 2

            first = mock_send.call_args_list[0]
            second = mock_send.call_args_list[1]

            assert first.args[0] == MsgType.TASK_RESULT
            assert second.args[0] == MsgType.TASK_RESULT

            assert first.args[1] == second.args[1]
            assert first.kwargs["task_id"] == second.kwargs["task_id"]
            assert first.kwargs["attempt_num"] == second.kwargs["attempt_num"]

    finally:
        worker.socket.close()


def test_duplicate_dispatch_reuses_cached_result():
    worker = WorkerClient(worker_id=1)

    try:
        worker.registered = True

        packet = encode_message(
            MsgType.TASK_DISPATCH,
            pack_dispatch(1, 1, 10, 0),
            worker_id=1,
            task_id=200,
            attempt_num=1,
        )

        dispatch = decode_message(packet)

        with patch.object(worker, "_send") as mock_send:
            worker._on_dispatch(dispatch)
            worker._on_dispatch(dispatch)

            assert worker.execution_counts[200] == 1
            assert mock_send.call_count == 2

            first = mock_send.call_args_list[0]
            second = mock_send.call_args_list[1]

            assert first.args[1] == second.args[1]

    finally:
        worker.socket.close()


def test_ack_wrong_worker_is_ignored():
    worker = WorkerClient(worker_id=1)

    try:
        worker.registered = True
        worker._result_tracker.track(100, 1, b"result")

        ack_packet = encode_message(
            MsgType.ACK_RESULT,
            pack_ack(100, 1),
            worker_id=2,
            task_id=100,
            attempt_num=1,
            receipt_status=ReceiptStatus.ACCEPTED,
        )

        worker._on_ack(decode_message(ack_packet))

        assert (100, 1) in worker._result_tracker.pending
        assert (100, 1) not in worker._acknowledged_results

    finally:
        worker.socket.close()


def test_stale_ack_does_not_clear_newer_attempt():
    worker = WorkerClient(worker_id=1)

    try:
        worker.registered = True

        worker._result_tracker.track(100, 1, b"old")
        worker._result_tracker.track(100, 2, b"new")

        worker._pending_acks[100] = 2

        old_ack_packet = encode_message(
            MsgType.ACK_RESULT,
            pack_ack(100, 1),
            worker_id=1,
            task_id=100,
            attempt_num=1,
            receipt_status=ReceiptStatus.STALE_ATTEMPT,
        )

        worker._on_ack(decode_message(old_ack_packet))

        assert (100, 1) not in worker._result_tracker.pending
        assert (100, 2) in worker._result_tracker.pending
        assert worker._pending_acks[100] == 2

    finally:
        worker.socket.close()


def test_duplicate_dispatch_after_ack_does_not_restart_retry():
    worker = WorkerClient(worker_id=1)

    try:
        worker.registered = True

        dispatch_packet = encode_message(
            MsgType.TASK_DISPATCH,
            pack_dispatch(1, 1, 10, 0),
            worker_id=1,
            task_id=400,
            attempt_num=1,
        )

        dispatch = decode_message(dispatch_packet)

        ack_packet = encode_message(
            MsgType.ACK_RESULT,
            pack_ack(400, 1),
            worker_id=1,
            task_id=400,
            attempt_num=1,
            receipt_status=ReceiptStatus.ACCEPTED,
        )

        with patch.object(worker, "_send") as mock_send:
            worker._on_dispatch(dispatch)

            assert (400, 1) in worker._result_tracker.pending

            worker._on_ack(decode_message(ack_packet))

            assert (400, 1) not in worker._result_tracker.pending

            worker._on_dispatch(dispatch)

            assert worker.execution_counts[400] == 1
            assert (400, 1) not in worker._result_tracker.pending
            assert mock_send.call_count == 1

    finally:
        worker.socket.close()


@pytest.mark.parametrize("interval", [None, 0.1, 0.5])
def test_worker_retry_deadline(interval):
    worker = WorkerClient(1, **({} if interval is None else {"retransmit_interval_s": interval}))
    try:
        tracker = worker._result_tracker
        assert tracker.ack_timeout == worker.retransmit_interval_s == (interval or 0.35)
        with patch("client.client_reliability.time.monotonic", return_value=10):
            tracker.track(1, 1, b"result")
        assert tracker.pending[1, 1].next_retry_at == 10 + tracker.ack_timeout
    finally:
        worker.socket.close()


def test_invalid_worker_retry_intervals():
    for interval in (0, -1, float("inf"), float("nan")):
        with pytest.raises(ValueError):
            WorkerClient(1, retransmit_interval_s=interval)
