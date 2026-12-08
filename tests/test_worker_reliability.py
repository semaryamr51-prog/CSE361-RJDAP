import time

from protocol.header import MsgType, ReceiptStatus
from protocol.messages import (
    OP_SUM_RANGE,
    decode_message,
    encode_message,
    pack_ack,
    pack_dispatch,
)
from client.worker import WorkerClient


def make_worker():
    worker = WorkerClient(7, server_host="127.0.0.1", server_port=9000, listen_port=0)
    worker.registered = True
    sent = []
    worker._send = lambda msg_type, payload, **fields: sent.append((msg_type, payload, fields))
    return worker, sent


def dispatch_message(task_id=1, attempt=1):
    packet = encode_message(
        MsgType.TASK_DISPATCH,
        pack_dispatch(OP_SUM_RANGE, 1, 5, 0),
        task_id=task_id,
        worker_id=7,
        attempt_num=attempt,
    )
    return decode_message(packet)


def ack_message(receipt, task_id=1, attempt=1):
    packet = encode_message(
        MsgType.ACK_RESULT,
        pack_ack(task_id, attempt),
        task_id=task_id,
        worker_id=7,
        attempt_num=attempt,
        receipt_status=int(receipt),
    )
    return decode_message(packet)


def result_values(sent):
    import struct
    return [struct.unpack("!BQI", payload)[1] for _, payload, _ in sent]


def test_worker_retransmits_cached_result_without_recomputing():
    worker, sent = make_worker()
    worker._on_dispatch(dispatch_message())
    assert worker.execution_counts == {1: 1}
    assert len(sent) == 1

    worker.retransmit_pending(now=time.monotonic() + worker.retransmit_interval_s + 1.0)
    assert len(sent) == 2
    assert worker.execution_counts == {1: 1}
    assert result_values(sent) == [15, 15]

    worker._on_ack(ack_message(ReceiptStatus.ACCEPTED))
    worker.retransmit_pending(now=20.0)
    assert len(sent) == 2


def test_duplicate_receipt_stops_retransmission():
    worker, sent = make_worker()
    worker._on_dispatch(dispatch_message())
    worker._on_ack(ack_message(ReceiptStatus.DUPLICATE))
    worker.retransmit_pending(now=time.monotonic() + worker.retransmit_interval_s + 1.0)
    assert len(sent) == 1


def test_none_receipt_keeps_result_pending():
    worker, sent = make_worker()
    worker._on_dispatch(dispatch_message())
    worker._on_ack(ack_message(ReceiptStatus.NONE))
    worker.retransmit_pending(now=time.monotonic() + worker.retransmit_interval_s + 1.0)
    assert len(sent) == 2
