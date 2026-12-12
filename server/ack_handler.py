
from __future__ import annotations

from protocol.header import MsgType, ReceiptStatus
from protocol.messages import encode_message, pack_ack

ACK_PAYLOAD_SIZE = 5


def build_ack_packet(task_id: int, worker_id: int, attempt_num: int,
                     receipt: ReceiptStatus, msg_seq: int = 0) -> bytes:
    """Build a complete ACK_RESULT datagram using Member 1's frozen codec."""
    receipt = ReceiptStatus(int(receipt))
    return encode_message(
        MsgType.ACK_RESULT,
        pack_ack(task_id, attempt_num),
        task_id=task_id,
        worker_id=worker_id,
        attempt_num=attempt_num,
        receipt_status=int(receipt),
        msg_seq=msg_seq,
    )


def receipt_name(receipt) -> str:
    try:
        return ReceiptStatus(int(receipt)).name
    except (ValueError, TypeError):
        return "UNKNOWN(%r)" % (receipt,)


def should_stop_retrying(receipt) -> bool:
    """Every defined receipt code except NONE tells the worker to stop.

    REJECTED is included by protocol policy: the server will not accept the
    same attempt again.  Recovering a rejected task (retry/reassignment) is the
    scheduler's responsibility, not a reason for the worker to keep resending.
    """
    return int(receipt) != int(ReceiptStatus.NONE)


def is_accepted(receipt) -> bool:
    return int(receipt) == int(ReceiptStatus.ACCEPTED)


def is_duplicate(receipt) -> bool:
    return int(receipt) == int(ReceiptStatus.DUPLICATE)


__all__ = [
    "ACK_PAYLOAD_SIZE",
    "build_ack_packet",
    "receipt_name",
    "should_stop_retrying",
    "is_accepted",
    "is_duplicate",
]
