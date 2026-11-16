"""Member 5 - ACK_RESULT construction and receipt-code helpers (Phase 1).

Member 2's server already builds an ACK_RESULT when the result handler returns
an integer ``ReceiptStatus``.  This module keeps the ACK semantics in one place
so tests, the baseline runner, and any custom transport path produce exactly the
same packet.

Frozen wire payload (Member 1): ``"!IB"`` = acked_task_id, acked_attempt.
The verdict travels in the 24-byte header's Receipt_Status field.
"""

from __future__ import annotations

from protocol.header import MsgType, ReceiptStatus
from protocol.messages import encode_message, pack_ack

ACK_PAYLOAD_SIZE = 5  # struct.calcsize("!IB")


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
    """Every defined receipt code except NONE tells the worker to stop."""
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
