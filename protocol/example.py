"""Prints an annotated worked example (used in Mini-RFC Section 3).  python3 -m protocol.example"""
from .header import HEADER_SIZE, decode_header
from .messages import OP_SUM_RANGE, encode_message, pack_dispatch
from .header import MsgType

FIELDS = [("Protocol_ID", 2), ("Version", 1), ("Msg_Type", 1), ("Task_ID", 4), ("Worker_ID", 2),
          ("Attempt_Num", 1), ("Flags", 1), ("Frag_Index", 1), ("Frag_Count", 1), ("Health", 1),
          ("Receipt_Status", 1), ("Payload_Length", 2), ("Msg_Seq", 2), ("Payload_Checksum", 4)]

if __name__ == "__main__":
    pkt = encode_message(MsgType.TASK_DISPATCH, pack_dispatch(OP_SUM_RANGE, 1, 1000),
                         task_id=7, worker_id=2, attempt_num=1, msg_seq=1)
    print(f"TASK_DISPATCH Task 7 -> Worker 2, attempt 1: sum of 1..1000  ({len(pkt)} bytes)\n")
    off = 0
    for name, size in FIELDS:
        print(f"offset {off:>2}  {name:<17} {pkt[off:off+size].hex(' ').upper()}")
        off += size
    print(f"offset {off:>2}  {'Payload (op,a1,a2,a3)':<17} {pkt[off:].hex(' ').upper()}")
    print("\nFull hex:", pkt.hex(" ").upper())
    print("Decoded :", decode_header(pkt).summary())