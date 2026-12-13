# FleetPulse-RJDAP v1 - Quick Reference (Member 1)

Header: 24 bytes, big-endian, struct "!HBBIH6BHHI". Max datagram 512 -> max body 488.

| Off | Size | Field            | Notes |
|-----|------|------------------|-------|
| 0   | 2    | Protocol_ID      | 0xF1EE |
| 2   | 1    | Version          | 1 |
| 3   | 1    | Msg_Type         | 1 JOIN, 2 JOIN_ACK, 3 HEARTBEAT, 4 DISPATCH, 5 RESULT, 6 ACK_RESULT, 7 ERROR |
| 4   | 4    | Task_ID          | 0 if n/a |
| 8   | 2    | Worker_ID        | 0 = server |
| 10  | 1    | Attempt_Num      | 1.. for tasks |
| 11  | 1    | Flags            | bit0 = retransmission |
| 12  | 1    | Frag_Index       | 0 in Phase 1 |
| 13  | 1    | Frag_Count       | 1 in Phase 1 |
| 14  | 1    | Health           | hi nibble load 0-15, bit3 busy, bit2 backlog |
| 15  | 1    | Receipt_Status   | 1 ACCEPTED, 2 DUPLICATE, 3 STALE_ATTEMPT, 4 CONFLICT, 5 REJECTED |
| 16  | 2    | Payload_Length   | 0..488 |
| 18  | 2    | Msg_Seq          | wraps at 65536 |
| 20  | 4    | Payload_Checksum | CRC32 of payload |

Payloads: JOIN "!HB" | JOIN_ACK "!BH" | HEARTBEAT "!II" | DISPATCH "!BQQQ" | RESULT "!BQI" | ACK "!IB" | ERROR "!B"+text

## Usage (everyone)
    from protocol.messages import encode_message, decode_message, pack_dispatch, pack_result, pack_ack
    from protocol.header import MsgType, ReceiptStatus, ProtocolError
    pkt = encode_message(MsgType.TASK_DISPATCH, pack_dispatch(1, 1, 1000), task_id=7, worker_id=2, attempt_num=1)
    try:
        msg = decode_message(data)       # msg.header.*, msg.fields["..."]
    except ProtocolError:
        pass                             # log + drop malformed packet

## Ops (TASK_DISPATCH)
op 1 SUM_RANGE: sum of ints arg1..arg2 inclusive.
op 2 HASH_SCAN: count n in arg1..arg2 with first 4 bytes of SHA-256(str(n)) (big-endian uint32) < arg3.

## Phase 2: fragmentation rules (everyone)
- Send with `fragment_message(...)` (returns a LIST of datagrams; usually 1). Send each one with sock.sendto.
- Receive with ONE `Reassembler` per socket: `msg = reasm.add(data, source=addr)`.
  It returns None until a message is complete, then the full Message (exactly once). Wrap in try/except ProtocolError.
- All fragments of one message share task_id/worker_id/attempt_num/msg_seq. Frag_Index is 0-based.
- RETRY RULE: when you retransmit (ACK timeout, task timeout) use a NEW msg_seq and retransmission=True.
  Reusing the old msg_seq makes the receiver drop it as a duplicate and no ACK is ever sent.
- Missing fragment => partial message is dropped after 2 s; your normal retry resends the whole message.
- Call `reasm.expire()` now and then (add() does it automatically).
- Decode a capture: `python3 -m tools.packet_decoder --pcap capture.pcapng --port 9000`
- Only variable-length types (ERROR) can be fragmented. Fixed-layout types (JOIN, JOIN_ACK, HEARTBEAT,
  TASK_DISPATCH, TASK_RESULT, ACK_RESULT) fit in one datagram; a fragmented one is rejected.
