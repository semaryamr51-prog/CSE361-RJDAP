# Mini-RFC Section 5 contribution (Member 1): Fragmentation, Reassembly and Integrity

## 5.x Fragmentation
A logical message whose payload exceeds 488 bytes is split into fragments so that every datagram
(24-byte header + fragment) is at most 512 bytes. A logical message has at most 255 fragments
(255 x 488 = 124,440 bytes). Every fragment of one message carries the same Msg_Type, Task_ID,
Worker_ID, Attempt_Num and Msg_Seq. Frag_Index (0-based) numbers the fragment and Frag_Count
(>= 1) gives the total. Frag_Count = 1 means "not fragmented". All v1 control messages fit in one
datagram; fragmentation is used for payloads larger than 488 bytes.

    Logical payload (1200 bytes)
    +----------------+----------------+----------------+
    | bytes 0-487    | bytes 488-975  | bytes 976-1199 |
    +----------------+----------------+----------------+
          |                 |                 |
    [hdr idx=0 cnt=3] [hdr idx=1 cnt=3] [hdr idx=2 cnt=3]   (each <= 512 bytes, own CRC32)

## 5.y Reassembly
The receiver buffers fragments by message identity (source address, Worker_ID, Msg_Type, Task_ID,
Attempt_Num, Msg_Seq). Fragments may arrive in any order. A duplicate fragment with identical bytes
is ignored; a duplicate with different bytes, or a changed Frag_Count, is rejected. The last
fragment is recognised by count: the message is complete when every index 0..Frag_Count-1 is present.
A completed message is released to the upper layer exactly once and its identity is remembered
(256 entries) so late network duplicates are ignored.

    State of one partial message:
    EMPTY --first valid fragment--> PARTIAL --all Frag_Count indices present--> COMPLETE (released once)
    PARTIAL --no completion within 2 s--> DISCARDED (counted as expired)
    PARTIAL --buffer limit reached, oldest first--> DISCARDED (counted as evicted)

Memory is strictly bounded: at most 64 partial messages and 256 KiB of buffered fragment bytes. If a
fragment cannot fit the byte budget even after discarding all other partial messages, that message is
rejected, so the configured limit is never exceeded.

Payload validation: message types with a fixed binary layout (JOIN, JOIN_ACK, HEARTBEAT, TASK_DISPATCH,
TASK_RESULT, ACK_RESULT) are at most 25 bytes and are never fragmented. A fragmented fixed-layout message
is rejected at its first fragment. A reassembled message is always parsed and rejected if malformed.
Only message types explicitly listed in the receiver's raw-payload allow-list may carry free-form oversized
payloads (empty by default in v1).

## 5.z Integrity
Payload_Checksum is the CRC32 of that datagram's payload bytes (each fragment has its own).
The receiver recomputes it and discards a fragment on mismatch. Header corruption is caught by
validation of Protocol_ID, Version, Msg_Type, field ranges, Frag_Index < Frag_Count and the
declared Payload_Length against the actual length. CRC32 detects accidental corruption only;
it is not cryptographic authentication.

## 5.w Loss recovery policy (whole-message retry)
A missing fragment causes the partial message to expire after 2 s. No per-fragment NACK is used in v1.
The sender's existing retry mechanism (worker ACK timeout, server task timeout) resends the whole
logical message with the RETRANSMISSION flag and a NEW Msg_Seq. A new Msg_Seq is required: a repeat that
reused the old one would be dropped as a duplicate after completion and no ACK would be sent.
Semantic duplicate suppression (the same Task_ID arriving twice) is done by the result ledger, not here.
Test evidence: under a simulated 10% datagram loss with reordering and duplication (seed 2026),
200 of 200 fragmented messages were delivered once each (tests/test_fragmentation.py).

## Limitations
No selective fragment retransmission, so one lost fragment costs the whole message; CRC32 is not
secure against deliberate tampering; reassembly keys do not authenticate the sender.
