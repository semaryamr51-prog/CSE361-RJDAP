import struct
from dataclasses import dataclass, field

from .header import (
    FLAG_RETRANSMISSION, HEADER_SIZE, MAX_BODY, BadField, BadLength, BadChecksum,
    Header, MsgType, ProtocolError, TruncatedPacket, compute_checksum,
    decode_header, encode_header,
)

# task operation codes (Member 3 implements, Member 4 generates)
OP_SUM_RANGE = 1
OP_HASH_SCAN = 2

# JOIN_ACK status codes
JOIN_OK = 0
JOIN_ALREADY = 1
JOIN_REJECTED = 2

# TASK_RESULT status codes
RESULT_OK = 0
RESULT_FAILED = 1

_FMT = {
    MsgType.WORKER_JOIN: "!HB",
    MsgType.JOIN_ACK: "!BH",
    MsgType.HEARTBEAT: "!II",
    MsgType.TASK_DISPATCH: "!BQQQ",
    MsgType.TASK_RESULT: "!BQI",
    MsgType.ACK_RESULT: "!IB",
}
_NAMES = {
    MsgType.WORKER_JOIN: ("listen_port", "capabilities"),
    MsgType.JOIN_ACK: ("status", "heartbeat_interval_ms"),
    MsgType.HEARTBEAT: ("uptime_ms", "tasks_completed"),
    MsgType.TASK_DISPATCH: ("op", "arg1", "arg2", "arg3"),
    MsgType.TASK_RESULT: ("status", "value", "exec_time_us"),
    MsgType.ACK_RESULT: ("acked_task_id", "acked_attempt"),
}


def pack_join(listen_port: int, capabilities: int = 0) -> bytes:
    return struct.pack("!HB", listen_port, capabilities)


def pack_join_ack(status: int = JOIN_OK, heartbeat_interval_ms: int = 500) -> bytes:
    return struct.pack("!BH", status, heartbeat_interval_ms)


def pack_heartbeat(uptime_ms: int, tasks_completed: int) -> bytes:
    return struct.pack("!II", uptime_ms & 0xFFFFFFFF, tasks_completed & 0xFFFFFFFF)


def pack_dispatch(op: int, arg1: int, arg2: int, arg3: int = 0) -> bytes:
    return struct.pack("!BQQQ", op, arg1, arg2, arg3)


def pack_result(status: int, value: int, exec_time_us: int = 0) -> bytes:
    return struct.pack("!BQI", status, value, min(exec_time_us, 0xFFFFFFFF))


def pack_ack(acked_task_id: int, acked_attempt: int) -> bytes:
    return struct.pack("!IB", acked_task_id, acked_attempt)


def pack_error(code: int, text: str = "") -> bytes:
    raw = text.encode("utf-8")[:200]
    return struct.pack("!B", code) + raw

@dataclass
class Message:
    header: Header
    payload: bytes = b""
    fields: dict = field(default_factory=dict)  # parsed payload (empty if fragmented)

    @property
    def type(self) -> MsgType:
        return MsgType(self.header.msg_type)


def _parse_payload(msg_type: MsgType, payload: bytes) -> dict:
    if msg_type == MsgType.ERROR:
        if len(payload) < 1:
            raise BadLength("ERROR payload needs at least 1 byte")
        return {"code": payload[0], "text": payload[1:].decode("utf-8", errors="replace")}
    fmt = _FMT[msg_type]
    if len(payload) != struct.calcsize(fmt):
        raise BadLength(f"{msg_type.name} payload must be {struct.calcsize(fmt)} bytes, got {len(payload)}")
    return dict(zip(_NAMES[msg_type], struct.unpack(fmt, payload)))


def encode_message(msg_type, payload: bytes = b"", *, task_id: int = 0, worker_id: int = 0,
                   attempt_num: int = 0, msg_seq: int = 0, flags: int = 0,
                   frag_index: int = 0, frag_count: int = 1, health: int = 0,
                   receipt_status: int = 0, retransmission: bool = False) -> bytes:
    """Build a complete datagram (header + payload). Fills length + CRC32 itself.
    Raises ProtocolError if the result would exceed 512 bytes or a field is invalid."""
    msg_type = MsgType(msg_type)
    if len(payload) > MAX_BODY:
        raise BadLength(f"payload {len(payload)} bytes exceeds max body {MAX_BODY}")
    if retransmission:
        flags |= FLAG_RETRANSMISSION
    header = Header(msg_type=msg_type, task_id=task_id, worker_id=worker_id,
                    attempt_num=attempt_num, flags=flags, frag_index=frag_index,
                    frag_count=frag_count, health=health, receipt_status=receipt_status,
                    payload_length=len(payload), msg_seq=msg_seq & 0xFFFF,
                    payload_checksum=compute_checksum(payload))
    return encode_header(header) + payload


def decode_message(packet: bytes) -> Message:
    """Validate and parse a received datagram. Raises a ProtocolError subclass
    for ANY malformed input - callers should catch ProtocolError and log/drop."""
    if len(packet) > 512:
        raise BadLength(f"datagram {len(packet)} bytes exceeds 512")
    header = decode_header(packet)
    payload = packet[HEADER_SIZE:]
    if len(payload) != header.payload_length:
        raise BadLength(f"declared payload {header.payload_length} but got {len(payload)} bytes")
    if compute_checksum(payload) != header.payload_checksum:
        raise BadChecksum(f"CRC32 mismatch (expected 0x{header.payload_checksum:08X})")
    msg_type = MsgType(header.msg_type)
    fields = {}
    if header.frag_count == 1:           # fragments are parsed after reassembly (Phase 2)
        fields = _parse_payload(msg_type, payload)
    return Message(header=header, payload=payload, fields=fields)


__all__ = [n for n in dir() if not n.startswith("_")]
