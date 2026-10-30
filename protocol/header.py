"""
FleetPulse-RJDAP v1 - wire header (Member 1)

Single source of truth for the 24-byte binary header used by every module.
All multi-byte fields are BIG-ENDIAN (network byte order), unsigned.

Offset Size Field             struct  Range / meaning
------ ---- ----------------- ------- ---------------------------------------
  0     2   Protocol_ID       H       always 0xF1EE (identifies FleetPulse)
  2     1   Version           B       1
  3     1   Msg_Type          B       see MsgType
  4     4   Task_ID           I       0..2^32-1   (0 = not task related)
  8     2   Worker_ID         H       0..65535    (0 = server / unassigned)
 10     1   Attempt_Num       B       0..255      (1,2,3.. for tasks; 0 otherwise)
 11     1   Flags             B       bit0 = RETRANSMISSION, others reserved (0)
 12     1   Frag_Index        B       0-based fragment number
 13     1   Frag_Count        B       total fragments (>= 1; 1 = not fragmented)
 14     1   Health            B       compact worker health byte (mechanism #1)
 15     1   Receipt_Status    B       ACK receipt code        (mechanism #2)
 16     2   Payload_Length    H       0..488
 18     2   Msg_Seq           H       per-sender counter, wraps at 65536
 20     4   Payload_Checksum  I       CRC32 of the payload bytes only
------ ---- ----------------- ------- ---------------------------------------
Total header = 24 bytes.  Max body = 512 - 24 = 488 bytes.
struct format string: "!HBBIH6BHHI"
"""

import struct
import zlib
from dataclasses import dataclass
from enum import IntEnum

# ---------------------------------------------------------------- constants
PROTOCOL_NAME = "FleetPulse-RJDAP"
PROTOCOL_ID = 0xF1EE
PROTOCOL_VERSION = 1

HEADER_FORMAT = "!HBBIH6BHHI"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)  # 24
MAX_DATAGRAM = 512                            # course limit (application payload)
MAX_BODY = MAX_DATAGRAM - HEADER_SIZE         # 488

FLAG_RETRANSMISSION = 0x01
KNOWN_FLAGS_MASK = 0x01

assert HEADER_SIZE == 24, "header must be exactly 24 bytes"


class MsgType(IntEnum):
    WORKER_JOIN = 1
    JOIN_ACK = 2          # team addition: lets a worker know registration worked
    HEARTBEAT = 3
    TASK_DISPATCH = 4
    TASK_RESULT = 5
    ACK_RESULT = 6
    ERROR = 7


class ReceiptStatus(IntEnum):
    """Original mechanism #2: tells the worker WHY/HOW its result was received,
    so it knows whether to stop retrying (all codes except 255 mean 'stop')."""
    NONE = 0           # field unused (non-ACK messages)
    ACCEPTED = 1       # first valid result for this Task_ID -> registered
    DUPLICATE = 2      # already registered earlier -> ignored, stop retrying
    STALE_ATTEMPT = 3  # result from an older attempt, task already finished
    CONFLICT = 4       # same Task_ID but different result/checksum (logged)
    REJECTED = 5       # unknown task/worker or invalid result


# ---------------------------------------------------------------- errors
class ProtocolError(ValueError):
    """Base class: any malformed / invalid packet."""


class TruncatedPacket(ProtocolError):
    pass


class BadProtocolId(ProtocolError):
    pass


class UnsupportedVersion(ProtocolError):
    pass


class UnknownMessageType(ProtocolError):
    pass


class BadLength(ProtocolError):
    pass


class BadChecksum(ProtocolError):
    pass


class BadField(ProtocolError):
    pass


# ---------------------------------------------------------------- health byte
# Original mechanism #1: one byte that summarises a worker's state so the
# server can do load-aware decisions without extra messages.
#   bits 7-4 : load level 0..15  (0 idle ... 15 saturated)
#   bit  3   : BUSY      (currently computing a task)
#   bit  2   : BACKLOG   (has unacknowledged results waiting for ACK)
#   bits 1-0 : reserved (0)
def pack_health(load_level: int = 0, busy: bool = False, backlog: bool = False) -> int:
    if not 0 <= load_level <= 15:
        raise BadField(f"load_level must be 0..15, got {load_level}")
    return (load_level << 4) | (0x08 if busy else 0) | (0x04 if backlog else 0)


def unpack_health(health: int) -> dict:
    return {
        "load_level": (health >> 4) & 0x0F,
        "busy": bool(health & 0x08),
        "backlog": bool(health & 0x04),
    }


# ---------------------------------------------------------------- header
@dataclass
class Header:
    msg_type: int
    task_id: int = 0
    worker_id: int = 0
    attempt_num: int = 0
    flags: int = 0
    frag_index: int = 0
    frag_count: int = 1
    health: int = 0
    receipt_status: int = 0
    payload_length: int = 0
    msg_seq: int = 0
    payload_checksum: int = 0
    version: int = PROTOCOL_VERSION
    protocol_id: int = PROTOCOL_ID

    def summary(self) -> str:
        """One-line description for logs (Member 5's logger can use this)."""
        try:
            name = MsgType(self.msg_type).name
        except ValueError:
            name = f"UNKNOWN({self.msg_type})"
        return (f"{name} task={self.task_id} worker={self.worker_id} "
                f"attempt={self.attempt_num} seq={self.msg_seq} "
                f"frag={self.frag_index + 1}/{self.frag_count} "
                f"len={self.payload_length} crc=0x{self.payload_checksum:08X}")


def compute_checksum(payload: bytes) -> int:
    """CRC32 of the payload bytes (integrity detection only, NOT security)."""
    return zlib.crc32(payload) & 0xFFFFFFFF


def _check_ranges(h: Header) -> None:
    limits = {
        "task_id": (h.task_id, 0xFFFFFFFF),
        "worker_id": (h.worker_id, 0xFFFF),
        "attempt_num": (h.attempt_num, 0xFF),
        "flags": (h.flags, 0xFF),
        "frag_index": (h.frag_index, 0xFF),
        "frag_count": (h.frag_count, 0xFF),
        "health": (h.health, 0xFF),
        "receipt_status": (h.receipt_status, 0xFF),
        "msg_seq": (h.msg_seq, 0xFFFF),
    }
    for name, (value, high) in limits.items():
        if not isinstance(value, int) or not 0 <= value <= high:
            raise BadField(f"{name} out of range 0..{high}: {value!r}")
    if h.frag_count < 1:
        raise BadField("frag_count must be >= 1")
    if h.frag_index >= h.frag_count:
        raise BadField(f"frag_index {h.frag_index} >= frag_count {h.frag_count}")
    if h.flags & ~KNOWN_FLAGS_MASK:
        raise BadField(f"reserved flag bits set: 0x{h.flags:02X}")
    if not 0 <= h.payload_length <= MAX_BODY:
        raise BadLength(f"payload_length {h.payload_length} not in 0..{MAX_BODY}")


def encode_header(h: Header) -> bytes:
    _check_ranges(h)
    return struct.pack(
        HEADER_FORMAT,
        h.protocol_id, h.version, int(h.msg_type), h.task_id, h.worker_id,
        h.attempt_num, h.flags, h.frag_index, h.frag_count, h.health,
        h.receipt_status, h.payload_length, h.msg_seq, h.payload_checksum,
    )


def decode_header(data: bytes) -> Header:
    """Parse and validate the first 24 bytes. Raises a ProtocolError subclass."""
    if len(data) < HEADER_SIZE:
        raise TruncatedPacket(f"need {HEADER_SIZE} bytes, got {len(data)}")
    (pid, ver, mtype, task_id, worker_id, attempt, flags, fidx, fcnt,
     health, receipt, plen, seq, crc) = struct.unpack(HEADER_FORMAT, data[:HEADER_SIZE])

    if pid != PROTOCOL_ID:
        raise BadProtocolId(f"protocol id 0x{pid:04X} != 0x{PROTOCOL_ID:04X}")
    if ver != PROTOCOL_VERSION:
        raise UnsupportedVersion(f"version {ver} not supported (expected {PROTOCOL_VERSION})")
    if mtype not in {m.value for m in MsgType}:
        raise UnknownMessageType(f"message type {mtype}")

    h = Header(msg_type=mtype, task_id=task_id, worker_id=worker_id,
               attempt_num=attempt, flags=flags, frag_index=fidx, frag_count=fcnt,
               health=health, receipt_status=receipt, payload_length=plen,
               msg_seq=seq, payload_checksum=crc, version=ver, protocol_id=pid)
    _check_ranges(h)
    return h
