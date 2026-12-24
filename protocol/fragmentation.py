
import time
from collections import OrderedDict
from dataclasses import dataclass, field, replace
from typing import Dict, List, Optional

from .header import (BadField, BadLength, Header, MAX_BODY, MsgType, ProtocolError,
                     compute_checksum)
from .messages import _FMT, Message, _parse_payload, decode_message, encode_message

MAX_FRAGMENTS = 255
MAX_LOGICAL_PAYLOAD = MAX_FRAGMENTS * MAX_BODY


def fragment_message(msg_type, payload: bytes = b"", *, task_id: int = 0, worker_id: int = 0,
                     attempt_num: int = 0, msg_seq: int = 0, flags: int = 0, health: int = 0,
                     receipt_status: int = 0, retransmission: bool = False,
                     fragment_size: int = MAX_BODY) -> List[bytes]:
    if not 1 <= fragment_size <= MAX_BODY:
        raise BadField(f"fragment_size must be in 1..{MAX_BODY}")
    limit = MAX_FRAGMENTS * fragment_size
    if len(payload) > limit:
        raise BadLength(f"payload {len(payload)} exceeds {limit} bytes "
                        f"({MAX_FRAGMENTS} fragments)")
    count = max(1, -(-len(payload) // fragment_size))
    return [
        encode_message(msg_type, payload[i * fragment_size:(i + 1) * fragment_size],
                       task_id=task_id, worker_id=worker_id, attempt_num=attempt_num,
                       msg_seq=msg_seq, flags=flags, frag_index=i, frag_count=count,
                       health=health, receipt_status=receipt_status,
                       retransmission=retransmission)
        for i in range(count)
    ]


@dataclass
class _Partial:
    count: int
    first_seen: float
    parts: Dict[int, bytes] = field(default_factory=dict)
    header0: Optional[Header] = None
    size: int = 0
    metadata: tuple = ()


class Reassembler:
    def __init__(self, timeout_s: float = 2.0, max_partial: int = 64,
                 max_buffered_bytes: int = 256 * 1024, completed_memory: int = 256,
                 raw_types=(), clock=time.monotonic, structured_types=()):
        self.timeout_s = timeout_s
        self.max_partial = max_partial
        self.max_buffered_bytes = max_buffered_bytes
        self.completed_memory = completed_memory
        self.raw_types = frozenset(int(t) for t in raw_types)
        self.structured_types = frozenset(int(t) for t in structured_types)
        self._clock = clock
        self._partial: "OrderedDict[tuple, _Partial]" = OrderedDict()
        self._completed: "OrderedDict[tuple, None]" = OrderedDict()
        self._bytes = 0
        self.stats = {"completed": 0, "duplicate_fragments": 0, "rejected": 0,
                      "expired": 0, "evicted": 0}

    @property
    def pending(self) -> int:
        return len(self._partial)

    def expire(self, now: Optional[float] = None) -> List[tuple]:
        now = self._clock() if now is None else now
        dead = [k for k, p in self._partial.items() if now - p.first_seen > self.timeout_s]
        for k in dead:
            self._drop(k)
            self.stats["expired"] += 1
        return dead

    def add(self, packet: bytes, source=None) -> Optional[Message]:
        try:
            msg = decode_message(packet)
        except ProtocolError:
            self.stats["rejected"] += 1
            raise
        return self.add_decoded(msg, source)

    def add_decoded(self, msg: Message, source=None) -> Optional[Message]:
        now = self._clock()
        self.expire(now)
        h = msg.header
        if h.frag_count == 1:
            return msg

        if h.msg_type in _FMT and h.msg_type not in self.raw_types | self.structured_types:
            self.stats["rejected"] += 1
            raise BadField(f"{MsgType(h.msg_type).name} has a fixed layout and cannot be fragmented")

        key = (source, h.worker_id, h.msg_type, h.task_id, h.attempt_num, h.msg_seq)
        if key in self._completed:
            self.stats["duplicate_fragments"] += 1
            return None

        if len(msg.payload) > self.max_buffered_bytes:
            self.stats["rejected"] += 1
            raise BadLength(f"fragment would exceed max_buffered_bytes={self.max_buffered_bytes}")

        metadata = (h.frag_count, h.flags, h.health, h.receipt_status)
        p = self._partial.get(key)
        if p is None:
            while len(self._partial) >= self.max_partial:
                self._drop(next(iter(self._partial)))
                self.stats["evicted"] += 1
            p = _Partial(count=h.frag_count, first_seen=now, metadata=metadata)
            self._partial[key] = p
        elif p.metadata != metadata:
            self._drop(key)
            self._remember(key)
            self.stats["rejected"] += 1
            raise BadField("fragment metadata changed mid-message")

        if h.frag_index in p.parts:
            if p.parts[h.frag_index] != msg.payload:
                self._drop(key)
                self._remember(key)
                self.stats["rejected"] += 1
                raise BadField(f"conflicting duplicate of fragment {h.frag_index}")
            self.stats["duplicate_fragments"] += 1
            return None

        while self._bytes + len(msg.payload) > self.max_buffered_bytes and len(self._partial) > 1:
            oldest = next(k for k in self._partial if k != key)
            self._drop(oldest)
            self.stats["evicted"] += 1

        if self._bytes + len(msg.payload) > self.max_buffered_bytes:
            self._drop(key)
            self.stats["rejected"] += 1
            raise BadLength(f"fragment would exceed max_buffered_bytes={self.max_buffered_bytes}")

        p.parts[h.frag_index] = msg.payload
        p.size += len(msg.payload)
        self._bytes += len(msg.payload)
        if h.frag_index == 0:
            p.header0 = h

        if len(p.parts) < p.count:
            return None

        total = b"".join(p.parts[i] for i in range(p.count))
        header = replace(p.header0, frag_index=0, frag_count=1, payload_length=len(total),
                         payload_checksum=compute_checksum(total))
        self._drop(key)
        self._remember(key)
        self.stats["completed"] += 1
        if header.msg_type in self.raw_types:
            fields = {}
        else:
            try:
                fields = _parse_payload(MsgType(header.msg_type), total)
            except ProtocolError:
                self.stats["completed"] -= 1
                self.stats["rejected"] += 1
                raise
        return Message(header=header, payload=total, fields=fields)

    def _remember(self, key) -> None:
        self._completed[key] = None
        while len(self._completed) > self.completed_memory:
            self._completed.popitem(last=False)

    def _drop(self, key) -> None:
        p = self._partial.pop(key, None)
        if p is not None:
            self._bytes -= p.size
