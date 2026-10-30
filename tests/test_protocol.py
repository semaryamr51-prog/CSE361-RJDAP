"""Run from the project root:  python3 -m unittest tests.test_protocol -v"""
import struct
import unittest

from protocol.header import (
    HEADER_SIZE, MAX_BODY, MAX_DATAGRAM, MsgType, ReceiptStatus, PROTOCOL_ID,
    BadChecksum, BadField, BadLength, BadProtocolId, ProtocolError, TruncatedPacket,
    UnknownMessageType, UnsupportedVersion, decode_header, pack_health, unpack_health,
    FLAG_RETRANSMISSION,
)
from protocol.messages import (
    OP_SUM_RANGE, decode_message, encode_message, pack_ack, pack_dispatch, pack_error,
    pack_heartbeat, pack_join, pack_join_ack, pack_result,
)


class RoundTrips(unittest.TestCase):
    def test_header_is_24_bytes(self):
        self.assertEqual(HEADER_SIZE, 24)
        self.assertEqual(MAX_BODY, 488)

    def test_join(self):
        m = decode_message(encode_message(MsgType.WORKER_JOIN, pack_join(5001, 3), worker_id=2))
        self.assertEqual(m.fields, {"listen_port": 5001, "capabilities": 3})
        self.assertEqual(m.header.worker_id, 2)

    def test_join_ack(self):
        m = decode_message(encode_message(MsgType.JOIN_ACK, pack_join_ack(0, 500), worker_id=2))
        self.assertEqual(m.fields["heartbeat_interval_ms"], 500)

    def test_heartbeat_with_health(self):
        h = pack_health(load_level=9, busy=True, backlog=True)
        m = decode_message(encode_message(MsgType.HEARTBEAT, pack_heartbeat(1234, 56),
                                          worker_id=3, health=h, msg_seq=70000))
        self.assertEqual(unpack_health(m.header.health), {"load_level": 9, "busy": True, "backlog": True})
        self.assertEqual(m.header.msg_seq, 70000 & 0xFFFF)  # wraps
        self.assertEqual(m.fields["tasks_completed"], 56)

    def test_dispatch(self):
        m = decode_message(encode_message(MsgType.TASK_DISPATCH, pack_dispatch(OP_SUM_RANGE, 1, 1000),
                                          task_id=7, worker_id=2, attempt_num=1))
        self.assertEqual(m.fields, {"op": 1, "arg1": 1, "arg2": 1000, "arg3": 0})
        self.assertEqual((m.header.task_id, m.header.attempt_num), (7, 1))

    def test_result_and_large_values(self):
        m = decode_message(encode_message(MsgType.TASK_RESULT, pack_result(0, 2**64 - 1, 99),
                                          task_id=2**32 - 1, worker_id=65535, attempt_num=255))
        self.assertEqual(m.fields["value"], 2**64 - 1)
        self.assertEqual(m.header.task_id, 2**32 - 1)

    def test_ack_with_receipt_codes(self):
        for code in ReceiptStatus:
            m = decode_message(encode_message(MsgType.ACK_RESULT, pack_ack(7, 1), task_id=7,
                                              attempt_num=1, receipt_status=code))
            self.assertEqual(m.header.receipt_status, int(code))

    def test_retransmission_flag(self):
        m = decode_message(encode_message(MsgType.TASK_RESULT, pack_result(0, 5), task_id=1,
                                          attempt_num=1, retransmission=True))
        self.assertTrue(m.header.flags & FLAG_RETRANSMISSION)

    def test_error_message(self):
        m = decode_message(encode_message(MsgType.ERROR, pack_error(4, "bad task")))
        self.assertEqual(m.fields, {"code": 4, "text": "bad task"})


class Limits(unittest.TestCase):
    def test_max_legal_payload_fits_512(self):
        pkt = encode_message(MsgType.ERROR, bytes([1]) + b"x" * (MAX_BODY - 1))
        self.assertEqual(len(pkt), MAX_DATAGRAM)
        self.assertEqual(decode_message(pkt).header.payload_length, MAX_BODY)

    def test_over_limit_rejected(self):
        with self.assertRaises(BadLength):
            encode_message(MsgType.ERROR, b"x" * (MAX_BODY + 1))

    def test_empty_payload_for_error_rejected_on_decode(self):
        with self.assertRaises(BadLength):
            decode_message(encode_message(MsgType.ERROR, b""))

    def test_every_message_under_512(self):
        for pkt in (encode_message(MsgType.WORKER_JOIN, pack_join(1)),
                    encode_message(MsgType.TASK_DISPATCH, pack_dispatch(1, 0, 2**64 - 1, 2**64 - 1))):
            self.assertLessEqual(len(pkt), MAX_DATAGRAM)


class MalformedInput(unittest.TestCase):
    def good(self):
        return bytearray(encode_message(MsgType.TASK_DISPATCH, pack_dispatch(1, 1, 10),
                                        task_id=1, worker_id=1, attempt_num=1))

    def test_truncated(self):
        with self.assertRaises(TruncatedPacket):
            decode_message(b"\x00" * 10)
        with self.assertRaises(TruncatedPacket):
            decode_message(b"")

    def test_bad_protocol_id(self):
        p = self.good(); p[0] = 0
        with self.assertRaises(BadProtocolId):
            decode_message(bytes(p))

    def test_unsupported_version(self):
        p = self.good(); p[2] = 9
        with self.assertRaises(UnsupportedVersion):
            decode_message(bytes(p))

    def test_unknown_type(self):
        p = self.good(); p[3] = 99
        with self.assertRaises(UnknownMessageType):
            decode_message(bytes(p))

    def test_length_mismatch(self):
        with self.assertRaises(BadLength):
            decode_message(bytes(self.good()) + b"\x00")      # extra byte
        with self.assertRaises(BadLength):
            decode_message(bytes(self.good())[:-1])           # missing byte

    def test_corrupted_payload_detected_by_crc(self):
        p = self.good(); p[-1] ^= 0xFF
        with self.assertRaises(BadChecksum):
            decode_message(bytes(p))

    def test_oversized_datagram(self):
        with self.assertRaises(BadLength):
            decode_message(b"\x00" * 513)

    def test_bad_fragment_metadata(self):
        p = self.good(); p[12], p[13] = 3, 2                  # index 3 of count 2
        with self.assertRaises(BadField):
            decode_header(bytes(p))
        p = self.good(); p[13] = 0                            # count 0
        with self.assertRaises(BadField):
            decode_header(bytes(p))

    def test_reserved_flag_bits_rejected(self):
        p = self.good(); p[11] = 0x80
        with self.assertRaises(BadField):
            decode_header(bytes(p))

    def test_field_out_of_range_on_encode(self):
        with self.assertRaises(BadField):
            encode_message(MsgType.HEARTBEAT, pack_heartbeat(0, 0), worker_id=70000)
        with self.assertRaises(BadField):
            encode_message(MsgType.HEARTBEAT, pack_heartbeat(0, 0), attempt_num=256)

    def test_random_garbage_never_crashes(self):
        import random
        rng = random.Random(1234)                             # deterministic seed
        for _ in range(2000):
            data = bytes(rng.randrange(256) for _ in range(rng.randrange(0, 600)))
            try:
                decode_message(data)
            except ProtocolError:
                pass                                          # only ProtocolError allowed


if __name__ == "__main__":
    unittest.main()
