"""python3 -m unittest tests.test_packet_decoder -v  (builds tiny synthetic captures)"""
import os
import struct
import tempfile
import unittest

from protocol.header import MsgType, ReceiptStatus, pack_health
from protocol.messages import encode_message, pack_ack, pack_heartbeat
from tools.packet_decoder import describe, read_capture


def ipv4_udp(payload, sport=5001, dport=9000):
    udp = struct.pack("!HHHH", sport, dport, 8 + len(payload), 0) + payload
    ip = struct.pack("!BBHHHBBH4s4s", 0x45, 0, 20 + len(udp), 1, 0, 64, 17, 0,
                     bytes([127, 0, 0, 1]), bytes([127, 0, 0, 1]))
    return ip + udp


def classic_pcap(frames, linktype):
    out = struct.pack("<IHHiIII", 0xA1B2C3D4, 2, 4, 0, 0, 65535, linktype)
    for i, f in enumerate(frames):
        out += struct.pack("<IIII", 100 + i, 500000, len(f), len(f)) + f
    return out


def pcapng(frames, linktype):
    def blk(t, body):
        pad = (-len(body)) % 4
        total = 12 + len(body) + pad
        return struct.pack("<II", t, total) + body + b"\0" * pad + struct.pack("<I", total)
    out = blk(0x0A0D0D0A, struct.pack("<IHHq", 0x1A2B3C4D, 1, 0, -1))
    out += blk(1, struct.pack("<HHI", linktype, 0, 65535))
    for i, f in enumerate(frames):
        out += blk(6, struct.pack("<IIIII", 0, 0, 1_000_000 * (i + 1), len(f), len(f)) + f)
    return out


class Decoder(unittest.TestCase):
    def setUp(self):
        self.p1 = encode_message(MsgType.HEARTBEAT, pack_heartbeat(10, 2), worker_id=1,
                                 health=pack_health(5, busy=True))
        self.p2 = encode_message(MsgType.ACK_RESULT, pack_ack(7, 1), task_id=7, attempt_num=1,
                                 receipt_status=ReceiptStatus.DUPLICATE)

    def check(self, data, linktype, wrap):
        frames = [wrap(ipv4_udp(self.p1)), wrap(ipv4_udp(self.p2, 9000, 5001)),
                  wrap(ipv4_udp(b"junk", 1234, 4321))]
        for builder in (classic_pcap, pcapng):
            with tempfile.NamedTemporaryFile(delete=False) as f:
                f.write(builder(frames, linktype))
            try:
                recs = list(read_capture(f.name))
            finally:
                os.unlink(f.name)
            self.assertEqual(len(recs), 3)
            self.assertEqual(recs[0][5], self.p1)
            self.assertEqual((recs[1][2], recs[1][4]), (9000, 5001))
            self.assertTrue(describe(recs[2][5]).startswith("INVALID"))

    def test_ethernet(self):
        self.check(None, 1, lambda ip: b"\0" * 12 + b"\x08\x00" + ip)

    def test_macos_loopback(self):
        self.check(None, 0, lambda ip: struct.pack("<I", 2) + ip)

    def test_linux_cooked(self):
        self.check(None, 113, lambda ip: b"\0" * 14 + b"\x08\x00" + ip)

    def test_describe_text(self):
        self.assertIn("busy=True", describe(self.p1))
        self.assertIn("receipt=DUPLICATE", describe(self.p2))
        self.assertIn("{'acked_task_id': 7", describe(self.p2, verbose=True))


if __name__ == "__main__":
    unittest.main()
