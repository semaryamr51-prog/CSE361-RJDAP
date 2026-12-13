"""python3 -m unittest tests.test_integrity -v   (checksum / corruption / malformed fragments)"""
import random
import unittest

from protocol.fragmentation import Reassembler, fragment_message
from protocol.header import (BadChecksum, BadField, HEADER_SIZE, MsgType, ProtocolError,
                             UnsupportedVersion)
from protocol.messages import decode_message


# these tests use oversized TASK_DISPATCH / TASK_RESULT blobs as generic carriers, so they opt in
# to free-form payloads explicitly (the strict default rejects them - see test_protocol_regressions.py)
def R(**kw):
    return Reassembler(raw_types=(MsgType.TASK_DISPATCH, MsgType.TASK_RESULT), **kw)



def make():
    data = bytes(range(256)) * 5                    # 1280 bytes -> 3 fragments
    return data, fragment_message(MsgType.TASK_DISPATCH, data, task_id=3, worker_id=1,
                                  attempt_num=1, msg_seq=1)


class Integrity(unittest.TestCase):
    def test_every_flipped_payload_bit_is_detected(self):
        _, pk = make()
        p = bytearray(pk[1])
        for i in range(HEADER_SIZE, len(p)):
            for bit in (0, 7):
                q = bytearray(p); q[i] ^= (1 << bit)
                with self.assertRaises(BadChecksum):
                    decode_message(bytes(q))

    def test_corrupted_fragment_rejected_and_message_recovers_on_retry(self):
        data, pk = make()
        bad = bytearray(pk[1]); bad[-1] ^= 0xFF
        r = R()
        r.add(pk[0])
        with self.assertRaises(BadChecksum):
            r.add(bytes(bad))
        self.assertEqual(r.stats["rejected"], 1)
        # a clean copy of the same fragment still completes the message afterwards
        r.add(pk[2])
        self.assertEqual(r.add(pk[1]).payload, data)

    def test_wrong_checksum_field(self):
        _, pk = make()
        p = bytearray(pk[0]); p[20] ^= 0x01            # flip a bit inside Payload_Checksum
        with self.assertRaises(BadChecksum):
            decode_message(bytes(p))

    def test_bad_version_fragment(self):
        _, pk = make()
        p = bytearray(pk[0]); p[2] = 2
        with self.assertRaises(UnsupportedVersion):
            R().add(bytes(p))

    def test_invalid_fragment_metadata(self):
        _, pk = make()
        p = bytearray(pk[0]); p[12], p[13] = 5, 3      # index 5 of 3
        with self.assertRaises(BadField):
            R().add(bytes(p))

    def test_truncated_fragment(self):
        _, pk = make()
        with self.assertRaises(ProtocolError):
            R().add(pk[0][:-5])

    def test_fuzz_reassembler_never_crashes(self):
        rng = random.Random(42)
        _, pk = make()
        r = R()
        for _ in range(3000):
            p = bytearray(rng.choice(pk))
            for _ in range(rng.randrange(1, 4)):
                p[rng.randrange(len(p))] = rng.randrange(256)
            try:
                r.add(bytes(p))
            except ProtocolError:
                pass                                    # only ProtocolError is allowed
        self.assertLessEqual(r.pending, 64)


if __name__ == "__main__":
    unittest.main()
