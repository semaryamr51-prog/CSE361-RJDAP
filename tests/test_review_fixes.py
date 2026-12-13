"""Regression tests for the Phase 2 code-review findings.
python3 -m unittest tests.test_review_fixes -v"""
import os
import unittest

from protocol.fragmentation import Reassembler, fragment_message
from protocol.header import BadField, BadLength, MsgType, ProtocolError
from protocol.messages import pack_dispatch


class Issue1_MemoryLimitIsStrict(unittest.TestCase):
    def three_fragments(self, seq=1, task=1):
        return fragment_message(MsgType.ERROR, b"\x01" + os.urandom(1400), task_id=task,
                                worker_id=1, msg_seq=seq)

    def test_single_incomplete_message_cannot_exceed_limit(self):
        r = Reassembler(max_buffered_bytes=500)
        pk = self.three_fragments()
        r.add(pk[0])                                    # 488 bytes fits under 500
        self.assertLessEqual(r._bytes, 500)
        with self.assertRaises(BadLength):              # second fragment would make 976 > 500
            r.add(pk[1])
        self.assertLessEqual(r._bytes, 500)
        self.assertEqual(r.pending, 0)                  # the doomed message was dropped
        self.assertEqual(r.stats["rejected"], 1)

    def test_fragment_larger_than_whole_budget(self):
        r = Reassembler(max_buffered_bytes=100)
        with self.assertRaises(BadLength):
            r.add(self.three_fragments()[0])
        self.assertEqual(r._bytes, 0)

    def test_limit_never_exceeded_under_random_load(self):
        import random
        rng = random.Random(5)
        r = Reassembler(max_buffered_bytes=2000, max_partial=8)
        for i in range(500):
            pk = self.three_fragments(seq=i, task=i)
            try:
                r.add(rng.choice(pk))
            except ProtocolError:
                pass
            self.assertLessEqual(r._bytes, 2000)

    def test_normal_use_still_works_with_exact_budget(self):
        r = Reassembler(max_buffered_bytes=3 * 488)
        pk = self.three_fragments()
        out = [r.add(p) for p in pk]
        self.assertIsNotNone(out[-1])


class Issue2_StrictPayloadValidation(unittest.TestCase):
    def test_fragmented_fixed_layout_message_rejected_at_first_fragment(self):
        r = Reassembler()
        pk = fragment_message(MsgType.TASK_DISPATCH, os.urandom(800), task_id=1, worker_id=1,
                              attempt_num=1, msg_seq=1)
        with self.assertRaises(BadField):
            r.add(pk[0])
        self.assertEqual(r.pending, 0)                  # nothing buffered for a bad message

    def test_every_fixed_layout_type_is_refused_when_fragmented(self):
        for t in (MsgType.WORKER_JOIN, MsgType.JOIN_ACK, MsgType.HEARTBEAT,
                  MsgType.TASK_DISPATCH, MsgType.TASK_RESULT, MsgType.ACK_RESULT):
            pk = fragment_message(t, os.urandom(600), task_id=1, worker_id=1, msg_seq=1)
            with self.assertRaises(BadField, msg=t.name):
                Reassembler().add(pk[0])

    def test_valid_single_datagram_dispatch_still_accepted(self):
        pk = fragment_message(MsgType.TASK_DISPATCH, pack_dispatch(1, 1, 1000), task_id=7,
                              worker_id=2, attempt_num=1)
        m = Reassembler().add(pk[0])
        self.assertEqual(m.fields["arg2"], 1000)

    def test_variable_length_type_is_parsed_after_reassembly(self):
        r = Reassembler()
        pk = fragment_message(MsgType.ERROR, bytes([9]) + b"x" * 700, task_id=1, worker_id=1, msg_seq=1)
        out = [r.add(p) for p in pk]
        self.assertEqual(out[-1].fields["code"], 9)     # fields are filled in, not empty
        self.assertEqual(len(out[-1].fields["text"]), 700)

    def test_raw_types_are_an_explicit_opt_in(self):
        pk = fragment_message(MsgType.TASK_DISPATCH, os.urandom(800), task_id=1, worker_id=1,
                              attempt_num=1, msg_seq=1)
        r = Reassembler(raw_types=(MsgType.TASK_DISPATCH,))
        out = [r.add(p) for p in pk]
        self.assertEqual(len(out[-1].payload), 800)
        self.assertEqual(out[-1].fields, {})


if __name__ == "__main__":
    unittest.main()
