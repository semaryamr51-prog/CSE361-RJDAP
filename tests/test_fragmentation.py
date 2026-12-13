"""python3 -m unittest tests.test_fragmentation -v"""
import random
import unittest

from protocol.fragmentation import (MAX_FRAGMENTS, MAX_LOGICAL_PAYLOAD, Reassembler,
                                    fragment_message)
from protocol.header import BadField, BadLength, MAX_BODY, MAX_DATAGRAM, MsgType
from protocol.messages import decode_message


# these tests use oversized TASK_DISPATCH / TASK_RESULT blobs as generic carriers, so they opt in
# to free-form payloads explicitly (the strict default rejects them - see test_protocol_regressions.py)
def R(**kw):
    return Reassembler(raw_types=(MsgType.TASK_DISPATCH, MsgType.TASK_RESULT), **kw)



def blob(n, seed=7):
    rng = random.Random(seed)
    return bytes(rng.randrange(256) for _ in range(n))


class FakeClock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


class Boundaries(unittest.TestCase):
    def test_sizes_and_fragment_counts(self):
        # (payload length, expected fragments)
        for n, expected in [(0, 1), (1, 1), (MAX_BODY - 1, 1), (MAX_BODY, 1),
                            (MAX_BODY + 1, 2), (2 * MAX_BODY, 2), (2 * MAX_BODY + 1, 3),
                            (MAX_LOGICAL_PAYLOAD, MAX_FRAGMENTS)]:
            pk = fragment_message(MsgType.TASK_DISPATCH, blob(n), task_id=1, worker_id=1, attempt_num=1)
            self.assertEqual(len(pk), expected, n)
            self.assertTrue(all(len(p) <= MAX_DATAGRAM for p in pk), n)

    def test_over_logical_limit_rejected(self):
        with self.assertRaises(BadLength):
            fragment_message(MsgType.TASK_DISPATCH, blob(MAX_LOGICAL_PAYLOAD + 1))

    def test_fragment_metadata(self):
        pk = fragment_message(MsgType.TASK_DISPATCH, blob(1200), task_id=9, worker_id=3,
                              attempt_num=2, msg_seq=11)
        hs = [decode_message(p).header for p in pk]
        self.assertEqual([h.frag_index for h in hs], [0, 1, 2])
        self.assertTrue(all(h.frag_count == 3 and h.task_id == 9 and h.worker_id == 3
                            and h.attempt_num == 2 and h.msg_seq == 11 for h in hs))


class Reassembly(unittest.TestCase):
    def setUp(self):
        self.data = blob(1500)
        self.pk = fragment_message(MsgType.TASK_DISPATCH, self.data, task_id=5, worker_id=2,
                                   attempt_num=1, msg_seq=4)

    def test_in_order(self):
        r = R()
        out = [r.add(p) for p in self.pk]
        self.assertEqual(out[:-1], [None] * (len(self.pk) - 1))
        self.assertEqual(out[-1].payload, self.data)
        self.assertEqual(out[-1].header.frag_count, 1)
        self.assertEqual(out[-1].header.payload_length, len(self.data))

    def test_reversed_and_shuffled(self):
        for order in (list(reversed(self.pk)), random.Random(3).sample(self.pk, len(self.pk))):
            r = R()
            res = [m for m in (r.add(p) for p in order) if m]
            self.assertEqual(len(res), 1)
            self.assertEqual(res[0].payload, self.data)

    def test_duplicate_fragments_ignored_and_released_once(self):
        r = R()
        stream = [self.pk[0], self.pk[0], self.pk[1], self.pk[1]] + self.pk[2:] + self.pk   # dup storm
        res = [m for m in (r.add(p) for p in stream) if m]
        self.assertEqual(len(res), 1)
        self.assertGreaterEqual(r.stats["duplicate_fragments"], 4)
        self.assertEqual(r.stats["completed"], 1)

    def test_new_msg_seq_is_a_new_message(self):
        r = R()
        for p in self.pk:
            r.add(p)
        retry = fragment_message(MsgType.TASK_DISPATCH, self.data, task_id=5, worker_id=2,
                                 attempt_num=1, msg_seq=5, retransmission=True)
        res = [m for m in (r.add(p) for p in retry) if m]
        self.assertEqual(len(res), 1)                      # sender retry is delivered again

    def test_non_fragmented_passes_through(self):
        r = R()
        m = r.add(fragment_message(MsgType.ERROR, bytes([1]) + b"hi")[0])
        self.assertEqual(m.fields, {"code": 1, "text": "hi"})

    def test_missing_fragment_times_out(self):
        clk = FakeClock()
        r = R(timeout_s=2.0, clock=clk)
        for p in self.pk[:-1]:
            self.assertIsNone(r.add(p))
        self.assertEqual(r.pending, 1)
        clk.t = 2.5
        self.assertEqual(len(r.expire()), 1)
        self.assertEqual(r.pending, 0)
        self.assertEqual(r.stats["expired"], 1)

    def test_buffer_is_bounded(self):
        r = R(max_partial=4)
        for seq in range(10):
            first = fragment_message(MsgType.TASK_DISPATCH, blob(1000, seq), task_id=seq,
                                     worker_id=1, attempt_num=1, msg_seq=seq)[0]
            r.add(first)
        self.assertLessEqual(r.pending, 4)
        self.assertEqual(r.stats["evicted"], 6)

    def test_byte_budget_is_bounded(self):
        r = R(max_buffered_bytes=2000)
        for seq in range(10):
            r.add(fragment_message(MsgType.TASK_DISPATCH, blob(1000, seq), task_id=seq,
                                   worker_id=1, attempt_num=1, msg_seq=seq)[0])
        self.assertLessEqual(r._bytes, 2000)

    def test_frag_count_change_rejected(self):
        r = R()
        r.add(self.pk[0])
        liar = fragment_message(MsgType.TASK_DISPATCH, blob(2500), task_id=5, worker_id=2,
                                attempt_num=1, msg_seq=4)[1]        # same key, count differs
        with self.assertRaises(BadField):
            r.add(liar)

    def test_conflicting_duplicate_rejected(self):
        r = R()
        r.add(self.pk[0])
        other = fragment_message(MsgType.TASK_DISPATCH, blob(1500, seed=99), task_id=5,
                                 worker_id=2, attempt_num=1, msg_seq=4)[0]
        with self.assertRaises(BadField):
            r.add(other)

    def test_different_sources_do_not_mix(self):
        r = R()
        r.add(self.pk[0], source=("10.0.0.1", 5000))
        for p in self.pk[1:]:
            self.assertIsNone(r.add(p, source=("10.0.0.2", 5000)))
        self.assertEqual(r.pending, 2)


class LossSimulation(unittest.TestCase):
    """10% datagram loss + reordering + duplicates; sender retries the whole message
    with a new Msg_Seq (documented policy). Deterministic seed."""

    def test_delivers_under_10_percent_loss(self):
        rng = random.Random(2026)
        data = blob(3000)
        r = R()
        delivered, attempts_used = [], []
        for task in range(200):
            for attempt in range(1, 30):                           # bounded retries
                pk = fragment_message(MsgType.TASK_RESULT, data, task_id=task, worker_id=1,
                                      attempt_num=1, msg_seq=task * 100 + attempt,
                                      retransmission=attempt > 1)
                wire = [p for p in pk if rng.random() >= 0.10]      # 10% loss
                wire += [p for p in wire if rng.random() < 0.05]    # some duplicates
                rng.shuffle(wire)                                    # reordering
                got = [m for m in (r.add(p) for p in wire) if m]
                if got:
                    self.assertEqual(got[0].payload, data)
                    delivered.append(task)
                    attempts_used.append(attempt)
                    break
        self.assertEqual(len(delivered), 200)                       # every message arrived
        self.assertEqual(len(set(delivered)), 200)                  # none twice
        self.assertLess(max(attempts_used), 29)


if __name__ == "__main__":
    unittest.main()
