import random
import threading
import time
import unittest
from unittest.mock import patch

from client.worker import WorkerClient
from protocol.fragmentation import (MAX_FRAGMENTS, MAX_LOGICAL_PAYLOAD, Reassembler,
                                    fragment_message)
from protocol.header import BadField, BadLength, MAX_BODY, MAX_DATAGRAM, MsgType
from protocol.messages import decode_message, encode_message
from server.result_manager import ResultManager
from server.scheduler import Scheduler, protocol_encoder
from server.server import RJDAPServer
from server.task_manager import TaskManager, generate_workload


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
        stream = [self.pk[0], self.pk[0], self.pk[1], self.pk[1]] + self.pk[2:] + self.pk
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
        self.assertEqual(len(res), 1)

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

    def test_impossible_fragment_preserves_existing_group(self):
        r = R(max_buffered_bytes=8, max_partial=1)
        a, b = fragment_message(MsgType.TASK_DISPATCH, b"abcdefgh", task_id=1, fragment_size=4)
        large = fragment_message(MsgType.TASK_DISPATCH, blob(10), task_id=2, fragment_size=9)
        self.assertIsNone(r.add(a))
        with self.assertRaises(BadLength):
            r.add(large[0])
        self.assertEqual((r.pending, r.stats["rejected"], r.stats["evicted"]), (1, 1, 0))
        self.assertEqual(r.add(b).payload, b"abcdefgh")

    def test_frag_count_change_rejected(self):
        r = R()
        r.add(self.pk[0])
        liar = fragment_message(MsgType.TASK_DISPATCH, blob(2500), task_id=5, worker_id=2,
                                attempt_num=1, msg_seq=4)[1]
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

    def test_delivers_under_10_percent_loss(self):
        rng = random.Random(2026)
        data = blob(3000)
        r = R()
        delivered, attempts_used = [], []
        for task in range(200):
            for attempt in range(1, 30):
                pk = fragment_message(MsgType.TASK_RESULT, data, task_id=task, worker_id=1,
                                      attempt_num=1, msg_seq=task * 100 + attempt,
                                      retransmission=attempt > 1)
                wire = [p for p in pk if rng.random() >= 0.10]
                wire += [p for p in wire if rng.random() < 0.05]
                rng.shuffle(wire)
                got = [m for m in (r.add(p) for p in wire) if m]
                if got:
                    self.assertEqual(got[0].payload, data)
                    delivered.append(task)
                    attempts_used.append(attempt)
                    break
        self.assertEqual(len(delivered), 200)
        self.assertEqual(len(set(delivered)), 200)
        self.assertLess(max(attempts_used), 29)


class FragmentedUDP(unittest.TestCase):
    def test_dispatch_fragments_through_real_server_and_worker(self):
        def wait_for(condition, timeout=3):
            deadline = time.monotonic() + timeout
            while not condition() and time.monotonic() < deadline:
                time.sleep(0.005)
            self.assertTrue(condition())

        events = []
        server = RJDAPServer(port=0, event_logger=events.append, recv_timeout=0.02).start()
        worker = WorkerClient(1, server_port=server.port)
        worker._reassembler.timeout_s = 0.08
        tasks = TaskManager(generate_workload(2))
        fragments = []
        fragmented_encoder = protocol_encoder(fragment_size=13)
        normal_encoder = protocol_encoder()

        def encode(task, wid, attempt, payload):
            encoder = fragmented_encoder if task == 1 else normal_encoder
            return encoder(task, wid, attempt, payload)

        def send(wid, packet):
            header = decode_message(packet).header
            if header.frag_count == 1:
                return server.send_to_worker(wid, packet)
            fragments.append(packet)
            if len(fragments) == header.frag_count:
                for part in [fragments[1], fragments[1], fragments[0], *fragments]:
                    self.assertTrue(server.send_to_worker(wid, part))
            return True

        scheduler = Scheduler(tasks, send=send, encode=encode)
        ledger = ResultManager(tasks, scheduler.mark_completed)
        server.set_result_handler(ledger.handle_result)
        scheduler.add_worker(1)
        stop = threading.Event()
        thread = threading.Thread(target=worker.run, args=(stop,), daemon=True)

        def worker_fragments(kind, payload, **fields):
            size = 7 if kind == MsgType.TASK_RESULT and fields["task_id"] == 1 else MAX_BODY
            return fragment_message(kind, payload, fragment_size=size, **fields)

        patcher = patch("client.worker.fragment_message", side_effect=worker_fragments)
        patcher.start()
        thread.start()
        try:
            wait_for(lambda: worker.registered)
            fields = dict(task_id=1, worker_id=1, attempt_num=1)
            payload = tasks.get(1).encode_payload()
            first, second = fragment_message(MsgType.TASK_DISPATCH, payload, msg_seq=5,
                                             fragment_size=13, **fields)
            self.assertTrue(server.send_to_worker(1, first))
            wait_for(lambda: worker._reassembler.stats["expired"] == 1)
            self.assertTrue(server.send_to_worker(1, second))
            wait_for(lambda: worker._reassembler.stats["expired"] == 2)
            self.assertEqual(worker.execution_counts, {})

            first, second = fragment_message(MsgType.TASK_DISPATCH, payload, msg_seq=6,
                                             fragment_size=13, **fields)
            corrupt = first[:-1] + bytes([first[-1] ^ 1])
            conflict = encode_message(MsgType.TASK_DISPATCH, bytes(13), msg_seq=6,
                                      frag_count=2, **fields)
            for packet in (corrupt, first, conflict, second):
                self.assertTrue(server.send_to_worker(1, packet))
            wait_for(lambda: worker._reassembler.stats["rejected"] == 1)
            self.assertEqual(worker.execution_counts, {})

            self.assertTrue(scheduler.dispatch_next())
            wait_for(lambda: worker._acknowledged_results == {(1, 1), (2, 1)})
            self.assertTrue(scheduler.finished.is_set())
            self.assertEqual(worker.execution_counts, {1: 1, 2: 1})
            self.assertEqual(ledger.accepted_ids(), [1, 2])
            self.assertEqual(ledger.stats()["correct_results"], 2)
            self.assertEqual(ledger.stats()["duplicate_results_dropped"], 0)
            self.assertEqual(server._reassembler.stats["completed"], 1)
            self.assertGreaterEqual(worker._reassembler.stats["duplicate_fragments"], 3)
            self.assertEqual(
                sorted((event["task_id"], event["receipt_status"]) for event in events
                       if event.get("msg_type") == "ACK_RESULT"),
                [(1, 1), (2, 1)],
            )
        finally:
            stop.set()
            thread.join(timeout=3)
            server.stop()
            patcher.stop()


if __name__ == "__main__":
    unittest.main()
