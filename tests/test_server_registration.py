"""
Member 2 tests: registration, routing and the dispatch -> result -> ACK loop,
using Member 1's real codec (protocol/).

Run from the repo root:
    python -m unittest tests.test_server_registration -v
"""

import os
import socket
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from protocol.header import MsgType, ReceiptStatus
from protocol.messages import (
    JOIN_ALREADY, JOIN_OK, JOIN_REJECTED, OP_SUM_RANGE, RESULT_OK,
    decode_message, encode_message, pack_ack, pack_dispatch, pack_join, pack_result,
)
from server.server import RJDAPServer
from server import worker_registry as wr


class FakeWorker:
    """Bare UDP socket that speaks just enough FleetPulse-RJDAP for the tests."""

    def __init__(self, server_addr, worker_id):
        self.server_addr = server_addr
        self.worker_id = worker_id
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.port = self.sock.getsockname()[1]

    def send(self, msg_type, payload=b"", **header):
        header.setdefault("worker_id", self.worker_id)
        self.sock.sendto(encode_message(msg_type, payload, **header), self.server_addr)

    def send_raw(self, data):
        self.sock.sendto(data, self.server_addr)

    def recv(self, timeout=2.0):
        self.sock.settimeout(timeout)
        data, _ = self.sock.recvfrom(2048)
        return decode_message(data)

    def join(self, listen_port=None):
        self.send(MsgType.WORKER_JOIN, pack_join(self.port if listen_port is None else listen_port))
        return self.recv()

    def send_result(self, task_id, attempt, value, retransmission=False):
        self.send(MsgType.TASK_RESULT, pack_result(RESULT_OK, value, 120),
                  task_id=task_id, attempt_num=attempt, retransmission=retransmission)

    def close(self):
        self.sock.close()


def wait_until(cond, timeout=2.0):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.01)
    return False


class ServerTestBase(unittest.TestCase):
    def setUp(self):
        self.events = []
        self.server = RJDAPServer("127.0.0.1", 0, event_logger=self.events.append,
                                  recv_timeout=0.05).start()
        self.addr = ("127.0.0.1", self.server.port)
        self.workers = []

    def tearDown(self):
        for w in self.workers:
            w.close()
        self.server.stop()

    def worker(self, wid):
        w = FakeWorker(self.addr, wid)
        self.workers.append(w)
        return w


class TestRegistration(ServerTestBase):
    def test_four_workers_register_with_distinct_ids(self):
        for wid in (1, 2, 3, 4):
            ack = self.worker(wid).join()
            self.assertEqual(ack.type, MsgType.JOIN_ACK)
            self.assertEqual(ack.header.worker_id, wid)
            self.assertEqual(ack.fields["status"], JOIN_OK)
            self.assertEqual(ack.fields["heartbeat_interval_ms"], 500)
        self.assertEqual(self.server.registry.worker_ids(), [1, 2, 3, 4])
        self.assertEqual(len({w["port"] for w in self.server.registry.snapshot()}), 4)

    def test_repeated_join_same_address_is_idempotent(self):
        w = self.worker(1)
        w.join()
        ack = w.join()
        self.assertEqual(ack.fields["status"], JOIN_ALREADY)
        self.assertEqual(len(self.server.registry), 1)
        self.assertEqual(self.server.registry.get(1).join_count, 2)

    def test_same_id_from_other_address_is_rejected(self):
        self.worker(3).join()
        original = self.server.registry.get_addr(3)
        ack = self.worker(3).join()
        self.assertEqual(ack.fields["status"], JOIN_REJECTED)
        self.assertEqual(self.server.registry.get_addr(3), original)
        self.assertIn("JOIN_ID_IN_USE", [e["status"] for e in self.events])

    def test_offline_worker_can_rejoin_from_new_port(self):
        self.worker(2).join()
        self.server.registry.set_status(2, wr.OFFLINE)
        restarted = self.worker(2)
        ack = restarted.join()
        self.assertEqual(ack.fields["status"], JOIN_OK)
        self.assertEqual(self.server.registry.get_addr(2), ("127.0.0.1", restarted.port))

    def test_worker_id_zero_rejected(self):
        ack = self.worker(0).join()
        self.assertEqual(ack.fields["status"], JOIN_REJECTED)
        self.assertEqual(len(self.server.registry), 0)

    def test_registry_full(self):
        self.server.registry.max_workers = 2
        self.worker(1).join()
        self.worker(2).join()
        self.assertEqual(self.worker(3).join().fields["status"], JOIN_REJECTED)

    def test_join_listener_notified_once_per_worker(self):
        seen = []
        self.server.add_join_listener(seen.append)
        w = self.worker(1)
        w.join()
        w.join()
        self.assertEqual(seen, [1])

    def test_dispatch_goes_to_listen_port_from_join(self):
        # worker joins from one socket but asks to receive tasks on another
        sender = self.worker(5)
        listener = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        listener.bind(("127.0.0.1", 0))
        listener.settimeout(2)
        try:
            sender.join(listen_port=listener.getsockname()[1])
            pkt = encode_message(MsgType.TASK_DISPATCH, pack_dispatch(OP_SUM_RANGE, 1, 10),
                                 task_id=1, worker_id=5, attempt_num=1)
            self.assertTrue(self.server.send_to_worker(5, pkt))
            got = decode_message(listener.recvfrom(2048)[0])
            self.assertEqual(got.header.task_id, 1)
        finally:
            listener.close()

    def test_health_byte_is_recorded(self):
        w = self.worker(1)
        w.join()
        self.server.set_handler(MsgType.HEARTBEAT, lambda m, a: None)
        w.send(MsgType.HEARTBEAT, b"\x00" * 8, health=0x58)
        self.assertTrue(wait_until(lambda: self.server.registry.get(1).health == 0x58))


class TestRobustness(ServerTestBase):
    def test_malformed_packets_do_not_kill_server(self):
        w = self.worker(1)
        w.send_raw(b"")
        w.send_raw(b"\x00" * 5)
        w.send_raw(b"garbage" * 10)
        w.send_raw(b"\xff" * 600)
        self.assertTrue(wait_until(lambda: self.server.stats["malformed"] >= 4))
        self.assertEqual(w.join().fields["status"], JOIN_OK)

    def test_corrupted_checksum_rejected(self):
        pkt = bytearray(encode_message(MsgType.WORKER_JOIN, pack_join(1234), worker_id=1))
        pkt[-1] ^= 0xFF
        self.worker(1).send_raw(bytes(pkt))
        self.assertTrue(wait_until(lambda: self.server.stats["malformed"] == 1))
        self.assertEqual(len(self.server.registry), 0)
        self.assertTrue(any("BadChecksum" in e["status"] for e in self.events))

    def test_wrong_payload_size_rejected(self):
        self.worker(1).send(MsgType.WORKER_JOIN, b"\x00")  # JOIN payload must be 3 bytes
        self.assertTrue(wait_until(lambda: self.server.stats["malformed"] == 1))
        self.assertEqual(len(self.server.registry), 0)

    def test_result_from_unregistered_worker_dropped(self):
        called = []
        self.server.set_result_handler(lambda m, a: called.append(m) or ReceiptStatus.ACCEPTED)
        w = self.worker(9)
        w.send_result(1, 1, 42)
        with self.assertRaises(socket.timeout):
            w.recv(timeout=0.3)
        self.assertEqual(called, [])

    def test_spoofed_worker_id_dropped(self):
        called = []
        self.server.set_result_handler(lambda m, a: called.append(m) or ReceiptStatus.ACCEPTED)
        self.worker(1).join()
        imposter = self.worker(1)  # same ID, different port, never joined
        imposter.send_result(1, 1, 42)
        with self.assertRaises(socket.timeout):
            imposter.recv(timeout=0.3)
        self.assertEqual(called, [])

    def test_send_to_unknown_worker_returns_false(self):
        pkt = encode_message(MsgType.TASK_DISPATCH, pack_dispatch(OP_SUM_RANGE, 1, 10),
                             task_id=1, worker_id=7, attempt_num=1)
        self.assertFalse(self.server.send_to_worker(7, pkt))

    def test_handler_exception_does_not_kill_server(self):
        def boom(m, a):
            raise RuntimeError("member 5 bug")
        self.server.set_result_handler(boom)
        w = self.worker(1)
        w.join()
        w.send_result(1, 1, 1)
        self.assertTrue(wait_until(lambda: self.server.stats["handler_errors"] == 1))
        self.assertEqual(w.join().fields["status"], JOIN_ALREADY)


class TestEndToEnd(ServerTestBase):
    def test_dispatch_result_ack_exchange_with_four_workers(self):
        ledger = {}

        def result_handler(msg, addr):  # stands in for Member 5
            if msg.header.task_id in ledger:
                return ReceiptStatus.DUPLICATE
            ledger[msg.header.task_id] = msg.fields["value"]
            return ReceiptStatus.ACCEPTED

        self.server.set_result_handler(result_handler)
        workers = [self.worker(wid) for wid in (1, 2, 3, 4)]
        for w in workers:
            w.join()

        for task_id, w in enumerate(workers, start=100):
            dispatch = encode_message(MsgType.TASK_DISPATCH, pack_dispatch(OP_SUM_RANGE, 1, 10),
                                      task_id=task_id, worker_id=w.worker_id, attempt_num=1)
            self.assertTrue(self.server.send_to_worker(w.worker_id, dispatch))

            got = w.recv()
            self.assertEqual(got.type, MsgType.TASK_DISPATCH)
            self.assertEqual((got.header.task_id, got.fields["arg1"], got.fields["arg2"]), (task_id, 1, 10))

            w.send_result(task_id, 1, 55)
            ack = w.recv()
            self.assertEqual(ack.type, MsgType.ACK_RESULT)
            self.assertEqual((ack.header.task_id, ack.header.worker_id, ack.header.attempt_num),
                             (task_id, w.worker_id, 1))
            self.assertEqual(ack.header.receipt_status, ReceiptStatus.ACCEPTED)
            self.assertEqual(ack.fields, {"acked_task_id": task_id, "acked_attempt": 1})

        # a retransmitted result still gets an ACK; the verdict is Member 5's, not ours
        workers[0].send_result(100, 1, 55, retransmission=True)
        self.assertEqual(workers[0].recv().header.receipt_status, ReceiptStatus.DUPLICATE)
        self.assertEqual(len(ledger), 4)

    def test_handler_returning_raw_bytes_is_sent_as_is(self):
        custom = encode_message(MsgType.ACK_RESULT, pack_ack(5, 2), task_id=5, worker_id=1,
                                attempt_num=2, receipt_status=ReceiptStatus.STALE_ATTEMPT)
        self.server.set_result_handler(lambda m, a: custom)
        w = self.worker(1)
        w.join()
        w.send_result(5, 2, 0)
        self.assertEqual(w.recv().header.receipt_status, ReceiptStatus.STALE_ATTEMPT)

    def test_every_packet_is_logged_with_required_fields(self):
        self.server.set_result_handler(lambda m, a: ReceiptStatus.ACCEPTED)
        w = self.worker(4)
        w.join()
        self.server.send_to_worker(4, encode_message(MsgType.TASK_DISPATCH, pack_dispatch(1, 1, 2),
                                                     task_id=1, worker_id=4, attempt_num=1))
        w.recv()
        w.send_result(1, 1, 3)
        w.recv()

        self.assertTrue(wait_until(lambda: len(self.events) >= 5))
        kinds = [(e["direction"], e["msg_type"]) for e in self.events]
        for expected in [("RX", "WORKER_JOIN"), ("TX", "JOIN_ACK"), ("TX", "TASK_DISPATCH"),
                         ("RX", "TASK_RESULT"), ("TX", "ACK_RESULT")]:
            self.assertIn(expected, kinds)
        for e in self.events:
            for key in ("timestamp", "direction", "msg_type", "task_id", "worker_id",
                        "attempt_num", "size", "status"):
                self.assertIn(key, e)


if __name__ == "__main__":
    unittest.main()
