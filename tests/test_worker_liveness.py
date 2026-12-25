import os
import socket
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from experiments.demos.heartbeat_worker import HeartbeatWorker
from protocol.header import MsgType, ReceiptStatus
from protocol.messages import JOIN_OK, decode_message, encode_message, pack_heartbeat
from server import worker_registry as wr
from server.heartbeat_monitor import HeartbeatMonitor, TransitionLog
from server.server import RJDAPServer
from tests.test_server_registration import FakeWorker, wait_until


class LiveWorker(FakeWorker):
    def recv_type(self, msg_type, timeout=2.0):
        end = time.time() + timeout
        while time.time() < end:
            try:
                msg = self.recv(timeout=max(0.05, end - time.time()))
            except socket.timeout:
                break
            if msg.type == msg_type:
                return msg
        raise AssertionError("no %s received" % msg_type.name)


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t

    def advance(self, seconds):
        self.t += seconds


class TestMonitorLogic(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.reg = wr.WorkerRegistry()
        self.mon = HeartbeatMonitor(self.reg, interval_ms=500, suspect_misses=3,
                                    offline_misses=6, clock=self.clock)
        self.offline = []
        self.mon.add_offline_listener(self.offline.append)
        for wid in (1, 2, 3, 4):
            self.reg.register(wid, ("127.0.0.1", 5000 + wid), mono=self.clock())
            self.reg.touch(wid, mono=self.clock())

    def beat(self, *wids):
        for wid in wids:
            self.reg.touch(wid, mono=self.clock())

    def test_thresholds(self):
        self.assertAlmostEqual(self.mon.suspect_after, 1.5)
        self.assertAlmostEqual(self.mon.offline_after, 3.0)

    def test_steady_heartbeats_keep_everyone_active(self):
        for _ in range(40):
            self.clock.advance(0.5)
            self.beat(1, 2, 3, 4)
            self.mon.check()
        self.assertEqual(self.reg.available_ids(), [1, 2, 3, 4])
        self.assertEqual(self.offline, [])

    def test_one_lost_heartbeat_does_not_change_state(self):
        self.clock.advance(1.0)
        self.mon.check()
        self.assertEqual(self.reg.status_of(1), wr.ACTIVE)

    def test_suspect_then_recovers(self):
        self.clock.advance(1.6)
        self.mon.check()
        self.assertEqual(self.reg.status_of(1), wr.SUSPECT)
        self.beat(1)
        self.assertEqual(self.reg.status_of(1), wr.ACTIVE)
        self.assertEqual(self.offline, [])
        self.assertEqual(self.mon.stats["recoveries"], 1)

    def test_silent_worker_goes_offline_once(self):
        for _ in range(20):
            self.clock.advance(0.25)
            self.beat(2, 3, 4)
            self.mon.check()
        self.assertEqual(self.reg.status_of(1), wr.OFFLINE)
        self.assertEqual(self.offline, [1])
        self.assertEqual(self.reg.available_ids(), [2, 3, 4])
        reasons = [(r["old_status"], r["new_status"]) for r in self.mon.transition_log.rows
                   if r["worker_id"] == 1]
        self.assertIn(("ACTIVE", "SUSPECT"), reasons)
        self.assertIn(("SUSPECT", "OFFLINE"), reasons)
        self.assertTrue(self.reg.get(1).offline_reason.startswith("timeout"))

    def test_offline_notification_only_once_with_concurrent_checks(self):
        self.clock.advance(3.5)
        self.beat(2, 3, 4)
        threads = [threading.Thread(target=self.mon.check) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(self.offline, [1])
        self.assertEqual(self.mon.stats["offline_events"], 1)

    def test_big_gap_goes_straight_to_offline(self):
        self.clock.advance(10)
        self.mon.check()
        self.assertEqual(sorted(self.offline), [1, 2, 3, 4])

    def test_packet_between_read_and_mark_wins(self):
        self.clock.advance(3.5)
        heard = self.reg.get(1).last_heard
        self.beat(1)
        self.assertFalse(self.reg.mark_offline(1, "timeout", if_heard_at=heard))
        self.assertEqual(self.reg.status_of(1), wr.ACTIVE)

    def test_offline_worker_packets_do_not_revive_it(self):
        self.clock.advance(4)
        self.mon.check()
        self.reg.touch(1, mono=self.clock())
        self.assertEqual(self.reg.status_of(1), wr.OFFLINE)

    def test_rejoin_after_offline_then_can_fail_again(self):
        self.clock.advance(4)
        self.beat(2, 3, 4)
        self.mon.check()
        status, _ = self.reg.register(1, ("127.0.0.1", 7001), mono=self.clock())
        self.assertEqual(status, wr.REJOINED)
        self.assertEqual(self.reg.status_of(1), wr.REGISTERED)
        self.clock.advance(4)
        self.beat(2, 3, 4)
        self.mon.check()
        self.assertEqual(self.offline, [1, 1])

    def test_listener_crash_does_not_break_monitor(self):
        self.mon.add_offline_listener(lambda wid: 1 / 0)
        self.clock.advance(4)
        self.beat(2, 3, 4)
        self.mon.check()
        self.assertEqual(self.offline, [1])

    def test_registered_but_never_heard_goes_offline(self):
        self.reg.register(9, ("127.0.0.1", 6009), mono=self.clock())
        self.clock.advance(3.1)
        self.beat(1, 2, 3, 4)
        self.mon.check()
        self.assertEqual(self.offline, [9])

    def test_bad_config_rejected(self):
        with self.assertRaises(ValueError):
            HeartbeatMonitor(self.reg, suspect_misses=6, offline_misses=3)
        with self.assertRaises(ValueError):
            HeartbeatMonitor(self.reg, interval_ms=0)


def heartbeat_msg(wid, uptime_ms, task_id=0, attempt_num=0):
    return decode_message(encode_message(MsgType.HEARTBEAT, pack_heartbeat(uptime_ms, 0),
                                         worker_id=wid, task_id=task_id,
                                         attempt_num=attempt_num))


class TestHeartbeatValidationOrder(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.reg = wr.WorkerRegistry()
        self.mon = HeartbeatMonitor(self.reg, interval_ms=500, clock=self.clock)
        self.offline = []
        self.events = []
        self.mon.add_offline_listener(self.offline.append)
        self.mon.add_offline_event_listener(self.events.append)
        self.reg.register(1, ("127.0.0.1", 5001), mono=self.clock())
        self.addr = ("127.0.0.1", 5001)

    def test_fast_restart_requires_fresh_join_and_matching_endpoint(self):
        self.mon.on_heartbeat(heartbeat_msg(1, 3000), self.addr)
        self.clock.advance(1)
        for uptime in (3000, 200, 200):
            self.mon.on_heartbeat(heartbeat_msg(1, uptime), self.addr)
        self.assertEqual(self.reg.get(1).heartbeats, 1)
        other = ("127.0.0.1", 5002)
        self.assertEqual(self.reg.register(1, other)[0], wr.ID_IN_USE)
        self.reg.register(1, self.addr, mono=self.clock())
        self.clock.advance(0.2)
        self.mon.on_heartbeat(heartbeat_msg(1, 200), other)
        self.assertEqual(self.reg.get(1).heartbeats, 1)
        self.mon.on_heartbeat(heartbeat_msg(1, 200), self.addr)
        self.assertEqual(self.mon.stats["restarted"], 1)
        heard = self.clock()
        for _ in range(4):
            self.clock.advance(0.8)
            self.mon.on_heartbeat(heartbeat_msg(1, 200), self.addr)
            self.mon.check()
        self.assertEqual(self.reg.status_of(1), wr.OFFLINE)
        self.assertEqual(self.reg.get(1).last_heard, heard)
        self.assertEqual(self.reg.register(1, other, mono=self.clock())[0], wr.REJOINED)
        self.mon.on_heartbeat(heartbeat_msg(1, 4000), self.addr)
        self.mon.on_heartbeat(heartbeat_msg(1, 10), other)
        self.assertEqual(self.reg.get(1).last_uptime_ms, 10)

    def test_timeout_snapshot_cannot_override_validated_heartbeat(self):
        heard = self.reg.get(1).last_heard
        entered, resume = threading.Event(), threading.Event()

        def transition(*args):
            entered.set()
            resume.wait(2)

        self.reg.add_transition_listener(transition)
        self.clock.advance(1)
        thread = threading.Thread(target=self.mon.on_heartbeat,
                                  args=(heartbeat_msg(1, 1000), self.addr))
        thread.start()
        try:
            self.assertTrue(entered.wait(1))
            info = self.reg.get(1)
            self.assertEqual(info.last_heard, info.last_heartbeat)
            self.assertFalse(self.reg.mark_offline(1, "timeout", if_heard_at=heard))
            self.assertTrue(thread.is_alive())
        finally:
            resume.set()
            thread.join(2)
        self.assertEqual(self.reg.status_of(1), wr.ACTIVE)

    def test_valid_heartbeat_refreshes_liveness(self):
        self.clock.advance(1.0)
        self.mon.on_heartbeat(heartbeat_msg(1, 1000), self.addr)
        self.assertEqual(self.reg.get(1).last_heard, self.clock())
        self.assertEqual(self.reg.status_of(1), wr.ACTIVE)

    def test_bad_field_heartbeats_do_not_refresh(self):
        heard = self.reg.get(1).last_heard
        for _ in range(12):
            self.clock.advance(0.25)
            self.mon.on_heartbeat(heartbeat_msg(1, 1000, task_id=7), self.addr)
            self.mon.on_heartbeat(heartbeat_msg(1, 1000, attempt_num=2), self.addr)
            self.assertEqual(self.reg.get(1).last_heard, heard)
            self.mon.check()
        self.assertEqual(self.offline, [1])
        self.assertEqual(self.mon.stats["bad_fields"], 24)

    def test_stale_heartbeat_does_not_refresh(self):
        self.mon.on_heartbeat(heartbeat_msg(1, 5000), self.addr)
        heard = self.reg.get(1).last_heard
        self.clock.advance(1.0)
        self.mon.on_heartbeat(heartbeat_msg(1, 4500), self.addr)
        self.assertEqual(self.reg.get(1).last_heard, heard)
        self.assertEqual(self.mon.stats["stale"], 1)

    def test_offline_event_carries_last_heartbeat_time(self):
        before = time.time()
        self.mon.on_heartbeat(heartbeat_msg(1, 1000), self.addr)
        after = time.time()
        self.clock.advance(3.5)
        self.mon.check()
        self.assertEqual(len(self.events), 1)
        ev = self.events[0]
        self.assertEqual(ev.worker_id, 1)
        self.assertTrue(before <= ev.last_heartbeat <= after)
        self.assertEqual(ev.silent_ms, 3500)
        self.assertTrue(ev.reason.startswith("timeout"))
        self.assertIs(self.mon.offline_events[1], ev)
        row = [r for r in self.mon.transition_log.rows if r["new_status"] == "OFFLINE"][0]
        self.assertNotEqual(row["last_heartbeat"], "")

    def test_offline_event_without_any_heartbeat(self):
        self.clock.advance(3.5)
        self.mon.check()
        self.assertIsNone(self.events[0].last_heartbeat)


class TestHeartbeatPayload(unittest.TestCase):
    def setUp(self):
        self.reg = wr.WorkerRegistry()
        self.reg.register(1, ("127.0.0.1", 5001))

    def test_stale_and_restart_detection(self):
        self.assertEqual(self.reg.note_heartbeat(1, 10_000, 5), wr.HB_OK)
        self.assertEqual(self.reg.note_heartbeat(1, 10_500, 6), wr.HB_OK)
        self.assertEqual(self.reg.note_heartbeat(1, 10_000, 5), wr.HB_STALE)
        self.assertEqual(self.reg.get(1).last_uptime_ms, 10_500)
        self.assertEqual(self.reg.note_heartbeat(1, 200, 0), wr.HB_RESTARTED)
        self.assertEqual(self.reg.note_heartbeat(2, 1, 0), wr.HB_UNKNOWN)
        self.assertEqual(self.reg.get(1).heartbeats, 3)


class LiveServerBase(unittest.TestCase):
    INTERVAL_MS = 200
    BEAT_EVERY = 0.05

    def setUp(self):
        self.events = []
        self.server = RJDAPServer("127.0.0.1", 0, event_logger=self.events.append,
                                  recv_timeout=0.02,
                                  heartbeat_interval_ms=self.INTERVAL_MS).start()
        self.addr = ("127.0.0.1", self.server.port)
        self.monitor = HeartbeatMonitor(self.server.registry, interval_ms=self.INTERVAL_MS,
                                        transition_log=TransitionLog()).attach(self.server)
        self.offline = []
        self.monitor.add_offline_listener(self.offline.append)
        self.monitor.start()
        self.workers = {}
        self.beating = {}
        self._stop = threading.Event()
        self._beat_thread = threading.Thread(target=self._beat_loop, daemon=True)
        self._beat_thread.start()

    def tearDown(self):
        self._stop.set()
        self._beat_thread.join(timeout=1)
        self.server.stop()
        for w in self.workers.values():
            w.close()

    def _beat_loop(self):
        start = time.monotonic()
        while not self._stop.wait(self.BEAT_EVERY):
            for wid, w in list(self.workers.items()):
                if self.beating.get(wid):
                    try:
                        w.send(MsgType.HEARTBEAT,
                               pack_heartbeat(int((time.monotonic() - start) * 1000) + 1, 0))
                    except OSError:
                        pass

    def add_workers(self, *wids):
        for wid in wids:
            w = LiveWorker(self.addr, wid)
            self.workers[wid] = w
            self.assertEqual(w.join().fields["status"], JOIN_OK)
            self.beating[wid] = True


class TestLiveness(LiveServerBase):
    def test_demo_worker_joins_and_stops_with_one_heartbeat_thread(self):
        worker = HeartbeatWorker(1, *self.addr)
        stop = threading.Event()
        thread = threading.Thread(target=worker.run, args=(stop,), daemon=True)
        thread.start()
        try:
            self.assertTrue(wait_until(lambda: worker.registered))
            info = self.server.registry.get(1)
            self.assertTrue(wait_until(lambda: info.heartbeats >= 3))
            self.assertTrue(300 <= info.last_uptime_ms <= 1000)
            self.assertEqual(self.monitor.stats["stale"], 0)
            self.assertEqual([t for t in threading.enumerate()
                              if t.name in ("heartbeat", "worker-1-heartbeat")],
                             [worker._heartbeat_thread])
        finally:
            stop.set()
            thread.join(2)
        self.assertFalse(thread.is_alive())
        self.assertFalse(worker._heartbeat_thread.is_alive())

    def test_heartbeats_keep_four_workers_active(self):
        self.add_workers(1, 2, 3, 4)
        time.sleep(2.5)
        self.assertEqual(self.server.registry.available_ids(), [1, 2, 3, 4])
        self.assertEqual(self.offline, [])
        self.assertGreater(self.server.registry.get(1).heartbeats, 10)

    def test_killed_worker_goes_offline_and_others_keep_working(self):
        self.add_workers(1, 2, 3, 4)
        self.server.set_result_handler(lambda m, a: ReceiptStatus.ACCEPTED)
        time.sleep(0.3)
        self.beating[1] = False
        self.workers[1].close()
        self.assertTrue(wait_until(lambda: self.offline == [1], timeout=3))
        time.sleep(0.5)
        self.assertEqual(self.offline, [1])
        self.assertEqual(self.server.registry.available_ids(), [2, 3, 4])

        for wid in (2, 3, 4):
            w = self.workers[wid]
            w.send_result(100 + wid, 1, 42)
            ack = w.recv_type(MsgType.ACK_RESULT)
            self.assertEqual(ack.header.task_id, 100 + wid)
            self.assertEqual(ack.header.receipt_status, ReceiptStatus.ACCEPTED)

        statuses = [e["status"] for e in self.events if e.get("direction") == "STATE"
                    and e.get("worker_id") == 1]
        self.assertTrue(any("->OFFLINE" in s for s in statuses))

    def test_dispatch_to_offline_worker_refused(self):
        self.add_workers(1, 2)
        self.beating[1] = False
        self.assertTrue(wait_until(lambda: self.offline == [1], timeout=3))
        self.assertFalse(self.server.send_to_worker(1, b"x" * 30))

    def test_late_packet_from_offline_worker_is_dropped_and_logged(self):
        self.add_workers(1, 2)
        self.beating[1] = False
        self.assertTrue(wait_until(lambda: self.offline == [1], timeout=3))
        self.workers[1].send(MsgType.HEARTBEAT, pack_heartbeat(99999, 0))
        self.assertTrue(wait_until(lambda: any(e.get("status") == wr.SENDER_OFFLINE
                                               for e in self.events)))
        self.assertEqual(self.server.registry.status_of(1), wr.OFFLINE)

    def test_offline_worker_rejoins(self):
        self.add_workers(1, 2)
        self.beating[1] = False
        self.assertTrue(wait_until(lambda: self.offline == [1], timeout=3))
        joined = []
        self.server.add_join_listener(joined.append)
        self.assertEqual(self.workers[1].join().fields["status"], JOIN_OK)
        self.beating[1] = True
        self.assertEqual(joined, [1])
        time.sleep(0.5)
        self.assertEqual(self.server.registry.status_of(1), wr.ACTIVE)

    def test_repeated_bad_heartbeats_still_go_offline_on_time(self):
        self.add_workers(1, 2)
        self.beating[1] = False
        t0 = time.monotonic()
        stop = threading.Event()

        def spam():
            while not stop.wait(self.INTERVAL_MS / 2000.0):
                self.workers[1].send(MsgType.HEARTBEAT, pack_heartbeat(5, 0), task_id=9)

        t = threading.Thread(target=spam, daemon=True)
        t.start()
        try:
            self.assertTrue(wait_until(lambda: self.offline == [1], timeout=5))
        finally:
            stop.set()
            t.join(timeout=1)
        took = time.monotonic() - t0
        self.assertLess(took, self.monitor.offline_after + 1.0)
        self.assertGreater(self.monitor.stats["bad_fields"], 3)

    def test_heartbeat_with_task_fields_is_flagged(self):
        self.add_workers(1)
        self.workers[1].send(MsgType.HEARTBEAT, pack_heartbeat(5, 0), task_id=7)
        self.assertTrue(wait_until(lambda: self.monitor.stats["bad_fields"] == 1))

    def test_heartbeat_from_unknown_worker_dropped(self):
        stranger = FakeWorker(self.addr, 42)
        try:
            stranger.send(MsgType.HEARTBEAT, pack_heartbeat(5, 0))
            self.assertTrue(wait_until(lambda: any(e.get("status") == wr.SENDER_UNKNOWN
                                                   for e in self.events)))
            self.assertIsNone(self.server.registry.get(42))
        finally:
            stranger.close()

    def test_malformed_heartbeat_does_not_crash(self):
        self.add_workers(1)
        self.workers[1].send(MsgType.HEARTBEAT, b"\x00\x01")
        self.workers[1].send_raw(b"\x00" * 3)
        self.assertTrue(wait_until(lambda: self.server.stats["malformed"] >= 2))
        time.sleep(0.3)
        self.assertEqual(self.server.registry.status_of(1), wr.ACTIVE)


class TestOutboundDelay(unittest.TestCase):
    def test_server_sends_are_delayed(self):
        server = RJDAPServer("127.0.0.1", 0, event_logger=lambda r: None,
                             recv_timeout=0.02, outbound_delay_ms=150).start()
        w = FakeWorker(("127.0.0.1", server.port), 1)
        try:
            t0 = time.monotonic()
            ack = w.join()
            elapsed = time.monotonic() - t0
            self.assertEqual(ack.type, MsgType.JOIN_ACK)
            self.assertGreaterEqual(elapsed, 0.14)
        finally:
            w.close()
            server.stop()


if __name__ == "__main__":
    unittest.main()
