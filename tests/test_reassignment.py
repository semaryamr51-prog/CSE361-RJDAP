from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from protocol.header import MsgType, ReceiptStatus
from protocol.messages import decode_message
from server.phase2 import check_worker_liveness, wire_phase2
from server.reassignment import (
    RtoEstimator,
    SchedulerTimer,
    TimeoutConfig,
    ReassignmentManager,
)
from server.scheduler import Scheduler, protocol_encoder
from server.task_manager import FAILED, TaskManager, TaskState, generate_workload


def make_scheduler(count=4, now=None, **config):
    clock_values = [0.0] if now is None else [now]
    sent = []

    def send(worker, packet):
        sent.append((worker, packet))
        return True

    tasks = TaskManager(generate_workload(count))
    scheduler = Scheduler(
        tasks,
        send=send,
        encode=protocol_encoder(),
        clock=lambda: clock_values[0],
        config=config,
    )
    for worker in (1, 2, 3, 4):
        scheduler.add_worker(worker)
    return scheduler, sent, clock_values


def test_timeout_config_from_dict_and_round_trip():
    cfg = TimeoutConfig.from_dict({
        "initial_timeout_s": 0.5,
        "max_attempts": 3,
        "adaptive": False,
        "max_outstanding": 2,
    })
    assert cfg.initial_timeout_s == 0.5
    assert cfg.max_attempts == 3
    assert cfg.adaptive is False
    assert cfg.max_outstanding == 2
    assert TimeoutConfig.from_dict(cfg.to_dict()).to_dict() == cfg.to_dict()


def test_rto_uses_srtt_rttvar_and_exponential_backoff():
    cfg = TimeoutConfig(initial_timeout_s=1.0, min_timeout_s=0.25,
                        max_timeout_s=8.0, alpha=0.125, beta=0.25,
                        k=4.0, backoff=2.0)
    est = RtoEstimator(cfg)
    assert est.rto(1) == 1.0
    est.sample(1.0)
    assert est.srtt == pytest.approx(1.0)
    assert est.rttvar == pytest.approx(0.5)
    assert est.rto(1) == pytest.approx(3.0)
    assert est.rto(2) == pytest.approx(6.0)
    assert est.rto(5) == pytest.approx(8.0)


def test_reassignment_manager_counts_unique_tasks_sent_to_new_worker():
    mgr = ReassignmentManager(TimeoutConfig())
    mgr.track(1, 1, 1, 0.0)
    mgr.track(2, 1, 1, 0.0)
    assert mgr.note_redispatch(1, 1, 2) is True
    assert mgr.note_redispatch(1, 1, 3) is True
    assert mgr.note_redispatch(2, 1, 1) is False
    assert mgr.reassigned_task_count == 1
    assert mgr.reassignment_dispatches == 3


def test_timed_out_task_is_requeued_and_sent_to_a_different_worker():
    scheduler, sent, clock = make_scheduler(4)
    assert scheduler.dispatch_next() is True
    first_worker, first_packet = sent[-1]
    assert first_worker == 1
    assert decode_message(first_packet).header.attempt_num == 1

    clock[0] = 2.0
    assert scheduler.check_timeouts() == 1
    second_worker, second_packet = sent[-1]
    assert second_worker != first_worker
    assert second_worker in (2, 3, 4)
    assert decode_message(second_packet).header.task_id == 1
    assert decode_message(second_packet).header.attempt_num == 2
    task = scheduler.tasks.get(1)
    assert task.state == TaskState.IN_PROGRESS
    assert task.reassigned is True
    assert task.requeue_reason is None
    assert task.timeouts == 1
    assert scheduler.reassignment.reassigned_task_count == 1


def test_worker_offline_requeues_only_that_workers_inflight():
    scheduler, sent, clock = make_scheduler(4, max_outstanding=2)
    assert scheduler.dispatch_next() is True
    assert scheduler.dispatch_next() is True
    assert len(scheduler.reassignment.inflight) == 2
    assert scheduler.reassignment.inflight[1].worker_id == 1
    assert scheduler.reassignment.inflight[2].worker_id == 2

    assert scheduler.worker_offline(1) == 1
    task1 = scheduler.tasks.get(1)
    task2 = scheduler.tasks.get(2)
    assert task1.worker_id != 1
    assert task1.worker_id in (2, 3, 4)
    assert task1.attempt_num == 2
    assert task1.reassigned is True
    assert task2.worker_id == 2
    assert task2.attempt_num == 1
    assert task2.reassigned is False
    assert scheduler.reassignment.offline_requeues == 1


def test_task_fails_after_max_attempts_and_is_not_redispatched():
    scheduler, sent, clock = make_scheduler(4, max_attempts=2)
    assert scheduler.dispatch_next() is True
    clock[0] = 2.0
    assert scheduler.check_timeouts() == 1
    assert scheduler.tasks.get(1).attempt_num == 2
    clock[0] = 4.0
    assert scheduler.check_timeouts() == 1
    assert scheduler.tasks.get(1).state == FAILED
    task_one_packets = [decode_message(p).header.task_id for _, p in sent].count(1)
    assert task_one_packets == 2
    assert scheduler.dispatch_next() is False
    assert scheduler.status()["failed"] == 1


def test_send_failure_requeues_and_redispatch_uses_next_attempt():
    attempts = {"n": 0}
    sent = []

    def send(worker, packet):
        attempts["n"] += 1
        sent.append((worker, packet))
        return attempts["n"] != 1

    scheduler = Scheduler(
        TaskManager(generate_workload(3)),
        send=send,
        encode=protocol_encoder(),
        clock=lambda: 0.0,
    )
    for worker in (1, 2):
        scheduler.add_worker(worker)

    assert scheduler.dispatch_next() is True
    assert len(sent) == 1
    assert scheduler.tasks.get(1).state == TaskState.PENDING
    assert scheduler.reassignment.inflight == {}

    assert scheduler.check_timeouts() == 0
    assert len(sent) == 2
    assert decode_message(sent[-1][1]).header.task_id == 1
    assert decode_message(sent[-1][1]).header.attempt_num == 2


def test_completion_releases_inflight_and_samples_rtt_only_first_attempt():
    scheduler, sent, clock = make_scheduler(4)
    task = scheduler.tasks.get(1)
    assert scheduler.dispatch_next() is True
    clock[0] = 0.5
    assert scheduler.mark_completed(1, task.expected, worker_id=1, attempt_num=1) is True
    assert scheduler.reassignment.estimator.srtt == pytest.approx(0.5)
    assert not scheduler.mark_completed(1, task.expected, worker_id=1, attempt_num=1)
    assert not scheduler.mark_completed(1, task.expected)
    assert scheduler.reassignment.late_old_attempt_accepted == 0
    assert scheduler.reassignment.estimator.srtt == pytest.approx(0.5)
    assert sum(scheduler.per_worker_completions.values()) == 1
    assert 2 in scheduler.reassignment.inflight

    clock[0] = 1.0
    assert scheduler.reassignment.inflight[2].task_id == 2
    clock[0] = 2.0
    assert scheduler.check_timeouts() == 1
    redispatch_worker = scheduler.tasks.get(2).worker_id
    clock[0] = 2.5
    assert scheduler.mark_completed(2, scheduler.tasks.get(2).expected,
                                    worker_id=redispatch_worker, attempt_num=2) is True
    assert scheduler.reassignment.estimator.srtt == pytest.approx(0.5)
    assert 1 not in scheduler.reassignment.inflight
    assert 2 not in scheduler.reassignment.inflight


def test_mark_completed_optional_attempt_is_backward_compatible():
    scheduler, _, clock = make_scheduler(2)
    task = scheduler.tasks.get(1)
    assert scheduler.dispatch_next() is True
    assert scheduler.mark_completed(1, task.expected) is True
    assert scheduler.tasks.get(1).state == TaskState.DONE
    assert scheduler.record_completion(1, task.expected) is False


def test_phase2_wiring_installs_server_hooks():
    class FakeServer:
        def __init__(self):
            self.join_listeners = []
            self.tick_listeners = []
            self.handlers = {}
            self.result_handler = None

        def add_join_listener(self, fn):
            self.join_listeners.append(fn)

        def add_tick_listener(self, fn):
            self.tick_listeners.append(fn)

        def set_handler(self, msg_type, fn):
            self.handlers[int(msg_type)] = fn

        def set_result_handler(self, fn):
            self.result_handler = fn

    server = FakeServer()
    scheduler, _, _ = make_scheduler(2)
    ledger = object()
    wire_phase2(server, scheduler, ledger)
    assert server.join_listeners == [scheduler.add_worker]
    assert len(server.tick_listeners) == 1
    assert MsgType.HEARTBEAT in server.handlers
    assert server.result_handler is ledger


def test_heartbeat_monitor_marks_offline_worker_and_requeues():
    scheduler, sent, clock = make_scheduler(4)
    from server.worker_registry import ACTIVE, OFFLINE, WorkerRegistry

    registry = WorkerRegistry()
    registry.register(1, ("127.0.0.1", 50001), listen_port=50001, now=0.0, mono=0.0)
    registry.set_status(1, ACTIVE)
    info = registry.get(1)
    info.last_seen = 0.0

    assert scheduler.dispatch_next() is True
    assert scheduler.reassignment.inflight[1].worker_id == 1
    clock[0] = 2.0
    check_worker_liveness(registry, scheduler, heartbeat_timeout_s=1.0)
    assert registry.get(1).status == OFFLINE
    task = scheduler.tasks.get(1)
    assert task.state == TaskState.IN_PROGRESS
    assert task.worker_id != 1
    assert task.attempt_num == 2
    assert any(worker != 1 for worker, _ in sent)


def test_failed_redispatch_is_not_counted_until_send_succeeds():
    sends = []
    results = [True, False, True]

    def send(worker, packet):
        sends.append((worker, packet))
        return results[len(sends) - 1]

    clock_value = [0.0]
    scheduler = Scheduler(
        TaskManager(generate_workload(4)),
        send=send,
        encode=protocol_encoder(),
        clock=lambda: clock_value[0],
    )
    for worker in (1, 2, 3, 4):
        scheduler.add_worker(worker)

    assert scheduler.dispatch_next() is True
    clock_value[0] = 2.0
    assert scheduler.check_timeouts() == 1
    task = scheduler.tasks.get(1)
    assert task.attempt_num == 2
    assert scheduler.reassignment.reassigned_task_count == 0
    assert scheduler.reassignment.reassignment_dispatches == 0
    assert task.reassigned is False


def test_liveness_uses_monotonic_clock_with_controlled_clocks(monkeypatch):
    import time

    from server.worker_registry import ACCEPTED, ACTIVE, WorkerRegistry

    monkeypatch.setattr(time, "time", lambda: 1_000_000.0)
    monkeypatch.setattr(time, "monotonic", lambda: 5.0)

    registry = WorkerRegistry()
    status, _ = registry.register(1, ("127.0.0.1", 50001), listen_port=50001)
    assert status == ACCEPTED
    registry.set_status(1, ACTIVE)

    class FakeScheduler:
        def __init__(self):
            self.offline = []
            self._clock = lambda: 7.0

        def worker_offline(self, worker_id, last_heartbeat=None):
            self.offline.append((worker_id, last_heartbeat))
            return 0

    scheduler = FakeScheduler()
    offline = check_worker_liveness(registry, scheduler, heartbeat_timeout_s=1.0)
    assert offline == [1]
    assert scheduler.offline == [(1, 7.0)]


@pytest.mark.parametrize("success", [True, False])
def test_pending_timeout_send_cannot_consume_offline_retry(success):
    scheduler, _, clock = make_scheduler(1)
    scheduler.worker_offline(4)
    scheduler.worker_offline(3)
    scheduler.dispatch_next()
    scheduler.add_worker(3)
    entered, resume = Event(), Event()
    newer, finish = Event(), Event()

    def send(worker, packet):
        if decode_message(packet).header.attempt_num == 2:
            entered.set()
            assert resume.wait(3)
            return success
        newer.set()
        assert finish.wait(3)
        return True

    scheduler._send = send
    clock[0] = 2
    task = scheduler.tasks.get(1)
    with ThreadPoolExecutor(2) as pool:
        timeout = pool.submit(scheduler.check_timeouts)
        assert entered.wait(2)
        offline = pool.submit(scheduler.worker_offline, task.worker_id)
        assert newer.wait(2)
        resume.set()
        assert timeout.result(2) == 1
        assert task.requeue_reason == "worker_offline"
        assert set(scheduler._retry_contexts) == {(1, 3)}
        assert scheduler.mark_completed(1, task.expected, task.worker_id, 3)
        finish.set()
        assert offline.result(2) == 1
    assert not scheduler._retry_contexts
    assert task.reassigned and task.done_count == 1
    assert scheduler.status()["reassignment_dispatches"] == 1 + success


@pytest.mark.parametrize("workers", [(1, 2, 2), (1, 2, 3), (1, 1, 1)])
def test_reassignment_history(workers):
    scheduler, _, clock = make_scheduler(1)
    for wid in (2, 3, 4):
        scheduler.worker_offline(wid)
    scheduler.dispatch_next()
    for old, new in zip(workers, workers[1:]):
        if old != new:
            scheduler.add_worker(new)
            scheduler.worker_offline(old)
        else:
            clock[0] += 10
            scheduler.check_timeouts()
    task = scheduler.tasks.get(1)
    assert tuple(task.prev_workers) == workers
    status = scheduler.status()
    changes = len(set(workers)) - 1
    assert task.reassigned == bool(changes) == status["reassigned_task_count"]
    assert status["reassignment_dispatches"] == changes
    assert status["retried_same_worker"] == 2 - changes


def test_only_accepted_issued_late_attempt_counts():
    scheduler, _, clock = make_scheduler(1)
    scheduler.dispatch_next()
    task = scheduler.tasks.get(1)
    clock[0] = 2
    scheduler.check_timeouts()
    assert not scheduler.mark_completed(99, task.expected, 1, 1)
    assert not scheduler.mark_completed(1, task.expected, 1, 3)
    assert not scheduler.mark_completed(1, task.expected, 2, 1)
    assert scheduler.mark_completed(1, task.expected, 1, 1)
    assert not scheduler.mark_completed(1, task.expected, 1, 1)
    assert not scheduler.mark_completed(1, task.expected)
    assert scheduler.reassignment.late_old_attempt_accepted == 1
    assert scheduler.reassignment.estimator.srtt is None
    assert task.done_count == sum(scheduler.per_worker_completions.values()) == 1
