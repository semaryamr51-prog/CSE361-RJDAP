import pytest

from server.scheduler import Scheduler
from server.task_manager import TaskManager, generate_workload


def make_scheduler(count):
    clock = [0.0]
    scheduler = Scheduler(TaskManager(generate_workload(count)),
                          clock=lambda: clock[0],
                          config={"max_outstanding": count})
    scheduler.add_worker(1)
    scheduler.add_worker(2)
    for _ in range(count):
        assert scheduler.dispatch_next()
    return scheduler, clock


def complete(scheduler, clock, task_id, now):
    clock[0] = now
    assert scheduler.mark_completed(task_id, scheduler.tasks.get(task_id).expected)


def test_final_idle_intervals_are_included_and_frozen_at_completion():
    scheduler, clock = make_scheduler(2)
    complete(scheduler, clock, 1, 1.0)
    clock[0] = 2.0
    assert scheduler.status()["worker_idle_time_ms"] == pytest.approx(1000.0)
    complete(scheduler, clock, 2, 3.0)
    assert scheduler.status()["worker_idle_time_ms"] == pytest.approx(2000.0)
    clock[0] = 100.0
    assert scheduler.status()["worker_idle_time_ms"] == pytest.approx(2000.0)


def test_worker_with_another_inflight_task_is_still_busy():
    scheduler, clock = make_scheduler(4)
    complete(scheduler, clock, 1, 1.0)
    complete(scheduler, clock, 2, 2.0)
    assert scheduler.status()["worker_idle_time_ms"] == 0.0
    complete(scheduler, clock, 3, 3.0)
    complete(scheduler, clock, 4, 4.0)
    assert scheduler.status()["worker_idle_time_ms"] == pytest.approx(1000.0)


def test_offline_workers_stop_accruing_idle_time():
    scheduler, clock = make_scheduler(2)
    complete(scheduler, clock, 1, 1.0)
    clock[0] = 2.0
    assert scheduler.worker_offline(1) == 0
    complete(scheduler, clock, 2, 4.0)
    assert scheduler.status()["worker_idle_time_ms"] == pytest.approx(1000.0)


def test_idle_starts_at_workload_dispatch_instead_of_worker_registration():
    clock = [0.0]
    scheduler = Scheduler(TaskManager(generate_workload(1)), clock=lambda: clock[0])
    scheduler.add_worker(1)
    scheduler.add_worker(2)
    clock[0] = 20.0
    assert scheduler.dispatch_next()
    complete(scheduler, clock, 1, 21.0)
    assert scheduler.status()["worker_idle_time_ms"] == pytest.approx(1000.0)
