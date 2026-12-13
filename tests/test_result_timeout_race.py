import threading

from protocol.header import MsgType, ReceiptStatus
from protocol.messages import RESULT_OK, decode_message, encode_message, pack_result
from server.duplicate_detector import DuplicateDetector
from server.result_manager import ResultManager
from server.scheduler import Scheduler
from server.task_manager import TaskManager, generate_workload


def test_reassignment_cannot_change_attempt_between_validation_and_completion():
    clock = [0.0]
    tasks = TaskManager(generate_workload(1))
    scheduler = Scheduler(tasks, clock=lambda: clock[0])
    scheduler.add_worker(1)
    scheduler.add_worker(2)
    assert scheduler.dispatch_next()
    task = tasks.get(1)
    message = decode_message(encode_message(
        MsgType.TASK_RESULT, pack_result(RESULT_OK, task.expected, 1),
        task_id=1, worker_id=1, attempt_num=1))
    validated = threading.Event()
    release_validation = threading.Event()
    timeout_started = threading.Event()
    timeout_finished = threading.Event()
    decisions = []

    class PausingDetector(DuplicateDetector):
        def classify(self, **kwargs):
            decision = super().classify(**kwargs)
            validated.set()
            assert release_validation.wait(2.0)
            return decision

    ledger = ResultManager(tasks, on_completed=scheduler.mark_completed,
                           detector=PausingDetector())

    def expire_tasks():
        timeout_started.set()
        scheduler.check_timeouts()
        timeout_finished.set()

    result_thread = threading.Thread(target=lambda: decisions.append(ledger.process(message)))
    timeout_thread = threading.Thread(target=expire_tasks)
    try:
        result_thread.start()
        assert validated.wait(2.0)
        clock[0] = 2.0
        timeout_thread.start()
        assert timeout_started.wait(2.0)
        # The timeout is due, but validation still owns the transaction lock.
        assert not timeout_finished.wait(0.1)
    finally:
        release_validation.set()
        result_thread.join(timeout=2.0)
        if timeout_thread.ident is not None:
            timeout_thread.join(timeout=2.0)

    assert not result_thread.is_alive() and not timeout_thread.is_alive()
    assert decisions[0].receipt == ReceiptStatus.ACCEPTED
    assert task.attempt_num == 1
    assert task.done_by_worker == ledger.get(1).worker_id == 1
    assert task.done_count == ledger.stats()["completion_events"] == 1
    assert scheduler.status()["timeouts"] == 0
