"""result ledger Phase 2 - deduplication/conflict/stale policy tests."""

import unittest

from protocol.header import ReceiptStatus
from protocol.messages import RESULT_FAILED, RESULT_OK, decode_message, encode_message, pack_result
from server.result_manager import ResultManager
from server.scheduler import Scheduler
from server.task_manager import TaskManager, generate_workload


from protocol.header import MsgType


def result_message(task_id, worker_id, attempt_num, value, status=RESULT_OK):
    packet = encode_message(
        MsgType.TASK_RESULT,
        pack_result(status, value, 120),
        task_id=task_id,
        worker_id=worker_id,
        attempt_num=attempt_num,
    )
    return decode_message(packet)


def one_in_progress():
    tasks = TaskManager(generate_workload(1))
    task = tasks.take_next_pending()
    tasks.mark_in_progress(task.task_id, 1)
    return tasks, task


class TestDeduplication(unittest.TestCase):
    def test_duplicate_replay_burst_counts_once(self):
        tasks, task = one_in_progress()
        ledger = ResultManager(tasks)
        msg = result_message(task.task_id, 1, 1, task.expected)
        first = ledger.process(msg)
        decisions = [ledger.process(msg) for _ in range(25)]
        assert first.receipt == ReceiptStatus.ACCEPTED
        assert all(d.receipt == ReceiptStatus.DUPLICATE for d in decisions)
        assert ledger.stats()["accepted_results"] == 1
        assert ledger.stats()["completion_events"] == 1
        assert ledger.stats()["duplicate_results_dropped"] == 25
        assert ledger.get(task.task_id).value == task.expected


    def test_conflicting_payload_preserves_original(self):
        tasks, task = one_in_progress()
        ledger = ResultManager(tasks)
        first = ledger.process(result_message(task.task_id, 1, 1, task.expected))
        conflict = ledger.process(result_message(task.task_id, 1, 1, task.expected + 7))
        assert first.receipt == ReceiptStatus.ACCEPTED
        assert conflict.receipt == ReceiptStatus.CONFLICT
        assert conflict.conflict is True
        assert ledger.get(task.task_id).value == task.expected
        assert ledger.stats()["conflicts"] == 1
        assert ledger.stats()["accepted_results"] == 1
        assert ledger.stats()["duplicate_results_dropped"] == 0


    def test_stale_attempt_after_reassignment(self):
        tasks, task = one_in_progress()

        tasks.mark_in_progress(task.task_id, 2)
        ledger = ResultManager(tasks)
        stale = ledger.process(result_message(task.task_id, 1, 1, task.expected))
        assert stale.receipt == ReceiptStatus.STALE_ATTEMPT
        assert stale.stale is True
        assert ledger.stats()["stale_results"] == 1
        assert ledger.stats()["accepted_results"] == 0
        assert ledger.stats()["duplicate_results_dropped"] == 0


    def test_wrong_worker_rejected_and_logged(self):
        events = []
        tasks, task = one_in_progress()
        ledger = ResultManager(tasks, logger=events.append, scenario="loss", run_id="r1")
        decision = ledger.process(result_message(task.task_id, 99, 1, task.expected))
        assert decision.receipt == ReceiptStatus.REJECTED
        assert ledger.stats()["rejected_results"] == 1
        assert any(e.get("verdict") == "REJECTED" and e.get("scenario") == "loss" for e in events)


    def test_unknown_task_rejected(self):
        tasks, task = one_in_progress()
        ledger = ResultManager(tasks)
        decision = ledger.process(result_message(task.task_id + 999, 1, 1, 0))
        assert decision.receipt == ReceiptStatus.REJECTED
        assert ledger.stats()["accepted_results"] == 0


    def test_failed_result_not_registered_but_valid_retry_can_be(self):
        tasks, task = one_in_progress()
        scheduler = Scheduler(tasks)
        scheduler.add_worker(1)
        scheduler.dispatch_next()
        ledger = ResultManager(tasks, on_completed=scheduler.mark_completed)
        failed = ledger.process(result_message(task.task_id, task.worker_id, task.attempt_num, 0, status=RESULT_FAILED))
        ok = ledger.process(result_message(task.task_id, task.worker_id, task.attempt_num, task.expected))
        assert failed.receipt == ReceiptStatus.REJECTED
        assert ok.receipt == ReceiptStatus.ACCEPTED
        assert scheduler.status()["completed"] == 1
        assert ledger.stats()["completion_events"] == 1

    def test_wrong_worker_replay_after_completion_is_rejected(self):
        tasks, task = one_in_progress()
        scheduler = Scheduler(tasks)
        ledger = ResultManager(tasks, on_completed=scheduler.mark_completed)

        first = ledger.process(result_message(task.task_id, 1, 1, task.expected))
        replay = ledger.process(result_message(task.task_id, 2, 1, task.expected))

        assert first.receipt == ReceiptStatus.ACCEPTED
        assert replay.receipt == ReceiptStatus.REJECTED
        assert replay.reason == ("Worker_ID 2 does not match worker 1 for issued "
                                 "attempt 1")
        assert ledger.get(task.task_id).value == task.expected
        assert ledger.stats()["duplicate_results_dropped"] == 0
        assert ledger.stats()["rejected_results"] == 1

    def test_future_attempt_replay_after_completion_is_rejected(self):
        tasks, task = one_in_progress()
        scheduler = Scheduler(tasks)
        ledger = ResultManager(tasks, on_completed=scheduler.mark_completed)

        first = ledger.process(result_message(task.task_id, 1, 1, task.expected))
        future = ledger.process(result_message(task.task_id, 1, 2, task.expected))

        assert first.receipt == ReceiptStatus.ACCEPTED
        assert future.receipt == ReceiptStatus.REJECTED
        assert future.reason == "Attempt_Num 2 was never issued"
        assert ledger.get(task.task_id).value == task.expected
        assert ledger.stats()["duplicate_results_dropped"] == 0


if __name__ == '__main__':
    unittest.main()
