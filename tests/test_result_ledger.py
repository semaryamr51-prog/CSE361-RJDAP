
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
import csv

from common.logger import CsvEventLogger, EVENT_FIELDS, merge_event_logs
from protocol.header import MsgType, ReceiptStatus
from protocol.messages import (
    RESULT_FAILED,
    RESULT_OK,
    decode_message,
    encode_message,
    pack_result,
)
from server.ack_handler import build_ack_packet, receipt_name, should_stop_retrying
from server.result_manager import ResultManager
from server.scheduler import Scheduler, protocol_encoder
from server.task_manager import TaskManager, generate_workload


def result_message(task_id, worker_id, attempt_num, value, status=RESULT_OK):
    packet = encode_message(
        MsgType.TASK_RESULT,
        pack_result(status, value, 120),
        task_id=task_id,
        worker_id=worker_id,
        attempt_num=attempt_num,
    )
    return decode_message(packet)


def one_task():
    tasks = TaskManager(generate_workload(1))
    task = tasks.take_next_pending()
    tasks.mark_in_progress(task.task_id, 1)
    return tasks, task


def test_first_result_accepted_second_is_duplicate():
    tasks, task = one_task()
    ledger = ResultManager(tasks)

    first = ledger.process(result_message(task.task_id, 1, 1, task.expected))
    second = ledger.process(result_message(task.task_id, 1, 1, task.expected))

    assert first.receipt == ReceiptStatus.ACCEPTED
    assert first.newly_completed is True
    assert second.receipt == ReceiptStatus.DUPLICATE
    assert second.newly_completed is False

    stats = ledger.stats()
    assert stats["accepted_results"] == 1
    assert stats["completion_events"] == 1
    assert stats["duplicate_results_dropped"] == 1
    assert ledger.accepted_ids() == [task.task_id]


def test_scheduler_notified_exactly_once_and_next_task_released():
    sent = []
    tasks = TaskManager(generate_workload(3))
    scheduler = Scheduler(tasks, send=lambda w, p: sent.append((w, p)),
                          encode=protocol_encoder())
    for worker_id in (1, 2, 3, 4):
        scheduler.add_worker(worker_id)
    scheduler.dispatch_next()

    task_id = scheduler.status()["in_progress_ids"][0]
    task = tasks.get(task_id)
    ledger = ResultManager(tasks, on_completed=scheduler.mark_completed)

    accepted = ledger.process(result_message(task_id, task.worker_id,
                                             task.attempt_num, task.expected))
    duplicate = ledger.process(result_message(task_id, task.worker_id,
                                              task.attempt_num, task.expected))

    assert accepted.receipt == ReceiptStatus.ACCEPTED
    assert duplicate.receipt == ReceiptStatus.DUPLICATE
    assert scheduler.status()["completed"] == 1
    assert len(sent) == 2
    assert ledger.stats()["completion_events"] == 1


def test_unknown_task_rejected():
    tasks, _ = one_task()
    ledger = ResultManager(tasks)
    decision = ledger.process(result_message(999, 1, 1, 10))
    assert decision.receipt == ReceiptStatus.REJECTED
    assert ledger.stats()["accepted_results"] == 0
    assert ledger.stats()["rejected_results"] == 1


def test_wrong_worker_rejected():
    tasks, task = one_task()
    ledger = ResultManager(tasks)
    decision = ledger.process(result_message(task.task_id, 2, 1, task.expected))
    assert decision.receipt == ReceiptStatus.REJECTED
    assert ledger.stats()["accepted_results"] == 0


def test_failed_result_is_not_registered():
    tasks, task = one_task()
    ledger = ResultManager(tasks)
    decision = ledger.process(result_message(task.task_id, 1, 1, 0, status=RESULT_FAILED))
    assert decision.receipt == ReceiptStatus.REJECTED
    assert ledger.accepted_ids() == []


def test_stale_attempt_rejected_after_reassignment():
    tasks, task = one_task()
    tasks.mark_in_progress(task.task_id, 2)
    ledger = ResultManager(tasks)
    decision = ledger.process(result_message(task.task_id, 1, 1, task.expected))
    assert decision.receipt == ReceiptStatus.STALE_ATTEMPT
    assert ledger.stats()["stale_results"] == 1
    assert ledger.stats()["duplicate_results_dropped"] == 0


def test_wrong_worker_cannot_replay_a_stale_attempt():
    tasks, task = one_task()
    tasks.mark_in_progress(task.task_id, 2)
    ledger = ResultManager(tasks)
    decision = ledger.process(result_message(task.task_id, 2, 1, task.expected))
    assert decision.receipt == ReceiptStatus.REJECTED
    assert ledger.stats()["stale_results"] == 0
    assert ledger.stats()["rejected_results"] == 1


def test_conflicting_value_is_not_counted_as_completion():
    tasks, task = one_task()
    ledger = ResultManager(tasks)
    first = ledger.process(result_message(task.task_id, 1, 1, task.expected))
    conflict = ledger.process(result_message(task.task_id, 1, 1, task.expected + 1))

    assert first.receipt == ReceiptStatus.ACCEPTED
    assert conflict.receipt == ReceiptStatus.CONFLICT
    assert ledger.stats()["accepted_results"] == 1
    assert ledger.stats()["conflicts"] == 1
    assert ledger.get(task.task_id).value == task.expected


def test_incorrect_first_result_is_rejected_and_not_completed():
    tasks = TaskManager(generate_workload(1))
    scheduler = Scheduler(tasks)
    scheduler.add_worker(1)
    scheduler.dispatch_next()
    task_id = scheduler.status()["in_progress_ids"][0]
    task = tasks.get(task_id)

    ledger = ResultManager(tasks, on_completed=scheduler.mark_completed)
    decision = ledger.process(result_message(task_id, task.worker_id,
                                             task.attempt_num, task.expected + 1))

    assert decision.receipt == ReceiptStatus.REJECTED
    assert decision.correct is False
    assert ledger.stats()["accepted_results"] == 0
    assert ledger.stats()["completion_events"] == 0
    assert ledger.stats()["incorrect_results"] == 1
    assert ledger.stats()["accepted_incorrect_results"] == 0
    assert scheduler.status()["completed"] == 0
    assert scheduler.status()["erroneous"] == 0
    assert scheduler.status()["in_progress_ids"] == [task_id]

    retry = ledger.process(result_message(task_id, task.worker_id,
                                          task.attempt_num, task.expected))
    assert retry.receipt == ReceiptStatus.ACCEPTED
    assert ledger.stats()["incorrect_results"] == 1
    assert ledger.stats()["accepted_incorrect_results"] == 0
    assert scheduler.status()["completed"] == 1
    assert scheduler.status()["erroneous"] == 0


def test_handle_result_returns_receipt_status_and_never_raises():
    tasks, task = one_task()
    ledger = ResultManager(tasks)
    receipt = ledger.handle_result(result_message(task.task_id, 1, 1, task.expected))
    assert receipt == ReceiptStatus.ACCEPTED
    assert receipt_name(receipt) == "ACCEPTED"
    assert should_stop_retrying(receipt) is True
    assert ledger.handle_result(object()) == ReceiptStatus.REJECTED


def test_ack_packet_is_valid_and_carries_receipt_status():
    packet = build_ack_packet(7, 2, 1, ReceiptStatus.DUPLICATE, msg_seq=9)
    msg = decode_message(packet)
    assert msg.type == MsgType.ACK_RESULT
    assert msg.header.task_id == 7
    assert msg.header.worker_id == 2
    assert msg.header.attempt_num == 1
    assert msg.header.receipt_status == ReceiptStatus.DUPLICATE
    assert msg.fields == {"acked_task_id": 7, "acked_attempt": 1}
    assert msg.header.msg_seq == 9


def test_logger_writes_shared_schema_and_merges(tmp_path):
    first = tmp_path / "server.csv"
    second = tmp_path / "worker_1.csv"
    merged = tmp_path / "events.csv"

    with CsvEventLogger(str(first), scenario="baseline", run_id="run-1") as log:
        log.event("RX", "TASK_RESULT", "RECEIVED", task_id=1, worker_id=1,
                  attempt_num=1, size=37, timestamp="100.1", verdict="ACCEPTED")
    with CsvEventLogger(str(second), endpoint="worker_1") as log:
        log.event("TX", "TASK_RESULT", "SENT", task_id=1, worker_id=1,
                  attempt_num=1, size=37, timestamp="100.0", scenario="baseline", run_id="run-1")

    count = merge_event_logs([str(first), str(second)], str(merged))
    assert count == 2
    with open(merged, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert list(rows[0].keys()) == EVENT_FIELDS
    assert [r["direction"] for r in rows] == ["TX", "RX"]
    assert rows[0]["endpoint"] == "worker_1"
    assert rows[1]["msg_type"] == "TASK_RESULT"
    assert rows[1]["scenario"] == "baseline"
    assert rows[1]["run_id"] == "run-1"
    assert rows[1]["verdict"] == "ACCEPTED"


def test_unknown_task_does_not_create_completion():
    tasks = TaskManager(generate_workload(2))
    task = tasks.take_next_pending()
    tasks.mark_in_progress(task.task_id, 1)
    ledger = ResultManager(tasks)
    ledger.process(result_message(task.task_id + 999, 1, 1, 1))
    assert ledger.stats()["completion_events"] == 0
    assert ledger.stats()["accepted_results"] == 0


def test_concurrent_malformed_result_counts():
    manager = ResultManager(TaskManager(generate_workload(1)))
    malformed = SimpleNamespace(header=SimpleNamespace(msg_type=MsgType.TASK_RESULT))
    with ThreadPoolExecutor(8) as pool:
        receipts = list(pool.map(manager.handle_result, [None, malformed] * 500))
    assert receipts == [ReceiptStatus.REJECTED] * 1000
    assert manager.stats()["rejected_results"] == 1000
