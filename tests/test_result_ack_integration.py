
import socket
import threading
import time

import pytest

pytest.importorskip("server.server")

from client.worker import WorkerClient  # noqa: E402
from protocol.header import MsgType, ReceiptStatus  # noqa: E402
from protocol.messages import (  # noqa: E402
    RESULT_OK,
    decode_message,
    encode_message,
    pack_join,
    pack_result,
)
from server.result_manager import ResultManager  # noqa: E402
from server.scheduler import Scheduler, protocol_encoder  # noqa: E402
from server.server import RJDAPServer  # noqa: E402
from server.task_manager import TaskManager, generate_workload  # noqa: E402


def wait_until(cond, timeout=2.0):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.01)
    return False


class FakeWorker:
    def __init__(self, server_addr, worker_id):
        self.server_addr = server_addr
        self.worker_id = worker_id
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.port = self.sock.getsockname()[1]

    def send(self, msg_type, payload=b"", **header):
        header.setdefault("worker_id", self.worker_id)
        self.sock.sendto(encode_message(msg_type, payload, **header), self.server_addr)

    def recv(self, timeout=2.0):
        self.sock.settimeout(timeout)
        data, _ = self.sock.recvfrom(2048)
        return decode_message(data)

    def join(self):
        self.send(MsgType.WORKER_JOIN, pack_join(self.port))
        return self.recv()

    def send_result(self, task_id, attempt, value):
        self.send(MsgType.TASK_RESULT, pack_result(RESULT_OK, value, 100),
                  task_id=task_id, attempt_num=attempt)

    def close(self):
        self.sock.close()


def test_duplicate_result_gets_duplicate_ack_and_one_completion():
    tasks = TaskManager(generate_workload(1))
    task = tasks.take_next_pending()
    tasks.mark_in_progress(task.task_id, 1)
    completed = []

    server = RJDAPServer("127.0.0.1", 0, event_logger=lambda record: None,
                         recv_timeout=0.05).start()
    worker = FakeWorker(("127.0.0.1", server.port), 1)
    try:
        ledger = ResultManager(tasks, on_completed=lambda tid, value: completed.append(tid) or True)
        server.set_result_handler(ledger.handle_result)
        assert worker.join().fields["status"] == 0

        worker.send_result(task.task_id, 1, task.expected)
        first = worker.recv()
        worker.send_result(task.task_id, 1, task.expected)
        second = worker.recv()

        assert first.type == MsgType.ACK_RESULT
        assert first.header.receipt_status == ReceiptStatus.ACCEPTED
        assert second.header.receipt_status == ReceiptStatus.DUPLICATE
        assert first.fields == {"acked_task_id": task.task_id, "acked_attempt": 1}
        assert second.fields == first.fields
        assert completed == [task.task_id]
        assert ledger.stats()["accepted_results"] == 1
        assert ledger.stats()["duplicate_results_dropped"] == 1
    finally:
        worker.close()
        server.stop()


def test_cached_result_retry_precedes_default_reassignment():
    tasks = TaskManager(generate_workload(2))
    server = RJDAPServer(port=0, event_logger=lambda record: None, recv_timeout=0.025)
    scheduler = Scheduler(tasks, send=server.send_to_worker, encode=protocol_encoder())
    ledger = ResultManager(tasks, on_completed=scheduler.mark_completed)
    server.add_join_listener(scheduler.add_worker)
    server.add_join_listener(lambda _: scheduler.dispatch_next())
    server.add_tick_listener(scheduler.check_timeouts)
    server.set_result_handler(ledger.handle_result)
    receive = server._on_datagram
    dropped = []

    def drop_first_result(data, addr):
        header = decode_message(data).header
        if header.msg_type == MsgType.TASK_RESULT and header.task_id == 2 and not dropped:
            dropped.append(header.attempt_num)
            return
        return receive(data, addr)

    server._on_datagram = drop_first_result
    server.start()
    worker = WorkerClient(1, server_port=server.port)
    stop = threading.Event()
    thread = threading.Thread(target=worker.run, args=(stop,), daemon=True)
    thread.start()
    try:
        assert scheduler.finished.wait(timeout=3)
        assert wait_until(lambda: (2, 1) in worker._acknowledged_results)
        assert dropped == [1]
        assert tasks.get(2).dispatch_count == worker.execution_counts[2] == 1
        assert ledger.get(2).attempt_num == 1
        assert ledger.stats()["completion_events"] == 2
    finally:
        stop.set()
        thread.join(timeout=3)
        server.stop()
