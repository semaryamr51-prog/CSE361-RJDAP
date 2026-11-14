"""Member 4 - Phase 1 scheduler/task-registry tests.

These tests are transport-free: a fake ``send`` collects packets and the real
Member 1 codec builds them, so the wire contract is exercised end to end.
"""
import pytest

from protocol.header import MsgType
from protocol.messages import OP_SUM_RANGE, decode_message, encode_message
from server.scheduler import Scheduler, protocol_encoder
from server.task_manager import (TaskManager, decode_task_payload,
                                 compute_expected, generate_workload)


def test_workload_unique_and_deterministic():
    a, b = generate_workload(), generate_workload()
    assert len(a) == 1000 and len({t.task_id for t in a}) == 1000
    assert [(t.start, t.end) for t in a] == [(t.start, t.end) for t in b]


def test_expected_matches_bruteforce_and_payload_roundtrip():
    for t in generate_workload(20):
        op, s, e = decode_task_payload(t.encode_payload())
        assert op == OP_SUM_RANGE and (s, e) == (t.start, t.end)
        assert t.expected == sum(range(s, e + 1))
    # Member 1's frozen TASK_DISPATCH body is "!BQQQ" = 25 bytes.
    assert len(generate_workload(1)[0].encode_payload()) == 25


def test_payload_matches_member1_wire_contract():
    t = generate_workload(1)[0]
    packet = encode_message(MsgType.TASK_DISPATCH, t.encode_payload(),
                            task_id=t.task_id, worker_id=1, attempt_num=1)
    msg = decode_message(packet)
    assert msg.fields == {"op": OP_SUM_RANGE, "arg1": t.start,
                          "arg2": t.end, "arg3": 0}


def make_sched(n=1000):
    sent = []
    s = Scheduler(TaskManager(generate_workload(n)),
                  send=lambda w, pkt: sent.append((w, pkt)),
                  encode=protocol_encoder())
    for w in (1, 2, 3, 4):
        s.add_worker(w)
    return s, sent


def run_all(s):
    """Fake perfect workers: answer each dispatch, one outstanding at a time."""
    assert s.dispatch_next()
    while not s.finished.is_set():
        (tid,) = [t for t in s.tasks.in_progress_ids()]
        t = s.tasks.get(tid)
        assert s.mark_completed(tid, compute_expected(t.op_type, t.start, t.end))


def test_baseline_1000_sequential_all_workers_used():
    s, sent = make_sched()
    run_all(s)
    st = s.status()
    assert st["completed_unique_ids"] == 1000 and st["completed"] == 1000
    assert st["queue_exhausted"] and st["finished"]
    assert st["in_progress_ids"] == [] and st["active"] == 0
    assert st["erroneous"] == 0 and st["dispatched"] == 1000
    assert st["workers_used"] == [1, 2, 3, 4]
    assert all(v == 250 for v in st["per_worker_completions"].values())
    assert len(sent) == 1000
    for i in range(1, 1001):
        t = s.tasks.get(i)
        assert t is not None and t.done_count == 1 and t.dispatch_count == 1

    # The packets really are valid FleetPulse TASK_DISPATCH datagrams.
    worker, packet = sent[0]
    msg = decode_message(packet)
    assert msg.type == MsgType.TASK_DISPATCH
    assert msg.header.worker_id == worker and msg.header.attempt_num == 1


def test_only_one_outstanding_task():
    s, sent = make_sched(10)
    assert s.dispatch_next()
    assert not s.dispatch_next()          # blocked until completion
    assert len(s.tasks.in_progress_ids()) == 1


def test_duplicate_completion_ignored_and_done_never_redispatched():
    s, _ = make_sched(5)
    s.dispatch_next()
    t = s.tasks.get(1)
    assert t is not None
    assert s.mark_completed(1, t.expected) is True
    assert s.mark_completed(1, t.expected) is False   # repeat: no effect
    assert s.tasks.counters()["completed"] == 1
    with pytest.raises(RuntimeError):
        s.tasks.mark_in_progress(1, 2)


def test_wrong_result_counted_erroneous():
    s, _ = make_sched(3)
    s.dispatch_next()
    s.mark_completed(1, 12345)
    assert s.status()["erroneous"] == 1


def test_no_dispatch_without_workers():
    s = Scheduler(TaskManager(generate_workload(3)))
    assert s.next_dispatch() is None
