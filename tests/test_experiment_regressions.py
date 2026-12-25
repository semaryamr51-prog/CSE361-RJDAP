import json
import sys
from types import SimpleNamespace

import pytest

from client.client_reliability import ResultTracker
from experiments import phase2_recovery as recovery
from experiments.analyze_results import explain_variance
from experiments.analyze_results import summarize as analyze
from protocol.header import MsgType, ReceiptStatus
from protocol.messages import decode_message
from server.reassignment import TimeoutConfig


def arguments(tasks=8):
    return SimpleNamespace(host="127.0.0.1", workers=4, tasks=tasks, seed=361,
                           python=sys.executable, timeout=30, no_capture=True,
                           dumpcap="", interface="", impairment_mode="software")


def test_aggregate_metrics_include_range():
    assert recovery.summarize([1, 3, 2])["range"] == 2
    result = analyze([{"scenario": "test", "total_completion_time": str(x)} for x in [1, 3, 2]])
    assert result["scenarios"]["test"]["metrics"]["total_completion_time"]["range"] == 2


def test_existing_evidence_is_never_overwritten(tmp_path):
    run = tmp_path / "scenario_A_baseline_run1"
    run.mkdir()
    marker = run / "events_server.csv"
    marker.write_text("previous genuine evidence")
    with pytest.raises(FileExistsError):
        recovery.run_one(recovery.SCENARIOS[0], 0, arguments(), tmp_path,
                         TimeoutConfig(), {"branch": "test", "sha": "test", "remote": ""})
    assert marker.read_text() == "previous genuine evidence"


def test_crash_has_unfinished_work_and_real_liveness_detection(tmp_path):
    result = recovery.run_one(recovery.SCENARIOS[1], 0, arguments(), tmp_path,
                              TimeoutConfig(max_outstanding=1),
                              {"branch": "test", "sha": "test", "remote": ""})
    assert result["result"] == "PASS", result["experiment"]
    crash = result["experiment"]["crash"]
    assert crash["outstanding_task_ids"]
    assert crash["execution_start_mono_ns"] <= crash["killed_mono_ns"]
    assert crash["original_attempt_num"] == 1
    assert not crash["victim_execution_finished"]
    assert crash["survivor_worker_id"] in (2, 3, 4)
    assert crash["final_attempt_num"] > 1
    assert crash["completion_status"] == "DONE"
    assert crash["registered_once"] and crash["result_correct"]
    assert crash["detected_offline_at"] - crash["killed_at"] >= 2
    assert result["experiment"]["scheduler"]["completed_unique_ids"] == 8
    assert result["experiment"]["scheduler"]["reassigned_task_count"] > 0


def test_software_delay_targets_only_ack_packets(tmp_path, monkeypatch):
    state = {"timer_active": False}
    delayed = []
    original = recovery.RJDAPServer._sendto

    def send(server, packet, addr, worker_id=None):
        if state["timer_active"]:
            delayed.append(decode_message(packet).type)
        return original(server, packet, addr, worker_id)

    class ImmediateTimer:
        def __init__(self, delay, callback):
            assert delay == 0.150
            self.callback = callback

        def start(self):
            state["timer_active"] = True
            try:
                self.callback()
            finally:
                state["timer_active"] = False

        def join(self, timeout=None):
            pass

    monkeypatch.setattr(recovery.RJDAPServer, "_sendto", send)
    monkeypatch.setattr(recovery.threading, "Timer", ImmediateTimer)
    result = recovery.run_one(recovery.SCENARIOS[2], 0, arguments(4), tmp_path,
                              TimeoutConfig(), {"branch": "test", "sha": "test", "remote": ""})
    assert result["result"] == "PASS", result["experiment"]
    assert delayed == [MsgType.ACK_RESULT] * 4


@pytest.mark.parametrize("lost,short_drain", [(1, False), (4, False), (None, False), (None, True)])
def test_phase2_drains_matching_acks_over_udp(tmp_path, monkeypatch, lost, short_drain):
    original_send = recovery.RJDAPServer._sendto
    original_drain = recovery.drain_acknowledgments
    receipts = []
    task_id = 4

    def send(server, packet, addr, worker_id=None):
        message = decode_message(packet)
        if message.type == MsgType.ACK_RESULT and message.header.task_id == task_id:
            receipts.append(message.header.receipt_status)
            if lost is None or len(receipts) <= lost:
                return True
        return original_send(server, packet, addr, worker_id)

    def drain(directory, workers, records, excluded, timeout_s):
        assert timeout_s > ResultTracker().retry_window_s
        return original_drain(directory, workers, records, excluded, 0.15 if short_drain else timeout_s)

    monkeypatch.setattr(recovery.RJDAPServer, "_sendto", send)
    monkeypatch.setattr(recovery.random.Random, "random", lambda _: 0.99)
    monkeypatch.setattr(recovery, "drain_acknowledgments", drain)
    result = recovery.run_one(recovery.SCENARIOS[3], 0, arguments(task_id), tmp_path,
                              TimeoutConfig(), {"branch": "test", "sha": "test", "remote": ""})
    experiment = result["experiment"]
    acks = experiment["acknowledgments"]
    checks = experiment["checks"]
    assert checks["exactly_once_result_registration"]
    assert experiment["ledger"]["completion_events"] == task_id
    assert receipts[0] == ReceiptStatus.ACCEPTED
    assert all(value == ReceiptStatus.DUPLICATE for value in receipts[1:])
    log = (tmp_path / experiment["run_id"] / "worker_4.log").read_text()
    assert log.count("EXECUTION_START worker=4 task=4 attempt=1 ") == 1

    if lost is not None:
        assert result["result"] == "PASS", experiment
        assert len(receipts) == lost + 1
        assert acks["accepted_results_confirmed"] == task_id
        assert not acks["pending_results"] and not acks["exhausted_results"]
    else:
        assert result["result"] == "FAIL"
        assert acks["unconfirmed_accepted_results"] == [(4, task_id, 1)]
        assert not checks["accepted_result_acknowledgment_coverage"]
        if short_drain:
            assert not checks["acknowledgment_drain_completed"]
            assert acks["pending_results"] == [(4, task_id, 1)] and not acks["exhausted_results"]
            assert not checks["no_pending_result_acknowledgments"]
        else:
            assert checks["acknowledgment_drain_completed"]
            assert acks["exhausted_results"] == [(4, task_id, 1)] and not acks["pending_results"]
            assert not checks["no_worker_retry_exhaustion"]
            assert len(receipts) == ResultTracker().max_retries + 1


def test_accepted_result_coverage_matches_worker_task_attempt_and_receipt():
    def evidence(*acks):
        return {"acks": acks, "ack_pending": set(), "ack_exhausted": [], "shutdown_ack_pending": 0}

    records = [{"worker_id": 2, "task_id": 10, "attempt_num": 3}]
    workers = {1: evidence((10, 3, "ACCEPTED")),
               2: evidence((11, 3, "ACCEPTED"), (10, 2, "DUPLICATE"), (10, 3, "STALE_ATTEMPT"))}
    assert recovery.acknowledgment_evidence(records, workers, set())["unconfirmed_accepted_results"] == [(2, 10, 3)]
    workers[2] = evidence((10, 3, "DUPLICATE"))
    assert recovery.acknowledgment_evidence(records, workers, set())["unconfirmed_accepted_results"] == []


def test_netem_refuses_an_unisolated_host(monkeypatch):
    monkeypatch.delenv("FLEETPULSE_ISOLATED_NETEM", raising=False)
    with pytest.raises(RuntimeError, match="isolated namespace"):
        recovery.configure_netem(recovery.SCENARIOS[2], 9000, 361)


def test_netem_delay_filter_matches_ack_type_and_server_port(monkeypatch):
    commands = []

    def run(argv, **kwargs):
        commands.append(argv)
        return SimpleNamespace(returncode=0, stdout=json.dumps([{"kind": "noqueue"}]), stderr="")

    monkeypatch.setenv("FLEETPULSE_ISOLATED_NETEM", "1")
    monkeypatch.setattr(recovery.platform, "system", lambda: "Linux")
    monkeypatch.setattr(recovery.subprocess, "run", run)
    recovery.configure_netem(recovery.SCENARIOS[2], 9123, 361)
    selector = next(command for command in commands if command[1:3] == ["filter", "add"])
    assert selector[selector.index("sport") + 1] == "9123"
    assert selector[-8:] == ["match", "u8", "6", "0xff", "at", "31", "flowid", "1:3"]


def test_relative_output_uses_project_root_and_container_keeps_git_provenance(tmp_path, monkeypatch):
    provenance = tmp_path / "repository.json"
    provenance.write_text(json.dumps({"branch": "integration/phase2", "sha": "verified-host-sha",
                                      "remote": "verified-host-remote", "dirty_status": " M source.py"}))
    monkeypatch.setattr(recovery, "REPO_ROOT", tmp_path)
    monkeypatch.setenv("FLEETPULSE_REPO_INFO_FILE", str(provenance))

    def inspect(scenario, run_index, args, out_dir, cfg, repo_info):
        assert out_dir == tmp_path / "results" / "review"
        assert repo_info["branch"] == "integration/phase2"
        assert repo_info["sha"] == "verified-host-sha"
        assert repo_info["remote"] == "verified-host-remote"
        assert repo_info["dirty_status"] == " M source.py"
        raise StopIteration

    monkeypatch.setattr(recovery, "run_one", inspect)
    with pytest.raises(StopIteration):
        recovery.main(["--out", "results/review", "--runs", "1", "--no-capture"])


def test_canonical_scenario_variance():
    for scenario, phrase in zip(recovery.SCENARIOS, ("Baseline", "Crash", "350 ms", "10% loss")):
        explanation = explain_variance(scenario, [{"total_completion_time": 1}])
        assert phrase in explanation
