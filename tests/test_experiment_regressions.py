import json
import sys
from types import SimpleNamespace

import pytest

from experiments import phase2_recovery as recovery
from experiments.analyze_results import summarize as analyze
from protocol.header import MsgType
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
    assert crash["execution_start_mono_ns"] < crash["killed_mono_ns"]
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
