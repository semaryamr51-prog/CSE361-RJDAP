import csv
import sys
from types import SimpleNamespace

import pytest

from experiments.phase2_recovery import SCENARIOS, run_one, summarize
from server.reassignment import TimeoutConfig


def test_scenario_names_are_stable():
    assert SCENARIOS == [
        "scenario_A_baseline",
        "scenario_B_hard_kill_worker_1",
        "scenario_C_egress_delay_150ms",
        "scenario_D_loss_10pct",
    ]


def test_summarize_reports_min_median_max_and_variance():
    result = summarize([1.0, 3.0, 2.0])
    assert result["min"] == 1.0
    assert result["median"] == 2.0
    assert result["max"] == 3.0
    assert result["variance"] == pytest.approx(2.0 / 3.0)


def test_run_one_exports_success_metric(tmp_path):
    args = SimpleNamespace(
        host="127.0.0.1",
        workers=4,
        tasks=4,
        seed=361,
        python=sys.executable,
        timeout=30.0,
        no_capture=True,
        dumpcap="",
        interface="",
    )
    result = run_one(
        "scenario_A_baseline",
        0,
        args,
        tmp_path,
        TimeoutConfig(max_outstanding=16),
        {"branch": "test-branch", "sha": "test", "remote": ""},
    )
    run_id = result["experiment"]["run_id"]
    with open(tmp_path / run_id / "metrics.csv", newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert rows[0]["success"] == str(int(result["result"] == "PASS"))
    assert result["result"] == "PASS", result["experiment"]
    assert result["experiment"]["scheduler"]["peak_outstanding"] == 1
    assert result["experiment"]["config"]["max_outstanding"] == 1
    assert result["experiment"]["execution"]["accepted_acks_received"] == 4
