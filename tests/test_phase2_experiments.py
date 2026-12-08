import pytest

from experiments.phase2_recovery import SCENARIOS, summarize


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
