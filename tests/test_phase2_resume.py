import json

from experiments.phase2_recovery import load_existing


def test_load_existing_reads_experiment_and_metrics(tmp_path):
    run_dir = tmp_path / "scenario_A_baseline_run1"
    run_dir.mkdir()
    (run_dir / "experiment.json").write_text(json.dumps({"run_id": "scenario_A_baseline_run1", "result": "PASS"}), encoding="utf-8")
    (run_dir / "metrics.csv").write_text(
        "run_id,scenario,total_completion_time\nscenario_A_baseline_run1,scenario_A_baseline,1.5\n",
        encoding="utf-8",
    )
    loaded = load_existing(run_dir, "scenario_A_baseline", 1)
    assert loaded["result"] == "PASS"
    assert loaded["row"]["total_completion_time"] == "1.5"
