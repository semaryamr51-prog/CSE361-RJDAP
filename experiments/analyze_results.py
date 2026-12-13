from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
from statistics import median

REQUIRED_METRICS = [
    "total_completion_time",
    "reassigned_task_count",
    "duplicate_results_dropped",
    "worker_idle_time_ms",
]


def _to_float(value):
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def load_metrics(paths):
    rows = []
    for path in paths:
        p = Path(path)
        if p.is_dir():
            candidates = sorted(p.rglob("metrics.csv"))
        else:
            candidates = [p]
        for c in candidates:
            if not c.exists():
                continue
            with open(c, newline="", encoding="utf-8") as fh:
                for row in csv.DictReader(fh):
                    row["_source"] = str(c)
                    rows.append(row)
    return rows


def summarize(rows, min_runs=5):
    by_scenario = {}
    for row in rows:
        scenario = (row.get("scenario") or "unknown").strip() or "unknown"
        by_scenario.setdefault(scenario, []).append(row)

    summary = {"scenarios": {}, "warnings": []}
    for scenario, items in sorted(by_scenario.items()):
        entry = {"runs": len(items), "run_ids": [r.get("run_id", "") for r in items], "metrics": {}}
        if len(items) < min_runs:
            summary["warnings"].append(
                f"scenario {scenario!r} has {len(items)} run(s); expected >= {min_runs}")
        for metric in REQUIRED_METRICS:
            values = [_to_float(r.get(metric)) for r in items]
            present = [v for v in values if v is not None]
            if not present:
                entry["metrics"][metric] = {"min": None, "median": None, "max": None, "range": None, "n": 0}
                continue
            entry["metrics"][metric] = {
                "min": min(present),
                "median": float(median(present)),
                "max": max(present),
                "range": max(present) - min(present),
                "n": len(present),
            }
        entry["variance_explanation"] = explain_variance(scenario, items)
        summary["scenarios"][scenario] = entry
    return summary


def explain_variance(scenario, items):
    times = [_to_float(r.get("total_completion_time")) for r in items]
    times = [t for t in times if t is not None]
    dups = [_to_float(r.get("duplicate_results_dropped")) for r in items]
    dups = [d for d in dups if d is not None]
    reassigned = [_to_float(r.get("reassigned_task_count")) for r in items]
    reassigned = [r for r in reassigned if r is not None]
    parts = []
    if times:
        spread = max(times) - min(times)
        parts.append(f"completion time spread={spread:.3f}s (min={min(times):.3f}, max={max(times):.3f})")
    if reassigned:
        parts.append(f"reassignments min/max={int(min(reassigned))}/{int(max(reassigned))}")
    if dups:
        parts.append(f"duplicate drops min/max={int(min(dups))}/{int(max(dups))}")
    if not parts:
        return "No numeric metric values available; variance cannot be assessed."
    base = "; ".join(parts)
    if scenario == "baseline":
        return base + ". Baseline variation is expected from local scheduling/OS timing jitter."
    if scenario == "worker_crash":
        return base + ". Crash timing and reassignment point can change completion time."
    if scenario == "loss_10":
        return base + ". Random 10% loss changes retransmission/ACK timing per run."
    if scenario == "ack_delay_150ms":
        return base + ". Delayed ACKs increase retry/wait timing; jitter comes from timeout alignment."
    return base + "."


def render_text(summary):
    lines = []
    for scenario, entry in summary["scenarios"].items():
        lines.append(f"Scenario: {scenario} (runs={entry['runs']})")
        for metric, stats in entry["metrics"].items():
            lines.append(f"  - {metric}: min={stats['min']} median={stats['median']} max={stats['max']} range={stats['range']} (n={stats['n']})")
        lines.append(f"  variance: {entry['variance_explanation']}")
    for w in summary.get("warnings", []):
        lines.append(f"WARNING: {w}")
    if not summary["scenarios"]:
        lines.append("No metrics rows found.")
    return "\n".join(lines)


def main(argv=None):
    p = argparse.ArgumentParser(description="Analyze FleetPulse-RJDAP Phase 2 run metrics")
    p.add_argument("paths", nargs="+", help="metrics.csv files or directories containing metrics.csv")
    p.add_argument("--min-runs", type=int, default=5)
    p.add_argument("--json-out", default="")
    args = p.parse_args(argv)

    rows = load_metrics(args.paths)
    summary = summarize(rows, min_runs=args.min_runs)
    text = render_text(summary)
    print(text)
    if args.json_out:
        out = Path(args.json_out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
