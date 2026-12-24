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

PLOT_LABELS = {
    "total_completion_time": "Total completion time (s)",
    "reassigned_task_count": "Distinct reassigned tasks",
    "duplicate_results_dropped": "Duplicate results dropped",
    "worker_idle_time_ms": "Worker idle time (ms)",
}

SCENARIO_LABELS = {
    "scenario_A_baseline": "A · Baseline",
    "scenario_B_hard_kill_worker_1": "B · Worker crash",
    "scenario_C_egress_delay_150ms": "C · 150 ms ACK delay",
    "scenario_D_loss_10pct": "D · 10% packet loss",
}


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
        configuration = (row.get("impairment_mode", ""), row.get("scheduler_config", ""))
        by_scenario.setdefault(scenario, {}).setdefault(configuration, []).append(row)

    summary = {"scenarios": {}, "warnings": []}
    groups = [
        (scenario if len(configurations) == 1 else f"{scenario} [{mode or 'historical'}, config {i}]",
         mode, config, items)
        for scenario, configurations in sorted(by_scenario.items())
        for i, ((mode, config), items) in enumerate(sorted(configurations.items()), start=1)
    ]
    for scenario, mode, config, items in groups:
        entry = {"runs": len(items), "run_ids": [r.get("run_id", "") for r in items], "metrics": {}}
        if config:
            entry.update(impairment_mode=mode, scheduler_config=json.loads(config))
            items = [row for row in items if row.get("success") == "1"]
            entry["verified_runs"] = len(items)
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
    if scenario in ("baseline", "scenario_A_baseline"):
        return base + ". Baseline variation is expected from local scheduling/OS timing jitter."
    if scenario in ("worker_crash", "scenario_B_hard_kill_worker_1"):
        return base + ". Crash timing and reassignment point can change completion time."
    if scenario in ("loss_10", "scenario_D_loss_10pct"):
        return base + ". Under 10% loss, which dispatches, results or ACKs are lost can change retry timing."
    if scenario in ("ack_delay_150ms", "scenario_C_egress_delay_150ms"):
        return base + ". The 150 ms ACK delay is below the initial 350 ms timeout. Additional network or scheduling delay can affect receipt timing."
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


def plot_metrics(rows, out):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import MaxNLocator

    groups = {}
    for row in rows:
        if row.get("success") != "1" or not row.get("scheduler_config"):
            continue
        scenario = row["scenario"]
        clean = {"scenario_A_baseline", "scenario_B_hard_kill_worker_1"}
        mode = "No network impairment" if scenario in clean else row["impairment_mode"]
        config = row["scheduler_config"]
        groups.setdefault((scenario, mode, config), []).append(row)
    if not groups:
        raise ValueError("No verified rows with recorded impairment and scheduler configuration")
    configurations = sorted({config for _, _, config in groups})
    entries = sorted(groups.items())
    labels = [
        f"{SCENARIO_LABELS.get(scenario, scenario)}\n{mode}\n"
        f"Max outstanding: {json.loads(config)['max_outstanding']} · Config {configurations.index(config) + 1}"
        for (scenario, mode, config), _ in entries
    ]
    out.mkdir(parents=True, exist_ok=True)

    for metric, label in PLOT_LABELS.items():
        fig, ax = plt.subplots(figsize=(max(8, len(entries) * 2.2), 4.7), layout="constrained")
        ax.set_title(label, loc="left", weight="bold", pad=12)
        ax.set_ylabel(label)
        ax.set_xticks(range(len(labels)), labels)
        ax.tick_params(axis="x", length=0, labelsize=9, pad=8)
        ax.yaxis.grid(True, color="#dbe2eb")
        ax.set_axisbelow(True)
        ax.spines[["top", "right"]].set_visible(False)
        if metric in ("reassigned_task_count", "duplicate_results_dropped"):
            ax.yaxis.set_major_locator(MaxNLocator(integer=True))
        for index, (_, items) in enumerate(entries):
            complete = [v for row in items if (v := _to_float(row.get(metric))) is not None]
            partial = {}
            if metric == "worker_idle_time_ms":
                for row in items:
                    value = _to_float(row.get("measured_workers_idle_time_ms"))
                    if not row.get(metric) and value is not None:
                        partial.setdefault(row["workers_with_idle_measurement"], []).append(value)
            series = [("All measured values", complete, "#204d75", "o")]
            series.extend((f"{count} surviving workers only", values, "#996122", "D")
                          for count, values in sorted(partial.items()))
            for caption, values, color, marker in series:
                if not values:
                    continue
                center = median(values)
                ax.errorbar(index, center, yerr=[[center - min(values)], [max(values) - center]],
                            fmt=marker, color=color, capsize=6, label=caption)
            ax.text(index, 0.965, f"n = {len(complete) + sum(map(len, partial.values()))}",
                    transform=ax.get_xaxis_transform(), ha="center", va="top", color="#435468")
        ax.set_ylim(0, max(1, ax.get_ylim()[1] * 1.19))
        handles, legend_labels = ax.get_legend_handles_labels()
        legend = dict(zip(legend_labels, handles))
        if len(legend) > 1:
            ax.legend(legend.values(), legend.keys(), loc="upper left", bbox_to_anchor=(0, -0.29),
                      frameon=False, ncol=2)
        fig.supxlabel("Median and minimum–maximum across verified runs", fontsize=9, color="#435468")
        fig.savefig(out / f"{metric}.png", dpi=180, facecolor="white")
        plt.close(fig)


def main(argv=None):
    p = argparse.ArgumentParser(description="Analyze FleetPulse-RJDAP Phase 2 run metrics")
    p.add_argument("paths", nargs="+", help="metrics.csv files or directories containing metrics.csv")
    p.add_argument("--min-runs", type=int, default=5)
    p.add_argument("--json-out", default="")
    p.add_argument("--plot-out", type=Path, help="output directory for PNG graphs (requires matplotlib)")
    args = p.parse_args(argv)

    rows = load_metrics(args.paths)
    summary = summarize(rows, min_runs=args.min_runs)
    text = render_text(summary)
    print(text)
    if args.json_out:
        out = Path(args.json_out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    if args.plot_out:
        plot_metrics(rows, args.plot_out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
