from __future__ import annotations

import argparse
import csv
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from common.logger import CsvEventLogger, merge_event_logs
from protocol.header import ReceiptStatus
from server.result_manager import ResultManager
from server.scheduler import Scheduler, protocol_encoder
from server.server import RJDAPServer
from server.task_manager import TaskManager, generate_workload

DEFAULT_OUT = "results/phase1/baseline"


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Run the FleetPulse-RJDAP Phase 1/2 baseline")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=0,
                   help="coordinator port; 0 lets the OS choose a free port")
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--tasks", type=int, default=1000)
    p.add_argument("--seed", type=int, default=361)
    p.add_argument("--timeout", type=float, default=300.0,
                   help="maximum wall-clock duration in seconds")
    p.add_argument("--out", default=DEFAULT_OUT)
    p.add_argument("--python", default=sys.executable,
                   help="interpreter used for worker subprocesses")
    p.add_argument("--scenario", default="baseline",
                   help="scenario label for logs/metrics (baseline|worker_crash|loss_10|ack_delay_150ms)")
    p.add_argument("--run-id", default="",
                   help="run identifier for logs/metrics; defaults to UTC timestamp")
    p.add_argument("--keep-running", action="store_true",
                   help="do not stop workers on success (debug only)")
    return p.parse_args(argv)


class RunLog:
    def __init__(self, path: Path):
        self.path = path
        self._fh = open(path, "w", encoding="utf-8", buffering=1)

    def __call__(self, text: str) -> None:
        stamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
        line = "[%s] %s" % (stamp, text)
        print(line, flush=True)
        self._fh.write(line + "\n")

    def close(self) -> None:
        self._fh.close()


def count_ack_events(path: Path, receipt: ReceiptStatus) -> int:
    """Count TX ACK_RESULT rows with a given receipt status in the merged log."""
    if not path.exists():
        return 0
    total = 0
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            if (row.get("direction") == "TX" and row.get("msg_type") == "ACK_RESULT"
                    and str(row.get("receipt_status")) == str(int(receipt))):
                total += 1
    return total


def terminate_workers(run_log: RunLog, workers, keep_running: bool = False) -> list:
    """Stop workers gracefully, then force-kill; return exit-code records."""
    records = []
    for item in workers:
        worker_id, proc, handle = item
        early = proc.poll()
        if early is None:
            if keep_running:
                run_log("worker %d left running (--keep-running)" % worker_id)
            else:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    run_log("worker %d did not stop; killing it" % worker_id)
                    proc.kill()
                    proc.wait(timeout=3)
        try:
            handle.close()
        except OSError:
            pass
        code = proc.poll()
        records.append({"worker_id": worker_id, "exit_code": code,
                        "exited_before_cleanup": early is not None})
    return records


def main(argv=None) -> int:
    args = parse_args(argv)
    run_id = args.run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out = Path(args.out)
    if not out.is_absolute():
        out = REPO_ROOT / out
    out.mkdir(parents=True, exist_ok=True)
    run_log = RunLog(out / "run.log")

    server_log_path = out / "events_server.csv"
    if server_log_path.exists():
        server_log_path.unlink()

    started_at = time.monotonic()
    started_iso = datetime.now(timezone.utc).isoformat()
    run_log("FleetPulse-RJDAP Phase 2 baseline runner")
    run_log("repo=%s" % REPO_ROOT)
    run_log("config scenario=%s run_id=%s workers=%d tasks=%d seed=%d timeout=%.1fs out=%s"
            % (args.scenario, run_id, args.workers, args.tasks, args.seed, args.timeout, out))

    event_logger = CsvEventLogger(str(server_log_path), endpoint="server",
                                  scenario=args.scenario, run_id=run_id)
    tasks = TaskManager(generate_workload(args.tasks, args.seed))
    server = RJDAPServer(args.host, args.port, event_logger=event_logger,
                         recv_timeout=0.05)


    server.registry.max_workers = max(16, args.workers)
    registry = server.registry

    scheduler = Scheduler(tasks, send=server.send_to_worker,
                          encode=protocol_encoder())
    ledger = ResultManager(tasks, on_completed=scheduler.mark_completed,
                           logger=event_logger, scenario=args.scenario, run_id=run_id)
    server.set_result_handler(ledger.handle_result)

    joined = []
    started = {"value": False}

    def on_join(worker_id: int) -> None:
        scheduler.add_worker(worker_id)
        if worker_id not in joined:
            joined.append(worker_id)
            run_log("worker %d registered (%d/%d)"
                    % (worker_id, len(joined), args.workers))
        if not started["value"] and len(joined) >= args.workers:
            started["value"] = True
            run_log("all %d workers registered; releasing task 1" % args.workers)
            scheduler.dispatch_next()

    server.add_join_listener(on_join)

    workers = []
    failure = None
    try:
        port = server.bind()
        server.start()
        run_log("coordinator listening on %s:%d" % (args.host, port))

        for worker_id in range(1, args.workers + 1):
            worker_log_path = out / ("worker_%d.log" % worker_id)
            handle = open(worker_log_path, "w", encoding="utf-8", buffering=1)
            cmd = [args.python, "-u", "-m", "client.worker",
                   "--worker-id", str(worker_id),
                   "--server-host", args.host,
                   "--server-port", str(port)]
            run_log("spawn worker %d: %s" % (worker_id, " ".join(cmd)))
            proc = subprocess.Popen(cmd, cwd=str(REPO_ROOT), stdout=handle,
                                    stderr=subprocess.STDOUT, text=True)
            workers.append((worker_id, proc, handle))

        deadline = time.monotonic() + args.timeout
        next_report = time.monotonic() + 2.0
        while not scheduler.finished.is_set():
            now = time.monotonic()
            if now >= deadline:
                failure = "timeout after %.1fs" % args.timeout
                break

            dead = [(wid, proc.poll()) for wid, proc, _ in workers if proc.poll() is not None]
            if dead and not scheduler.finished.is_set():
                failure = "worker exited early: %s" % ", ".join(
                    "worker %d (code %s)" % item for item in dead)
                break

            if now >= next_report:
                st = scheduler.status()
                run_log("progress completed=%s/%s active=%s workers=%s"
                        % (st["completed"], st["total"], len(st["in_progress_ids"]),
                           st["workers_used"]))
                next_report = now + 2.0
            time.sleep(0.05)

    except Exception as exc:
        failure = "runner error: %r" % (exc,)
        run_log(failure)
    finally:
        outcome = terminate_workers(run_log, workers, keep_running=args.keep_running)
        server.stop()
        try:
            event_logger.close()
        except Exception:
            pass

    duration = time.monotonic() - started_at
    scheduler_status = scheduler.status()
    ledger_stats = ledger.stats()
    merged_path = out / "events.csv"
    merged_rows = merge_event_logs([server_log_path], str(merged_path))
    accepted_acks = count_ack_events(merged_path, ReceiptStatus.ACCEPTED)
    duplicate_acks = count_ack_events(merged_path, ReceiptStatus.DUPLICATE)

    registered_ids = sorted({row["worker_id"] for row in registry.snapshot()})
    expected_workers = list(range(1, args.workers + 1))
    workers_used = scheduler_status["workers_used"]

    checks = {
        "all_workers_registered": {
            "ok": registered_ids == expected_workers,
            "detail": "registered=%s expected=%s" % (registered_ids, expected_workers),
        },
        "all_workers_used": {
            "ok": workers_used == expected_workers,
            "detail": "workers_used=%s" % (workers_used,),
        },
        "all_tasks_completed": {
            "ok": scheduler_status["completed"] == args.tasks,
            "detail": "completed=%s total=%s" % (scheduler_status["completed"], args.tasks),
        },
        "unique_completion_ids": {
            "ok": scheduler_status["completed_unique_ids"] == args.tasks,
            "detail": "unique=%s expected=%s"
                      % (scheduler_status["completed_unique_ids"], args.tasks),
        },
        "ledger_registered_all": {
            "ok": ledger_stats["accepted_results"] == args.tasks,
            "detail": "accepted_results=%s expected=%s"
                      % (ledger_stats["accepted_results"], args.tasks),
        },
        "one_completion_event_per_task": {
            "ok": ledger_stats["completion_events"] == args.tasks,
            "detail": "completion_events=%s expected=%s"
                      % (ledger_stats["completion_events"], args.tasks),
        },
        "zero_duplicate_results": {
            "ok": ledger_stats["duplicate_results_dropped"] == 0,
            "detail": "duplicate_results_dropped=%s"
                      % ledger_stats["duplicate_results_dropped"],
        },
        "zero_incorrect_results": {
            "ok": scheduler_status["erroneous"] == 0,
            "detail": "erroneous=%s" % scheduler_status["erroneous"],
        },
        "queue_exhausted": {
            "ok": bool(scheduler_status["queue_exhausted"]),
            "detail": "queue_exhausted=%s" % scheduler_status["queue_exhausted"],
        },
        "scheduler_finished": {
            "ok": bool(scheduler_status["finished"]),
            "detail": "finished=%s" % scheduler_status["finished"],
        },
        "accepted_ack_for_every_result": {
            "ok": accepted_acks == args.tasks,
            "detail": "accepted_acks=%s expected=%s" % (accepted_acks, args.tasks),
        },
        "no_duplicate_acks_in_clean_run": {
            "ok": duplicate_acks == 0,
            "detail": "duplicate_acks=%s" % duplicate_acks,
        },
        "within_timeout": {
            "ok": duration <= args.timeout,
            "detail": "duration=%.3fs timeout=%.1fs" % (duration, args.timeout),
        },
        "workers_stayed_alive": {
            "ok": not any(w["exited_before_cleanup"] for w in outcome),
            "detail": "worker_exits=%s" % outcome,
        },
        "no_runner_failure": {
            "ok": failure is None,
            "detail": failure or "none",
        },
    }

    passed = failure is None and all(c["ok"] for c in checks.values())
    metrics = {
        "scenario": args.scenario,
        "run_id": run_id,
        "total_completion_time": round(duration, 6),
        "reassigned_task_count": int(scheduler_status.get("reassigned_task_count", 0) or 0),
        "duplicate_results_dropped": int(ledger_stats.get("duplicate_results_dropped", 0)),
        "worker_idle_time_ms": 0,
        "worker_idle_time_ms_note": "not measured by baseline runner; requires M2/M4 per-worker busy/idle timestamps",
        "total_tasks": args.tasks,
        "workers": args.workers,
        "result": "PASS" if passed else "FAIL",
    }
    metrics_path = out / "metrics.csv"
    with open(metrics_path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(metrics.keys()))
        w.writeheader()
        w.writerow(metrics)

    summary = {
        "protocol": "FleetPulse-RJDAP",
        "phase": 2,
        "scenario": args.scenario,
        "run_id": run_id,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "started_at": started_iso,
        "result": "PASS" if passed else "FAIL",
        "config": {
            "host": args.host,
            "port": port if "port" in locals() else None,
            "workers": args.workers,
            "tasks": args.tasks,
            "seed": args.seed,
            "timeout_s": args.timeout,
        },
        "duration_s": round(duration, 3),
        "checks": checks,
        "scheduler": scheduler_status,
        "ledger": ledger_stats,
        "server_stats": server.stats,
        "registered_workers": registry.snapshot(),
        "worker_processes": outcome,
        "metrics": metrics,
        "artifacts": {
            "run_log": str((out / "run.log").relative_to(REPO_ROOT)),
            "events_csv": str(merged_path.relative_to(REPO_ROOT)),
            "events_server_csv": str(server_log_path.relative_to(REPO_ROOT)),
            "summary_json": str((out / "summary.json").relative_to(REPO_ROOT)),
            "metrics_csv": str(metrics_path.relative_to(REPO_ROOT)),
        },
    }

    summary_path = out / "summary.json"
    with open(summary_path, "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2, default=str)

    run_log("")
    for name, check in checks.items():
        run_log("%-34s %s  (%s)" % (name, "PASS" if check["ok"] else "FAIL",
                                    check["detail"]))
    run_log("")
    run_log("RESULT: %s in %.3fs" % (summary["result"], duration))
    run_log("evidence: %s" % summary_path)
    run_log("metrics: %s" % metrics_path)
    run_log("merged events: %d rows -> %s" % (merged_rows, merged_path))
    run_log.close()
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
