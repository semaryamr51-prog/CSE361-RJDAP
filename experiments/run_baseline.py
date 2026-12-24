from __future__ import annotations

import argparse
import csv
import json
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from collections import Counter

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from common.logger import CsvEventLogger, merge_event_logs  # noqa: E402
from protocol.header import ReceiptStatus  # noqa: E402
from server.result_manager import ResultManager  # noqa: E402
from server.scheduler import Scheduler, protocol_encoder  # noqa: E402
from server.server import RJDAPServer  # noqa: E402
from server.task_manager import TaskManager, generate_workload  # noqa: E402

DEFAULT_OUT = "results/phase1/baseline"
EXECUTION = re.compile(
    r"EXECUTION_(START|FINISH) worker=(\d+) task=(\d+) attempt=(\d+)"
    r"(?: elapsed_us=\d+)? mono_ns=(\d+)(?: busy_mono_ns=(\d+))?"
)
ACK = re.compile(r"\bACK task=(\d+) attempt=(\d+) receipt_status=(\w+)")
RESULT_TX = re.compile(r"\bTX TASK_RESULT\s+worker=(\d+) task=(\d+) attempt=(\d+) bytes=\d+")
ACK_EXHAUSTED = re.compile(r"ACK retry limit reached task=(\d+) attempt=(\d+)")
ACK_SHUTDOWN = re.compile(r"ACK_SHUTDOWN worker=(\d+) pending=(\d+)")
IDLE_START = re.compile(r"WORKER_IDLE_START worker=\d+ mono_ns=(\d+)")
IDLE_END = re.compile(r"WORKER_IDLE_TIME worker=\d+ idle_ms=(\d+) mono_ns=(\d+)")


def worker_evidence(directory, worker_ids):
    evidence = {}
    for wid in worker_ids:
        log = (directory / f"worker_{wid}.log").read_text(encoding="utf-8")
        matched = EXECUTION.findall(log)
        execution = [(kind, int(worker), int(task), int(attempt), int(mono))
                     for kind, worker, task, attempt, mono, _ in matched]
        idle_start, idle_end = IDLE_START.search(log), IDLE_END.search(log)
        idle_ms = int(idle_end[1]) if idle_end else None
        interval_idle_ms = None
        if idle_start and idle_end:
            computing_ns = sum(int(mono) if kind == "FINISH" else -int(busy or mono)
                               for kind, _, _, _, mono, busy in matched)
            interval_idle_ms = (int(idle_end[2]) - int(idle_start[1]) - computing_ns) / 1e6
        acks = [(int(task), int(attempt), status) for task, attempt, status in ACK.findall(log)]
        sent = {(int(task), int(attempt)) for worker, task, attempt in RESULT_TX.findall(log)
                if int(worker) == wid}
        exhausted = [(int(task), int(attempt)) for task, attempt in ACK_EXHAUSTED.findall(log)]
        terminal = {(task, attempt) for task, attempt, _ in acks}
        shutdown = ACK_SHUTDOWN.search(log)
        evidence[wid] = {
            "execution": execution,
            "acks": acks,
            "ack_pending": sent - terminal - set(exhausted),
            "ack_exhausted": exhausted,
            "shutdown_ack_pending": int(shutdown[2]) if shutdown and int(shutdown[1]) == wid else None,
            "idle_ms": idle_ms,
            "interval_idle_ms": interval_idle_ms,
            "idle_verified": interval_idle_ms is not None and abs(idle_ms - interval_idle_ms) <= 1.001,
            "retry_exhaustions": len(exhausted),
        }
    return evidence


def verify_baseline(status, ledger, evidence, task_ids, worker_ids):
    expected = set(task_ids)
    records = ledger.records()
    accepted = [(r["task_id"], r["worker_id"], r["attempt_num"]) for r in records]
    executions = [event for worker in evidence.values() for event in worker["execution"]]
    starts = [(task, worker, attempt) for kind, worker, task, attempt, _ in executions if kind == "START"]
    finishes = [(task, worker, attempt) for kind, worker, task, attempt, _ in executions if kind == "FINISH"]
    acks = [(task, wid, attempt) for wid, worker in evidence.items()
            for task, attempt, receipt in worker["acks"] if receipt == "ACCEPTED"]
    counts = {"submitted": status["total"], "execution_starts": len(starts),
              "unique_execution_starts": len({task for task, _, _ in starts}),
              "execution_finishes": len(finishes),
              "unique_execution_finishes": len({task for task, _, _ in finishes}),
              "accepted_acks_received": len(acks),
              "duplicate_executions": len(starts) - len({task for task, _, _ in starts})}
    checks = {
        "submitted_and_completed_expected_tasks": status["total"] == len(expected)
        and set(ledger.accepted_ids()) == expected and status["completed_unique_ids"] == len(expected),
        "all_workers_used": status["workers_used"] == list(worker_ids),
        "exactly_one_start_and_finish_per_task": Counter(starts) == Counter(finishes) == Counter(accepted),
        "accepted_ack_received_for_every_result": Counter(acks) == Counter(accepted),
        "sequential": status["max_outstanding"] == status["peak_outstanding"] == 1,
        "scheduler_finished_and_queue_exhausted": status["finished"] and status["queue_exhausted"],
        "no_failed_tasks": status["failed"] == 0,
    }
    return checks, counts


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Run the FleetPulse-RJDAP Phase 1 baseline")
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
    out = Path(args.out)
    if not out.is_absolute():
        out = REPO_ROOT / out
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()):
        raise FileExistsError(f"Choose an empty output directory to preserve existing evidence: {out}")
    run_log = RunLog(out / "run.log")

    server_log_path = out / "events_server.csv"

    started_at = time.monotonic()
    started_iso = datetime.now(timezone.utc).isoformat()
    run_log("FleetPulse-RJDAP Phase 1 baseline")
    run_log("repo=%s" % REPO_ROOT)
    run_log("config workers=%d tasks=%d seed=%d timeout=%.1fs out=%s"
            % (args.workers, args.tasks, args.seed, args.timeout, out))

    event_logger = CsvEventLogger(str(server_log_path), endpoint="server")
    tasks = TaskManager(generate_workload(args.tasks, args.seed))
    server = RJDAPServer(args.host, args.port, event_logger=event_logger,
                         recv_timeout=0.05)
    server.registry.max_workers = max(16, args.workers)
    registry = server.registry

    scheduler = Scheduler(tasks, send=server.send_to_worker,
                          encode=protocol_encoder())
    ledger = ResultManager(tasks, on_completed=scheduler.mark_completed,
                           logger=event_logger)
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

        ack_deadline = time.monotonic() + 1.0
        while failure is None and time.monotonic() < ack_deadline:
            evidence = worker_evidence(out, [wid for wid, _, _ in workers])
            if sum(len(worker["acks"]) for worker in evidence.values()) >= args.tasks:
                break
            time.sleep(0.02)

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
    verified, execution = verify_baseline(
        scheduler_status, ledger, worker_evidence(out, [wid for wid, _, _ in workers]),
        range(1, args.tasks + 1), expected_workers,
    )
    checks.update({name: {"ok": ok, "detail": str(execution)} for name, ok in verified.items()})

    passed = failure is None and all(c["ok"] for c in checks.values())
    artifacts = {"run_log": out / "run.log", "events_csv": merged_path,
                 "events_server_csv": server_log_path, "summary_json": out / "summary.json"}
    summary = {
        "protocol": "FleetPulse-RJDAP",
        "phase": 1,
        "scenario": "clean baseline (LAN / loopback)",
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
        "execution": execution,
        "ledger": ledger_stats,
        "server_stats": server.stats,
        "registered_workers": registry.snapshot(),
        "worker_processes": outcome,
        "artifacts": {
            name: str(path.relative_to(REPO_ROOT) if path.is_relative_to(REPO_ROOT) else path)
            for name, path in artifacts.items()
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
    run_log("merged events: %d rows -> %s" % (merged_rows, merged_path))
    run_log.close()
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
