from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import platform
import random
import socket
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from common.logger import CsvEventLogger, merge_event_logs  # noqa: E402
from protocol.header import MsgType  # noqa: E402
from protocol.messages import decode_message  # noqa: E402
from server.phase2 import wire_phase2  # noqa: E402
from server.reassignment import (  # noqa: E402
    TimeoutConfig,
    export_metrics_csv,
    export_task_csv,
    metrics_row,
)
from server.result_manager import ResultManager  # noqa: E402
from server.scheduler import Scheduler, protocol_encoder  # noqa: E402
from server.server import RJDAPServer  # noqa: E402
from server.task_manager import TaskManager, generate_workload  # noqa: E402
from server.heartbeat_monitor import HeartbeatMonitor, TransitionLog  # noqa: E402
from tools.packet_decoder import read_capture  # noqa: E402

SCENARIOS = [
    "scenario_A_baseline",
    "scenario_B_hard_kill_worker_1",
    "scenario_C_egress_delay_150ms",
    "scenario_D_loss_10pct",
]


def summarize(values):
    values = list(values)
    if not values:
        return {"min": None, "median": None, "max": None, "range": None, "variance": None}
    ordered = sorted(values)
    mid = len(ordered) // 2
    median = ordered[mid] if len(ordered) % 2 else (ordered[mid - 1] + ordered[mid]) / 2.0
    mean = sum(ordered) / len(ordered)
    variance = sum((value - mean) ** 2 for value in ordered) / len(ordered)
    return {"min": ordered[0], "median": median, "max": ordered[-1],
            "range": ordered[-1] - ordered[0],
            "variance": variance}


def load_existing(run_dir, scenario, run_index):
    with open(run_dir / "experiment.json", encoding="utf-8") as fh:
        experiment = json.load(fh)
    with open(run_dir / "metrics.csv", newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    return {"scenario": scenario, "run": run_index + 1,
            "result": experiment["result"], "row": rows[-1],
            "experiment": experiment}


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Run FleetPulse-RJDAP Phase 2 A-D scenarios")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=0)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--tasks", type=int, default=1000)
    p.add_argument("--seed", type=int, default=361)
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--timeout", type=float, default=180.0)
    p.add_argument("--out", default=str(Path(tempfile.gettempdir()) / "rjdap-phase2-evidence"))
    p.add_argument("--config", default=str(REPO_ROOT / "config" / "scheduler_config.json"))
    p.add_argument("--python", default=sys.executable)
    p.add_argument("--dumpcap", default=r"C:\Program Files\Wireshark\dumpcap.exe")
    p.add_argument("--interface", default=r"\Device\NPF_Loopback")
    p.add_argument("--capture-tool", choices=["dumpcap", "tcpdump"], default="dumpcap")
    p.add_argument("--impairment-mode", choices=["software", "netem"], default="software",
                   help="netem requires an explicitly isolated Linux network namespace")
    p.add_argument("--no-capture", action="store_true")
    p.add_argument("--scenario", choices=SCENARIOS, default=None)
    p.add_argument("--skip-existing", action="store_true")
    return p.parse_args(argv)


def git_value(*args):
    try:
        return subprocess.check_output(["git", *args], cwd=str(REPO_ROOT),
                                       stderr=subprocess.DEVNULL, text=True).strip()
    except Exception:
        return ""


def terminate_workers(workers, keep_running=False):
    records = []
    for worker_id, proc, handle in workers:
        if proc.poll() is None and not keep_running:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)
        try:
            handle.close()
        except OSError:
            pass
        records.append({"worker_id": worker_id, "exit_code": proc.poll()})
    return records


def configure_netem(scenario, port, seed, transcript=None):
    """Configure only a container/namespace explicitly isolated by the caller."""
    if platform.system() != "Linux" or os.environ.get("FLEETPULSE_ISOLATED_NETEM") != "1":
        raise RuntimeError("netem requires Linux and FLEETPULSE_ISOLATED_NETEM=1 in an isolated namespace")
    transcript = [] if transcript is None else transcript

    def command(*args):
        result = subprocess.run(list(args), text=True, capture_output=True)
        transcript.append({"argv": list(args), "returncode": result.returncode,
                           "stdout": result.stdout, "stderr": result.stderr})
        if result.returncode:
            raise RuntimeError("netem command failed: %s: %s" % (args, result.stderr))
        return result

    # Refuse to replace an existing configuration, even inside the namespace.
    existing = json.loads(command("tc", "-j", "qdisc", "show", "dev", "lo").stdout)
    if any(item.get("kind") != "noqueue" for item in existing):
        raise RuntimeError("refusing to replace an existing loopback qdisc")
    try:
        if scenario == "scenario_C_egress_delay_150ms":
            command("tc", "qdisc", "add", "dev", "lo", "root", "handle", "1:",
                    "prio", "bands", "3", "priomap", *(["0"] * 16))
            command("tc", "qdisc", "add", "dev", "lo", "parent", "1:3", "handle", "30:",
                    "netem", "delay", "150ms")
            # Local IPv4 has a 20-byte IP header, then 8 UDP bytes. RJDAP's
            # message type is payload byte 3, so only ACK_RESULT reaches band 3.
            command("tc", "filter", "add", "dev", "lo", "parent", "1:", "protocol", "ip",
                    "prio", "1", "u32", "match", "ip", "protocol", "17", "0xff",
                    "match", "ip", "sport", str(port), "0xffff",
                    "match", "u8", "6", "0xff", "at", "31", "flowid", "1:3")
        elif scenario == "scenario_D_loss_10pct":
            command("tc", "qdisc", "add", "dev", "lo", "root", "handle", "10:",
                    "netem", "loss", "random", "10%", "seed", str(seed))
        command("tc", "-s", "-j", "qdisc", "show", "dev", "lo")
        command("tc", "-s", "-j", "filter", "show", "dev", "lo")
    except Exception:
        cleanup = subprocess.run(["tc", "qdisc", "del", "dev", "lo", "root"],
                                 text=True, capture_output=True)
        transcript.append({"argv": ["tc", "qdisc", "del", "dev", "lo", "root"],
                           "returncode": cleanup.returncode, "stdout": cleanup.stdout,
                           "stderr": cleanup.stderr})
        raise
    return transcript


def finish_netem(scenario, transcript, applied=True):
    for args in (["tc", "-s", "-j", "qdisc", "show", "dev", "lo"],
                 ["tc", "-s", "-j", "filter", "show", "dev", "lo"]):
        result = subprocess.run(args, text=True, capture_output=True)
        transcript.append({"argv": args, "returncode": result.returncode,
                           "stdout": result.stdout, "stderr": result.stderr})
    if applied and scenario in SCENARIOS[2:]:
        result = subprocess.run(["tc", "qdisc", "del", "dev", "lo", "root"],
                                text=True, capture_output=True)
        transcript.append({"argv": ["tc", "qdisc", "del", "dev", "lo", "root"],
                           "returncode": result.returncode, "stdout": result.stdout,
                           "stderr": result.stderr})
        if result.returncode:
            raise RuntimeError("netem cleanup failed: " + result.stderr)


def export_packet_records(capture_path, output):
    """Derive timestamped records from captured frames, never from event logs."""
    fields = ["timestamp", "source", "source_port", "destination", "destination_port",
              "msg_type", "task_id", "worker_id", "attempt_num", "receipt_status",
              "retransmission", "payload_hex"]
    count = 0
    accepted = set()
    with open(output, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        for stamp, src, sport, dst, dport, payload in read_capture(str(capture_path)):
            message = decode_message(payload)
            h = message.header
            writer.writerow(dict(zip(fields, ["%.9f" % stamp, src, sport, dst, dport,
                                  message.type.name, h.task_id, h.worker_id, h.attempt_num,
                                  h.receipt_status, int(bool(h.flags & 1)), payload.hex()])))
            count += 1
            if message.type == MsgType.TASK_RESULT:
                accepted.add(h.task_id)
    return {"records": count, "unique_result_task_ids": len(accepted),
            "sha256": hashlib.sha256(capture_path.read_bytes()).hexdigest()}


def run_one(scenario, run_index, args, out_dir, cfg, repo_info):
    run_id = "%s_run%d" % (scenario, run_index + 1)
    run_dir = out_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    seed = args.seed + run_index
    rng = random.Random(seed * 1000 + run_index + 1)

    started_iso = datetime.now(timezone.utc).isoformat()
    started_at = time.monotonic()
    event_path = run_dir / "events_server.csv"
    event_logger = CsvEventLogger(str(event_path), endpoint="server", scenario=scenario, run_id=run_id)

    tasks = TaskManager(generate_workload(args.tasks, seed))
    server = RJDAPServer(args.host, getattr(args, "port", 0), event_logger=event_logger, recv_timeout=0.05)
    server.registry.max_workers = max(16, args.workers)
    port = server.bind()

    base_send = server.send_to_worker
    base_sendto = server._sendto
    base_on_datagram = server._on_datagram
    impairment_mode = getattr(args, "impairment_mode", "software")
    timers = []
    workers = []
    crash = {}
    killed = False
    netem_transcript = []
    netem_applied = False

    def fault_send(worker_id, packet):
        nonlocal killed
        if (scenario == "scenario_B_hard_kill_worker_1" and not killed and worker_id == 1
                and tasks.counters()["completed"] >= max(1, int(args.tasks * 0.30))):
            victim = next((item for item in workers if item[0] == 1), None)
            if victim is not None and victim[1].poll() is None:
                # The scheduler has assigned this task but has not transmitted
                # it. Killing here guarantees unfinished assigned work even for
                # O(1) SUM_RANGE jobs with max_outstanding=1.
                outstanding = [inf.task_id for inf in scheduler.reassignment.for_worker(1)]
                if outstanding:
                    crash.update({"killed_at": time.monotonic(), "worker_id": 1,
                                  "outstanding_task_ids": outstanding,
                                  "trigger": "assigned_before_transmit_after_30pct"})
                    victim[1].kill()
                    victim[1].wait(timeout=3)
                    killed = True
                    event_logger.event("STATE", status="HARD_KILL", worker_id=1,
                                       task_id=decode_message(packet).header.task_id)
        if impairment_mode == "software" and scenario == "scenario_D_loss_10pct" and rng.random() < 0.10:
            return True
        return base_send(worker_id, packet)

    def fault_sendto(packet, addr, worker_id=None):
        try:
            message = decode_message(packet)
        except Exception:
            return base_sendto(packet, addr, worker_id)
        if impairment_mode == "software" and scenario == "scenario_C_egress_delay_150ms" and message.type == MsgType.ACK_RESULT:
            timer = threading.Timer(0.150, lambda: base_sendto(packet, addr, worker_id))
            timer.daemon = True
            timers.append(timer)
            timer.start()
            return True
        if impairment_mode == "software" and scenario == "scenario_D_loss_10pct" and message.type == MsgType.ACK_RESULT:
            if rng.random() < 0.10:
                return True
        return base_sendto(packet, addr, worker_id)

    def fault_on_datagram(data, addr):
        if impairment_mode == "software" and scenario == "scenario_D_loss_10pct":
            try:
                message = decode_message(data)
            except Exception:
                return base_on_datagram(data, addr)
            if message.type == MsgType.TASK_RESULT and rng.random() < 0.10:
                return None
        return base_on_datagram(data, addr)

    server._sendto = fault_sendto
    server._on_datagram = fault_on_datagram
    scheduler = Scheduler(tasks, send=fault_send, encode=protocol_encoder(),
                          config=cfg.to_dict())
    ledger = ResultManager(tasks, on_completed=scheduler.mark_completed,
                           logger=event_logger)
    monitor = HeartbeatMonitor(server.registry, event_logger=event_logger,
                               transition_log=TransitionLog(str(run_dir / "worker_transitions.csv")))
    monitor.attach(server)
    monitor.add_offline_listener(
        lambda wid: crash.update({"detected_offline_at": time.monotonic()}) if wid == 1 and killed else None)
    wire_phase2(server, scheduler, ledger, install_tick=False)
    server.set_result_handler(ledger.handle_result)

    joined = []
    releasing = {"value": False}

    def on_join(worker_id):
        if worker_id not in joined:
            joined.append(worker_id)
        if not releasing["value"] and len(joined) >= args.workers:
            releasing["value"] = True
            scheduler.dispatch_next()

    server.add_join_listener(on_join)

    capture_path = run_dir / ("%s.pcap" % run_id)
    capture_proc = None
    capture_error = None
    capture_cmd = None
    capture_output = ""
    capture_info = {}
    if not args.no_capture:
        if getattr(args, "capture_tool", "dumpcap") == "tcpdump":
            capture_cmd = [args.dumpcap, "-i", args.interface, "-n", "-U", "-s", "0",
                           "-w", str(capture_path), "udp port %d" % port]
        else:
            capture_cmd = [args.dumpcap, "-i", args.interface, "-n", "-F", "pcap",
                           "-f", "udp port %d" % port, "-w", str(capture_path)]
        try:
            capture_proc = subprocess.Popen(capture_cmd, stdout=subprocess.PIPE,
                                            stderr=subprocess.STDOUT, text=True)
        except Exception as exc:
            capture_error = repr(exc)

    failure = None
    try:
        if impairment_mode == "netem":
            configure_netem(scenario, port, seed, netem_transcript)
            netem_applied = True
        # Let capture attach before launching the first worker.
        if capture_proc is not None:
            time.sleep(0.3)
            if capture_proc.poll() is not None:
                raise RuntimeError("packet capture exited before worker startup")
        server.start()
        monitor.start()
        for worker_id in range(1, args.workers + 1):
            handle = open(run_dir / ("worker_%d.log" % worker_id), "w",
                          encoding="utf-8", buffering=1)
            cmd = [args.python, "-u", "-m", "client.worker",
                   "--worker-id", str(worker_id), "--server-host", args.host,
                   "--server-port", str(port)]
            proc = subprocess.Popen(cmd, cwd=str(REPO_ROOT), stdout=handle,
                                    stderr=subprocess.STDOUT, text=True)
            workers.append((worker_id, proc, handle))

        deadline = time.monotonic() + args.timeout
        while not scheduler.finished.is_set():
            now = time.monotonic()
            if now >= deadline:
                failure = "timeout after %.1fs" % args.timeout
                break

            scheduler.check_timeouts(now)

            dead = [(worker_id, proc.poll()) for worker_id, proc, _ in workers
                    if proc.poll() is not None and not (killed and worker_id == 1)]
            if dead and not scheduler.finished.is_set():
                failure = "worker exited early: %s" % dead
                break
            time.sleep(0.02)
        if killed:
            detection_deadline = time.monotonic() + monitor.offline_after + 1
            while "detected_offline_at" not in crash and time.monotonic() < detection_deadline:
                time.sleep(0.05)
        time.sleep(1.0 if scenario == "scenario_D_loss_10pct" else 0.3)
    except Exception as exc:
        failure = "runner error: %r" % (exc,)
    finally:
        worker_outcomes = terminate_workers(workers)
        for timer in timers:
            timer.join(timeout=1)
        server.stop()
        monitor.close()
        if capture_proc is not None:
            capture_proc.terminate()
            try:
                capture_output = capture_proc.communicate(timeout=5)[0]
            except subprocess.TimeoutExpired:
                capture_proc.kill()
                capture_output = capture_proc.communicate()[0]
            if capture_proc.returncode != 0 or not capture_path.exists():
                capture_error = capture_output.strip()
            (run_dir / "capture.log").write_text(capture_output, encoding="utf-8")
        if impairment_mode == "netem" and netem_transcript:
            try:
                finish_netem(scenario, netem_transcript, applied=netem_applied)
            except Exception as exc:
                failure = (failure or "") + " netem cleanup: " + repr(exc)
        try:
            event_logger.close()
        except Exception:
            pass

    if capture_path.exists():
        try:
            capture_info = export_packet_records(capture_path, run_dir / "packets.csv")
        except Exception as exc:
            capture_error = "invalid capture: %r" % (exc,)

    duration = time.monotonic() - started_at
    status = scheduler.status()
    ledger_stats = ledger.stats()
    merged_path = run_dir / "events.csv"
    merge_event_logs([event_path], str(merged_path))

    task_rows = []
    for task in scheduler.tasks.all_tasks():
        first = task.first_dispatch_ts
        done = task.done_ts
        relative_first = None if first is None or scheduler.start_time is None else first - scheduler.start_time
        relative_done = None if done is None or scheduler.start_time is None else done - scheduler.start_time
        task_rows.append({
            "run_id": run_id,
            "scenario": scenario,
            "task_id": task.task_id,
            "state": task.state.value,
            "attempts": task.attempt_num,
            "timeouts": task.timeouts,
            "reassigned": int(task.reassigned),
            "workers_tried": ";".join(str(w) for w in task.prev_workers),
            "completed_by": task.done_by_worker or "",
            "first_dispatch_s": relative_first if relative_first is not None else "",
            "done_s": relative_done if relative_done is not None else "",
            "latency_s": (relative_done - relative_first)
            if relative_done is not None and relative_first is not None else "",
            "result_correct": "" if task.result_correct is None else int(task.result_correct),
        })

    total_time = status["elapsed_s"] or 0.0
    metric_row = metrics_row(
        run_id,
        scenario,
        total_completion_time=round(total_time, 6),
        reassigned_task_count=status["reassigned_task_count"],
        reassignment_dispatches=status["reassignment_dispatches"],
        retried_same_worker=status["retried_same_worker"],
        timeouts=status["timeouts"],
        offline_requeues=status["offline_requeues"],
        tasks_completed=status["completed"],
        tasks_failed=status["failed"],
        erroneous=status["erroneous"],
        late_old_attempt_accepted=status["late_old_attempt_accepted"],
        stale_duplicates_ignored=status["stale_duplicates_ignored"],
        srtt_s=status["srtt_s"] if status["srtt_s"] is not None else "",
        duplicate_results_dropped=ledger_stats["duplicate_results_dropped"],
        worker_idle_time_ms=round(status["worker_idle_time_ms"], 6),
        rejected=ledger_stats["rejected_results"],
        conflict=ledger_stats["conflicts"],
        stale=ledger_stats["stale_results"],
    )

    checks = {
        "all_tasks_terminal": status["terminal"] == args.tasks,
        "all_tasks_done": status["completed"] == args.tasks,
        "ledger_registered_all": ledger_stats["accepted_results"] == args.tasks,
        "one_completion_per_task": all(t.done_count == 1 for t in scheduler.tasks.all_tasks()),
        "no_erroneous_results": status["erroneous"] == 0,
        "all_workers_registered": sorted(joined) == list(range(1, args.workers + 1)),
        "no_runner_failure": failure is None,
        "no_worker_retry_exhaustion": all(
            "ACK retry limit reached" not in (run_dir / ("worker_%d.log" % wid)).read_text(encoding="utf-8")
            for wid, _, _ in workers),
    }
    if not args.no_capture:
        checks["valid_packet_capture"] = (capture_error is None and capture_info.get("records", 0) > 0
                                          and capture_info.get("unique_result_task_ids") == args.tasks)
    if scenario == "scenario_A_baseline":
        checks["no_reassignments"] = status["reassigned_task_count"] == 0
        checks["no_duplicate_results"] = ledger_stats["duplicate_results_dropped"] == 0
    elif scenario == "scenario_B_hard_kill_worker_1":
        checks["worker_was_killed"] = killed
        checks["worker_had_unfinished_assignment"] = bool(crash.get("outstanding_task_ids"))
        checks["heartbeat_detected_offline"] = "detected_offline_at" in crash
        checks["reassigned_after_kill"] = status["reassigned_task_count"] > 0
        checks["killed_worker_assignment_completed_by_survivor"] = any(
            tasks.get(tid).done_count == 1 and tasks.get(tid).done_by_worker != 1
            and len(tasks.get(tid).prev_workers) > 1 and tasks.get(tid).prev_workers[0] == 1
            for tid in crash.get("outstanding_task_ids", []))
    elif scenario == "scenario_C_egress_delay_150ms":
        checks["no_spurious_reassignment"] = status["reassigned_task_count"] == 0
    elif scenario == "scenario_D_loss_10pct":
        checks["duplicate_results_dropped"] = ledger_stats["duplicate_results_dropped"] > 0

    result = "PASS" if all(checks.values()) else "FAIL"
    metric_row["success"] = int(result == "PASS")
    experiment = {
        "run_id": run_id,
        "scenario": scenario,
        "run": run_index + 1,
        "seed": seed,
        "impairment_mode": impairment_mode,
        "impairment_seed": seed * 1000 + run_index + 1 if impairment_mode == "software" else seed,
        "software_impairment": impairment_mode == "software" and scenario in SCENARIOS[2:],
        "netem_transcript": netem_transcript,
        "derived_seed_formula": "seed + run_index",
        "tasks": args.tasks,
        "workers": args.workers,
        "config": cfg.to_dict(),
        "max_attempts": cfg.max_attempts,
        "max_outstanding": cfg.max_outstanding,
        "host": socket.gethostname(),
        "python": sys.executable,
        "platform": platform.platform(),
        "branch": repo_info["branch"],
        "git_sha": repo_info["sha"],
        "repo": repo_info["remote"],
        "source_sha256": repo_info.get("source_sha256", {}),
        "dirty_status": repo_info.get("dirty_status", ""),
        "started": started_iso,
        "duration": round(duration, 6),
        "packet_capture_paths": [str(capture_path.resolve())] if capture_path.exists() else [],
        "capture_error": capture_error,
        "capture_command": capture_cmd,
        "capture_returncode": capture_proc.returncode if capture_proc is not None else None,
        "capture_verification": capture_info,
        "server_port": port,
        "crash": crash,
        "checks": checks,
        "result": result,
        "failure": failure,
        "scheduler": status,
        "ledger": ledger_stats,
        "worker_processes": worker_outcomes,
        "events_csv": str(merged_path.resolve()),
        "events_server_csv": str(event_path.resolve()),
        "task_csv": str((run_dir / "tasks.csv").resolve()),
        "metrics_csv": str((run_dir / "metrics.csv").resolve()),
    }
    export_task_csv(run_dir / "tasks.csv", task_rows)
    export_metrics_csv(run_dir / "metrics.csv", [metric_row])
    with open(run_dir / "experiment.json", "w", encoding="utf-8") as fh:
        json.dump(experiment, fh, indent=2, default=str)

    return {"scenario": scenario, "run": run_index + 1, "result": result,
            "row": metric_row, "experiment": experiment}


def main(argv=None):
    args = parse_args(argv)
    out_dir = Path(args.out)
    if not out_dir.is_absolute():
        out_dir = REPO_ROOT / out_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    cfg = TimeoutConfig.from_file(args.config) if Path(args.config).exists() else TimeoutConfig()
    repo_info = {
        "branch": git_value("rev-parse", "--abbrev-ref", "HEAD"),
        "sha": git_value("rev-parse", "HEAD"),
        "remote": git_value("remote", "get-url", "origin"),
        "dirty_status": git_value("status", "--porcelain=v1"),
    }
    repo_info_file = os.environ.get("FLEETPULSE_REPO_INFO_FILE")
    if repo_info_file:
        supplied = json.loads(Path(repo_info_file).read_text(encoding="utf-8"))
        for key in ("branch", "sha", "remote", "dirty_status"):
            if key in supplied:
                repo_info[key] = supplied[key]
    repo_info["source_sha256"] = {
        str(path.relative_to(REPO_ROOT)): hashlib.sha256(path.read_bytes()).hexdigest()
                          for folder in ["client", "server", "protocol", "common", "experiments", "config", "tools"]
                          for path in sorted((REPO_ROOT / folder).rglob("*"))
                          if path.is_file() and path.suffix in (".py", ".json", ".sh")
    }

    scenarios = [args.scenario] if args.scenario else SCENARIOS
    results = []
    for scenario in scenarios:
        for run_index in range(args.runs):
            run_dir = out_dir / ("%s_run%d" % (scenario, run_index + 1))
            if (args.skip_existing and (run_dir / "experiment.json").exists()
                    and (run_dir / "metrics.csv").exists()):
                result = load_existing(run_dir, scenario, run_index)
                previous = result["experiment"]
                expected = {"tasks": args.tasks, "workers": args.workers,
                            "seed": args.seed + run_index, "config": cfg.to_dict(),
                            "impairment_mode": args.impairment_mode}
                if any(previous.get(key) != value for key, value in expected.items()):
                    raise ValueError("existing run configuration differs; use a fresh output directory")
            else:
                result = run_one(scenario, run_index, args, out_dir, cfg, repo_info)
            results.append(result)
            print("%s run%d %s" % (scenario, run_index + 1, result["result"]), flush=True)

    export_metrics_csv(out_dir / "summary.csv", [item["row"] for item in results])
    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "repo": repo_info,
        "config": cfg.to_dict(),
        "runs": [item["experiment"] for item in results],
        "per_scenario": {},
    }
    for scenario in scenarios:
        scenario_rows = [item["row"] for item in results if item["scenario"] == scenario]
        summary["per_scenario"][scenario] = {
            "total_completion_time": summarize(float(r["total_completion_time"])
                                               for r in scenario_rows),
            "reassigned_task_count": summarize(int(r["reassigned_task_count"])
                                               for r in scenario_rows),
            "duplicate_results_dropped": summarize(int(r["duplicate_results_dropped"])
                                                   for r in scenario_rows),
            "worker_idle_time_ms": summarize(float(r["worker_idle_time_ms"])
                                             for r in scenario_rows),
            "passes": sum(1 for item in results if item["scenario"] == scenario
                          and item["result"] == "PASS"),
            "runs": args.runs,
        }
    with open(out_dir / "summary.json", "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2, default=str)

    failed = [item for item in results if item["result"] != "PASS"]
    print("evidence: %s" % out_dir.resolve(), flush=True)
    print("RESULT: %s (%d/%d runs passed)" %
          ("PASS" if not failed else "FAIL", len(results) - len(failed), len(results)),
          flush=True)
    return 0 if not failed else 1


if __name__ == "__main__":
    raise SystemExit(main())
