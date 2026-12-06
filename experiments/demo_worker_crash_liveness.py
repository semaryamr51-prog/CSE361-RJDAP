"""Member 2 evidence: Worker 1 is hard-killed while executing a task, the
server marks it OFFLINE on its own, sends exactly one worker_offline event,
and keeps receiving results and sending ACKs for Workers 2-4.

Task reassignment is Member 4's part and is NOT done here; the demo only
hands small tasks straight to the surviving workers to prove the server keeps
talking to them.

python experiments/demo_worker_crash_liveness.py --run-id 1
"""

import argparse
import csv
import json
import logging
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from protocol.header import MsgType, ReceiptStatus  # noqa: E402
from protocol.messages import (  # noqa: E402
    OP_HASH_SCAN, OP_SUM_RANGE, encode_message, pack_dispatch,
)
from server.heartbeat_monitor import HeartbeatMonitor, TransitionLog  # noqa: E402
from server.server import CsvEventLog, RJDAPServer  # noqa: E402
from server.worker_registry import ACTIVE, OFFLINE, SUSPECT  # noqa: E402


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--run-id", default="1")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=0)
    p.add_argument("--heartbeat-ms", type=int, default=500)
    p.add_argument("--suspect-misses", type=int, default=3)
    p.add_argument("--offline-misses", type=int, default=6)
    p.add_argument("--warmup", type=float, default=5.0,
                   help="seconds of normal operation before the kill")
    p.add_argument("--after", type=float, default=3.0,
                   help="seconds to keep serving survivors after OFFLINE")
    p.add_argument("--out", default="results/phase2/liveness_demo")
    p.add_argument("--python", default=sys.executable)
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    out = Path(args.out)
    if not out.is_absolute():
        out = REPO_ROOT / out
    out = out / ("run_%s" % args.run_id)
    out.mkdir(parents=True, exist_ok=True)
    for name in ("events_server.csv", "worker_transitions.csv"):
        (out / name).unlink(missing_ok=True)

    log_fh = open(out / "run.log", "w", encoding="utf-8", buffering=1)

    def say(text):
        line = "[%s] %s" % (datetime.now().strftime("%H:%M:%S.%f")[:-3], text)
        print(line, flush=True)
        log_fh.write(line + "\n")

    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(name)s: %(message)s")

    events = CsvEventLog(str(out / "events_server.csv"))
    server = RJDAPServer(args.host, args.port, event_logger=events, recv_timeout=0.05,
                         heartbeat_interval_ms=args.heartbeat_ms)
    monitor = HeartbeatMonitor(server.registry, interval_ms=args.heartbeat_ms,
                               suspect_misses=args.suspect_misses,
                               offline_misses=args.offline_misses,
                               transition_log=TransitionLog(str(out / "worker_transitions.csv")))
    monitor.attach(server)

    offline_events = []
    monitor.add_offline_listener(lambda wid: offline_events.append((wid, time.monotonic())))

    lock = threading.Lock()
    results = []            # (mono, worker_id, task_id)
    accepted = set()

    def on_result(msg, addr):
        h = msg.header
        with lock:
            results.append((time.monotonic(), h.worker_id, h.task_id))
            if h.task_id in accepted:
                return ReceiptStatus.DUPLICATE
            accepted.add(h.task_id)
        return ReceiptStatus.ACCEPTED

    server.set_result_handler(on_result)
    joined = []
    server.add_join_listener(joined.append)

    port = server.bind()
    server.start()
    monitor.start()
    say("server on %s:%d heartbeat=%dms suspect=%.1fs offline=%.1fs run=%s"
        % (args.host, port, args.heartbeat_ms, monitor.suspect_after,
           monitor.offline_after, args.run_id))

    procs = {}
    for wid in (1, 2, 3, 4):
        fh = open(out / ("worker_%d.log" % wid), "w", encoding="utf-8", buffering=1)
        cmd = [args.python, "-u", "-m", "experiments.heartbeat_worker", "--worker-id", str(wid),
               "--server-host", args.host, "--server-port", str(port)]
        procs[wid] = (subprocess.Popen(cmd, cwd=str(REPO_ROOT), stdout=fh,
                                       stderr=subprocess.STDOUT), fh)
        say("spawned worker %d pid=%d" % (wid, procs[wid][0].pid))

    failure = None
    kill_mono = None
    next_task = [1000]

    def dispatch(wid, op, a1, a2, a3=0, task_id=None):
        if task_id is None:
            next_task[0] += 1
            task_id = next_task[0]
        pkt = encode_message(MsgType.TASK_DISPATCH, pack_dispatch(op, a1, a2, a3),
                             task_id=task_id, worker_id=wid, attempt_num=1,
                             msg_seq=server.next_seq())
        return server.send_to_worker(wid, pkt), task_id

    try:
        deadline = time.monotonic() + 10
        while len(set(joined)) < 4 and time.monotonic() < deadline:
            time.sleep(0.05)
        if len(set(joined)) < 4:
            raise RuntimeError("only %s joined" % sorted(set(joined)))
        say("all 4 workers registered")

        say("normal operation for %.1fs (no task traffic, heartbeats only)" % args.warmup)
        time.sleep(args.warmup)
        before_kill = {s["worker_id"]: s["status"] for s in server.registry.snapshot()}
        say("states before kill: %s" % before_kill)

        # a long HASH_SCAN keeps worker 1 busy for many seconds
        ok, long_task = dispatch(1, OP_HASH_SCAN, 0, 50_000_000, 1 << 20, task_id=1)
        say("dispatched long HASH_SCAN task %d to worker 1 (sent=%s)" % (long_task, ok))
        time.sleep(1.0)
        busy = not any(t == long_task for _, _, t in results)
        say("worker 1 still executing task %d: %s" % (long_task, busy))

        proc1 = procs[1][0]
        proc1.kill()   # SIGKILL on Linux/macOS, TerminateProcess on Windows
        kill_mono = time.monotonic()
        proc1.wait(timeout=5)
        say("HARD KILL worker 1 pid=%d exit=%s" % (proc1.pid, proc1.returncode))

        # keep the survivors busy with small tasks the whole time
        survivors = [2, 3, 4]
        i = 0
        end_by = kill_mono + monitor.offline_after + 5 + args.after
        offline_seen_at = None
        while time.monotonic() < end_by:
            wid = survivors[i % 3]
            i += 1
            dispatch(wid, OP_SUM_RANGE, i, i + 1000)
            time.sleep(0.1)
            if offline_events and offline_seen_at is None:
                offline_seen_at = offline_events[0][1]
                say("OFFLINE event for worker %d, %.0f ms after the kill"
                    % (offline_events[0][0], (offline_seen_at - kill_mono) * 1000))
                end_by = time.monotonic() + args.after
        if offline_seen_at is None:
            failure = "worker 1 never went OFFLINE"
        time.sleep(0.5)  # last ACKs
    except Exception as exc:
        failure = "runner error: %r" % (exc,)
        say(failure)
    finally:
        for wid, (proc, fh) in procs.items():
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
            fh.close()
        server.stop()
        monitor.close()
        events.close()

    snap = {s["worker_id"]: s for s in server.registry.snapshot()}
    rows = list(csv.DictReader(open(out / "worker_transitions.csv", encoding="utf-8")))
    trans = [(int(r["worker_id"]), r["old_status"], r["new_status"], r["reason"],
              float(r["mono"])) for r in rows]
    pre_kill_bad = [t for t in trans if kill_mono and t[4] < kill_mono
                    and t[2] in (SUSPECT, OFFLINE)]
    survivor_bad = [t for t in trans if t[0] != 1 and t[2] in (SUSPECT, OFFLINE)]
    offline_mono = offline_events[0][1] if offline_events else None
    after_offline = [r for r in results if offline_mono and r[0] > offline_mono]
    acks = list(csv.DictReader(open(out / "events_server.csv", encoding="utf-8")))
    ack_after = {}
    for r in acks:
        if (r["direction"] == "TX" and r["msg_type"] == "ACK_RESULT" and r["status"] == "SENT"
                and offline_mono and float(r["mono"]) > offline_mono):
            ack_after[int(r["worker_id"])] = ack_after.get(int(r["worker_id"]), 0) + 1
    detect_ms = None if not (offline_mono and kill_mono) else (offline_mono - kill_mono) * 1000

    checks = {
        "four_workers_active_before_kill": all(
            before_kill.get(w) == ACTIVE for w in (1, 2, 3, 4)) if kill_mono else False,
        "no_false_suspect_or_offline_before_kill": not pre_kill_bad,
        "worker1_killed_while_busy": kill_mono is not None and not any(
            t == 1 for _, _, t in results),
        "worker1_offline": snap.get(1, {}).get("status") == OFFLINE,
        "exactly_one_offline_notification": [w for w, _ in offline_events] == [1],
        # silence is counted from the last packet, which can be up to one
        # heartbeat interval before the kill
        "detection_within_bounds": detect_ms is not None
        and (monitor.offline_after * 1000 - args.heartbeat_ms - 50) <= detect_ms
        <= monitor.offline_after * 1000 + args.heartbeat_ms,
        "survivors_still_active": all(snap.get(w, {}).get("status") == ACTIVE for w in (2, 3, 4)),
        "survivors_never_suspected": not survivor_bad,
        "results_from_survivors_after_offline": sorted({r[1] for r in after_offline}) == [2, 3, 4],
        "acks_to_survivors_after_offline": sorted(ack_after) == [2, 3, 4],
        "no_runner_failure": failure is None,
    }
    passed = all(checks.values())
    summary = {
        "scenario": "worker crash: liveness detection (Member 2)",
        "run_id": args.run_id,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "result": "PASS" if passed else "FAIL",
        "config": {"heartbeat_ms": args.heartbeat_ms, "suspect_after_s": monitor.suspect_after,
                   "offline_after_s": monitor.offline_after, "warmup_s": args.warmup},
        "detection_latency_ms": None if detect_ms is None else round(detect_ms, 1),
        "results_after_offline": len(after_offline),
        "acks_after_offline_per_worker": ack_after,
        "monitor_stats": monitor.stats,
        "registry": list(snap.values()),
        "transitions": [{"worker_id": t[0], "old": t[1], "new": t[2], "reason": t[3]}
                        for t in trans],
        "checks": checks,
        "failure": failure,
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2))
    for name, ok in checks.items():
        say("%-42s %s" % (name, "ok" if ok else "FAIL"))
    say("detection latency: %s ms" % summary["detection_latency_ms"])
    say("RESULT: %s" % summary["result"])
    log_fh.close()
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
