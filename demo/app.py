import argparse
import csv
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock
from urllib.parse import urlsplit

DEMO = Path(__file__).resolve().parent
ROOT = DEMO.parent
sys.path.insert(0, str(ROOT))
from experiments.phase2_recovery import SCENARIOS

CAMPAIGNS = ("netem-campaign-20261224T163511Z", "netem-campaign-20261224T163806Z")
STATIC = {"/": ("index.html", "text/html"), "/app.js": ("app.js", "text/javascript"),
          "/style.css": ("style.css", "text/css")}


def load_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def result_data(run):
    scheduler = run.get("scheduler", {})
    return {key: run.get(key) for key in ("scenario", "seed", "workers", "tasks", "result", "crash")} | {
        "completed": scheduler.get("completed"), "seconds": scheduler.get("elapsed_s"),
        "reassigned": scheduler.get("reassigned_task_count"),
        "duplicates": run.get("ledger", {}).get("duplicate_results_dropped"),
        "failedChecks": [name for name, passed in run.get("checks", {}).items() if not passed],
    }


def artifacts(folder):
    return sorted(p.name for p in folder.iterdir() if p.is_file() and p.suffix in
                  {".log", ".csv", ".pcap", ".json"} and not p.is_symlink()) if folder.is_dir() else []


def recorded_cases():
    cases = {}
    counts = dict.fromkeys(SCENARIOS, 0)
    for name in CAMPAIGNS:
        folder = ROOT / "results" / "phase2" / name
        for run in load_json(folder / "summary.json")["runs"]:
            scenario = run["scenario"]
            counts[scenario] += 1
            run_folder = folder / run["run_id"]
            case_id = f"{SCENARIOS.index(scenario)}-{counts[scenario]}"
            cases[case_id] = (run_folder, result_data(run) | {
                "id": case_id, "number": counts[scenario], "files": artifacts(run_folder),
            })
    if list(counts.values()) != [5, 5, 5, 8]:
        raise ValueError("The final recorded campaign is incomplete")
    return cases


class LiveRun:
    def __init__(self, output, scenario, seed):
        self.output = output
        self.scenario = scenario
        self.seed = seed
        self.folder = output / f"{scenario}_run1"
        config = load_json(ROOT / "config" / "scheduler_config.json")
        config["max_outstanding"] = 1 if scenario == SCENARIOS[0] else 16
        cfg = output / "scheduler_config.json"
        cfg.write_text(json.dumps(config), encoding="utf-8")
        with (output / "runner.log").open("wb") as log:
            self.process = subprocess.Popen([
                sys.executable, "-u", "-m", "experiments.phase2_recovery",
                "--scenario", scenario, "--seed", str(seed), "--runs", "1", "--workers", "4",
                "--tasks", "1000", "--config", str(cfg), "--out", str(output),
                "--impairment-mode", "software", "--no-capture",
            ], cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, start_new_session=os.name != "nt")

    def status(self):
        code = self.process.poll()
        workers, completed = set(), set()
        events = []
        event_file = self.folder / "events_server.csv"
        if event_file.exists():
            with event_file.open(newline="", encoding="utf-8") as log:
                for row in csv.DictReader(log):
                    if row.get("status") == "JOIN_ACCEPTED":
                        workers.add(row["worker_id"])
                    if row.get("direction") == "DECIDE" and row.get("verdict") == "ACCEPTED":
                        completed.add(row["task_id"])
                    if row.get("direction") == "STATE" and "OFFLINE" in (row.get("status") or ""):
                        events.append(f"Worker {row['worker_id']} · {row['status']}")
        result = {"scenario": self.scenario, "seed": self.seed, "completed": len(completed),
                  "tasks": 1000, "result": "Running" if code is None else "Error"}
        summary = self.output / "summary.json"
        if code is not None and summary.is_file():
            result.update(result_data(load_json(summary)["runs"][0]))
        with (self.output / "runner.log").open("rb") as log:
            log.seek(max(0, log.seek(0, 2) - 6000))
            tail = log.read().decode("utf-8", errors="replace")
        return result | {"id": self.output.name, "exitCode": code, "registered": len(workers),
                         "events": events[-8:], "tail": tail, "path": str(self.output),
                         "files": ["runner.log"] + artifacts(self.folder)}


def stop_process(process):
    if process.poll() is not None:
        return
    try:
        if os.name == "nt":
            process.terminate()
        else:
            os.killpg(process.pid, signal.SIGTERM)
        process.wait(timeout=3)
    except ProcessLookupError:
        pass
    except subprocess.TimeoutExpired:
        if os.name == "nt":
            process.kill()
        else:
            os.killpg(process.pid, signal.SIGKILL)
        process.wait()


def default_output_dir(platform=None, home=None, env=None):
    platform = sys.platform if platform is None else platform
    home = Path.home() if home is None else Path(home)
    env = os.environ if env is None else env
    if platform.startswith("win"):
        base = Path(env.get("LOCALAPPDATA") or home / "AppData" / "Local")
    elif platform == "darwin":
        base = home / "Library" / "Application Support"
    else:
        base = Path(env.get("XDG_DATA_HOME") or home / ".local" / "share")
    return base / "FleetPulse" / "live"


class App(ThreadingHTTPServer):
    def __init__(self, port, output):
        self.output = output
        self.cases = recorded_cases()
        self.run = None
        self.lock = Lock()
        self.token = secrets.token_urlsafe(24)
        super().__init__(("127.0.0.1", port), Handler)
        self.host = f"127.0.0.1:{self.server_port}"
        self.url = f"http://{self.host}"

    def server_close(self):
        super().server_close()
        if self.run:
            stop_process(self.run.process)


class Handler(BaseHTTPRequestHandler):
    def send_headers(self, code, mime, size):
        self.send_response(code)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(size))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; base-uri 'none'")
        if mime == "application/vnd.tcpdump.pcap":
            self.send_header("Content-Disposition", "attachment")
        self.end_headers()

    def send_json(self, data, code=200):
        body = json.dumps(data).encode()
        self.send_headers(code, "application/json", len(body))
        self.wfile.write(body)

    def send_file(self, path, mime):
        with path.open("rb") as file:
            self.send_headers(200, mime, os.fstat(file.fileno()).st_size)
            shutil.copyfileobj(file, self.wfile)

    def do_GET(self):
        app = self.server
        if self.headers.get("Host") != app.host:
            return self.send_error(403)
        path = urlsplit(self.path).path
        if path in STATIC:
            name, mime = STATIC[path]
            return self.send_file(DEMO / name, mime)
        if path == "/api/cases":
            return self.send_json({"cases": [case for _, case in app.cases.values()], "token": app.token})
        run = app.run
        if path == "/api/live":
            return self.send_json(run.status() if run else None)
        parts = path.strip("/").split("/")
        if len(parts) == 4 and parts[0] == "files":
            _, source, key, name = parts
            folder = None
            if source == "saved" and key in app.cases:
                folder, _ = app.cases[key]
            elif source == "live" and run and key == run.output.name:
                folder = run.output if name == "runner.log" else run.folder
            if folder and name in artifacts(folder):
                mime = ("application/vnd.tcpdump.pcap" if name.endswith(".pcap")
                        else "text/plain; charset=utf-8")
                return self.send_file(folder / name, mime)
        self.send_error(404)

    def do_POST(self):
        app = self.server
        headers = self.headers
        if (self.headers.get("Host") != app.host or headers.get("Origin") != app.url
                or headers.get("X-Demo-Token") != app.token):
            return self.send_json({"error": "Open the app through its local launcher."}, 403)
        if self.path != "/api/live":
            return self.send_error(404)
        try:
            size = int(headers.get("Content-Length", 0))
            if not 0 < size <= 1024:
                raise ValueError()
            request = json.loads(self.rfile.read(size))
            scenario, seed = request["scenario"], request["seed"]
            if scenario not in SCENARIOS or type(seed) is not int or not 0 <= seed <= 2147483647:
                raise ValueError()
        except (KeyError, TypeError, ValueError):
            return self.send_json({"error": "Invalid scenario or seed."}, 400)
        with app.lock:
            if app.run and app.run.process.poll() is None:
                return self.send_json({"error": "A scenario is already running."}, 409)
            try:
                output = Path(tempfile.mkdtemp(prefix="run-", dir=app.output))
                app.run = LiveRun(output, scenario, seed)
            except OSError as exc:
                return self.send_json({"error": f"Unable to start runner: {exc}"}, 500)
            return self.send_json(app.run.status(), 202)


def main():
    parser = argparse.ArgumentParser(description="Serve the local FleetPulse demo")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--open", action="store_true")
    parser.add_argument("--output", type=Path, default=default_output_dir())
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    with App(args.port, args.output) as app:
        print(f"FleetPulse is ready at {app.url}", flush=True)
        if args.open:
            webbrowser.open(app.url)
        try:
            app.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
