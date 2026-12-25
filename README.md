# FleetPulse-RJDAP

FleetPulse-RJDAP is a UDP task-processing system. A coordinator dispatches work, workers cache and retransmit results when acknowledgements are missing, and the coordinator accepts each valid task result once. The same application supports the original four-worker baseline and the heartbeat monitoring, adaptive timeouts, crash recovery, and network impairment experiments added in Phase 2.

The coordinator and workers use a 24-byte binary header, CRC32 payload checks and fragment reassembly. Each UDP application datagram is at most 512 bytes. The ledger accepts a valid result once per task during a server session. A timeout may cause another worker to repeat the computation.

## Requirements and installation

- Python 3.9 or newer. The application uses only the Python standard library.
- Git for cloning, and `pytest` for automated tests.
- Bash for the commands below on macOS/Linux; Windows users can use WSL for the Docker experiment workflow.
- Optional packet capture: Wireshark's `dumpcap` or `tcpdump` with capture permission.
- Genuine network impairment experiments: Docker with a Linux engine that supports `tc netem`.

Clone the repository and install the test dependency in a virtual environment:

```bash
git clone https://github.com/semaryamr51-prog/CSE361-RJDAP.git
cd CSE361-RJDAP
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install pytest
```

Run all commands from the project root on the main branch.

## Run the complete baseline

```bash
python3 experiments/run_baseline.py --workers 4 --tasks 1000 --timeout 300 --out results/demo
```

This starts the coordinator and four workers, processes 1,000 deterministic tasks, checks the results, and stops the processes. A successful run ends with `RESULT: PASS` and verifies four workers registered and used, 1,000 unique correct completions, 1,000 accepted acknowledgements, and no duplicate results in the clean baseline.

The output is saved under `results/demo/`. Use a fresh output path for every run: the baseline runner replaces files in an existing output directory. The preserved Phase 1 evidence is under [results/phase1/baseline/](results/phase1/baseline/); do not use that path for a new run.

## Run the server and workers manually

Start the server in one terminal:

```bash
python3 -m server.server --host 127.0.0.1 --port 9000
```

Start each worker in its own terminal:

```bash
python3 -m client.worker --worker-id 1 --server-host 127.0.0.1 --server-port 9000
python3 -m client.worker --worker-id 2 --server-host 127.0.0.1 --server-port 9000
python3 -m client.worker --worker-id 3 --server-host 127.0.0.1 --server-port 9000
python3 -m client.worker --worker-id 4 --server-host 127.0.0.1 --server-port 9000
```

These manual commands demonstrate registration and heartbeat monitoring. Use the baseline or recovery runner to generate and dispatch a workload automatically. Press `Ctrl+C` to stop manually launched processes. For workers on another machine, bind the server to an appropriate reachable address, set `--server-host` to that address, and allow the selected UDP port through the local firewall.

## Run automated tests

```bash
python3 -m pytest -q
```

The combined protocol, baseline, scheduling, reliability, recovery, acknowledgement, and result-ledger suite contains 217 tests. No packet capture privileges or Docker engine are required for the automated tests.

## Reproduce recovery and network experiments

The recovery runner starts and stops the coordinator and workers automatically. It accepts these scenario names:

| Scenario | Condition |
| --- | --- |
| `scenario_A_baseline` | Four workers, 1,000 sequential tasks, no impairment |
| `scenario_B_hard_kill_worker_1` | Kill Worker 1 during computation and verify recovery by a surviving worker |
| `scenario_C_egress_delay_150ms` | Delay server outbound `ACK_RESULT` messages by 150 ms |
| `scenario_D_loss_10pct` | Random 10% packet loss |

The runner waits for Worker 1 to start computing the selected task and kills it before execution finishes. It verifies timeout detection, reassignment and a single accepted completion. In all five final crash runs, Worker 3 completed task 301 on attempt 2.

### Local software impairment

Run one baseline without packet capture:

```bash
python3 -m experiments.phase2_recovery --scenario scenario_A_baseline --workers 4 --tasks 1000 --runs 1 --no-capture --out results/recovery-demo
```

Substitute another scenario name for a crash, delay, or loss run. `--runs 5` measures five runs per scenario; omit `--scenario` to run all four. The default `--impairment-mode software` injects delay/loss in the runner. It must be identified as software simulation, even when real traffic is captured.

For real macOS loopback capture with Wireshark installed:

```bash
python3 -m experiments.phase2_recovery --scenario scenario_C_egress_delay_150ms --workers 4 --tasks 1000 --runs 1 --dumpcap /Applications/Wireshark.app/Contents/MacOS/dumpcap --interface lo0 --out results/captured-delay-demo
```

On Linux, select the installed `dumpcap` path and `--interface lo`. For `tcpdump`, also pass `--capture-tool tcpdump` and supply its path through `--dumpcap`. Use a new output directory; the recovery runner refuses to overwrite an existing run. `--skip-existing` can resume saved runs only when their workload configuration matches.

### Genuine Linux netem in Docker

On Linux, run from a checkout that Docker can read:

```bash
bash experiments/netem/run_netem_docker.sh
```

The wrapper builds the Linux image and runs each scenario five times with seeds 361-365, four workers and 1,000 tasks. Scenario A allows one outstanding task. B, C and D allow up to 16. Each run records a capture with dumpcap. The default output is a new timestamped directory under results/phase2/.

On macOS, start Docker Desktop and use a checkout and output directory under `/tmp` to avoid protected Desktop folder bind-mount restrictions:

```bash
NETEM_WORK_DIR="$(mktemp -d /tmp/fleetpulse-netem-work.XXXXXX)"
NETEM_OUT_DIR="$(mktemp -d /tmp/fleetpulse-netem-results.XXXXXX)"
git clone https://github.com/semaryamr51-prog/CSE361-RJDAP.git "$NETEM_WORK_DIR/project"
cd "$NETEM_WORK_DIR/project"
bash experiments/netem/run_netem_docker.sh "$NETEM_OUT_DIR"
```

Use the assessment branch when cloning if it differs from the default branch. Keep the completed directory printed as `evidence:`; copy it to persistent storage before temporary folders are cleared.

Building the image requires internet access to download its base image and Linux packages. The experiment container uses `--network none`, read-only source access, and a dedicated writable evidence directory. All capabilities are dropped except `NET_ADMIN` for container-local netem rules and `NET_RAW` for capture, with privilege escalation disabled. Only the container's loopback traffic is impaired; no physical host network interface is modified. Scenario C selects server ACK packets. Scenario D impairs all container loopback traffic, including registration and heartbeats.

Normal completion stops workers/capture, removes applied rules, and removes the container. If the Docker client disconnects and an experiment remains running, identify that specific container with `docker ps --filter ancestor=fleetpulse-netem:phase2` and stop it with `docker stop --time 10 CONTAINER_ID`, replacing `CONTAINER_ID` with the displayed ID. Container removal destroys its isolated network namespace and remaining rules. The Linux kernel must support netem and seeded loss; setup errors and failed measurements are retained as failures.

## Configuration and output

Pass `--config path/to/config.json` to the recovery runner to select scheduler settings. The shipped [config/scheduler_config.json](config/scheduler_config.json) uses:

| Setting | Default | Meaning |
| --- | --- | --- |
| `max_outstanding` | `1` | Maximum tasks awaiting results across all workers |
| `max_attempts` | `5` | Dispatch attempts allowed per task |
| `initial_timeout_s` | `1.0` | Initial task timeout |
| `min_timeout_s`, `max_timeout_s` | `0.65`, `8.0` | Timeout bounds |
| `adaptive` | `true` | Estimate task timeouts from measured result round trips |
| `alpha`, `beta`, `k` | `0.125`, `0.25`, `4.0` | Round-trip estimator parameters |
| `backoff` | `2.0` | Timeout multiplier for later attempts |
| `tick_s` | `0.05` | Scheduler timeout polling interval |

Workers wait 350 ms for the first result receipt and allow seven cached retries. The wait doubles up to a one-second cap. The nominal retry window is 7.05 seconds. After the queue finishes, the runner allows 9.65 seconds for outstanding receipts. It checks surviving workers for unresolved results and exhausted retries. Registration retries every 500 ms within its deadline.

Each run stores configuration, source hashes, checks and command transcripts in experiment.json, plus worker logs, events.csv, tasks.csv and metrics.csv. With capture enabled, packets.csv comes from the PCAP. Campaign summaries are in summary.csv and summary.json.

Metrics include total_completion_time (seconds), reassigned_task_count (distinct tasks moved to another worker), duplicate_results_dropped and worker_idle_time_ms. The crash victim cannot export a final idle measurement. Use measured_workers_idle_time_ms for the three survivors and leave the four-worker total unavailable. The analysis reports minimum, median, maximum and range over successful configured runs. Failed runs remain in the original evidence.

Analyze both final campaigns together. The plot command requires matplotlib. Omit --plot-out and the installation step for text results only.

```bash
python3 -m pip install matplotlib
python3 -m experiments.analyze_results results/phase2/netem-campaign-20261224T163511Z results/phase2/netem-campaign-20261224T163806Z --json-out /tmp/fleetpulse-metrics.json --plot-out /tmp/fleetpulse-plots
```

Inspect an existing PCAP with:

```bash
python3 -m tools.packet_decoder --pcap results/phase2/netem-campaign-20261224T163511Z/scenario_A_baseline_run1/scenario_A_baseline_run1.pcap
```

## Final validation evidence

The final Linux netem measurements for revision 36c079a cover 23 runs and 23 PCAPs with 71,999 decoded datagrams. Every run completed 1,000 tasks correctly with one accepted result per task.

- Sequential baseline (A) — 5/5 passed with zero duplicate executions.
- Worker crash (B) — 5/5 passed with successful reassignment.
- Delayed acknowledgments (C) — 5/5 passed with 150 ms outbound ACK delay.
- Severe loss (D) — 8/8 passed at 10% configured loss, with 89-134 duplicate results suppressed per run and no exhausted retries.

Primary campaign (20 runs, seeds 361-365)

[results/phase2/netem-campaign-20261224T163511Z/](results/phase2/netem-campaign-20261224T163511Z/)

Supplemental loss campaign (3 runs, seeds 366-368)

[results/phase2/netem-campaign-20261224T163806Z/](results/phase2/netem-campaign-20261224T163806Z/)

Use the campaign directory and seed to distinguish repeated run numbers. Earlier campaigns include failed trials and are retained separately. The original Phase 1 baseline is in results/phase1/baseline/.

To repeat the full campaign, use two new, empty output directories from a Docker-accessible checkout.

~~~bash
bash experiments/netem/run_netem_docker.sh results/fresh-main
bash experiments/netem/run_netem_docker.sh results/fresh-loss --scenario scenario_D_loss_10pct --seed 366 --runs 3
~~~

## Project files

| Path | Purpose |
| --- | --- |
| `protocol/` | Header/message codec, payload integrity, fragmentation utilities |
| `server/` | UDP coordinator, worker registry, scheduler, timeouts, recovery, result ledger |
| `client/` | Task execution, registration, heartbeats and result retries |
| `common/` | Shared event logging |
| `demo/` | Local web demo for live scenarios and recorded campaign evidence |
| `experiments/` | Baseline, recovery scenarios, netem tooling in `netem/`, demonstration scripts in `demos/` and metric analysis |
| `config/` | Scheduler settings |
| `tests/` | Protocol, baseline and reliability regression tests |
| `tools/` | Capture parsing and packet decoding |
| `results/` | Preserved measurements, logs, PCAPs and verification artifacts |

Course design documents, technical reports and presentation materials are submitted separately through the LMS.

## Interactive demo

The local FleetPulse demo presents the 23 recorded campaign runs and can run the four scenarios live:

```bash
python3 demo/app.py
```

Open the URL printed in the terminal. On macOS, `demo/Launch FleetPulse.command` starts the same demo and opens the browser.

## Demo videos

[Phase 1 demo video folder](https://drive.google.com/drive/folders/1QgLn5jLRmvCg1HSLwY1fgvhS3LumOjAD?usp=drive_link)
