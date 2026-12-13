# FleetPulse-RJDAP

FleetPulse-RJDAP is a UDP task-processing system. A coordinator dispatches work, workers cache and retransmit results when acknowledgements are missing, and the coordinator accepts each valid task result once. The same application supports the original four-worker baseline and the heartbeat monitoring, adaptive timeouts, crash recovery, and network impairment experiments added in Phase 2.

The protocol codec provides a compact binary header, CRC32 payload checks, and fragmentation/reassembly utilities. Task scheduling and the result ledger track task IDs, workers, and issued attempts to reject invalid results and suppress duplicates. Result acceptance is at most once; a task can be computed again after a timeout or worker failure.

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

For a review checkout of the integration branch, use `git clone --branch integration/phase2 https://github.com/semaryamr51-prog/CSE361-RJDAP.git` instead. Run application and test commands from the project root.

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

The combined protocol, baseline, scheduling, reliability, recovery, acknowledgement, and result-ledger suite contains 193 tests. No packet capture privileges or Docker engine are required for the automated tests.

## Reproduce recovery and network experiments

The recovery runner starts and stops the coordinator and workers automatically. It accepts these scenario names:

| Scenario | Condition |
| --- | --- |
| `scenario_A_baseline` | Four workers, 1,000 tasks, no impairment |
| `scenario_B_hard_kill_worker_1` | Hard-kill Worker 1 with unfinished assigned work; detect failure and reassign tasks |
| `scenario_C_egress_delay_150ms` | Delay server outbound `ACK_RESULT` messages by 150 ms |
| `scenario_D_loss_10pct` | Random 10% packet loss |

The crash trigger is recorded as an assignment before transmission after at least 30% completion. It ensures unfinished assigned work even for the fast numeric tasks. It does not claim the worker was executing that particular task at termination. The runner waits for natural heartbeat timeout detection and verifies completion by a surviving worker.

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
bash experiments/run_netem_docker.sh
```

The wrapper builds the image from [experiments/Dockerfile.netem](experiments/Dockerfile.netem), creates a separate scheduler configuration with `max_outstanding=16`, and measures five runs of each scenario with four workers and 1,000 tasks. Seeds are 361 through 365. It captures every run with `dumpcap` and writes evidence to a fresh timestamped directory under `results/phase2/`. An optional first argument selects a different empty output directory.

On macOS, start Docker Desktop and use a checkout and output directory under `/tmp` to avoid protected Desktop folder bind-mount restrictions:

```bash
NETEM_WORK_DIR="$(mktemp -d /tmp/fleetpulse-netem-work.XXXXXX)"
NETEM_OUT_DIR="$(mktemp -d /tmp/fleetpulse-netem-results.XXXXXX)"
git clone https://github.com/semaryamr51-prog/CSE361-RJDAP.git "$NETEM_WORK_DIR/project"
cd "$NETEM_WORK_DIR/project"
bash experiments/run_netem_docker.sh "$NETEM_OUT_DIR"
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
| `min_timeout_s`, `max_timeout_s` | `0.25`, `8.0` | Timeout bounds |
| `adaptive` | `true` | Estimate task timeouts from measured result round trips |
| `alpha`, `beta`, `k` | `0.125`, `0.25`, `4.0` | Round-trip estimator parameters |
| `backoff` | `2.0` | Timeout multiplier for later attempts |
| `tick_s` | `0.05` | Scheduler timeout polling interval |

The Docker wrapper saves its `max_outstanding=16` configuration alongside the evidence and leaves the shipped defaults unchanged. Workers start with a 350 ms ACK timeout and permit four cached-result retries with exponential backoff. Registration retries every 500 ms within its deadline. See `python3 -m server.server --help` for heartbeat settings and `python3 -m experiments.phase2_recovery --help` for all runner options.

Each recovery run contains `experiment.json` (configuration, seeds, source hashes, environment, checks and outcome), event CSVs, worker logs, `tasks.csv`, `metrics.csv`, and capture files when enabled. `packets.csv` is derived from captured frames. Netem runs record the applied commands, rules, counters and cleanup. A campaign saves `summary.csv` and `summary.json`; verified campaigns also retain independent `verification.json` results and aggregate metrics.

The required metrics are `total_completion_time` in seconds, distinct `reassigned_task_count`, `duplicate_results_dropped`, and aggregate scheduler-observed `worker_idle_time_ms`. Idle time counts online workers without assigned tasks during workload execution. Summaries calculate minimum, median, maximum and range from the measured values, including retained failed runs.

Analyze the preserved Linux campaign without running experiments:

```bash
python3 -m experiments.analyze_results results/phase2/netem-campaign-20261213T165141Z --json-out /tmp/fleetpulse-metrics.json
```

Inspect an existing PCAP with:

```bash
python3 -m tools.packet_decoder --pcap results/phase2/netem-campaign-20261213T165141Z/scenario_A_baseline_run1/scenario_A_baseline_run1.pcap
```

## Preserved validation evidence

| Evidence | Location | Outcome |
| --- | --- | --- |
| Original Phase 1 baseline | [results/phase1/baseline/](results/phase1/baseline/) | 1,000 unique tasks, four workers, PASS |
| Baseline using the reliability implementation | [results/phase2/readme-demo-20261213T162600Z/](results/phase2/readme-demo-20261213T162600Z/) | 1,000 unique tasks, four workers, PASS |
| Earlier heartbeat recovery demo | [results/phase2/liveness_demo/](results/phase2/liveness_demo/) | Original logs and measurements preserved |
| Software impairment campaign | [results/phase2/software-validation-20261213T161429Z/](results/phase2/software-validation-20261213T161429Z/) | 20 measured runs, 20 real PCAPs, 19/20 strict PASS |
| Linux netem pilot | [results/phase2/netem-pilot-20261213T165006Z/](results/phase2/netem-pilot-20261213T165006Z/) | One measured delayed-ACK run, one verified PCAP, PASS |
| Linux netem campaign | [results/phase2/netem-campaign-20261213T165141Z/](results/phase2/netem-campaign-20261213T165141Z/) | 20/20 PASS: five runs and five verified PCAPs per scenario |

Every campaign workload completed 1,000 unique correct tasks. The Linux campaign's C5 PCAP omits 13 final ACK packets; worker logs confirm receipt of all 1,000 ACKs, and the other four C captures include every ACK. This coverage warning is retained in its [verification results](results/phase2/netem-campaign-20261213T165141Z/verification.json).

The earlier software campaign's D3 remains `FAIL`: task 308 was accepted once, but all permitted result/ACK exchanges were lost and its existing four-retry limit was exhausted. This is an observed bounded-retry outcome; limits and acceptance criteria were not relaxed. Its C5 capture also omits 61 final ACKs, whose delivery is confirmed in worker logs. Both limitations remain in the [software verification results](results/phase2/software-validation-20261213T161429Z/verification.json).

Preserved evidence is historical and is never an output target for a new run. Startup/preflight attempt directories retain their actual errors; they are not additional measured workloads. Source hashes and environment records identify the implementation used for each measurement.

## Project files

| Path | Purpose |
| --- | --- |
| `protocol/` | Header/message codec, payload integrity, fragmentation utilities |
| `server/` | UDP coordinator, worker registry, scheduler, timeouts, recovery, result ledger |
| `client/` | Task execution, registration, heartbeats and result retries |
| `common/` | Shared event logging |
| `experiments/` | Baseline, recovery scenarios, Docker/netem tooling and metric analysis |
| `config/` | Scheduler settings |
| `tests/` | Protocol, baseline and reliability regression tests |
| `tools/` | Capture parsing and packet decoding |
| `results/` | Preserved measurements, logs, PCAPs and verification artifacts |

Course design documents, technical reports and presentation materials are submitted separately through the LMS.

## Demo video

[Phase 1 demo video folder](https://drive.google.com/drive/folders/1QgLn5jLRmvCg1HSLwY1fgvhS3LumOjAD?usp=drive_link)
