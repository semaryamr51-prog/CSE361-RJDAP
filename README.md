# FleetPulse-RJDAP

FleetPulse-RJDAP is a UDP-based task dispatch protocol developed for the CSE361 Computer Networks project. A coordinator distributes tasks among worker processes, receives their results, and sends acknowledgments. The Phase 1 prototype runs locally with four workers and a deterministic queue of 1,000 tasks.

## Requirements

- Python 3 (tested with Python 3.9 on macOS)
- `pytest` for running the test suite

The application uses Python's standard library and does not require additional runtime packages.

Install pytest if needed:

```bash
python3 -m pip install pytest
```

Run all commands from the project root directory.

## Run the Phase 1 baseline

```bash
python3 experiments/run_baseline.py --tasks 1000 --workers 4 --timeout 300
```

The script starts the coordinator and four worker processes, waits for all workers to register, and dispatches the 1,000 tasks. Each accepted result is recorded once and acknowledged by the server. The run ends when the queue is complete or the timeout is reached.

A successful run ends with `RESULT: PASS`. The checks include:

- Four distinct workers registered and used
- 1,000 tasks completed with 1,000 unique task IDs
- 1,000 accepted results and 1,000 accepted acknowledgments
- No duplicate or incorrect results in the clean baseline
- An empty task queue and a finished scheduler

The baseline was run on macOS with the following result:

```text
RESULT: PASS in 1.428s
completed=1000 total=1000
accepted_results=1000
completion_events=1000
duplicate_results_dropped=0
erroneous=0
accepted_acks=1000
```

## Run the tests

```bash
python3 -m pytest -q
```

The combined Phase 1 code passed all 64 tests:

```text
64 passed in 2.94s
```

## Run the server and worker manually

Start the server in one terminal:

```bash
python3 -m server.server --host 127.0.0.1 --port 9000
```

Start a worker in another terminal:

```bash
python3 -m client.worker --worker-id 1 --server-host 127.0.0.1 --server-port 9000
```

The worker sends `WORKER_JOIN`, receives `JOIN_ACK`, and registers with the coordinator. To register more workers, use separate terminals and different values for `--worker-id` (2, 3, and 4). Use the baseline command above to run the complete task dispatch and result exchange automatically.

Stop the manual server or workers with `Ctrl+C`.

## Protocol

All application messages use UDP and are limited to 512 bytes. The protocol has a 24-byte header, with a maximum payload of 488 bytes. Multi-byte fields use network byte order, and the payload is checked using CRC32.

The Phase 1 exchange uses:

| Message | Purpose |
| --- | --- |
| `WORKER_JOIN` | Worker requests registration |
| `JOIN_ACK` | Server confirms registration |
| `TASK_DISPATCH` | Server sends a task to a worker |
| `TASK_RESULT` | Worker returns the computed result |
| `ACK_RESULT` | Server acknowledges the result |

The server validates task results and maintains a ledger to avoid registering the same task result more than once. Duplicate results do not increase the completion count.

The full message definitions and header layout are in `docs/MESSAGE_REFERENCE.md`.

## Project files

| Path | Contents |
| --- | --- |
| `protocol/` | Header format, message encoding and decoding, CRC32 |
| `server/server.py` | UDP coordinator and message handling |
| `server/worker_registry.py` | Worker registration and tracking |
| `server/task_manager.py` | Task queue and task states |
| `server/scheduler.py` | Sequential task scheduling |
| `server/result_manager.py` | Result validation and deduplication |
| `server/ack_handler.py` | Result acknowledgment helpers |
| `client/worker.py` | Worker registration and message handling |
| `client/task_executor.py` | Task execution |
| `experiments/run_baseline.py` | Automated Phase 1 baseline |
| `tests/` | Automated tests |

## Logs and test evidence

The baseline stores its output in `results/phase1/baseline/`:

| File | Description |
| --- | --- |
| `summary.json` | Result, counters, and PASS/FAIL checks |
| `run.log` | Baseline execution log |
| `events_server.csv` | Coordinator events |
| `events.csv` | Combined event log |
| `worker_1.log`–`worker_4.log` | Worker logs |

Running the baseline again updates these files with the latest test results.

## Phase 1 scope

Phase 1 demonstrates worker registration, task dispatch, result collection, acknowledgment, and the clean local baseline. Worker-failure recovery, packet-loss experiments, delayed acknowledgments, and repeated performance measurements are part of the later phase.

## Demo video

Video link: https://drive.google.com/drive/folders/1QgLn5jLRmvCg1HSLwY1fgvhS3LumOjAD?usp=drive_link
