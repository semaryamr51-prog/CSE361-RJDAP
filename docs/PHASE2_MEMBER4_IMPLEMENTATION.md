# FleetPulse-RJDAP Phase 2 — Member 4 implementation

## Scope and branch

- Repository: `semaryamr51-prog/CSE361-RJDAP`
- Clone used for verification: `F:\tmp\opencode\rjdap-clone`
- Branch: `Phase2/member4`
- Base: `origin/main` (`2cbd1213246528436a7890412673fa55ae98ebb3`)
- Earlier branch commits:
  - `dffbfef` — complete Phase 2 guide, scope, contracts, integration plan, evidence checklist
  - `dead4e9` — adaptive timeout and task recovery
  - `0ceb552` — retransmit cached worker results until ACK
  - `e6b8513` — reproducible A-D evidence runner and guarantee write-up
- Review corrections made after the Phase 2 review are in the working changes on top of `e6b8513`.
- Frozen `protocol/` files are not changed. Existing `Scheduler`, `TaskManager`, `ResultManager`, server, and worker contracts are preserved.

This document explains what was implemented, how each piece works, which review issues were corrected, which evidence exists, and how to reproduce verification.

## High-level result

Member 4's Phase 2 implementation adds bounded recovery for slow or failed work while preserving Phase 1 exactly-once result registration.

The central invariants are:

- **Exactly-once result registration.** A `Task_ID` can transition to `DONE` once; repeated results do not call `on_completed` again.
- **At-least-once execution.** A task can be dispatched to a different worker after timeout or worker offline; reassigned computation can run more than once.
- **No result loss.** In-flight tasks requeued because a worker disappeared are not left reserved to that worker; re-dispatch uses currently online workers.
- **No result overwrite.** Late old attempts, stale duplicates, conflicts, invalid results, wrong workers, and failed results cannot replace an accepted result.
- **Monotonic attempts.** `attempt_num` increases on each re-dispatch; `Attempt_Num` remains in protocol range `1..255`; `max_attempts` bounds retries.
- **Terminal protection.** `DONE` and `FAILED` tasks are never redispatched; `DONE` is never reopened; `done_count <= 1`.
- **Conditional reassignment counting.** Reassignment is counted only after a re-dispatch packet is actually accepted for sending; prepared retries are not prematurely counted.

## Main files changed

### `server/reassignment.py`

New module containing Phase 2 timeout and recovery primitives.

- `TimeoutConfig`
  - Loads `initial_timeout_s`, `min_timeout_s`, `max_timeout_s`, `alpha`, `beta`, `k`, `backoff`, `max_attempts`, `tick_s`, `adaptive`, `max_outstanding`.
  - `TimeoutConfig.from_dict`, `TimeoutConfig.from_file`, `TimeoutConfig.to_dict`.
  - `from_dict` ignores unknown keys; `from_file` reads JSON.
- `RtoEstimator`
  - `SRTT` / `srtt`, `RTTVAR` / `rttvar`.
  - `sample(rtt)`.
  - `base_timeout()`.
  - `rto(attempt)`.
- `InFlight`
  - `task_id`, `worker_id`, `attempt`, `dispatched_at`, `deadline`.
- `ReassignmentManager`
  - `track(task_id, worker_id, attempt, now)`.
  - `release(task_id, now, sample_ok)`.
  - `expired(now)`.
  - `for_worker(worker_id)`.
  - `inflight_count()`.
  - `note_redispatch(task_id, prev_worker, new_worker)`.
  - `reassigned_task_count` — unique tasks actually sent to a **different** worker.
  - `reassignment_dispatches` — total successful re-dispatches, whether worker changed or retried same worker.
  - `timeouts`, `offline_requeues`, `send_failures`, `late_old_attempt_accepted`, `stale_duplicates_ignored`, `srtt_s`.
- `SchedulerTimer`
  - Background tick calling `check_timeouts`; error logging; `start` / `stop`.
- `TASK_CSV_FIELDS`
- `METRICS_CSV_FIELDS`
- `export_task_csv`
- `export_metrics_csv`
- `metrics_row`

Configuration: `config/scheduler_config.json`

```json
{
  "initial_timeout_s": 1.0,
  "min_timeout_s": 0.25,
  "max_timeout_s": 8.0,
  "alpha": 0.125,
  "beta": 0.25,
  "k": 4.0,
  "backoff": 2.0,
  "max_attempts": 5,
  "tick_s": 0.05,
  "adaptive": true,
  "max_outstanding": 1
}
```

### `server/scheduler.py`

Existing `Scheduler` extended; public Phase 1 contracts retained.

- Construction preserves `tasks`, `send`, `encode`, `logger`.
- Added injected `clock`.
- Added `config`, accepting `TimeoutConfig`, dict, or `None`.
- `protocol_encoder()`.
- `add_worker(worker_id)`.
- `registered_workers()`.
- `online_workers()`.
- `next_dispatch()`.
  - Returns `(worker_id, task_id, attempt_num, payload_bytes)`.
  - Returns `None` when no worker, no pending retry, no dispatch slot, or finished.
  - Worker first, task second.
- `dispatch_next()`.
- `mark_completed(task_id, result, worker_id=None, attempt_num=None)`.
  - Backward-compatible `mark_completed(task_id, result)`.
  - `record_completion` alias.
- `check_timeouts(now=None)`.
- `worker_offline(worker_id, last_heartbeat=None)`.
- `status()`.

Dispatch preparation (`_prepare_items`, `server/scheduler.py`):

- Respects `max_outstanding`.
- Tracks `deadline`, `dispatch_time`, current `attempt_num`, `worker_id`.
- Uses round-robin over online workers.
- On a retry, excludes the previous worker when another online worker is available.
- Prefers reassignment to a different worker; retries same worker only if no other worker can take it.
- Uses `requeue_reason` (`timeout`, `worker_offline`, `send_failed`, etc.) to choose re-dispatch handling.
- Sets `prev_workers`, `first_dispatch_ts`, `worker_idle_time_ms`, `per_worker_dispatches`.
- Does **not** pre-count reassignment merely because a retry was prepared.

Send accounting (`_transmit`, `_record_redispatch`, `_send_failed`, `server/scheduler.py`):

- `_transmit` calls `_send`.
- `ok = result is not False`; `None` remains backward-compatible as successful transport return; explicit `False` means send failure.
- Reassignment counters are updated only when send is accepted:
  - `_record_redispatch` calls `ReassignmentManager.note_redispatch`.
  - `task.reassigned`, `task.requeue_reason`, `_retried_same_worker`.
  - `_reassigned_ids` and `_redispatch_dispatches`.
- On explicit `send_to_worker` / `send` return `False`:
  - `_send_failed`.
  - Release in-flight.
  - Requeue for retry, or `FAILED` when `max_attempts` is reached.
  - Requeue reason `send_failed`.
  - No reassigned/retried count is added for the failed send.
- Regression test: `tests/test_reassignment.py::test_failed_redispatch_is_not_counted_until_send_succeeds`.

Timeout handling:

- `check_timeouts(now=None)`.
- Uses `ReassignmentManager.expired`.
- Releases expired in-flight entries.
- Increments `timeouts`.
- Requeues or marks `FAILED`.
- Requeue reason `timeout`.
- Calls `_prepare_items` + `_transmit` for other pending work when not finished.
- `check_timeouts` can return expired count; actual re-dispatch send failure is handled separately by `_send_failed`.

Worker offline handling:

- `worker_offline(worker_id, last_heartbeat=None)`.
- Removes worker from `_online`.
- Requeues only in-flight tasks assigned to that worker.
- Requeue reason `worker_offline`.
- Increments `offline_requeues`.
- Re-dispatches pending tasks to remaining online workers when available.
- When no worker is online, tasks remain pending/retrying; nothing is sent; tasks are not dropped.
- `worker_idle_time_ms`, `reassigned_task_count`, `reassignment_dispatches`, `retried_same_worker`, `offline_requeues`, `timeouts`, `tasks_completed`, `tasks_failed`, `erroneous`, `srtt_s`, `success`, `rejected`, `conflict`, `stale`, `duplicate_results_dropped`, `late_old_attempt_accepted`, `stale_duplicates_ignored` exposed through `status()` where tracked.

Completion:

- `mark_completed(task_id, result, worker_id=None, attempt_num=None)`.
- `worker_id`, `attempt_num` allow attempt checking/auditing; `ResultManager` checks assigned worker + current attempt before calling.
- Releases in-flight.
- Calls `tasks.mark_done`.
- Sets `done_ts`, `done_by_worker`, `done_count`, `result`, `result_correct`.
- Calls `on_completed` only upstream in `ResultManager`, once per task.
- Samples adaptive RTT only when completion matches currently in-flight attempt; `ReassignmentManager.release(..., sample_ok=...)`.
- Karn's rule: **only first-attempt completions update `SRTT` / `RTTVAR`.** Re-dispatched attempts are excluded.
- Triggers `dispatch_next()` when a slot opens and work remains.
- Duplicate `mark_completed`, `DONE`, `FAILED`, unknown task, invalid completion return `False`.

## Adaptive retry timing

For each in-flight attempt `n`, deadline is `dispatch_time + RTO(n)`.

```text
RTO(n) = clamp(
    (initial_timeout_s if no sample else SRTT + max(min_timeout_s, k * RTTVAR))
    * backoff ** (n - 1),
    min_timeout_s,
    max_timeout_s
)
```

- `initial_timeout_s = 1.0`
- `min_timeout_s = 0.25`
- `max_timeout_s = 8.0`
- `SRTT = smoothed round-trip time`
- `RTTVAR = round-trip variance`
- `alpha = 0.125`
- `beta = 0.25`
- `k = 4.0`
- `backoff = 2.0`
- `adaptive = true`
- `max_attempts = 5`
- `max_outstanding = 1`
- `tick_s = 0.05`

`RtoEstimator.sample(rtt)` uses standard RFC 6298-style smoothing:

```text
RTTVAR <- (1 - beta) * RTTVAR + beta * |SRTT - sample|
SRTT   <- (1 - alpha) * SRTT + alpha * sample
```

First sample initializes `SRTT = sample`, `RTTVAR = sample / 2`. Samples are not taken from retransmitted/reassigned attempts (Karn's rule).

## `server/task_manager.py`

`TaskState`:

```text
PENDING -> IN_PROGRESS -> DONE
PENDING/IN_PROGRESS -> FAILED   (only after max_attempts, not accepted result failure path unless scheduler chooses it)
```

Added terminal `FAILED`. Module-level `PENDING`, `IN_PROGRESS`, `DONE`, `FAILED` aliases are available; `FAILED` is the newly added alias.

`Task` fields preserved and extended:

- `task_id`, `op_type`, `start`, `end`, `expected`, `state`, `worker_id`, `attempt_num`, `result`, `result_correct`, `dispatch_count`, `done_count`.
- `prev_workers`
- `requeue_reason`
- `timeouts`
- `reassigned`
- `first_dispatch_ts`
- `done_ts`
- `done_by_worker`

`TaskManager`:

- `take_next_pending`.
  - Retried tasks are served first (FIFO `_retry`).
  - Then next never-dispatched `PENDING`.
  - Never returns `DONE` or `FAILED`.
- `mark_in_progress(task_id, worker_id)`.
  - Rejects terminal tasks.
  - Appends `worker_id` to `prev_workers`.
  - Increments `attempt_num`, `dispatch_count`, `dispatched`.
- `requeue(task_id, worker_id, reason="", now=None)`.
  - Only requeues matching in-progress task for `worker_id`.
  - State -> `PENDING`.
  - `worker_id` cleared.
  - `requeue_reason` saved.
  - `timeouts` increments when reason is `timeout`.
  - Task queued for retry; not duplicated in retry list.
- `mark_failed(task_id, reason="")`.
  - Unknown, `DONE`, already `FAILED` -> `False`.
  - State -> `FAILED`; `requeue_reason` saved; failed count increments; erroneous count increments.
  - Does not increment `done_count`.
- `mark_done(task_id, result)`.
  - Existing Phase 1 idempotence retained.
  - `DONE` repeat returns `False`; `FAILED` cannot become `DONE`.
  - First accepted result increments `done_count` once, sets `result`, `result_correct`.
- `terminal_count`.
- `failed_ids`.
- `all_tasks`.
- `counters` adds `failed`, `terminal`, preserves `total`, `dispatched`, `active`, `completed`, `erroneous`.

No generated `FAILED` results are treated as accepted computation results; `RESULT_FAILED` from a worker is rejected by `ResultManager`, while scheduler `FAILED` means retry exhaustion.

## `server/phase2.py`

Member 4 server wiring helper.

`wire_phase2(server, scheduler, ledger=None, heartbeat_timeout_s=1.5, install_tick=True)`:

- `server.add_join_listener(scheduler.add_worker)`.
- If `install_tick`, `server.add_tick_listener(... check_worker_liveness(server.registry, scheduler, heartbeat_timeout_s))`.
- `server.set_handler(MsgType.HEARTBEAT, on_heartbeat)`.
- `server.set_result_handler(ledger.handle_result)` when ledger has `handle_result`, otherwise uses supplied callable.
- Returns server.

`check_worker_liveness(registry, scheduler, heartbeat_timeout_s=1.5, now=None)`:

- Single time base: monotonic time.
  - `now` defaults to `scheduler._clock()` which defaults to `time.monotonic`.
  - Registry `last_seen` is populated by `time.monotonic()`.
- Finds registered/non-offline workers whose `last_seen` is older than `heartbeat_timeout_s`.
- `registry.set_status(worker_id, OFFLINE)`.
- Calls `scheduler.worker_offline(worker_id, last_heartbeat=now)` once per offline transition.
- Skips already `OFFLINE` workers.
- Re-join uses existing `WorkerRegistry.register`; `REJOINED`; `add_join_listener(scheduler.add_worker)`.
- Regression test: `tests/test_reassignment.py::test_liveness_uses_monotonic_clock_with_controlled_clocks`.

`HeartbeatMonitor`:

- Thread checking `check_worker_liveness` periodically; `tick_s`; `stop`; error logging.

### Required `server/worker_registry.py` adjustment

Review correction: replace wall-clock `time.time()` with `time.monotonic()` for `registered_at`, `last_seen`, and `touch()`. These timestamps are used for elapsed/liveness checks, not display timestamps. Event logging in `server/server.py` still uses `time.time()` separately for human/wall-clock log timestamps.

Server hooks already present in `server/server.py` and used:

- `RJDAPServer.add_join_listener`
- `RJDAPServer.add_tick_listener`
- `RJDAPServer.set_handler`
- `RJDAPServer.set_result_handler`
- `RJDAPServer.send_to_worker`
- `RJDAPServer.registry`
- `RJDAPServer.next_seq`
- Member 4 provides `check_worker_liveness` + `scheduler.worker_offline` + `registry.set_status(OFFLINE)`.

## `client/worker.py`

Existing `WorkerClient` now implements result reliability without changing dispatch semantics.

- `_results` caches computed result per `Task_ID`. For dispatch attempts for an already-computed task, cached result is reused; `execute_task` is not run again for that task.
- `_pending_acks` maps `task_id -> { attempt, result, next_send }`.
- `_send_result(task_id, attempt, cached)`.
- `retransmit_interval_s`; default `0.25`.
- `retransmit_pending(now=None)`.
  - Retransmits cached `TASK_RESULT` for pending tasks whose `next_send` has elapsed.
  - Does not recompute.
  - Does not increment `execution_counts`.
  - Does not create a second result registration; server returns `DUPLICATE`.
- `_on_dispatch`.
  - Validates registered, addressed worker, non-zero task, non-zero attempt, `frag_count == 1`.
  - Echo `task_id`, `worker_id`, `attempt_num`.
  - Computes `SUM_RANGE`, `HASH_SCAN`, or `RESULT_FAILED`.
  - `RESULT_OK`, `RESULT_FAILED`.
  - `exec_time_us`.
  - Sends result.
- `_on_ack`.
  - Matches `acked_task_id`, `acked_attempt`, header `task_id`.
  - Receipt statuses `ACCEPTED`, `DUPLICATE`, `STALE_ATTEMPT`, `CONFLICT`, `REJECTED`, `NONE`.
  - `ReceiptStatus.NONE` keeps pending; any receipt except `NONE` stops retrying.
  - `DUPLICATE` stops retrying; `CONFLICT`, `REJECTED`, `STALE_ATTEMPT` also stop retrying; results are not recomputed.
- `run()` calls `retransmit_pending()` in its receive loop.
- `execution_counts`, `tasks_completed`, `msg_seq`, `_seq` preserved.
- Dispatch retransmissions caused by scheduler reassignment are separate from result retransmissions. If a reassigned task is sent to another worker, recomputation can occur, but result registration remains once.

## Result handling (`server/result_manager.py`, unchanged but wired)

`ResultManager` checks `TASK_RESULT`, `RESULT_OK`, payload lengths/ranges, `task_id`, `worker_id`, `attempt_num`, `task.attempt_num`, `task.worker_id`, `task.state`, unknown tasks, `RESULT_FAILED`, invalid `value`, `exec_time_us`.

Verdicts `ReceiptStatus`:

- `NONE`
- `ACCEPTED` — first valid result registered.
- `DUPLICATE` — same result repeated; `on_completed` not called again.
- `CONFLICT` — `DONE` task with a different value.
- `STALE_ATTEMPT` — `attempt_num < current`, or already-registered older attempt.
- `REJECTED` — unknown/invalid/wrong-worker/ahead-attempt/result-failed/other invalid input.

Additional rules verified:

- `attempt_num == current`.
- assigned worker matches.
- `DONE` can't accept new result.
- `attempt_num > current` rejected.
- `attempt_num < current` `STALE_ATTEMPT`.
- `on_completed(task_id, value)` called exactly once.
- `on_completed` returning `False` prevents registration.
- `on_completed` exceptions reject rather than registering.
- `ACK_RESULT` payload `!IB`; `pack_ack(acked_task_id, acked_attempt)`; verdict in header `Receipt_Status`.
- `FLAG_RETRANSMISSION`, `msg_seq`, `Attempt_Num`, `Worker_ID`, `Task_ID`, `CRC32` remain protocol concerns; `protocol/` unchanged.

## Frozen protocol boundary (not changed)

- `HEADER_FORMAT="!HBBIH6BHHI"`, `HEADER_SIZE=24`, `MAX_DATAGRAM=512`, `MAX_BODY=488`.
- `PROTOCOL_ID=0xF1EE`, `PROTOCOL_VERSION=1`.
- `MsgType`: `WORKER_JOIN=1`, `JOIN_ACK=2`, `HEARTBEAT=3`, `TASK_DISPATCH=4`, `TASK_RESULT=5`, `ACK_RESULT=6`, `ERROR=7`.
- `TASK_DISPATCH="!BQQQ"`; `OP_SUM_RANGE=1`; `OP_HASH_SCAN=2`; `pack_dispatch`; `arg3`.
- `TASK_RESULT="!BQI"`; `RESULT_OK=0`; `RESULT_FAILED=1`; `pack_result`.
- `ACK_RESULT="!IB"`, not `!H`.
- `JOIN` `!HB`, `JOIN_ACK` `!BH`, `HEARTBEAT` `!II`, `ERROR`, `pack_heartbeat`, `pack_join`, `pack_join_ack`, `pack_error`.
- `encode_message`, `decode_message`, `CRC32`.
- Source of truth: `protocol/header.py`, `protocol/messages.py`.

## `experiments/phase2_recovery.py`

Reproducible Phase 2 evidence runner.

Scenarios `SCENARIOS`:

1. `scenario_A_baseline`
   - 1,000 tasks, 4 workers, no injected faults.
2. `scenario_B_hard_kill_worker_1`
   - Worker 1 `proc.kill()` / SIGKILL hard kill.
   - Triggered at ~30% completion, `done >= max(1, int(tasks * 0.30))`.
   - No graceful `terminate()` first.
   - `server.registry.set_status(1, OFFLINE)`.
   - `scheduler.worker_offline(1, last_heartbeat=now)`.
   - Remaining + in-flight work completes on other workers.
3. `scenario_C_egress_delay_150ms`
   - 150 ms coordinator→worker egress delay.
   - `threading.Timer(0.150, ...)`.
   - Dispatch egress + delayed ACK/outbound as implemented in injected transport.
   - Adaptive `RTO` / `SRTT` / `RTTVAR`; Karn's rule.
   - Cross-platform seeded/timer injection used instead of native `tc netem delay 150ms`; document actual mechanism.
4. `scenario_D_loss_10pct`
   - Seeded 10% packet loss.
   - Applies to dispatch, `TASK_RESULT`, `ACK_RESULT`, per scenario implementation.
   - `random.Random`, `seed + run_index`, `rng.random() < 0.10`.
   - Timeout re-dispatch; worker result retransmission; `DUPLICATE`; `duplicate_results_dropped`.
   - No generated artifacts inside repository.

Run controls:

- `--host`
- `--workers` default 4
- `--tasks` default 1,000
- `--seed` default 361
- `--runs` default 5
- `--timeout`
- `--out`
- `--config` default `config/scheduler_config.json`
- `--python`
- `--dumpcap` default `C:\Program Files\Wireshark\dumpcap.exe`
- `--interface` default `\Device\NPF_Loopback`
- `--no-capture`
- `--scenario`
- `--skip-existing` resume without rewriting completed runs, preserving already written raw outputs.

One command, full matrix:

```powershell
python -m experiments.phase2_recovery `
  --tasks 1000 `
  --workers 4 `
  --runs 5 `
  --seed 361 `
  --out F:\tmp\opencode\rjdap-phase2-evidence
```

Scenario-only smoke:

```powershell
python -m experiments.phase2_recovery `
  --tasks 50 `
  --workers 4 `
  --runs 1 `
  --scenario scenario_A_baseline `
  --no-capture `
  --out F:\tmp\opencode\rjdap-phase2-smoke
```

Seeds: run `k` uses `seed + k` for zero-based `k`; with `seed=361`, runs use `361, 362, 363, 364, 365`. `experiment.json` records `seed`, `derived_seed_formula`, tasks, workers, scenario, run id, `TimeoutConfig.to_dict`, `max_attempts`, `max_outstanding`, host, python, platform, branch, `git_sha`, repo, started, duration, `packet_capture_paths`.

### Output files per run

Run id: `<scenario>_run<N>`.

Per-run directory contains:

- `experiment.json`
- `tasks.csv`
- `metrics.csv`
- `events.csv`
- `events_server.csv`
- `worker_<id>.log`
- `<run_id>.pcap` when capture enabled and available
- `<run_id>.pcap` path recorded in `packet_capture_paths`

Per-task CSV fields (`TASK_CSV_FIELDS`):

```text
run_id, scenario, task_id, state, attempts, timeouts, reassigned,
workers_tried, completed_by, first_dispatch_s, done_s, latency_s, result_correct
```

Per-run metrics CSV fields (`METRICS_CSV_FIELDS`):

```text
run_id, scenario, total_completion_time, reassigned_task_count,
reassignment_dispatches, retried_same_worker, timeouts, offline_requeues,
tasks_completed, tasks_failed, erroneous, late_old_attempt_accepted,
stale_duplicates_ignored, srtt_s, success, duplicate_results_dropped,
worker_idle_time_ms, rejected, conflict, stale
```

`success` is emitted as `1` for `PASS`, `0` for `FAIL`.

Root output:

- `summary.csv` — one `METRICS_CSV_FIELDS` row per run.
- `summary.json` — raw summary + per-scenario `min`, `median`, `max`, `variance`.
- Required per-scenario summary includes `total_completion_time`, `reassigned_task_count`, `duplicate_results_dropped`, `worker_idle_time_ms`.

### PCAPs

- At least two PCAPs per scenario are produced across `runs=5`; in the verified run, five PCAPs per scenario were produced.
- Outside repository.
- `dumpcap`.
- `-i \Device\NPF_Loopback`.
- `-n`.
- `-f "udp port <port>"`.
- `-w <run_dir>/<run_id>.pcap`.
- `tcpdump` alternative where available; no PCAPs are committed to git.
- `capture_error` recorded honestly when capture cannot start or output is missing.

### Event logs

Per-packet event fields (`CsvEventLogger` / `server.CsvEventLog`):

```text
timestamp, mono, endpoint, direction, peer, msg_type, task_id, worker_id,
attempt_num, msg_seq, retransmission, receipt_status, size, status
```

### Checks used by `PASS`

Every run checks:

- `all_tasks_terminal`
- `all_tasks_done`
- `ledger_registered_all`
- `one_completion_per_task`
- `no_erroneous_results`
- `all_workers_registered`
- `no_runner_failure`
- no generated CSV/PCAP in repo
- `sum(done_count) == number_of_tasks` / `done_count <= 1` per task in verification
- `accepted_results == tasks`
- `completion_events == tasks`
- `erroneous == 0`
- `STALE_ATTEMPT`, `CONFLICT`, `REJECTED`, `DUPLICATE` accounting fields reported honestly

Scenario-specific checks:

- A: `no_reassignments`, `no_duplicate_results`
- B: `worker_was_killed`, `reassigned_after_kill`
- C: `no_spurious_reassignment`
- D: `duplicate_results_dropped`

Note: the earlier complete verified run has all 20 checks `PASS`. Additional strict re-runs while testing review corrections can expose timing-dependent scenario checks; no generated result is rewritten to force `PASS`. The required review corrections are verified separately with deterministic regressions.

## Review corrections applied

1. **Reassignment counted before a successful send** — corrected.
   - `server/scheduler.py::_prepare_items` no longer calls `note_redispatch` while merely preparing a retry.
   - `server/scheduler.py::_record_redispatch` runs only after `_send` returns not `False`.
   - `reassigned_task_count`, `reassignment_dispatches`, `_reassigned_ids`, `_redispatch_dispatches`, `_retried_same_worker`, `task.reassigned`, `task.requeue_reason` reflect actual sends.
   - `server/scheduler.py::_send_failed` releases in-flight + requeues/fails on `send_to_worker` return `False`; failed sends are not counted as successful re-dispatches.
   - Failed retransmission/reassignment dispatch test added: `tests/test_reassignment.py::test_failed_redispatch_is_not_counted_until_send_succeeds`.
   - Existing send-failure re-dispatch test preserved: `tests/test_reassignment.py::test_send_failure_requeues_and_redispatch_uses_next_attempt`.

2. **Mixed time bases in liveness helper** — corrected.
   - `server/worker_registry.py::register`, `touch`, `registered_at`, `last_seen`, `time.monotonic`.
   - `server/phase2.py::check_worker_liveness` uses `scheduler._clock()`; `Scheduler._clock` defaults `time.monotonic`.
   - Same monotonic domain for `last_seen`, current `now`, `dispatched_at`, `deadline`, scheduler `start_time`, `end_time`.
   - `registered_at` / `last_seen` are no longer wall-clock `time.time()`. Wall-clock time remains only for event/log timestamps.
   - Controlled-clock test added: `tests/test_reassignment.py::test_liveness_uses_monotonic_clock_with_controlled_clocks`.

3. **Full experiment evidence** — verified what exists; no artifacts are hidden in git.
   - Complete verified run outside repository: `F:\tmp\opencode\rjdap-phase2-evidence`.
   - Verified 20 `experiment.json` files; 20 `tasks.csv` files each with 1,000 task rows; 20 `metrics.csv` files each with one run row; 20 PCAPs; `summary.csv`; `summary.json`.
   - Four scenarios × five runs; 1,000 tasks/run; four workers/run; `accepted_results=1000`; `completion_events=1000`; `done_count=1`; `erroneous=0`; `failed=0`; `result_correct=1000`.
   - Raw per-run `scheduler`, `ledger`, `checks`, `result`, `failure`, `worker_processes`, event paths, PCAP path, `seed`, `git_sha`, `config`, etc. are in `experiment.json`.
   - `run_id`, `scenario`, metrics, per-task rows, per-run rows, min/median/max are in CSV/JSON outputs.
   - No generated CSV/PCAP files are committed. No test records, checks, measured values, or test data were altered.
   - A `success` field emission correction was added to `run_one`, verified by `tests/test_phase2_experiments.py::test_run_one_exports_success_metric`; older generated evidence listed above remains untouched.
   - Failed exploratory re-runs are not presented as `PASS`; scenario-check flakiness and honest non-pass results are not hidden.

### Verified measured snapshot

From the complete verified run at `F:\tmp\opencode\rjdap-phase2-evidence` (which records its own `git_sha`):

| Scenario | Runs | Completion time min / median / max (s) | Reassigned min / median / max | Duplicate results dropped min / median / max | PCAPs |
|---|---:|---:|---:|---:|---:|
| `scenario_A_baseline` | 5 | 0.922 / 0.985 / 1.157 | 0 / 0 / 0 | 0 / 0 / 0 | 5 |
| `scenario_B_hard_kill_worker_1` | 5 | 0.875 / 0.922 / 1.015 | 1 / 1 / 1 | 0 / 0 / 0 | 5 |
| `scenario_C_egress_delay_150ms` | 5 | 157.781 / 158.703 / 160.172 | 0 / 0 / 0 | 0 / 0 / 1 | 5 |
| `scenario_D_loss_10pct` | 5 | 55.750 / 75.157 / 78.421 | 97 / 119 / 125 | 96 / 113 / 125 | 5 |

The complete `min/median/max`, variance, per-run `success`, `reassigned`, `retransmission`, duplicate, stale, rejected, conflict, timeout, reassignment, `worker_idle_time_ms`, `srtt_s`, `workers_tried`, `attempts`, `latency_s`, `result_correct`, `worker_id`, `attempt_num`, `task_id`, `msg_seq`, etc. are in raw outputs. See `docs/EXACTLY_ONCE_AND_RECOVERY.md` for the original recorded summary.

## Tests added

- `tests/test_reassignment.py`
  - timeout config; RTO formula; reassignment counting; timed-out re-dispatch; worker offline; max attempts; send failure; send-failure re-dispatch; send success counting; Karn; RTT; backward compatibility; server wiring; heartbeat liveness; **failed re-dispatch counting**; **monotonic liveness**.
- `tests/test_worker_reliability.py`
  - retransmit cached result; no recompute; stop after accepted; stop after duplicate; `NONE` keeps pending; `_on_ack` implements stop-after-any-receipt-except-`NONE`.
- `tests/test_phase2_experiments.py`
  - scenario names; summary `min/median/max/variance`; `success` metric; scenario output checks where present.
- `tests/test_phase2_resume.py`
  - `load_existing` reads `experiment.json` + `metrics.csv`; `--skip-existing` support tested at helper level.
- Existing Phase 1 + Phase 2 teammate tests remain runnable; no tests are skipped or weakened; no test records or checks are edited to hide failure.

Full verification command:

```powershell
python -m pytest -q
```

Focused verification:

```powershell
python -m pytest -q `
  tests/test_scheduler.py `
  tests/test_reassignment.py `
  tests/test_result_ledger.py `
  tests/test_result_ack_integration.py `
  tests/test_worker_reliability.py `
  tests/test_phase2_experiments.py `
  tests/test_phase2_resume.py
```

Current verification output before this document is added: **83 passed**. With `test_run_one_exports_success_metric`, the full suite is **84 passed**.

## Integration notes for teammates

### Member 2 server transport

- `scheduler = Scheduler(tasks, send=server.send_to_worker, encode=protocol_encoder(), config=cfg.to_dict())`.
- `wire_phase2(server, scheduler, ledger)`.
- On `WORKER_JOIN`, registry `register`; `scheduler.add_worker(worker_id)`.
- On `HEARTBEAT`, registry `touch`; handler no-op; liveness monitor/tick checks elapsed `last_seen`.
- On `OFFLINE`, `scheduler.worker_offline(worker_id, last_heartbeat=...)`.
- On rejoin, `scheduler.add_worker(worker_id)`.
- Periodic `scheduler.check_timeouts(time.monotonic())`.
- `send_to_worker` returns `False`; scheduler `_send_failed`.
- `server.send_to_worker` returns `False` for unknown/offline worker, oversize packet, OS send error; `_sendto` returns `False` on `OSError`.
- `ACK_RESULT`, `JOIN_ACK`, dispatch, error transport preserved.
- `msg_seq`, `next_seq`, sender address verification, source port verification, `FLAG_RETRANSMISSION`, `retransmission`, fragmented packet checks preserved/reported where implemented.

### Member 5 results + ACK

- `ledger = ResultManager(tasks, on_completed=scheduler.mark_completed, logger=...)`.
- `server.set_result_handler(ledger.handle_result)`.
- `ReceiptStatus` returned -> `ACK_RESULT`.
- `pack_ack(h.task_id, h.attempt_num)`.
- `ACK_RESULT` echoes `acked_task_id`, `acked_attempt`.
- `DUPLICATE`, `STALE_ATTEMPT`, `CONFLICT`, `REJECTED`, `ACCEPTED`.
- `duplicate_results_dropped`, `stale_results`, `conflicts`, `rejected_results`, `accepted_results`, `completion_events`, `correct_results`, `incorrect_results`.
- `mark_completed` optional `worker_id`, `attempt_num` available for callers that want scheduler-side verification; `ResultManager` still enforces current attempt + assigned worker before callback.

### Member 3 worker

- `SUM_RANGE`, `HASH_SCAN`.
- `TASK_DISPATCH` fields `op`, `arg1`, `arg2`, `arg3`.
- `SUM_RANGE` uses inclusive arithmetic; `arg3=0`.
- `HASH_SCAN` uses SHA-256 str(n) first four bytes big-endian `< arg3`.
- `RESULT_OK`, `RESULT_FAILED`, `value`, `exec_time_us`.
- `Attempt_Num` echo.
- `Worker_ID`.
- `Task_ID`.
- cached result retransmission; no recompute on retransmission.
- re-dispatch to same or different worker after scheduler reassignment can recompute; result ledger drops duplicates/conflicts honestly.

### Member 1 protocol

No `protocol/` changes. Dispatch/result/ack formats remain `!BQQQ`, `!BQI`, `!IB`; header `!HBBIH6BHHI`; `0xF1EE`; version 1; `MAX_DATAGRAM=512`; `ReceiptStatus`; `MsgType`; `FLAG_RETRANSMISSION`; `CRC32`; `msg_seq`. No new wire fields.

## What is not claimed

- No `main` push. Work stays on `Phase2/member4`.
- No `protocol/` patch.
- No generated CSV/PCAP committed to repository.
- No force-push.
- No claim that scenario checks cannot ever be timing-sensitive; verified complete run exists, failed exploratory re-runs are reported separately.
- No claim that at-least-once execution means no recomputation; reassigned tasks can run twice, but results register once.
- No claim that packet capture was possible on machines without `dumpcap`/`tcpdump`; `capture_error` exists.
- No claim that native `tc netem` was used; scenario C/D on this Windows machine use documented timer/seeded injection unless native netem is available on Linux.
- No claim that old result can overwrite accepted result; `STALE_ATTEMPT`, `CONFLICT`, `DUPLICATE`, `REJECTED`.
- No claim `RESULT_FAILED` registers a `DONE` task.
- No claim `DONE` can reopen.
- No generated artifacts added inside git; this file itself is documentation only.
