# Exactly-once result registration and Phase 2 recovery

## Guarantee

- Result registration is **exactly once** per `Task_ID`.
- Task execution is **at least once**. A reassigned task may be recomputed by a different worker.
- A computation may therefore run twice; a result is still registered only once.
- A `DONE` task is never reopened. `TaskManager.mark_done` is idempotent and `done_count <= 1`.

## How the guarantee is enforced

1. `Scheduler.next_dispatch` returns `(worker_id, task_id, attempt_num, payload_bytes)` and tracks the dispatch in `ReassignmentManager.inflight`.
2. `ResultManager.process` validates the `TASK_RESULT` before anything is registered:
   - unknown/invalid result, wrong worker, `RESULT_FAILED`, ahead attempt, invalid value: `REJECTED`.
   - `attempt_num < current`: `STALE_ATTEMPT`.
   - task already registered with a different value: `CONFLICT`.
   - same value again: `DUPLICATE`; `on_completed` is not called again.
   - first valid result: `ACCEPTED`, then `on_completed(task_id, value)` is called exactly once.
3. `Scheduler.mark_completed` calls `TaskManager.mark_done`, releases the in-flight entry, and only samples RTT when the completion matches the currently in-flight attempt.
4. `worker_offline(worker_id, last_heartbeat)` requeues only that worker's in-flight tasks. Re-dispatch prefers a different online worker, increments `attempt_num`, and counts a reassigned task only when the worker actually changes.
5. `check_timeouts` uses adaptive RTO from `SRTT`/`RTTVAR` with exponential backoff, clamped to `min_timeout_s` and `max_timeout_s`. RTT samples follow Karn's rule: only first-attempt completions update the estimator.
6. A worker caches its computed result per task and retransmits that cached `TASK_RESULT` while no receipt has arrived. It stops after any receipt except `NONE`. Retransmission never recomputes and never creates a second registration.

## Reassignment vs retransmission

- **Reassignment**: the coordinator timed out or marked a worker offline; a new dispatch increments `Attempt_Num`. The new worker may recompute the task. `reassigned_task_count` counts unique tasks actually sent to a different worker.
- **Retransmission**: the same worker resends the same cached result for the same `Attempt_Num` because the ACK was delayed or lost. The ledger returns `DUPLICATE` and drops it. `duplicate_results_dropped` records these arrivals.
- A late result from an older attempt is `STALE_ATTEMPT`; it is not accepted even if its value matches.

## Reproduction

From the repository root:

```powershell
python -m pytest -q
python -m experiments.phase2_recovery --tasks 1000 --workers 4 --runs 5 --out F:\tmp\opencode\rjdap-phase2-evidence
```

The runner regenerates 20 runs (4 scenarios x 5), including `experiment.json`, per-task CSV, per-run metrics CSV, `summary.csv`, `summary.json`, and PCAPs. Evidence is written outside the repository; no generated CSV or PCAP is committed.

`scenario_C_egress_delay_150ms` uses a 150 ms timer-based coordinator-to-worker egress/ACK delay. `scenario_D_loss_10pct` uses seeded 10% cross-platform packet injection for dispatch, result, and ACK packets. This is intentional because the host is Windows and native `tc netem` is unavailable. Captures use `dumpcap` on `\Device\NPF_Loopback` with `udp port <port>`.

## Measured results (December 2026)

All 20 runs passed. Scenarios used 1,000 tasks, 4 workers, `runs=5`, `seed=361` with derived seeds `361..365`, and branch `Phase2/member4`.

| Scenario | Completion time min / median / max (s) | Reassigned min / median / max | Duplicate results dropped min / median / max | PCAPs |
|---|---:|---:|---:|---:|
| `scenario_A_baseline` | 0.922 / 0.985 / 1.157 | 0 / 0 / 0 | 0 / 0 / 0 | 5 |
| `scenario_B_hard_kill_worker_1` | 0.875 / 0.922 / 1.015 | 1 / 1 / 1 | 0 / 0 / 0 | 5 |
| `scenario_C_egress_delay_150ms` | 157.781 / 158.703 / 160.172 | 0 / 0 / 0 | 0 / 0 / 1 | 5 |
| `scenario_D_loss_10pct` | 55.750 / 75.157 / 78.421 | 97 / 119 / 125 | 96 / 113 / 125 | 5 |

Variance is reported per metric in `F:\tmp\opencode\rjdap-phase2-evidence\summary.json`. Scenario B's single reassignment is the in-flight task of the killed Worker 1. Scenario C shows no spurious reassignment; one delayed ACK produced one duplicate in one run. Scenario D shows substantial reassignment and duplicate drops caused by the injected loss, with every task still registered exactly once.
