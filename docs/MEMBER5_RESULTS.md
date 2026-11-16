# Member 5 - Results, ACKs & Deduplication (Phase 1)

This document describes the result-ledger slice of FleetPulse-RJDAP. It is the
contract between Member 2's server loop, Member 4's scheduler, and the evidence
produced by the Phase 1 baseline.

## Owned files

| File | Purpose |
|---|---|
| `server/result_manager.py` | validates `TASK_RESULT`, keeps the idempotent ledger, notifies the scheduler once |
| `server/ack_handler.py` | builds `ACK_RESULT` packets and explains receipt codes |
| `common/logger.py` | shared CSV event schema, per-process logging, merge helper |
| `experiments/run_baseline.py` | starts the coordinator + four workers, runs the 1,000-task baseline, writes PASS/FAIL evidence |
| `tests/test_result_ledger.py` | unit tests for validation, duplicates, conflicts, stale attempts, logging |
| `tests/test_result_ack_integration.py` | socket-level duplicate ACK test (skipped when the server branch is absent) |
| `results/phase1/baseline/` | run log, event CSV, summary JSON |

## Interface used by Member 2

```python
server.set_result_handler(ledger.handle_result)   # fn(msg, addr) -> ReceiptStatus
```

`handle_result` returns a `ReceiptStatus` value. The server builds
`ACK_RESULT` itself (`pack_ack(task_id, attempt)` plus `Receipt_Status` in the
header) and sends it to the source address. The server never decides whether a
result is new or a duplicate.

## Interface used by Member 4

```python
ledger = ResultManager(tasks, on_completed=scheduler.mark_completed)
```

`on_completed(task_id, value)` is called exactly once for a newly accepted
result. If it returns `False`, the ledger does not register a completion.

## Validation order

1. message type is `TASK_RESULT`; payload is the frozen `"!BQI"` shape (13 B);
2. `Task_ID != 0`, `Worker_ID != 0`, `Attempt_Num >= 1`;
3. payload fields exist and the worker reported `RESULT_OK`;
4. value fits unsigned 64-bit; `exec_time_us` fits unsigned 32-bit;
5. `Task_ID` exists in Member 4's `TaskManager`;
6. the task is not already `DONE` in the scheduler;
7. the attempt matches the scheduler's current attempt;
8. the sender is the worker the task was assigned to.

Length and CRC32 are already enforced by Member 1's decoder before the message
reaches this module.

## Receipt semantics

| Situation | Receipt | Completion? |
|---|---|---|
| first valid result for a `Task_ID` | `ACCEPTED` | yes, once |
| same `Task_ID`, same value again | `DUPLICATE` | no |
| same `Task_ID`, different value | `CONFLICT` | no |
| result from an older attempt | `STALE_ATTEMPT` | no |
| unknown task, wrong worker, failed result, malformed field | `REJECTED` | no |

Every code except `NONE` tells the worker to stop retrying. A duplicate result
still receives an ACK so the worker does not retransmit forever.

**Guarantee:** exactly-once *result registration*, not exactly-once
computation. A worker may execute a task more than once; only the first valid
result is stored and counted.

## Test

```bash
python -m pytest -q
```

The duplicate regression is:

```python
first  = ledger.process(result_message(task_id, worker_id, attempt, expected))
second = ledger.process(result_message(task_id, worker_id, attempt, expected))
assert first.receipt == ReceiptStatus.ACCEPTED
assert second.receipt == ReceiptStatus.DUPLICATE
assert ledger.stats()["completion_events"] == 1
```

## Baseline runner

Run from the repository root on an integration checkout that contains
`protocol/`, `server/`, `client/`, and `common/`:

```bash
python experiments/run_baseline.py
python experiments/run_baseline.py --tasks 1000 --workers 4 --timeout 300
```

It binds the coordinator on an OS-assigned port, starts workers 1-4 as
subprocesses, waits for four real registrations, releases task 1, and stops at
1,000 completions or the timeout.

Artifacts:

```
results/phase1/baseline/
    run.log            runner log + worker stdout/stderr references
    events_server.csv  coordinator packet/event log
    events.csv         merged, time-ordered event log
    summary.json       PASS/FAIL, checks, counters, worker exit records
    worker_1.log ...   worker stdout/stderr
```

PASS requires all of:

- 4 distinct workers registered and used;
- 1,000 unique completions and 1,000 ledger records;
- exactly one completion event per task;
- zero duplicate results and zero incorrect results;
- 1,000 `ACCEPTED` ACKs in the packet log;
- queue exhausted, scheduler finished, run within the timeout;
- no worker exited before cleanup.

## Phase 1 result

The clean loopback baseline passed:

```
RESULT: PASS
completed=1000 total=1000
accepted_results=1000
completion_events=1000
duplicate_results_dropped=0
erroneous=0
accepted_acks=1000
duration=0.580s
```

See `results/phase1/baseline/summary.json` for the machine-readable record.

## Integration notes

Two issues found while assembling the member branches locally:

1. `server/server.py` on `jananayel-member2-server` is missing
   `def _loop(self):` before the receive loop. Without it,
   `RJDAPServer.start()` raises `AttributeError: '_loop'`.
2. `WorkerRegistry` defines `__len__`, so an empty injected registry is falsy;
   `RJDAPServer`'s `registry or WorkerRegistry()` silently creates a new one.
   The baseline runner therefore uses `server.registry` after construction.

Member 2 should apply the `_loop` fix on their branch. The runner does not
depend on the second point beyond using `server.registry`.
