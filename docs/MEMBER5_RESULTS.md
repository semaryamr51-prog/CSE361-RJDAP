# Member 5 - Results, ACKs & Deduplication (Phase 2)

This document describes the Member 5 Phase 2 slice: authoritative result
acceptance/deduplication, ACK decision support, event/metric evidence exports,
and metrics analysis.

## Owned files

| File | Purpose |
|---|---|
| `server/duplicate_detector.py` | explicit policy classification for ACCEPTED/DUPLICATE/STALE_ATTEMPT/CONFLICT/REJECTED |
| `server/result_manager.py` | validates `TASK_RESULT`, keeps idempotent ledger, notifies scheduler once |
| `server/ack_handler.py` | builds `ACK_RESULT` packets and explains receipt codes |
| `common/logger.py` | shared CSV event schema (now includes scenario/run_id/verdict), merge helper |
| `experiments/run_baseline.py` | runs baseline smoke/integration run and writes events + metrics + summary |
| `experiments/analyze_results.py` | computes min/median/max over run metrics CSVs (>=5 runs/scenario expected) |
| `tests/test_deduplication.py` | Phase 2 duplicate/conflict/stale/loss-replay coverage |
| `tests/test_result_ledger.py` | ledger/ACK/logger regressions |

## Policy (authoritative)

- Every result is validated against the dispatch that issued it: the incoming
  `(Worker_ID, Attempt_Num)` pair must match an entry recorded in
  `Task.attempt_history` when the scheduler dispatched the task. This check is
  applied to *all* results, including replays of already-completed tasks.
- The first **correct** valid `TASK_RESULT` for a `Task_ID` is accepted once and
  stored in the ledger.
- Duplicate same-value replay of the accepted attempt => `DUPLICATE` (no
  completion increment, original preserved).
- Same `Task_ID` but conflicting value => `CONFLICT` (original preserved,
  logged/counted).
- An issued attempt older than the task's current attempt => `STALE_ATTEMPT`
  (logged/counted, never registered). This is the documented policy for valid
  late older attempts: they are acknowledged as stale but cannot overwrite or
  complete the task.
- An attempt number that was never issued (including a future attempt) or a
  worker other than the one the attempt was issued to => `REJECTED`, even if the
  task is already DONE and the value matches.
- An incorrect first result when the task exposes an expected answer =>
  `REJECTED` and **not** registered. The task stays `IN_PROGRESS` so a corrected
  retry for the same issued attempt (or a later reassignment) can complete it.
- Unknown task / failed worker result / malformed field => `REJECTED`.
- ACK receipt is returned for handled results so worker retries stop (`ACK_RESULT` carry task/attempt/receipt).

**Guarantee:** exactly-once result registration (not exactly-once execution).

## Metrics (raw per run)

`metrics.csv` columns:
- `total_completion_time` (seconds, wall-clock run duration from runner)
- `reassigned_task_count` (from scheduler status if present; otherwise 0 with assumption documented)
- `duplicate_results_dropped` (ledger counter; same-value `DUPLICATE` replays only)
- `worker_idle_time_ms` (exported; 0 unless M2/M4 provide per-worker idle timing; assumption documented)

`CONFLICT` and `STALE_ATTEMPT` arrivals have their own counters
(`stats()["conflicts"]`, `stats()["stale_results"]`) and are deliberately not
included in `duplicate_results_dropped`.

`stats()["incorrect_results"]` counts incorrect first results rejected by the
validation policy. `stats()["accepted_incorrect_results"]` inspects the ledger
for records with `correct=False` and is normally 0 because incorrect results are
not registered.

Event log fields include: timestamp/mono, endpoint, direction, peer, msg_type, task_id, worker_id, attempt_num, msg_seq, retransmission, receipt_status, size, status, scenario, run_id, verdict.

## Commands

Run tests:

```bash
python -m pytest -q
```

Run a local smoke baseline (code/evidence scaffolding check):

```bash
python experiments/run_baseline.py --tasks 20 --workers 4 --timeout 30 --scenario baseline --run-id local-smoke --out results/phase2/baseline/local-smoke
```

Analyze metrics (expects real run CSVs; warns if <5 runs per scenario):

```bash
python experiments/analyze_results.py results/phase2 --min-runs 5
```

## Integration notes

- `Task.attempt_history` (populated by `TaskManager.mark_in_progress()`) is the
  authoritative record of which `(Attempt_Num, Worker_ID)` pairs were issued.
  Keep recording every dispatch/attempt bump; without it the detector falls
  back to checking only the current assignment.
- Rejecting an incorrect first result leaves the task `IN_PROGRESS` and does not
  clear the scheduler's outstanding slot. Recovery (retry/reassignment) remains
  Member 4's responsibility.
- Real 10% loss / 150ms delayed ACK / PCAP evidence must come from integrated M1-M4 runs on Linux/netem.
- This module does not invent measurement outcomes; it exports raw counters/logs and summarizes observed CSVs.
