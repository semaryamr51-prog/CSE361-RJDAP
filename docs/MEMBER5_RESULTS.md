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

- First valid `TASK_RESULT` for a `Task_ID` is accepted once and stored in the ledger.
- Duplicate same-value replay => `DUPLICATE` (no completion increment, original preserved).
- Same `Task_ID` but conflicting value => `CONFLICT` (original preserved, logged/counted).
- Older attempt after reassignment/attempt bump => `STALE_ATTEMPT` (logged/counted).
- Unknown task / wrong worker / wrong attempt / failed worker result / malformed field => `REJECTED`.
- ACK receipt is returned for handled results so worker retries stop (`ACK_RESULT` carry task/attempt/receipt).

**Guarantee:** exactly-once result registration (not exactly-once execution).

## Metrics (raw per run)

`metrics.csv` columns:
- `total_completion_time` (seconds, wall-clock run duration from runner)
- `reassigned_task_count` (from scheduler status if present; otherwise 0 with assumption documented)
- `duplicate_results_dropped` (ledger counter)
- `worker_idle_time_ms` (exported; 0 unless M2/M4 provide per-worker idle timing; assumption documented)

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

- Real 10% loss / 150ms delayed ACK / PCAP evidence must come from integrated M1-M4 runs on Linux/netem.
- This module does not invent measurement outcomes; it exports raw counters/logs and summarizes observed CSVs.
