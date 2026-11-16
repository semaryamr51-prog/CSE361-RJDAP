# FleetPulse-RJDAP v1

A UDP-based distributed task protocol for CSE361. A **coordinator** dispatches
tasks from a deterministic 1,000-task queue to **four or more worker processes**,
collects one result per task, and survives a worker dying mid-flight.

> **Guarantee (and its limit):** *exactly-once result registration*, not
> exactly-once computation. A result is registered at most once no matter how
> many times it is retransmitted or re-executed; the computation itself may run
> more than once (at-least-once execution). This distinction is intentional and
> is the honest claim this project makes.

---

## 1. What the project does

- The coordinator owns a task queue and a per-task lifecycle.
- Workers join over UDP, report health, execute tasks, and return results.
- The coordinator acknowledges every result with a **receipt code**, so a worker
  knows whether to stop retrying.
- Every claim is measured: failure scenarios are repeated, reported as
  min/median/max, and captured in PCAPs outside the repository.

The workload is deliberately cheap to verify: each task asks for the sum of an
integer range, so the expected answer has a closed form and every result is
checked independently of the worker.

---

## 2. Architecture

```
                    +------------------------------+
                    |        Coordinator           |
                    |  (Member 2: UDP server loop) |
                    |                              |
   WORKER_JOIN ---->|  worker registry             |
   HEARTBEAT  ---->|  |                           |
                    |  +--> Scheduler (Member 4)   |
                    |       task queue / policy    |
                    |       |                      |
                    |       +--> TaskManager       |
                    |       |    lifecycle+counts  |
                    |       |                      |
                    |  Result ledger (Member 5)    |
                    |       idempotent registration|
                    +--------------+---------------+
                                   |
              TASK_DISPATCH (UDP)  |  TASK_RESULT (UDP)
                                   |
        +--------------+-----------+-----------+--------------+
        |              |                       |              |
   +---------+    +---------+             +---------+    +---------+
   | Worker1 |    | Worker2 |             | Worker3 |    | Worker4 |
   | (M3)    |    | (M3)    |             | (M3)    |    | (M3)    |
   +---------+    +---------+             +---------+    +---------+
```

- **Transport:** UDP only. One datagram per message, at most 512 bytes.
- **Wire format:** frozen by Member 1 (`protocol/`). No module re-implements it.
- **Scheduling:** Member 4 owns task state and dispatch policy.
- **Result registration:** Member 5 owns the idempotent ledger and receipt codes.

---

## 3. Team and module ownership

| Member | Owns | Path |
|---|---|---|
| 1 | Wire protocol: 24-byte header, message codecs, CRC32, tests | `protocol/`, `tests/test_protocol.py` |
| 2 | Coordinator/server loop, UDP transport, worker registry, heartbeats | `server/` (server loop; in progress) |
| 3 | Worker client and task executor | `client/` |
| 4 | Task registry, deterministic workload, scheduler, Phase 2 recovery | `server/task_manager.py`, `server/scheduler.py`, `tests/test_scheduler.py`, `server/reassignment.py` (Phase 2) |
| 5 | Result ledger, receipt codes, metrics/logging | result/ledger module (in progress) |

---

## 4. Wire protocol (frozen by Member 1)

Every message starts with a **24-byte, big-endian** header:

| Offset | Size | Field | Notes |
|---:|---:|---|---|
| 0 | 2 | Protocol_ID | always `0xF1EE` |
| 2 | 1 | Version | `1` |
| 3 | 1 | Msg_Type | see table below |
| 4 | 4 | Task_ID | `0` if not task-related |
| 8 | 2 | Worker_ID | `0` = server/unassigned |
| 10 | 1 | Attempt_Num | `1..` for tasks, `0` otherwise |
| 11 | 1 | Flags | bit 0 = retransmission |
| 12 | 1 | Frag_Index | 0-based fragment number |
| 13 | 1 | Frag_Count | total fragments; `1` = unfragmented |
| 14 | 1 | Health | load nibble + busy/backlog bits |
| 15 | 1 | Receipt_Status | ACK receipt code |
| 16 | 2 | Payload_Length | `0..488` |
| 18 | 2 | Msg_Seq | per-sender counter, wraps at 65536 |
| 20 | 4 | Payload_Checksum | CRC32 of the payload bytes |

`struct "!HBBIH6BHHI"`; total 24 bytes; max body = `512 - 24 = 488` bytes.

### Message types

| Value | Message | Payload (`struct`) |
|---:|---|---|
| 1 | `WORKER_JOIN` | `"!HB"` listen_port, capabilities |
| 2 | `JOIN_ACK` | `"!BH"` status, heartbeat_interval_ms |
| 3 | `HEARTBEAT` | `"!II"` uptime_ms, tasks_completed |
| 4 | `TASK_DISPATCH` | `"!BQQQ"` op, arg1, arg2, arg3 |
| 5 | `TASK_RESULT` | `"!BQI"` status, value, exec_time_us |
| 6 | `ACK_RESULT` | `"!IB"` acked_task_id, acked_attempt |
| 7 | `ERROR` | `"!B"` code + optional UTF-8 text (<= 200 B) |

### Receipt codes (in `ACK_RESULT`)

| Code | Meaning |
|---:|---|
| 0 | `NONE` — field unused |
| 1 | `ACCEPTED` — first valid result for this task, registered |
| 2 | `DUPLICATE` — already registered; stop retrying |
| 3 | `STALE_ATTEMPT` — result from an older attempt |
| 4 | `CONFLICT` — same task, different result/checksum |
| 5 | `REJECTED` — unknown task/worker or invalid result |

All codes except `NONE` mean "stop retrying".

### Health byte

- bits 7–4: load level `0..15` (0 idle, 15 saturated)
- bit 3: `BUSY`
- bit 2: `BACKLOG` (unacknowledged results waiting)
- bits 1–0: reserved

---

## 5. Workload and operations

Tasks are generated from a **fixed seed** (`DEFAULT_SEED = 361`), so every run
is identical and reproducible. Task IDs are `1..1000`.

| Op | Value | Meaning |
|---|---:|---|
| `SUM_RANGE` | 1 | Sum of integers `arg1..arg2` inclusive |
| `HASH_SCAN` | 2 | Count `n` in `arg1..arg2` whose first 4 bytes of `SHA-256(str(n))` (big-endian u32) are `< arg3` |

Member 4 generates `SUM_RANGE` tasks only in Phase 1. The expected answer is
`(start + end) * (end - start + 1) // 2`, so correctness can be checked without
trusting the worker.

---

## 6. Repository layout

```
protocol/            Member 1 — frozen wire codec
  header.py          24-byte header, MsgType, ReceiptStatus, health byte
  messages.py        encode_message / decode_message + payload packers
  example.py         small usage example
client/              Member 3 — UDP worker
  worker.py          join loop, dispatch handling, result/ACK handling
  task_executor.py   SUM_RANGE / HASH_SCAN executor
server/              Coordinator + Member 4 scheduling (integration branch)
  __init__.py
  task_manager.py    task registry, lifecycle, deterministic workload
  scheduler.py       baseline sequential dispatch policy
  reassignment.py    Phase 2 timeout/reassignment (planned)
tests/
  test_protocol.py   Member 1 codec tests
  test_scheduler.py  Member 4 scheduling/registration tests
  test_reassignment.py Phase 2 tests (planned)
docs/
  MESSAGE_REFERENCE.md one-page wire reference
```

> **Current `Main1-Branch` contents:** `protocol/`, `server/`, `tests/`, `docs/`,
> and this README. Member 3's `client/` lives on `feature/client` and is merged
> only after approval; Member 2's server loop and Member 5's ledger are not yet
> committed.

---

## 7. Member 4: task registry and scheduler

### 7.1 `server/task_manager.py`

`Task` is the unit of work. It stores its range, expected answer, current state,
assigned worker, attempt number, and counters.

```python
class TaskState(Enum):
    PENDING = "PENDING"
    IN_PROGRESS = "IN_PROGRESS"
    DONE = "DONE"
```

Key methods:

| Method | Contract |
|---|---|
| `generate_workload(count, seed)` | Deterministic `Task_ID = 1..count`, unique IDs |
| `take_next_pending()` | Next never-dispatched `PENDING` task, or `None` |
| `mark_in_progress(task_id, worker_id)` | Sets `IN_PROGRESS`, bumps attempt + dispatch count; refuses a `DONE` task |
| `mark_done(task_id, result)` | First call moves to `DONE` and records correctness; repeats return `False` and change nothing |
| `counters()` | `total`, `dispatched`, `active`, `completed`, `erroneous` |

The dispatch body is **not** re-invented here: `Task.encode_payload()` calls
Member 1's `pack_dispatch(op, start, end)`, which emits `"!BQQQ"` (25 bytes).
`decode_task_payload()` returns `(op, start, end)` for the executor tests.

**Invariants:**

1. Task IDs are unique and deterministic.
2. A task is in exactly one state at a time.
3. A `DONE` task is never re-dispatched.
4. `mark_done` is idempotent: a duplicate result never increments `completed`
   or `erroneous` twice.
5. `done_count` never exceeds 1; `dispatch_count` records every dispatch.

### 7.2 `server/scheduler.py`

Phase 1 policy: **exactly one task outstanding globally**. Task `N+1` is
released only after task `N` is accepted. Workers are chosen round-robin
(`1,2,3,4,1,2,...`).

```python
sched = Scheduler(
    tasks=TaskManager(generate_workload(1000)),
    send=server.send_to_worker,   # Member 2: (worker_id, packet) -> None
    encode=protocol_encoder(),     # built on Member 1's encode_message
)
sched.add_worker(1)                # Member 2 calls this on WORKER_JOIN
```

`next_dispatch()` returns one of:

```
(worker_id, task_id, attempt_num, payload_bytes)   # ready to send
None                                               # nothing can be released
```

It returns `None` when a task is already outstanding, there are no workers, or
the queue is exhausted.

`dispatch_next()` is the convenience path: it calls `next_dispatch()` and hands
the encoded packet to the injected `send` function.

`mark_completed(task_id, result)` is called by Member 5 **after** the ledger
accepts a result. It:

1. transitions the task to `DONE` (idempotently),
2. increments that worker's completion counter,
3. clears the outstanding slot,
4. releases the next task, or sets `finished` when all tasks are done.

`status()` exports counters for metrics: per-worker dispatches/completions,
in-progress IDs, queue exhaustion, elapsed time.

### 7.3 Integration contract

| Caller | Call | Shape |
|---|---|---|
| Member 2 | `add_worker(worker_id)` | on successful `WORKER_JOIN` |
| Member 2 | `send(worker_id, packet)` | injected transport |
| Member 4 | `next_dispatch()` | `(worker_id, task_id, attempt, payload)` or `None` |
| Member 5 | `mark_completed(task_id, value)` | `bool` (True on first completion) |

The scheduler never owns a socket. That is what makes the tests deterministic
and lets Member 2 swap the transport without touching scheduling logic.

---

## 8. Running

### Requirements

- Python 3.10+
- No third-party runtime dependencies
- `pytest` for tests

### Tests

```bash
python -m pytest -q
```

Expected on a clean checkout: all protocol + scheduler tests pass.

### Run a worker (Member 3)

> Requires the `client/` directory from `feature/client` (not on this branch yet).

```bash
python -m client.worker --worker-id 1 --server-host 127.0.0.1 --server-port 9000
```

Start the coordinator first (Member 2's entry point lands with the server
merge), then start four workers with IDs `1..4`.

---

## 9. What the tests prove

`tests/test_scheduler.py` is transport-free: a fake `send` collects packets and
the real Member 1 codec builds them. It asserts:

- workload is deterministic and IDs are unique;
- payloads match the frozen `"!BQQQ"` layout and round-trip;
- 1,000 tasks complete sequentially, round-robin across 4 workers (250 each);
- only one task is outstanding at a time;
- duplicate completion is ignored and a `DONE` task cannot be re-dispatched;
- a wrong result increments `erroneous`;
- no dispatch happens without workers;
- every emitted packet is a valid FleetPulse `TASK_DISPATCH` datagram.

---

## 10. Phase 2: recovery (planned)

`server/reassignment.py` will add:

```
PENDING -> IN_PROGRESS(attempt=n) -> DONE
                    |-> timeout -> requeue(attempt=n+1)
                    |-> stale result (attempt < current) -> drop, STALE_ATTEMPT
```

- Detect a worker that stops heartbeating / misses a deadline.
- Requeue only that worker's in-flight tasks with a bumped attempt.
- Reject late results from older attempts with `STALE_ATTEMPT`.
- Never double-register a task; `reassigned_task_count` is a reported metric.

Scenarios: baseline, hard-kill at ~30%, 150 ms delay, 10% loss. Each is run five
times with min/median/max reporting and at least two PCAPs.

---

## 11. Branch strategy

| Branch | Purpose |
|---|---|
| `main` | Stable baseline (Member 1 protocol merged) |
| `feature/protocol` | Member 1 wire codec |
| `feature/client` | Member 3 worker |
| `feature/scheduler` | Member 4 scheduler history |
| `feature/server` | Member 2 coordinator |
| `feature/results` | Member 5 ledger |
| `member-4` | Member 4 delivery branch (task registry + scheduler + tests) |
| `Main1-Branch` | Integration branch: merges every member's work; final merges are gated on approval |

Rule: the wire format is frozen. Propose protocol changes to Member 1; never
patch around the codec locally.

---

## 12. Constraints

- UDP is the transport. TCP is allowed only for an admin/control channel and
  must be justified in the report.
- 512-byte datagram ceiling; `MAX_BODY = 488`.
- Exactly-once **result registration**, not exactly-once computation.
- Linux and Windows, Python 3, no platform-specific calls.
- No PCAP files, datasets, or `__pycache__` in the repository.
- Every experiment is reproducible from a fixed seed and one command.
