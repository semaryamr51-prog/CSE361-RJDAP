# FleetPulse-RJDAP — Complete Project Guide & Member 4 Phase 2 Plan

One file. Everything: what the project is, every module and its code contracts, the
frozen wire format, what Phase 1 delivered, what Phase 2 requires, what is already
drafted in `C:\Users\Adham\Desktop\networks`, where that draft conflicts with the
real repo, the correct integration, the evidence we must produce, and the exact
commands. Repository: `semaryamr51-prog/CSE361-RJDAP`. Branch for this work:
`Phase2/member4` (created from `origin/main`; Lujain's branch is `Phase2/lujain`
in the same repo). Member 4 = Task Scheduling & Recovery. Baseline on `main`:
**64 tests passed**.

---

## 1. What the project is

**FleetPulse-RJDAP v1** — a UDP-based distributed task protocol for CSE361
(Computer Networks, 25%).

- One **coordinator** (server, Member 2) owns a deterministic 1,000-task queue
  and per-task lifecycle.
- **Four or more workers** (clients, Member 3) receive tasks, compute an answer,
  return a result.
- A **result ledger** (Member 5) validates, deduplicates, registers one result
  per task, and sends `ACK_RESULT` receipts.
- **Member 4 (us)** owns task scheduling and Phase 2 recovery: deadlines,
  timeouts, requeue/reassignment, worker-offline handling, retry bounds,
  reassigned/duplicate metrics, measured scenario evidence.
- **Member 1** owns the *frozen* wire codec. `protocol/` is merged and must not
  be forked or patched. If a needed field is missing, raise it; never widen the
  header or smuggle data in payload bytes.
- Transport is **UDP**, one datagram per message, **512-byte** max. **TCP** is
  allowed only for an admin/control channel and must be justified.
- Cross-platform **Python 3** (Linux + Windows), no platform-specific calls,
  standard library only. Fixed seed **361**. Deterministic, reproducible
  experiments, **5 repetitions** per scenario, **min/median/max**, **≥2 PCAPs
  per scenario** kept **outside the repository**.

### The honest guarantee

> **Exactly-once *result registration*, not exactly-once computation.**
> The first valid result for a task is registered and counted once. Retransmits,
> duplicate results, late results, reassignment, and re-execution can never
> produce a second registration. The computation itself is **at-least-once**: a
> task may be executed more than once; only one result is ever registered.
> Never write "exactly-once" without the qualifier "result registration".

### Workload (Phase 1 generated; frozen wire shapes)

- 1,000 tasks, `Task_ID = 1..1000`, unique. `generate_workload(count=1000, seed=361)`.
- Op `OP_SUM_RANGE = 1` (`SUM_RANGE`): sum of integers `[arg1, arg2]` inclusive.
  `start in [0, 1_000_000]`; `end = start + [0, 50_000]`.
  Expected = `(start + end) * (end - start + 1) // 2`.
- Op `OP_HASH_SCAN = 2` (`HASH_SCAN`): count `n` in `[arg1, arg2]` whose first
  four bytes of `SHA-256(str(n))` (big-endian u32) are `< arg3`.
- `TaskState`: `PENDING -> IN_PROGRESS -> DONE` (Phase 2 adds terminal `FAILED`
  after `max_attempts`). `DONE` is terminal; a `DONE` task is never redispatched;
  `mark_done`/`mark_completed` are idempotent; `done_count <= 1`.

---

## 2. Frozen wire protocol (Member 1, `protocol/`)

### Header — 24 bytes, big-endian, `struct.pack("!HBBIH6BHHI", ...)`

- `PROTOCOL_ID = 0xF1EE`, `PROTOCOL_VERSION = 1`
- `MAX_DATAGRAM = 512`, `MAX_BODY = 488`
- `FLAG_RETRANSMISSION = 0x01` (bit 0; all other flag bits reserved)

| Offset | Size | Field | Meaning |
|---:|---:|---|---|
| 0 | 2 | `Protocol_ID` | `0xF1EE` |
| 2 | 1 | `Version` | `1` |
| 3 | 1 | `Msg_Type` | see below |
| 4 | 4 | `Task_ID` | `0` if N/A |
| 8 | 2 | `Worker_ID` | `0` = server/unassigned |
| 10 | 1 | `Attempt_Num` | `1..` for tasks, `0` otherwise; `1..255`, monotonic per task |
| 11 | 1 | `Flags` | bit0 retransmission |
| 12 | 1 | `Frag_Index` | `0`-based; `0` in Phase 1 |
| 13 | 1 | `Frag_Count` | `1` = unfragmented |
| 14 | 1 | `Health` | bits7–4 load `0..15`, bit3 BUSY, bit2 BACKLOG, bits1–0 reserved |
| 15 | 1 | `Receipt_Status` | receipt code for `ACK_RESULT` |
| 16 | 2 | `Payload_Length` | `0..488` |
| 18 | 2 | `Msg_Seq` | per-sender, wraps at 65536 |
| 20 | 4 | `Payload_Checksum` | CRC32 of payload bytes only |

### Message types

| Val | Name | Payload | Notes |
|---:|---|---|---|
| 1 | `WORKER_JOIN` | `"!HB"` `listen_port`, `capabilities` | server sends tasks to `listen_port` or source port |
| 2 | `JOIN_ACK` | `"!BH"` `status`, `heartbeat_interval_ms` | status `JOIN_OK=0`, `JOIN_ALREADY=1`, `JOIN_REJECTED=2` |
| 3 | `HEARTBEAT` | `"!II"` `uptime_ms`, `tasks_completed` | Phase 2 liveness |
| 4 | `TASK_DISPATCH` | `"!BQQQ"` `op`, `arg1`, `arg2`, `arg3` | 25 B body; SUM_RANGE uses `arg1..arg2`, `arg3=0`; resulting datagram ~49 B |
| 5 | `TASK_RESULT` | `"!BQI"` `status`, `value`, `exec_time_us` | 13 B body; `status` `RESULT_OK=0` / `RESULT_FAILED=1`; value u64 |
| 6 | `ACK_RESULT` | `"!IB"` `acked_task_id`, `acked_attempt` | verdict is `Receipt_Status` in header |
| 7 | `ERROR` | `"!B"` + optional UTF-8 `text` (≤200 B) | reserved / diagnostic |

### Receipt codes (`ReceiptStatus`, in `ACK_RESULT.Receipt_Status`)

| Code | Name | Meaning |
|---:|---|---|
| 0 | `NONE` | field unused |
| 1 | `ACCEPTED` | first valid result for `Task_ID`, registered |
| 2 | `DUPLICATE` | already registered; stop retrying; repeat retransmissions don't double-count |
| 3 | `STALE_ATTEMPT` | result from an older attempt |
| 4 | `CONFLICT` | same `Task_ID`, different value/checksum |
| 5 | `REJECTED` | unknown task/worker or invalid result |

All codes except `NONE` mean "stop retrying". Phase 1 receipt mapping in
`docs/MEMBER5_RESULTS.md`. Fragmentation is reserved (`frag_*`); `decode_message`
only parses payload when `frag_count == 1`. `docs/MESSAGE_REFERENCE.md` is the
canonical one-page reference. Frozen example:
`pkt = encode_message(MsgType.TASK_DISPATCH, pack_dispatch(1,1,1000), task_id=7, worker_id=2, attempt_num=1)`;
`msg = decode_message(pkt); msg.header.*; msg.fields["arg1"]`.

---

## 3. Architecture

```
                     +--------------------------------------+
                     |          Coordinator (M2)            |
                     |      server/server.py  UDP socket    |
                     |                                      |
   WORKER_JOIN ----->|  worker_registry (M2)                |
   HEARTBEAT   ----->|  online/offline, health, last_seen   |
                     |        |                             |
                     |        +--> Scheduler (M4)           |
                     |             policy, in-flight,        |
                     |             attempts, deadlines,      |
                     |             requeue/reassign,         |
                     |             max_attempts, FAILED      |
                     |             |                        |
                     |             +--> TaskManager (M4)    |
                     |                  lifecycle + counts  |
                     |                                      |
                     |        +--> ResultManager (M5)       |
                     |             validation + ledger +    |
                     |             receipts; on_completed   |
                     |             -> scheduler.mark_completed
                     +--------------+-----------------------+
                                    |
               TASK_DISPATCH (UDP)  |  TASK_RESULT (UDP)
                                    |
         +--------------+-----------+-----------+--------------+
         |              |                       |              |
    +---------+    +---------+             +---------+    +---------+
    | Worker1 |    | Worker2 |             | Worker3 |    | Worker4 |
    | client/ |    | client/ |             | client/ |    | client/ |
    | worker  |    | worker  |             | worker  |    | worker  |
    +---------+    +---------+             +---------+    +---------+
```

- Scheduler never owns a socket. It receives injected
  `send(worker_id, packet)` (server `send_to_worker`) and
  `encode(task_id, worker_id, attempt_num, payload) -> bytes`
  (`protocol_encoder()`, which wraps Member 1 `encode_message(MsgType.TASK_DISPATCH,...)`;
  real servers wrap to add `msg_seq=server.next_seq()`).
- Recommended scheduler construction:
  `scheduler = Scheduler(tasks=TaskManager(generate_workload(1000, 361)), send=server.send_to_worker, encode=protocol_encoder(), config=TimeoutConfig.from_file("config/scheduler_config.json"))`
  `for wid in server.registry.worker_ids(): scheduler.add_worker(wid)`
  `server.add_join_listener(scheduler.add_worker)`
  `scheduler.dispatch_next()`
- Result wiring: `ledger = ResultManager(tasks, on_completed=scheduler.mark_completed, logger=event_logger); server.set_result_handler(ledger.handle_result)`
- Server hooks already in place: `add_join_listener`, `add_tick_listener`,
  `set_handler(MsgType.HEARTBEAT, fn)`, `send_to_worker`, `next_seq`,
  `registry.worker_ids()`, `registry.get(wid).health`, `registry.set_status(wid, ...)`,
  `registry.snapshot()`. Server logs every packet `timestamp, mono, endpoint,
  direction, peer, msg_type, task_id, worker_id, attempt_num, msg_seq,
  retransmission, receipt_status, size, status`.
- `add_join_listener` fires on fresh/rejoin; reconcile workers already present at
  startup. Sender identity checks (`is_known_sender`: registered IP + known
  ports) run before results reach the handler; a restarted worker must rejoin
  from a known address.

---

## 4. Module map and what every piece of code does

### `protocol/header.py`
- Constants `PROTOCOL_ID=0xF1EE`, `PROTOCOL_VERSION=1`, `HEADER_FORMAT="!HBBIH6BHHI"`,
  `HEADER_SIZE=24`, `MAX_DATAGRAM=512`, `MAX_BODY=488`, `FLAG_RETRANSMISSION=0x01`,
  `KNOWN_FLAGS_MASK=0x01`.
- `MsgType` (`WORKER_JOIN=1, JOIN_ACK=2, HEARTBEAT=3, TASK_DISPATCH=4,
  TASK_RESULT=5, ACK_RESULT=6, ERROR=7`); `ReceiptStatus`
  (`NONE,ACCEPTED,DUPLICATE,STALE_ATTEMPT,CONFLICT,REJECTED`).
- `Header` dataclass + `summary()`; `ProtocolError` + `TruncatedPacket`,
  `BadProtocolId`, `UnsupportedVersion`, `UnknownMessageType`, `BadLength`,
  `BadChecksum`, `BadField`.
- `pack_health` / `unpack_health`; `compute_checksum` = `zlib.crc32(payload)`.
- `_check_ranges`, `encode_header`, `decode_header` (validate pid, version,
  type, ranges, fragments, flags, length; `Frag_Index < Frag_Count`).

### `protocol/messages.py`
- `OP_SUM_RANGE=1`, `OP_HASH_SCAN=2`, `JOIN_OK/JOIN_ALREADY/JOIN_REJECTED`,
  `RESULT_OK=0`, `RESULT_FAILED=1`.
- Payload maps `_FMT` / `_NAMES`; packers `pack_join`, `pack_join_ack`,
  `pack_heartbeat`, `pack_dispatch`, `pack_result`, `pack_ack`, `pack_error`.
- `encode_message(msg_type, payload, *, task_id=0, worker_id=0, attempt_num=0,
  msg_seq=0, flags=0, frag_index=0, frag_count=1, health=0, receipt_status=0,
  retransmission=False)` — builds full datagram, fills length + CRC32; enforces
  `MAX_BODY`; `msg_seq & 0xFFFF`; `retransmission` sets flag bit0.
- `decode_message(packet)` — enforces ≤512, length match, CRC32; returns
  `Message(header, payload, fields)`; `fields` parsed unless fragmented;
  `Message.type`.
- `protocol/example.py`; `__all__` re-exports.

### `server/task_manager.py`
- `TaskState` `PENDING / IN_PROGRESS / DONE` (+ `FAILED` in Phase 2).
- `Task`: `task_id`, `op_type`, `start`, `end`, `expected`, `state`, `worker_id`,
  `attempt_num`, `result`, `result_correct`, `dispatch_count`, `done_count` (≤1),
  `encode_payload()`. Phase 2 fields: `prev_workers`, `requeue_reason`,
  `timeouts`, `reassigned`, `first_dispatch_ts`, `done_ts`, `done_by_worker`.
- `Task.encode_payload` → `pack_dispatch(op, start, end)`; `decode_task_payload`
  (25 B `!BQQQ`, returns `(op,start,end)`, drops `arg3`).
- `compute_expected(op,start,end)`; `generate_workload(count, seed)` — `start`
  `[0,1_000_000]`, `end=start+[0,50_000]`, ids `1..count`, unique; `MAX_RANGE_LEN=50_000`;
  `DEFAULT_TASK_COUNT=1000`; `DEFAULT_SEED=361`.
- `TaskManager` (thread-safe `RLock`, sorted `_order`, `_cursor`, `_retry` retry
  queue, `dispatched`, `erroneous`):
  - `get`, `total`, `ids_in_state`, `completed_ids`, `in_progress_ids`,
    `queue_exhausted`, `all_tasks`, `terminal_count`
  - `take_next_pending()` — retry-queue tasks first, then never-dispatched
    `PENDING`; never returns `DONE`/`FAILED`/`IN_PROGRESS`
  - `mark_in_progress(task_id, worker_id)` — `IN_PROGRESS`, worker, `attempt_num
    +=1`, `dispatch_count +=1`, append `prev_workers`, `dispatched +=1`; raises
    if `DONE`/`FAILED`
  - `mark_done(task_id, result)` — first call `DONE`, `done_count +=1`,
    `result`, `result_correct`, `erroneous`, return `True`; repeat/unknown
    return `False`, change nothing; a late valid result may move `FAILED -> DONE`
  - `requeue(task_id, reason)` — `IN_PROGRESS -> PENDING`, `requeue_reason`,
    retry enqueue; no-op unless `IN_PROGRESS`; attempt keeps current; next
    `mark_in_progress` increments it; never reopens `DONE`
  - `mark_failed(task_id)` — `FAILED` terminal (retry limit); `DONE` unaffected
  - `counters()` `total, dispatched, active, completed, erroneous, failed`

### `server/scheduler.py`
- `EncodeFn`, `SendFn`, `protocol_encoder()`, `Scheduler`.
- Constructor (Phase 1): `(tasks, send, encode, logger)`. Phase 2 adds injected
  `config: TimeoutConfig`, `clock=time.monotonic`.
- Workers: `add_worker(worker_id)`, `registered_workers()`; Phase 2 tracks
  `_online`, removes on `worker_offline`, re-adds on `add_worker` (rejoin);
  `_pick_worker(exclude=())` round-robin over online workers, preferring
  not-excluded (a failed worker) when another online worker exists.
- `next_dispatch()` returns `(worker_id, task_id, attempt_num, payload_bytes)`
  or `None`. It **must** return in that order (team + spec §4 contract).
- `dispatch_next()` — fill dispatch capacity; sends outside lock; logs `DISPATCH
  task worker attempt`. Phase 1 `_outstanding`, cap 1; Phase 2 uses
  `mgr.inflight` + `max_outstanding`. Returns `bool`.
- `mark_completed(task_id, result, worker_id=None, attempt_num=None) -> bool`
  (alias `record_completion`; Phase 1 callers `mark_completed(tid, value)` still
  work). First accepted completion returns `True`; repeats return `False`; task
  never reopens; per-worker completions; release next dispatch; `_check_finished`
  when `terminal_count == total` (Phase 1 `completed == total`); total completion
  time. **Late-result policy (Phase 2):** team `ResultManager` only lets results
  through when `attempt_num == task.attempt_num`, assigned `worker_id`, and not
  already `DONE`; older attempts get `STALE_ATTEMPT`, repeats `DUPLICATE`,
  different value `CONFLICT`. `scheduler.mark_completed` cannot invent a second
  registration. The `networks` draft's claim "first valid result wins even from
  older attempt" **conflicts** with team `ResultManager` validation order and
  must not be adopted without team agreement.
- `check_timeouts(now=None) -> int` — requeue/fail expired in-flight; then
  dispatch. **(Phase 2.)**
- `worker_offline(worker_id, last_heartbeat=None) -> int` — take worker offline;
  immediately requeue that worker's un-finished tasks; re-dispatch to remaining
  online workers; don't reserve to an offline worker; no attempts burned while no
  worker online; `add_worker` rejoin. **(Phase 2.)**
- `status()` — `counters`, `completed_unique_ids`, `in_progress_ids`,
  `queue_exhausted`, `finished`, `workers_used`, `per_worker_dispatches`,
  `per_worker_completions`, `elapsed_s`, `online_workers`, `timeouts`,
  `reassigned_task_count`, `failed`. `total_completion_time()`.
- `_fail_or_requeue(inf, reason)` — `FAILED` if `attempt_num >= max_attempts`
  else `requeue(reason)`. `requeue_reason` `"timeout"` / `"worker_offline"`.

### `server/reassignment.py` *(Phase 2 — to add; draft exists in `networks`)*
- `TimeoutConfig` (`from_file`, `to_dict`):
  `initial_timeout_s=1.0`, `min_timeout_s=0.25`, `max_timeout_s=8.0`,
  `alpha=0.125`, `beta=0.25`, `k=4.0`, `backoff=2.0`, `max_attempts=5`,
  `tick_s=0.05`, `adaptive=true`, `max_outstanding=1`. Config file:
  `config/scheduler_config.json`. **These are team tuning values, not instructor
  limits.** Record actual values in every run's `experiment.json`.
- `RtoEstimator`:
  - per-task nothing; global `SRTT`, `RTTVAR`, `samples`.
  - `sample(rtt)`: first sample `SRTT=rtt`, `RTTVAR=rtt/2`; else
    `RTTVAR=(1-beta)RTTVAR + beta*|SRTT-rtt|`; `SRTT=(1-alpha)SRTT + alpha*rtt`.
  - `RTO(attempt) = clamp( (initial_timeout_s if no sample else SRTT + max(min_timeout_s, k*RTTVAR)) * backoff**(attempt-1), min_timeout_s, max_timeout_s )`
    (`adaptive=false` uses `initial_timeout_s` base but still backoff + clamp).
  - **Karn's rule:** RTT samples only from tasks completed on their *first*
    attempt; retransmitted / reassigned attempts are skipped; samples come from
    `dispatch -> result` time.
- `InFlight` `(task_id, worker_id, attempt, dispatched_at, deadline)`.
- `ReassignmentManager`: in-flight table; `track`, `release`, `expired`,
  `for_worker`, `note_redispatch`, counters `timeouts`, `offline_requeues`,
  `reassignment_dispatches`, `retried_same_worker`, `late_old_attempt_accepted`,
  `stale_duplicates_ignored`, `_reassigned_ids`.
  - `reassigned_task_count` = **unique** tasks actually dispatched to a
    *different* worker after a timeout/offline event. Timeout alone doesn't
    count; retry on same worker is `retried_same_worker`.
- `SchedulerTimer(scheduler, tick_s=None)` thread calls
  `scheduler.check_timeouts()` every `tick_s`; `.start()` / `.stop()`; never let
  timer die silently. `tick_s` defaults to `cfg.tick_s`.
- CSV exports (evidence goes to files **outside git** per instruction; nothing
  here writes into git):
  - `export_task_csv(scheduler, path, run_id="", scenario="")`, fields
    `run_id, scenario, task_id, state, attempts, timeouts, reassigned,
    workers_tried, completed_by, first_dispatch_s, done_s, latency_s,
    result_correct`.
  - `export_metrics_csv(scheduler, path, run_id="", scenario="", extra=None)`,
    fields `run_id, scenario, total_completion_time, reassigned_task_count,
    reassignment_dispatches, retried_same_worker, timeouts, offline_requeues,
    tasks_completed, tasks_failed, erroneous, late_old_attempt_accepted,
    stale_duplicates_ignored, srtt_s, success`, plus `extra`. Team uses `extra`
    for `duplicate_results_dropped` (Member 5 `ResultManager.stats()`) and
    `worker_idle_time_ms` (Member 3).
  - `total_completion_time` = first dispatch -> registration of last unique
    result (monotonic); success=1 iff `completed == total` (and `failed==0`).

### `server/server.py` (Member 2 transport / coordinator)
- `RJDAPServer(host, port, registry=None, event_logger=None, recv_timeout=0.5,
  heartbeat_interval_ms=500)`. `RECV_BUFFER=2048`. `CsvEventLog`.
- `bind`, `start` (background `_loop`), `serve_forever`, `stop`, `send_to_worker
  (worker_id, packet) -> bool`, `send_packet`, `next_seq`, `_sendto`.
- `_loop`: `recvfrom`, `_on_datagram`, periodic `_tick_listeners`; on socket
  timeout tick; Windows `ConnectionResetError` tolerated; malformed datagrams
  logged + dropped; unknown/spoofed senders dropped before result handler.
- `_handle_join`; `_handle_result`; routes `TASK_RESULT`, custom handlers,
  `JOIN`. `set_result_handler`, `set_handler`, `add_join_listener`,
  `add_tick_listener`. `stats`.
- CLI `main` (`--host`, `--port`, `--max-workers`, `--heartbeat-ms`,
  `--log-file`, `-v`).
- Phase 1 known issues on old branch `jananayel-member2-server`: missing
  `_loop`, and `registry or WorkerRegistry()` fails on falsy empty registry; use
  `server.registry`. `main` here has `_loop`.

### `server/worker_registry.py`
- `WorkerInfo` `(worker_id, ip, port, src_port, registered_at, last_seen,
  status, health, join_count, packets_in, packets_out, addr)`. **Receive `addr`
  is `(ip, listen_port or src_port)`.**
- Status `REGISTERED/ACTIVE/SUSPECT/OFFLINE`; `ACCEPTED`, `ALREADY_REGISTERED`,
  `REJOINED`, `ID_IN_USE`, `INVALID_ID`, `REGISTRY_FULL`, `STATUS_NAMES`,
  `OK_STATUSES`, `MIN_WORKER_ID=1`, `MAX_WORKER_ID=65535`. `JOIN_WIRE_STATUS`
  maps to wire `JOIN_OK/JOIN_ALREADY/JOIN_REJECTED`.
- `register`, `get`, `get_addr`, `is_known_sender`, `touch`, `count_sent`,
  `set_status`, `worker_ids(include_offline=False)`, `snapshot`, `__len__`.
- `is_known_sender`: registered, not offline, same IP, source port in
  `(port, src_port)`. Join `listen_port=0` uses source port.

### `server/result_manager.py` (Member 5 ledger; exists on `main`)
- `ResultRecord`, `ResultDecision(receipt, newly_completed, reason, value,
  expected, correct, record)`.
- `ResultManager(tasks, on_completed=None, logger=None, clock=time.time)`;
  `handle_result(msg, addr) -> ReceiptStatus`; `process(msg, addr) ->
  ResultDecision`.
- Validation order (must preserve):
  1. type `TASK_RESULT`, 13 B `!BQI`;
  2. `Task_ID != 0`, `Worker_ID != 0`, `Attempt_Num >= 1`;
  3. `status`, `value`, `exec_time_us`; `RESULT_OK`; value u64; `exec_time_us`
     u32;
  4. `Task_ID` exists; not already `DONE`; `attempt_num == task.attempt_num`;
     `attempt_num < task.attempt_num` -> `STALE_ATTEMPT`; `attempt_num >
     current` -> `REJECTED`; `worker_id == task.worker_id`; not already
     registered; `DUPLICATE` / `CONFLICT` / `STALE_ATTEMPT` / `REJECTED`
     classification for repeats; conflict checks registered value for
     already-accepted; `DUPLICATE` also for task `DONE`;
  5. call `on_completed(task_id, value)` **exactly once** before publishing
     record under lock; if callback returns `False`, return `DUPLICATE`, don't
     register; publish `ResultRecord`, `_completion_events`.
- `ResultRecord.attempt_num`, `worker_id`, `value`, `correct`, `exec_time_us`,
  `accepted_at`, `duplicates`.
- `stats()` `accepted_results`, `completion_events`, `duplicate_results_dropped`,
  `conflicts`, `stale_results`, `rejected_results`, `correct_results`,
  `incorrect_results`. `summary()`, `records()`, `accepted_ids()`, `get()`.
- Receipt semantic table in `docs/MEMBER5_RESULTS.md`. **Guarantee repeated:
  exactly-once result registration; at-least-once execution; a worker may
  execute a task more than once.**

### `server/ack_handler.py`
`build_ack_packet`, `receipt_name`, `should_stop_retrying`, `is_accepted`,
`is_duplicate`, `ACK_PAYLOAD_SIZE=5` (`!IB`). `ACK_RESULT` verdict travels in
header `Receipt_Status`; server itself builds `ACK_RESULT`.

### `client/worker.py` (Member 3)
- `WorkerClient(worker_id, server_host, server_port, listen_port=0)`; UDP
  socket; `_seq`; `_results` **per-task cache** (duplicate dispatch reuses
  cached result instead of recomputing); `_pending_acks`; `execution_counts`
  (how many times a task was actually executed); `tasks_completed`.
- `send_join`; `_on_dispatch`: checks registered, `worker_id`, `task_id`,
  `attempt_num`, `frag_count==1`; `execute_task(message.fields)`; on
  `TaskExecutionError` returns `RESULT_FAILED`; `elapsed_us`; send `TASK_RESULT`
  with task id + attempt; `_on_ack`: match `acked_task_id`, `acked_attempt`,
  `message.header.task_id`; pop pending; `_process`: verify source address;
  `JOIN_ACK` / `TASK_DISPATCH` / `ACK_RESULT` / `ERROR`; `run`; `main`
  (`--worker-id`, `--server-host`, `--server-port`, `--listen-port`).
- Note: team worker caches results per task id; it doesn't independently
  retransmit results until a re-dispatch arrives. Phase 2 reassignment
  re-dispatches retimed tasks with higher `attempt_num`; result retransmission
  on lost ACK must not cause double registration server-side anyway.

### `client/task_executor.py`
- `execute_task(fields) -> int` u64; `SUM_RANGE` O(1); `HASH_SCAN` O(range);
  `TaskExecutionError`; rejects missing fields, non-ints, negative, `arg1 >
  arg2`, out-of-range, unsupported op; value must fit u64; `SUM_RANGE` result
  value `count*(start+end)//2`; `HASH_SCAN` `arg3` `0..2**32`. `decode_task_payload`
  supplies `op,arg1,arg2,arg3` matching `op/arg1/arg2/arg3` field names from
  Member 1 (note worker uses `op/arg1/arg2/arg3`, scheduler payload uses
  SUM_RANGE `arg1=start`, `arg2=end`, `arg3=0`).

### `common/logger.py`
- `EVENT_FIELDS` (same log schema); `CsvEventLogger`; `log_message`;
  `merge_event_logs`; timestamps + metadata per packet. `results/`, logs.

### `experiments/run_baseline.py` (Phase 1; model for Phase 2 runners)
- `Scheduler + ResultManager + RJDAPServer`; real worker subprocesses;
  `generate_workload(tasks, seed=361)`; 4 workers; scheduler `add_worker`;
  `server.add_join_listener`; start when all workers joined; `dispatch_next()`;
  run until `scheduler.finished` or timeout; `CsvEventLogger`; `merge_event_logs`;
  `summary.json`, `events_server.csv`, `events.csv`, `run.log`,
  `worker_N.log`.
- Checks (PASS criteria): all workers registered + used; 1,000 unique
  completions + ledger records; one completion event per task; zero duplicates;
  zero incorrect; `ACCEPTED` ack per result; no duplicate acks in clean run;
  queue exhausted; scheduler finished; within timeout; workers stayed alive;
  no runner failure. Baseline `results/phase1/baseline/`. `RESULT: PASS`.
- **`networks` phase2 draft `docs/timeouts_and_recovery.md` says currently:
  unit + simulated hard-kill tests are not the required measured runs; real
  Worker-1 kill, 5 repetitions, PCAPs, min/median/max must still be produced on
  the integrated system.**

### `tests/` (64 on `main` + `networks` Phase 2 tests)
- `test_protocol.py`, `test_scheduler.py`, `test_server_registration.py`,
  `test_result_ledger.py`, `test_result_ack_integration.py`. Phase 1 checks:
  workload; payload; wire contract; baseline 1000; one outstanding; duplicates;
  wrong result; no dispatch without workers; packing; CRC; header ranges; message
  shapes; server join; result accepted/duplicate/conflict/stale/rejected; ACK;
  sender identity. `tests/test_reassignment.py` in `networks` covers deadlines;
  timeout reassignment to another worker + attempt increment; no reassignment
  before deadline; reassigned counted only when actually redispatched; same
  worker retry isn't reassignment; worker offline; rejoin; late results;
  max_attempts -> FAILED; no attempts while no worker online; RTO adaptive /
  backoff / clamp / Karn; hard-kill Worker 1 all 1000; clean run; CSV; config;
  real-time `SchedulerTimer`.

---

## 5. What Phase 2 must deliver (binding criteria)

Member 4 Phase 2 name: **Advanced scheduling & crash recovery.** Build on
Phase 1 `Scheduler`, `TaskManager`, `ResultManager`, `RJDAPServer`, `Worker`,
`protocol`. Preserve teammate contracts: `send_to_worker`, `next_dispatch`,
`mark_completed`, `handle_result`, `next_dispatch` order, `mark_completed`
backward compatibility, wire format, `Attempt_Num`, `ReceiptStatus`. Frozen
protocol is not ours to change.

### Timeout rule (RFC 6298 style, clamped + bounded backoff)
```
deadline = dispatch_time + RTO(attempt)
RTO(attempt) = clamp( RTO_base * backoff**(attempt-1), min_timeout_s, max_timeout_s )
RTO_base     = initial_timeout_s                if no RTT sample
             = SRTT + max(min_timeout_s, k*RTTVAR)   if adaptive + sample
```
- `SRTT`, `RTTVAR`, `alpha`, `beta`, `k`, `backoff`, `min`, `max`, `clamp`.
- Karn: no sample from retransmitted/reassigned attempts.
- Config `config/scheduler_config.json`; `TimeoutConfig.from_file`; record full
  config in `experiment.json` per run. `adaptive=false` uses fixed
  `initial_timeout_s` base (backoff + clamp still apply).
- Scenario C 150 ms egress delay: estimator adapts so it doesn't reassign
  spuriously.

### Recovery behaviour
1. Deadline expires -> task requeued; `Attempt_Num` increments when re-dispatched;
   `reassigned_task_count` counts *unique* tasks actually sent to a *different*
   worker after timeout/offline. Retry prefers a worker other than the one that
   just failed if another online worker exists; retry on same worker =
   `retried_same_worker`. `timeouts`, `offline_requeues`,
   `reassignment_dispatches`. `requeue_reason` `"timeout"`/`"worker_offline"`.
2. `worker_offline(worker_id, last_heartbeat)` once per failure transition;
   requeue only that worker's in-flight tasks; no task reserved to offline
   worker; worker rejoins via `add_worker`; `registry.set_status`;
   `registry.worker_ids`; `registry.get(wid).health`; heartbeat handling in
   Member 2; no duplicate registration.
3. Livelock / deadlock avoidance: no attempts consumed while no worker online;
   `max_attempts` (=5) total dispatches per task then `FAILED`; `DONE` never
   reopened; run terminates; `success=0` / `tasks_failed`.
4. Late results: team `ResultManager` says first valid result for `Task_ID`
   registered once; currently `attempt_num` must match scheduler's current
   attempt; `STALE_ATTEMPT` for older attempt; `CONFLICT` for different value;
   `DUPLICATE` for repeat; `REJECTED` for wrong worker/unknown/failed/ahead;
   `DUPLICATE`/`CONFLICT`/`STALE_ATTEMPT` on repeats. (The `networks` draft
   says "first valid result wins even from older attempt"; that conflicts with
   team `ResultManager`. We follow team contract; can't weaken it without team
   approval.)
5. Reassigned tasks are still correctly registered once; stale duplicates are
   dropped and counted (`stale_duplicates_ignored`, `duplicate_results_dropped`);
   `late_old_attempt_accepted` only if that code path is explicitly agreed.
6. `total_completion_time`, `worker_idle_time_ms`, `duplicate_results_dropped`,
   `reassigned_task_count`, `total tasks completed`, `accepted_results`,
   `completion_events`, `tasks_failed`, `erroneous`, `timeouts`, `retried`,
   `offline`, `stale`, `conflict`. Worker `execution_counts` prove
   at-least-once execution vs exactly-once registration.

### Phase 2 scenarios (all 1,000 tasks, ≥4 workers, ≥5 runs each, seed 361)
| # | Scenario | Fault injection | Expect |
|---|---|---|---|
| A | Baseline | none | all 1,000 completed; `reassigned_task_count=0`; `duplicate_results_dropped=0`; no duplicate registration |
| B | Hard-kill Worker 1 at ~30% completion | `SIGKILL` / `proc.kill()` (or hard-stop); call `worker_offline(1, last_heartbeat)`; don't terminate cleanup first; rejoin not required | its in-flight tasks requeued + finished elsewhere; no lost task; no duplicate registration; `reassigned_task_count >= 1`; `reassigned_task_count` only for actually redispatched to different worker; workers 2–4 keep working; all `done_count==1` |
| C | 150 ms delayed ACK / outbound coordinator→worker egress | `tc netem delay 150ms` on coordinator→worker egress, or deterministic 150 ms injected send delay | completion rises; no duplicate registration; adaptive timeout avoids spurious reassignments if RTO adapts; `reassigned_task_count`, duplicate counts honestly reported |
| D | 10% packet loss | `tc netem loss 10%`, or seeded drop at injected transport boundary | retransmissions + `DUPLICATE` receipts observed; `duplicate_results_dropped > 0`; completion still 1,000; `reassigned_task_count`; no conflicts/erroneous for correct deterministic results |

- Scenario C name in criteria: "150 ms delayed ACK/outbound delay"; spec says
  `tc netem delay 150ms` on coordinator→worker egress. We inject 150 ms on
  coordinator→worker datagrams in cross-platform runner unless `tc netem` on
  Linux is available; document which.
- Scenario D name in criteria: 10% loss; `tc netem loss 10%`; seeded
  reproducible drop is acceptable on Windows.
- PCAP capture: `tcpdump -i lo udp port <p>` / `dumpcap` on Windows; **≥2 PCAPs
  per scenario; captured outside repo; report absolute paths; never commit
  PCAPs.**
- Metrics per run: `total_completion_time`, `reassigned_task_count`,
  `duplicate_results_dropped`, `worker_idle_time_ms`. Report
  **min / median / max across 5 runs**; **explain variance**. Additional
  metrics `reassignment_dispatches`, `retried_same_worker`, `timeouts`,
  `offline_requeues`, `tasks_completed`, `tasks_failed`, `erroneous`,
  `late_old_attempt_accepted`, `stale_duplicates_ignored`, `srtt_s`, `success`.
- Per-task CSV + per-run CSV + `experiment.json` per run: scenario, run id,
  `Times`/`TimeoutConfig` actual values, `seed`, `tasks`, `workers`, `op`,
  `python`, `platform`, `host`, `started`, `duration`, `packet_capture_paths`,
  `repo`, `branch`, `git_sha`, `notes`. **User says generated CSVs are not to
  be inside git.** Keep evidence outside repo, e.g.
  `C:\Users\Adham\Desktop\networks-evidence\` or repo `results/` *uncommitted*;
  what matters is no CSV in git. Repo `.gitignore` would still leave this to
  not `git add`. (Team `results/phase1/baseline/*.csv` are tracked Phase 1
  results; don't commit Phase 2 CSVs per instruction.)
- One command regenerates every table. Deterministic. Log every packet
  sent/received + timestamp + metadata; PCAPs outside repo.

### What is in `C:\Users\Adham\Desktop\networks` (Adham's Phase 2 draft)
`networks` is a *standalone* Phase 1 + Phase 2 `Scheduler` + `ReassignmentManager`
+ tests + `config/scheduler_config.json` + `docs/timeouts_and_recovery.md` +
`docs/baseline_workload.md`, plus course PCAPs in `shut/`. **Its own tests
(25) pass.** Its `server/scheduler.py`, `server/reassignment.py`,
`tests/test_reassignment.py`, `tests/test_scheduler.py`, config, docs are the
Phase 2 material intended for this repo. But it is *not* yet integrated and
its Phase 1 wire format **conflicts** with this repo:

| `networks` draft | Actual team repo (frozen) |
|---|---|
| `TASK_PAYLOAD_FMT="!BII"`, 9 B `op,start,end`, start/end u32 | `TASK_DISPATCH="!BQQQ"`, 25 B `op,arg1,arg2,arg3`, u64; `pack_dispatch` |
| `RESULT_FMT="!Q"`, bare u64 result | `TASK_RESULT="!BQI"`, `pack_result(status,value,exec_time_us)`, value u64 |
| `ACK_RESULT="!H"` *(draft says)* | `ACK_RESULT="!IB"`, `pack_ack(acked_task_id, acked_attempt)`, verdict in header `Receipt_Status` |
| `next_dispatch` returns `(task_id, worker_id, attempt, payload)` *(draft says)* | `next_dispatch` returns `(worker_id, task_id, attempt, payload_bytes)` |
| `mark_completed(task_id,result,worker_id,attempt_num)` | Team `mark_completed(task_id,result)`; Phase 2 *extends* with optional `worker_id`,`attempt_num`; can't break teammates' `mark_completed(task_id,result)` |
| Phase 2 says "late result from older attempt accepted if first valid" | `ResultManager` requires `attempt_num == scheduler.attempt_num`, `DONE` check, assigned worker; `STALE_ATTEMPT` older; can't contradict Member 5 |
| `reassigned_task_count` counts requeue events *(in draft `reassigned_task_count` for unique tasks to another worker? spec says unique actually redispatched; draft `check_timeouts` counts on `note_redispatch` only)* | spec §5 says unique tasks actually dispatched to different worker after failure; follow spec + tests |
| `max_in_flight`, `STALE_ATTEMPT` rejection style *(my earlier vault test)* | actual project uses `max_outstanding`, `ResultManager` receipts; follow actual repo |

**Note honestly:** `networks`'s Phase 1 baseline doc says `!BII`/`!Q`, which is
older than the actual repo's frozen `!BQQQ`/`!BQI`. We must re-target the
Phase 2 scheduler/reassignment onto actual team `protocol/`, not restore
`networks` Phase 1. We must NOT copy `networks` scheduler over team scheduler
without preserving `protocol_encoder`, contracts, and `result_manager`.

My earlier unrelated work in vault repo `cse361-rjdap/work/build/rjdap`
`feature/scheduler` (a different repo/project with `!BQQQ` + simpler Phase 2,
3 local commits) **must not be merged here**; nothing was pushed from it.

---

## 6. Correct integration ("do the glue") step by step

1. **Branch:** `git checkout -b Phase2/member4 origin/main`. No pushes to
   `main`, no force-push, no PR unless explicitly permitted. Commits on
   `Phase2/member4`, one concern each, history matters. No comments added unless
   requested (project itself uses comments; don't strip existing; don't add
   gratuitous). No PCAPs, datasets, `__pycache__`, `.venv`, generated CSVs
   committed. No Orca worktree comments / Notion comments.
2. **Do not touch `protocol/`.** Build on frozen `encode_message`,
   `decode_message`, `pack_dispatch`, `pack_result`, `pack_ack`,
   `MsgType`, `ReceiptStatus`, `ProtocolError`. Keep `MAX_BODY`, `MAX_DATAGRAM`,
   `ATTEMPT` `1..255`, `msg_seq`, CRC32.
3. **`server/task_manager.py`:** add Phase 2 fields (`prev_workers`,
   `requeue_reason`, `timeouts`, `reassigned`, `first_dispatch_ts`, `done_ts`,
   `done_by_worker`), `FAILED`, `_retry`, `requeue`, `mark_failed`,
   `terminal_count`, `all_tasks`; keep `!BQQQ`, `mark_done` idempotent,
   `attempt_num`, `dispatch_count`, `done_count`, `generate_workload`, `!BQQQ`
   payload; don't break `compute_expected`, `decode_task_payload`, existing
   tests.
4. **`server/reassignment.py`:** implement `TimeoutConfig`,
   `TimeoutConfig.from_file("config/scheduler_config.json")`, `RtoEstimator`
   (Karn), `InFlight`, `ReassignmentManager`, `SchedulerTimer`,
   `export_task_csv`, `export_metrics_csv`, `TASK_CSV_FIELDS`,
   `METRICS_CSV_FIELDS`, `metrics_row`. Cross-platform; injected `clock`;
   no sockets inside reassignment; no sleeps in scheduler tests.
5. **`server/scheduler.py`:** layer Phase 2 on Phase 1 preserving
   `protocol_encoder`, `send`, `encode`, `send_to_worker`, `next_dispatch`
   order `(worker_id, task_id, attempt, payload)`, `dispatch_next`,
   `mark_completed(task_id,result)`, `record_completion`, `add_worker`,
   `registered_workers`, `status`, `finished`. Add `check_timeouts`,
   `worker_offline`, `add_worker` online semantics, requeue + attempt bump,
   prefer-different-worker, `max_attempts -> FAILED`, `max_outstanding`
   (default 1 preserves serial baseline), `config`, `clock`, `SchedulerTimer`
   start/stop, `FIRST` dispatch timing, `done_ts`, `first_dispatch_ts`.
   RTO `track`, `release`, `sample_ok`, `note_redispatch`. `_check_finished`
   uses `terminal_count`. **Don't let a `DONE` task redispatch; don't reopen;
   don't double count.**
6. **Member 2 wiring (`server/server.py` + `worker_registry`):**
   `add_join_listener(scheduler.add_worker)`; `scheduler.dispatch_next()` once
   workers joined; `worker_offline` on liveness `ACTIVE/SUSPECT/OFFLINE`
   transitions; `registry.set_status`; `registry.worker_ids`; `registry.touch`
   heartbeats; `set_handler(MsgType.HEARTBEAT, fn)`; `add_tick_listener`; call
   `scheduler.check_timeouts()` every tick or start `SchedulerTimer`; exclude
   offline workers; rejoin `add_worker`. `send_to_worker` returns bool; Phase 1
   gotcha "send_to_worker==False must requeue" — handle in Phase 2 (a send
   failure should not leave a task stuck `IN_PROGRESS`; requeue or timeout).
   `msg_seq=server.next_seq()` wrapper. Sender auth: restarted worker must
   rejoin; result's `worker_id` must match assigned.
7. **Member 5 wiring (`result_manager` + `ack_handler`):**
   `ledger = ResultManager(tasks, on_completed=...)`. Currently
   `on_completed(task_id, value)`. Phase 2 can pass a wrapper
   `lambda tid, value, wid=None, att=None: scheduler.mark_completed(tid, value, wid, att)`
   only if result attempt/worker checks are preserved. `server` passes `msg`,
   `addr`; `msg.header.attempt_num`, `msg.header.worker_id`. Ensure
   `ResultManager` checks `attempt == current`, `worker == assigned`, `DONE`,
   `DUPLICATE`, `CONFLICT`, `STALE_ATTEMPT`, `REJECTED`; don't register on
   callback `False`; don't break Phase 1 `on_completed(task_id, value)`. Merge
   `duplicate_results_dropped` from `ledger.stats()`; `worker_idle_time_ms`.
   `ACK_RESULT` built by `build_ack_packet` / `server`. No second registration.
8. **Member 3 wiring (`client/worker` + `task_executor`):** consume
   `decode_task_payload`; `op`,`arg1`,`arg2`,`arg3`; `SUM_RANGE`/`HASH_SCAN`;
   send `TASK_RESULT` `pack_result`; correct `worker_id`; echo `attempt_num`
   from dispatch; `msg_seq`; `RESULT_OK`; cached results vs recomputation —
   honesty: **computation may run twice; registration can't.** On reassignment
   killed worker isn't relevant; on retransmission attempt semantics honor
   server verdicts; stop on any receipt except `NONE`. For scenario B, kill
   process hard at ~30% of tasks completed for worker 1.
9. **Tests:** keep 64 `main` tests green; add `tests/test_reassignment.py`
   covering deadlines; adaptive RTO; Karn; backoff; clamp; timeout requeue;
   attempt monotonicity; `attempt +=1`; `Attempt_Num` cap `255`/`max_attempts`;
   timeout dispatch to different worker; `retried_same_worker`; `reassigned`
   unique + actually redispatched; `reassigned_task_count`; `timeouts`;
   `offline_requeues`; `reassignment_dispatches`; worker_offline requeue only
   that worker's in-flight; no requeue of `DONE`; offline not selected; rejoin;
   no attempts while no worker online; `max_attempts -> FAILED`; run ends;
   late `STALE_ATTEMPT`; `DUPLICATE`; `CONFLICT`; `REJECTED`; `ACCEPTED`;
   no double registration; hard kill mid-flight at ~30%; all 1,000; `done_count`
   1; `CSV`; `experiment.json`; `SchedulerTimer`. Add scheduler Phase 1 test
   preservation. Use fake clock; injected `send`; no real sleeps; no sockets in
   unit tests.
10. **Experiments `experiments/phase2_recovery.py` (name e.g. `run_phase2`):**
    one command; scenarios `A,B,C,D`; `RUNS=5`; `TASKS=1000`; `WORKERS=4`;
    `SEED=361`; deterministic per-run derived seeds documented (seed + run);
    scenario A baseline; B hard-kill worker 1 at ~30%; kill process not just
    `worker_offline`; `worker_offline(1, last_heartbeat)`; optional rejoin test
    separate; C 150 ms egress delay; D 10% loss; fault injection seeded;
    `max_outstanding` actual (1 baseline; may test >1 separately); `max_attempts`
    actual; `TimeoutConfig` values. `experiment.json` per run; per-task CSV;
    per-run metrics CSV; `min/median/max` summary; `total_completion_time`
    (s); `worker_idle_time_ms` (ms); `reassigned_task_count`;
    `duplicate_results_dropped`; `reassigned_task_count`, `timeouts`,
    `duplicate_results_dropped`, `stale`, `conflict`, `rejected`;
    `worker_idle_time_ms` from Member 3 / harness; PCAPs; no generated CSVs in
    git; results outside repo; paths reported. PCAPs names
    `scenario_A_run1.pcap` + `scenario_A_run2.pcap`, etc.; absolute paths.
    Simulated faults must say honestly they're injected at transport boundary
    if `tc netem` isn't used; Windows + Linux; real-time runs use actual UDP on
    loopback; no platform-specific calls in scheduler; kill method
    `proc.kill()` / hard crash not graceful `terminate()` for scenario B.
11. **Capture:** find `dumpcap` (Windows `C:\Program Files\Wireshark\dumpcap.exe`)
    / `tcpdump`; choose loopback; `udp port <p>`; start before run; stop after;
    store outside repo. `shut/` in `networks` has sample course PCAPs; don't
    commit. If no capture tool, produce honest *capture* pcap from actual
    emitted datagrams OR clearly report missing tool + blocker; never claim
    capture that didn't happen. Capture PCAPs for at least 2 runs per scenario.
12. **Evidence + write-up `docs/EXACTLY_ONCE_AND_RECOVERY.md`:**
    exactly-once **result registration**, not exactly-once computation;
    at-least-once execution; computation may run twice; retransmission vs
    reassignment; late `STALE_ATTEMPT`; `DUPLICATE`; `CONFLICT`;
    first-valid-result rules actually implemented in team `ResultManager`;
    invariants; `done_count==1`; `registration once`; what happens on ACK loss,
    result retransmission, killed worker mid-flight, timeout vs hard kill,
    `max_attempts`; measured table min/median/max; variance; PCAP paths; config
    values; reproduce command; limitations. Check against spec, edit spec if
    reality contradicts it, say so. Nothing claimed without evidence.
13. **Verification before done:**
    `python -m pytest -q` from repo root, full output shown;
    `python -m pytest -q tests/test_scheduler.py tests/test_reassignment.py`
    `tests/test_result_ledger.py` `tests/test_result_ack_integration.py`;
    experiment command exit 0; CSVs + summary + experiment.json verified on
    disk; PCAPs verified (capinfos/dumpcap -r/tshark count) outside repo;
    CSVs NOT in git (`git status`, no `git add`); no PCAPs; no `__pycache__`;
    no pushed `main`; `git diff` review; `git log`. **Non-zero exit = failure
    unless it's the deliberate blocked diagnostic; report exact blocker.**

---

## 7. Spec vs current status (honest scorecard)

| Requirement | Status on `origin/main` | What Phase 2 member4 adds |
|---|---|---|
| Frozen wire protocol | done, 24 tests | untouched |
| Phase 1 task registry + sequential scheduler | done, shared history `member-4` + `Main1-Branch`, merged to `main` | extend in place |
| Result ledger + receipts + ACK | done `result_manager`, `ack_handler`, teammate `Member5_Ali` history | verify attempt match + wiring; don't break `DUPLICATE/CONFLICT/STALE/REJECTED` |
| Server + worker + executor + logging | done Phase 1; `_loop` present on `main`; `listen_port`; sender checks; `recvfrom(512)` client | reliability hooks for heartbeat + `worker_offline`; result retransmission semantics; send-failure requeue |
| Baseline experiment + results + logs | `experiments/run_baseline`, `results/phase1/baseline`, PASS 1,000 | Phase 2 scenario runner + PCAP + 5× min/median/max |
| `server/reassignment.py` | **not in `main`; draft in `networks`** | implement correctly against team protocol |
| Adaptive timeout `RTO`, Karn, backoff, clamp | **not in `main`; draft in `networks`** | implement + test |
| `max_attempts`, `FAILED`, `max_outstanding`, `requeue`, `mark_failed`, retry queue, `prev_workers`, reassigned bookkeeping | **not in `main`; draft in `networks`** | implement + test preserving Phase 1 |
| `worker_offline` / `add_worker`, offline set, requeue in-flight, retry on other worker | **not in `main`; draft in `networks`** | implement + test; wire Member 2 |
| `check_timeouts`, `SchedulerTimer`, tick | **not in `main`; draft in `networks`** | implement + test; wire server `add_tick_listener` or timer |
| `config/scheduler_config.json` + `TimeoutConfig.from_file` | **not in `main`; draft in `networks`** | add + test |
| `export_task_csv`, `export_metrics_csv`, metric fields, `experiment.json` | **not in `main`; draft in `networks` only has CSV functions** | implement; write evidence; no CSVs in git |
| Scenario A–D ×5 runs, PCAPs, min/median/max, variance, honest exactly-once | **not in `main`; `networks` says NOT done** | produce measured evidence |
| Conflict check inside `networks` | its Phase 1 wire `!BII`, results `!Q`, ACK `!H`, next_dispatch order, late result policy differ from team | re-target to actual `protocol`, don't copy over |
| `Phase2/lujain` | exists in team repo; adds **fragmentation, integrity, packet decoder** + tests + docs; not scheduler recovery | don't overwrite teammate; `Phase2/member4` separate scheduler recovery; merge only later with team review |

---

## 8. Branch workflow + commands

```bash
git clone https://github.com/semaryamr51-prog/CSE361-RJDAP.git
cd CSE361-RJDAP
git checkout -b Phase2/member4 origin/main
git status
python -m pytest -q
```

```powershell
git clone https://github.com/semaryamr51-prog/CSE361-RJDAP.git
cd CSE361-RJDAP
git checkout -b Phase2/member4 origin/main
python -m pytest -q
```

Implementation sequence (commit one concern each on `Phase2/member4`; no push to
main; no force; `git push -u origin Phase2/member4` only when intended — this
document-creation step already pushed the branch with this guide):

1. `server/task_manager.py` + tests
2. `server/reassignment.py` + `tests/test_reassignment.py`
3. `server/scheduler.py` + `tests/test_scheduler.py` (Phase 1 preserved + Phase 2)
4. `config/scheduler_config.json`
5. `docs/timeouts_and_recovery.md`, `docs/EXACTLY_ONCE_AND_RECOVERY.md`
6. Member 2 hooks (`server/server.py`, `server/worker_registry.py`) + tests
7. Member 5 wiring (`server/result_manager.py`, `server/ack_handler.py`) + tests
8. Member 3 wiring (`client/worker.py`, `client/task_executor.py`) + tests
9. `experiments/phase2_recovery.py` + external evidence
10. final full verification

Fault injection references (document actual):
```bash
tc qdisc add dev lo root netem delay 150ms        # scenario C
tc qdisc add dev lo root netem loss 10%           # scenario D
tc qdisc del dev lo root
```
```bash
sudo tcpdump -i lo udp port <port> -w scenario_A_run1.pcap
dumpcap -i <loopback> -f "udp port <port>" -w scenario_A_run1.pcap
```
```bash
dumpcap -i 11 -f "udp port <port>" -w scenario_A_run1.pcap   # Windows loopback (index from dumpcap -D)
```
Find `dumpcap` on Windows `C:\Program Files\Wireshark\dumpcap.exe`; loopback
`\Device\NPF_Loopback`. PCAPs must live outside the repository.

---

## 9. Evidence outputs

```
evidence_root/                       # outside repo; e.g. C:\Users\Adham\Desktop\networks-evidence
  pcaps/
    scenario_A_run1.pcap  scenario_A_run2.pcap   ... scenario_D_run1.pcap scenario_D_run2.pcap
  csv/
    scenario_A_baseline_run1.tasks.csv
    scenario_A_baseline_run1.metrics.csv  ...
  scenario_A_baseline.csv            # 5 runs
  scenario_B_hard_kill_worker_1.csv
  scenario_C_egress_delay_150ms.csv
  scenario_D_loss_10pct.csv
  summary.csv                        # min/median/max per metric per scenario
  experiment_A_run1.json ...         # full config + environment + paths
  experiment_summary.md
```

No CSVs inside git per instruction. No PCAPs inside repo. No `__pycache__`. No
datasets in repo. PCAPs not committed. Teammates' `results/phase1/baseline`
CSVs already tracked for Phase 1 remain; don't add Phase 2 CSVs.

---

## 10. What we are supposed to do (for Member 4, Phase 2)

Implement **advanced scheduling and crash recovery** on `Phase2/member4`
without breaking Phase 1 or teammates. Specifically:

1. Incorporate `networks` Phase 2 scheduler + reassignment + tests + config,
   but re-target to actual frozen `protocol/`, real team `task_manager`,
   `result_manager`, `server`, `client`, not `networks`' older `!BII`.
2. Add `server/reassignment.py`; adaptive RTO `SRTT`/`RTTVAR`, Karn, `k`,
   `alpha`, `beta`, `backoff`, `min/max`, clamp; `initial_timeout_s`; per-attempt
   backoff; `max_attempts`; `SchedulerTimer`.
3. Extend `server/scheduler.py` + `server/task_manager.py`; in-flight deadlines;
   `check_timeouts`; `requeue`; attempt increments; `worker_offline`;
   `add_worker` rejoin; prefer-different-worker; don't starve; don't reopen
   `DONE`; `FAILED`; `max_outstanding`; preserve Phase 1 contracts; injected
   `send`/`encode`/`clock`; transport not owned.
4. Wire Member 2 + Member 5 + Member 3 hooks; verify attempt + worker checks;
   `ACCEPTED`, `DUPLICATE`, `CONFLICT`, `STALE_ATTEMPT`, `REJECTED`; exactly
   once registration; handle lost ACK / retransmission / result retry; killed
   worker mid-flight; no duplicate; no lost; no conflicts for correct
   deterministic results; no attempts consumed while no worker online; no
   overflow.
5. Build reproducible Phase 2 measurements for scenarios A–D; 1,000 tasks; ≥4
   workers; ≥5 runs; seed 361; metrics; `experiment.json`; per-task CSV;
   per-run CSV; min/median/max; variance; PCAPs ×2 per scenario; PCAPs outside
   repo; CSVs outside git; logs. One command.
6. Hard kill worker 1 at ~30% in scenario B; verify its in-flight tasks are
   requeued to other online workers; nothing lost; `reassigned_task_count`;
   `duplicate_results_dropped`; `worker_idle_time_ms`; `total_completion_time`;
   no double registration; all `done_count==1`.
7. Write up honest claim: **exactly-once result registration; at-least-once
   execution; computation may run twice.** Include measured evidence, PCAP
   paths, config, reproduce, variance, limitations, which requirements are not
   yet proven.
8. Run full tests; verify no generated files in git; commit increments;
   push `Phase2/member4`, not `main`; no PR unless explicitly permitted.
9. Leave `protocol/` untouched. Never claim done without verification output.
   If blocked, name the exact blocker; if instruction conflicts with this repo's
   actual contracts, say so and stop at a report.
10. Sync `docs/timeouts_and_recovery.md`, `docs/baseline_workload.md`,
    `docs/MESSAGE_REFERENCE`, `docs/MEMBER5_RESULTS`, `docs/server_api`, repo
    README, `networks` status when reality contradicts. `networks` currently
    conflicts on Phase 1 wire and late-result claims; correct docs or re-target
    code honestly.

---

## 11. Pointers
- `docs/MESSAGE_REFERENCE.md`, `docs/MEMBER5_RESULTS.md`, `docs/server_api.md`
- `docs/baseline_workload.md`, `docs/timeouts_and_recovery.md` *(Phase 2 in
  `networks`; to add here)*, `docs/EXACTLY_ONCE_AND_RECOVERY.md` *(to add)*
- `README.md`, `README.txt`, `results/phase1/baseline/`
- `networks/docs/timeouts_and_recovery.md`, `networks/server/*`,
  `networks/tests/test_reassignment.py`, `networks/config/scheduler_config.json`
- `networks/shut/` sample PCAPs (do not commit these; not your scenario
  evidence)
- Other team branch `Phase2/lujain` (fragmentation + integrity + packet decoder;
  separate member; don't overwrite)
- My unrelated vault `cse361-rjdap` `feature/scheduler` work; **not** part of
  this repo; do not merge.

---

**Bottom line:** Phase 1 is complete on `main`. Phase 2 in `networks` is a
strong *standalone* draft (adaptive timeout, requeue, reassignment, worker
offline, `FAILED`, `max_attempts`, metrics, tests, config) but it is **not
integrated**, uses a **conflicting older wire layout**, needs re-targeting to
team `protocol`, needs **Member 2 / 5 / 3 glue**, and still needs the
**measured evidence**: scenarios **A–D**, **5 runs**, **1,000 tasks**, **≥4
workers**, **seed 361**, **min/median/max**, **variance**, **≥2 PCAPs per
scenario**, **CSVs + `experiment.json` + summary outside git**, and the
**exactly-once-registration / computation-may-run-twice** write-up. We are on
**`Phase2/member4`** in **`semaryamr51-prog/CSE361-RJDAP`**, not `main`.
