# FleetPulse-RJDAP server: Member 2 interface notes

Files: `server/server.py`, `server/worker_registry.py`, `tests/test_server_registration.py`

Uses Member 1's `protocol/` package directly (`encode_message`, `decode_message`, `MsgType`, `ReceiptStatus`).

## Run (from the repo root)

```
python -m server.server --host 127.0.0.1 --port 9000
python -m unittest discover -v
```

Options: `--max-workers 16`, `--heartbeat-ms 500`, `--log-file results/server_events.csv`, `-v`

## For Member 3 (worker)

Send `WORKER_JOIN` with your Worker_ID in the header and `pack_join(listen_port)`. The server sends tasks to `listen_port` (or to the source port if you send 0). JOIN_ACK always goes back to the port the JOIN came from.

JOIN_ACK `status`: `JOIN_OK` (new or rejoin), `JOIN_ALREADY` (repeat join from the same address), `JOIN_REJECTED` (ID 0, ID already used by another live address, or registry full). The exact reject reason is in the server log.

JOIN_ACK `heartbeat_interval_ms` = the interval the server wants (default 500).

Every later packet must come from the same IP, and from either the listen port or the port you joined from.

## For Member 4 (scheduler)

```python
server.add_join_listener(lambda worker_id: ...)   # a worker is ready for tasks
server.registry.worker_ids()                      # usable workers
server.registry.get(wid).health                   # last health byte seen
server.send_to_worker(worker_id, packet)          # True/False
server.next_seq()                                 # server Msg_Seq counter
```

The server never picks tasks or changes scheduler state.

## For Member 5 (results / ACK)

```python
server.set_result_handler(handle_result)   # handle_result(msg, addr) -> decision
```

`msg` is Member 1's `Message` (`msg.header.task_id`, `msg.fields["value"]`, ...).

The decision can be:
* `None`: send nothing
* a `ReceiptStatus` (int): the server sends ACK_RESULT with `pack_ack(task_id, attempt)` and puts the verdict in `receipt_status`
* `bytes`: a fully encoded packet, sent as is

The server never decides whether a result is new or a duplicate. Results from unregistered or spoofed senders are dropped before they reach the handler.

Any callable that takes a dict can replace the built-in CSV logger: `RJDAPServer(event_logger=fn)`.

## Log columns

`timestamp, mono, endpoint, direction, peer, msg_type, task_id, worker_id, attempt_num, msg_seq, retransmission, receipt_status, size, status`

## Phase 2 hooks already in place

`set_handler(MsgType.HEARTBEAT, fn)`, `add_tick_listener(fn)`, `registry.set_status(wid, "OFFLINE")`.
