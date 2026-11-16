"""Member 5 - shared, crash-friendly packet/event logger (Phase 1).

The server already calls its event logger with a dict per packet.  This module
provides the same callable interface with one stable CSV schema, so the server,
the result manager and the baseline runner all emit the same columns.

Design choices:

* one file per process (server, worker 1..4), merged later by
  ``merge_event_logs`` - a single file written by five processes is not safe;
* flush after every row, so a crash still leaves usable evidence;
* wall-clock ``timestamp`` for cross-process ordering and ``mono`` for
  per-process durations (monotonic clocks are not comparable across processes).

Columns match Member 2's server logger:
    timestamp, mono, endpoint, direction, peer, msg_type, task_id, worker_id,
    attempt_num, msg_seq, retransmission, receipt_status, size, status
"""

from __future__ import annotations

import csv
import os
import threading
import time

EVENT_FIELDS = [
    "timestamp", "mono", "endpoint", "direction", "peer", "msg_type",
    "task_id", "worker_id", "attempt_num", "msg_seq", "retransmission",
    "receipt_status", "size", "status",
]

_EMPTY = {name: "" for name in EVENT_FIELDS}


def _peer_text(peer) -> str:
    if isinstance(peer, tuple) and len(peer) == 2:
        return "%s:%s" % (peer[0], peer[1])
    return "" if peer is None else str(peer)


class CsvEventLogger:
    """Callable CSV logger with the shared fleet event schema.

    Usage::

        logger = CsvEventLogger("results/phase1/baseline/events_server.csv")
        server = RJDAPServer(event_logger=logger)
        logger.close()
    """

    def __init__(self, path: str = None, endpoint: str = "server", append: bool = True):
        self.path = path
        self.endpoint = endpoint
        self._lock = threading.Lock()
        self._fh = None
        self._writer = None
        if path:
            parent = os.path.dirname(os.path.abspath(path))
            if parent:
                os.makedirs(parent, exist_ok=True)
            new_file = not os.path.exists(path) or not append
            mode = "a" if append else "w"
            self._fh = open(path, mode, newline="", encoding="utf-8")
            self._writer = csv.DictWriter(self._fh, fieldnames=EVENT_FIELDS,
                                          extrasaction="ignore")
            if new_file:
                self._writer.writeheader()
                self._fh.flush()

    def __call__(self, record: dict) -> None:
        if not self._writer:
            return
        row = dict(_EMPTY)
        row.update(record or {})
        row["endpoint"] = row.get("endpoint") or self.endpoint
        row["timestamp"] = row.get("timestamp") or "%.6f" % time.time()
        row["mono"] = row.get("mono") or "%.6f" % time.monotonic()
        row["peer"] = _peer_text(row.get("peer"))
        row["retransmission"] = int(bool(row.get("retransmission")))
        with self._lock:
            self._writer.writerow({name: row.get(name, "") for name in EVENT_FIELDS})
            self._fh.flush()

    def event(self, direction: str, msg_type: str = "", status: str = "",
              endpoint: str = None, **fields) -> None:
        record = dict(fields)
        record["direction"] = direction
        record["msg_type"] = msg_type
        record["status"] = status
        record["endpoint"] = endpoint or self.endpoint
        self(record)

    def close(self) -> None:
        with self._lock:
            if self._fh:
                try:
                    self._fh.flush()
                finally:
                    self._fh.close()
                self._fh = None
                self._writer = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False


def _msg_type_name(value) -> str:
    try:
        from protocol.header import MsgType
        return MsgType(int(value)).name
    except Exception:
        return "" if value is None else str(value)


def log_message(logger, msg, direction: str, peer=None, size: int = 0,
                status: str = "", endpoint: str = None) -> None:
    """Convenience adapter from Member 1's ``Message`` to the shared schema."""
    if logger is None:
        return
    h = getattr(msg, "header", None)
    if h is None:
        return
    record = {
        "timestamp": "%.6f" % time.time(),
        "mono": "%.6f" % time.monotonic(),
        "endpoint": endpoint or "server",
        "direction": direction,
        "peer": peer,
        "msg_type": _msg_type_name(h.msg_type),
        "task_id": h.task_id,
        "worker_id": h.worker_id,
        "attempt_num": h.attempt_num,
        "msg_seq": h.msg_seq,
        "retransmission": int(bool(h.flags & 0x01)),
        "receipt_status": h.receipt_status,
        "size": size,
        "status": status,
    }
    logger(record)


def merge_event_logs(paths, output: str) -> int:
    """Merge per-process event CSVs into one time-ordered CSV.

    Rows from a missing/empty file are skipped.  Returns the number of data rows
    written.  This is intentionally simple: Phase 1 evidence is a few thousand
    rows, so an in-memory sort is fine.
    """
    rows = []
    for path in paths:
        if not path or not os.path.exists(path):
            continue
        with open(path, "r", newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                rows.append({name: row.get(name, "") for name in EVENT_FIELDS})

    def sort_key(row):
        try:
            return float(row.get("timestamp") or 0)
        except (TypeError, ValueError):
            return 0.0

    rows.sort(key=sort_key)
    parent = os.path.dirname(os.path.abspath(output))
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(output, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=EVENT_FIELDS, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
    return len(rows)
