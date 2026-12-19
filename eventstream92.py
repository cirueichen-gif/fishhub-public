"""Durable structured event log for #41 Home streaming (Step 92).

Append-only SQLite log per workspace with a monotonic integer sequence, five
structured turn-state kinds plus "message" (Step 126), recursive secret redaction, optional dedupe key,
bounded pruning with explicit expired-cursor detection, and SSE formatting.
Pruning keeps a bounded archive of pruned keyed events so a delivery retry
still resolves to the same event instead of appending a duplicate.
Pure standard library; no GUI, network or payload logging.
"""
from contextlib import closing
from math import isfinite
import json
import re
import sqlite3
import time

from idle_backoff156 import notify_wake
from live_model74 import _safe_redact, _to_utc_datetime
from usage_host82 import _identity
from usage_ledger63 import _db_path, _timestamp

EVENT_KINDS = ("reasoning", "tool_call", "awaiting_input", "completed", "fallback")
# Step 126: "message" announces a room/thread message by reference only. It is
# kept out of EVENT_KINDS (the five turn states) and accepted alongside them.
# Step 160: "message.delta" carries live reply fragments and
# "message.delta.done" closes one reply's fragment stream.
STREAM_KINDS = EVENT_KINDS + (
    "message", "message.delta", "message.delta.done", "interrupted")
MAX_PAYLOAD_BYTES = 32768
MAX_READ = 500
_KEY_RE = re.compile(r"[A-Za-z0-9._:-]{1,128}")
SSE_HEADERS = {
    "Content-Type": "text/event-stream; charset=utf-8",
    "Cache-Control": "no-cache",
    "X-Accel-Buffering": "no",
}


class CursorExpired(ValueError):
    """Requested cursor is older than the earliest retained event."""

    def __init__(self, after, earliest):
        super().__init__(f"cursor {after} expired; earliest retained {earliest}")
        self.after = after
        self.earliest = earliest


def _clean(value, depth=0):
    if depth > 8:
        return "[TRUNCATED]"
    if value is None or type(value) in (bool, int):
        return value
    if type(value) is float:
        if not isfinite(value):
            raise ValueError("non-finite number")
        return value
    if type(value) is str:
        return _safe_redact(value)
    if type(value) is list:
        items = [_clean(item, depth + 1) for item in value[:200]]
        if len(value) > 200:
            items.append("[TRUNCATED]")
        return items
    if type(value) is dict:
        out = {}
        for index, (key, item) in enumerate(value.items()):
            if index >= 200:
                out["[TRUNCATED]"] = True
                break
            if type(key) is not str:
                raise ValueError("payload keys must be strings")
            clean_key = _safe_redact(key)
            if len(clean_key) > 128:
                clean_key = clean_key[:128]
            out[clean_key] = _clean(item, depth + 1)
        return out
    raise ValueError("unsupported payload value")


def _event(seq, kind, created, data_json):
    try:
        data = json.loads(data_json)
    except ValueError:
        raise ValueError("corrupt event payload") from None
    if type(data) is not dict:
        raise ValueError("corrupt event payload")
    return {
        "apiVersion": 1,
        "seq": seq,
        "kind": kind,
        "createdAt": created,
        "data": data,
    }


def _open(path, *, isolation=None):
    db = sqlite3.connect(path, timeout=5, isolation_level=isolation)
    try:
        mode = db.execute("PRAGMA journal_mode=PERSIST").fetchone()
        if not mode or str(mode[0]).lower() != "persist":
            raise RuntimeError("persist journal unavailable")
    except BaseException:
        db.close()
        raise
    return db


class EventLog92:
    def __init__(self, path):
        self._path = _db_path(path)
        with closing(_open(self._path)) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS events92(
                workspace TEXT NOT NULL, seq INTEGER NOT NULL, kind TEXT NOT NULL,
                created TEXT NOT NULL, data TEXT NOT NULL, dedupe TEXT,
                PRIMARY KEY(workspace, seq), UNIQUE(workspace, dedupe))""")
            db.execute("""CREATE TABLE IF NOT EXISTS stream_state92(
                workspace TEXT PRIMARY KEY, next_seq INTEGER NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS dedupe92(
                workspace TEXT NOT NULL, dedupe TEXT NOT NULL, seq INTEGER NOT NULL,
                kind TEXT NOT NULL, created TEXT NOT NULL, data TEXT NOT NULL,
                PRIMARY KEY(workspace, dedupe))""")
            db.execute("""CREATE INDEX IF NOT EXISTS dedupe92_prune
                ON dedupe92(workspace, seq)""")
            db.commit()

    def _connect(self):
        return _open(self._path, isolation=None)

    def append(self, *, workspace, kind, data, key=None, clock=time.time):
        ws = _identity(workspace)
        if type(kind) is not str or kind not in STREAM_KINDS:
            raise ValueError("invalid event kind")
        if not callable(clock):
            raise ValueError("clock must be callable")
        now = _to_utc_datetime(clock(), field="clock")
        if key is not None and (type(key) is not str or not _KEY_RE.fullmatch(key)):
            raise ValueError("invalid dedupe key")
        if type(data) is not dict:
            raise ValueError("payload must be an object")
        cleaned = _clean(data)
        try:
            encoded = json.dumps(cleaned, sort_keys=True, separators=(",", ":"),
                                 ensure_ascii=False, allow_nan=False)
        except (TypeError, ValueError):
            raise ValueError("payload is not JSON serializable") from None
        if len(encoded.encode("utf-8")) > MAX_PAYLOAD_BYTES:
            raise ValueError("payload too large")
        created = _timestamp(now)
        db = self._connect()
        try:
            db.execute("BEGIN IMMEDIATE")
            if key is not None:
                row = db.execute("""SELECT seq,kind,created,data FROM events92
                    WHERE workspace=? AND dedupe=?""", (ws, key)).fetchone()
                if row is None:
                    row = db.execute("""SELECT seq,kind,created,data FROM dedupe92
                        WHERE workspace=? AND dedupe=?""", (ws, key)).fetchone()
                if row is not None:
                    if row[1] != kind or row[3] != encoded:
                        db.execute("ROLLBACK")
                        raise ValueError("dedupe key conflict")
                    db.execute("COMMIT")
                    return _event(*row)
            state = db.execute("""SELECT next_seq FROM stream_state92
                WHERE workspace=?""", (ws,)).fetchone()
            if state is None:
                seq = db.execute("""SELECT COALESCE(MAX(seq),0)+1 FROM events92
                    WHERE workspace=?""", (ws,)).fetchone()[0]
                db.execute("INSERT INTO stream_state92 VALUES(?,?)", (ws, seq + 1))
            else:
                seq = state[0]
                db.execute("""UPDATE stream_state92 SET next_seq=?
                    WHERE workspace=?""", (seq + 1, ws))
            db.execute("INSERT INTO events92 VALUES(?,?,?,?,?,?)",
                       (ws, seq, kind, created, encoded, key))
            if key is not None:
                db.execute("DELETE FROM dedupe92 WHERE workspace=? AND dedupe=?",
                           (ws, key))
            db.execute("COMMIT")
        except BaseException:
            if db.in_transaction:
                db.execute("ROLLBACK")
            raise
        finally:
            db.close()
        notify_wake()
        return {"apiVersion": 1, "seq": seq, "kind": kind,
                "createdAt": created, "data": cleaned}

    def read(self, *, workspace, after=0, limit=200):
        ws = _identity(workspace)
        if type(after) is not int or after < 0:
            raise ValueError("invalid cursor")
        if type(limit) is not int or not 1 <= limit <= MAX_READ:
            raise ValueError("invalid limit")
        with closing(_open(self._path)) as db:
            earliest, latest, count = db.execute("""SELECT MIN(seq),MAX(seq),
                COUNT(*) FROM events92 WHERE workspace=?""", (ws,)).fetchone()
            if not count:
                return {"apiVersion": 1, "workspace": ws, "events": [],
                        "earliestSeq": None, "lastSeq": 0, "hasMore": False}
            if after > 0 and after < earliest - 1:
                raise CursorExpired(after, earliest)
            rows = db.execute("""SELECT seq,kind,created,data FROM events92
                WHERE workspace=? AND seq>? ORDER BY seq LIMIT ?""",
                (ws, after, limit + 1)).fetchall()
        has_more = len(rows) > limit
        events = [_event(*row) for row in rows[:limit]]
        return {
            "apiVersion": 1,
            "workspace": ws,
            "events": events,
            "earliestSeq": earliest,
            "lastSeq": latest,
            "hasMore": has_more,
        }

    def prune(self, *, workspace, keep=1000):
        ws = _identity(workspace)
        if type(keep) is not int or keep < 0:
            raise ValueError("invalid keep count")
        db = self._connect()
        try:
            db.execute("BEGIN IMMEDIATE")
            if keep == 0:
                db.execute("DELETE FROM dedupe92 WHERE workspace=?", (ws,))
                changed = db.execute(
                    "DELETE FROM events92 WHERE workspace=?", (ws,)).rowcount
            else:
                cutoff = db.execute("""SELECT seq FROM events92 WHERE workspace=?
                    ORDER BY seq DESC LIMIT 1 OFFSET ?""", (ws, keep - 1)).fetchone()
                if cutoff is None:
                    changed = 0
                else:
                    pruned = db.execute("""SELECT seq,dedupe,kind,created,data
                        FROM events92 WHERE workspace=? AND seq<?
                        AND dedupe IS NOT NULL""", (ws, cutoff[0])).fetchall()
                    self._archive(db, ws, pruned)
                    changed = db.execute("""DELETE FROM events92
                        WHERE workspace=? AND seq<?""", (ws, cutoff[0])).rowcount
                    archive_cutoff = db.execute("""SELECT seq FROM dedupe92
                        WHERE workspace=? ORDER BY seq DESC LIMIT 1 OFFSET ?""",
                        (ws, keep - 1)).fetchone()
                    if archive_cutoff is not None:
                        db.execute("""DELETE FROM dedupe92
                            WHERE workspace=? AND seq<?""",
                            (ws, archive_cutoff[0]))
            db.execute("COMMIT")
            return changed
        except BaseException:
            if db.in_transaction:
                db.execute("ROLLBACK")
            raise
        finally:
            db.close()

    @staticmethod
    def _archive(db, workspace, rows):
        for seq, dedupe, kind, created, data in rows:
            db.execute("""INSERT OR REPLACE INTO dedupe92
                (workspace, dedupe, seq, kind, created, data)
                VALUES(?,?,?,?,?,?)""",
                (workspace, dedupe, seq, kind, created, data))


def format_sse(event):
    if type(event) is not dict:
        raise ValueError("event object required")
    seq = event.get("seq")
    kind = event.get("kind")
    created = event.get("createdAt")
    data = event.get("data")
    if type(seq) is not int or seq < 1:
        raise ValueError("invalid event seq")
    if type(kind) is not str or kind not in STREAM_KINDS:
        raise ValueError("invalid event kind")
    if type(created) is not str or not created or "\n" in created or "\r" in created:
        raise ValueError("invalid event time")
    if type(data) is not dict:
        raise ValueError("invalid event data")
    cleaned = _clean(data)
    payload = {
        "apiVersion": 1,
        "seq": seq,
        "kind": kind,
        "createdAt": created,
        "data": cleaned,
    }
    encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":"),
                         allow_nan=False)
    return f"id: {seq}\nevent: {kind}\ndata: {encoded}\n\n"


def format_sse_batch(events):
    if isinstance(events, (str, bytes)):
        raise ValueError("events list required")
    return "".join(format_sse(event) for event in events)
