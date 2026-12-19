"""Persistent bot usage. Only the trusted host records events and binds readers.

Step 127: a reader reports cumulative ``totals`` for the period and, apart from
them, ``currentContext``: the current thread's latest turn (prompt, cached and
output tokens), whatever the period. ``context`` is still host-supplied only.
"""

from collections.abc import Mapping
from contextlib import closing
from datetime import datetime, timezone
from math import fsum, isfinite
import os
from pathlib import Path
import sqlite3

from collab68 import contains_secret
from usage_context127 import current_context, current_room_context


MAX_TOKENS = (1 << 63) - 1
MAX_EVENT_USD = 1_000_000_000
_UNSET = object()


def _id(value):
    if type(value) is not str or not value.strip():
        raise ValueError("missing usage identity")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError("invalid usage identity") from exc
    return value


def _utc(value):
    if type(value) is not datetime:
        raise ValueError("usage time must be an aware datetime")
    try:
        if value.utcoffset() is not None:
            return value.astimezone(timezone.utc)
    except (OverflowError, ValueError) as exc:
        raise ValueError("usage time outside UTC range") from exc
    raise ValueError("usage time must be an aware datetime")


def _timestamp(utc):
    return utc.isoformat(timespec="microseconds")


def _tokens(value):
    if type(value) is not int or not 0 <= value <= MAX_TOKENS:
        raise ValueError("invalid token count")
    return value


def _meta(value, field, *, max_len=256):
    if value is None:
        return None
    if (type(value) is not str or not value.strip() or len(value) > max_len
            or "\x00" in value or any(ord(ch) < 32 for ch in value)
            or contains_secret(value)):
        raise ValueError("invalid usage " + field)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError("invalid usage " + field) from exc
    return value


def _usd(value):
    if value is None:
        return None
    if type(value) not in (int, float) or not isfinite(value) or not 0 <= value <= MAX_EVENT_USD:
        raise ValueError("invalid usage amount")
    amount = float(value)
    return 0.0 if amount == 0 else amount


def _db_path(path):
    if not isinstance(path, (str, os.PathLike)):
        raise ValueError("persistent usage database required")
    raw = os.fspath(path)
    if type(raw) is not str:
        raise ValueError("persistent usage database required")
    stripped = raw.strip()
    if not stripped or stripped.lower() == ":memory:" or stripped.lower().startswith("file:"):
        raise ValueError("persistent usage database required")
    return Path(raw).absolute()


class UsageLedger:
    def __init__(self, path):
        self._path = _db_path(path)
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS fish_usage63(
                workspace TEXT NOT NULL, member TEXT NOT NULL,
                event_id TEXT NOT NULL, thread TEXT NOT NULL, occurred TEXT NOT NULL,
                input INTEGER NOT NULL, output INTEGER NOT NULL, cached_input INTEGER NOT NULL,
                bar_tokens INTEGER NOT NULL, cost_usd REAL, not_billed_usd REAL,
                PRIMARY KEY(workspace, member, event_id)
            )""")
            db.execute("""CREATE INDEX IF NOT EXISTS fish_usage63_period
                ON fish_usage63(workspace, member, occurred)""")
            columns = {row[1] for row in db.execute(
                "PRAGMA table_info(fish_usage63)").fetchall()}
            for column, ddl in (
                ("provider_id", "TEXT"),
                ("model", "TEXT"),
                ("duration_ms", "INTEGER"),
                ("turn_id", "TEXT"),
                ("call_index", "INTEGER"),
                ("usage_reported", "INTEGER NOT NULL DEFAULT 1"),
                ("cache_reported", "INTEGER NOT NULL DEFAULT 1"),
                ("room_id", "TEXT"),
            ):
                if column not in columns:
                    db.execute(
                        "ALTER TABLE fish_usage63 ADD COLUMN " + column + " " + ddl)
            db.execute("""CREATE INDEX IF NOT EXISTS fish_usage63_room
                ON fish_usage63(workspace, member, room_id, occurred)""")

    def record(self, *, workspace, member, thread=None, event_id, occurred_at,
               input_tokens, output_tokens, cached_input=_UNSET, bar_tokens=None,
               cost_usd=None, not_billed_usd=None, provider_id=None, model=None,
               duration_ms=None, turn_id=None, call_index=None,
               usage_reported=True, cache_reported=True, room=None):
        """Return True for a new event and False for a matching retry."""
        key = (_id(workspace), _id(member), _id(event_id))
        if (thread is None) == (room is None):
            raise ValueError("usage attribution requires exactly one of thread or room")
        if room is not None:
            room = _meta(room, "room", max_len=100)
            thread_value = ""
        else:
            thread = _id(thread)
            thread_value = thread
        occurred = _timestamp(_utc(occurred_at))
        if type(usage_reported) is not bool:
            raise ValueError("usage_reported must be boolean")
        if type(cache_reported) is not bool:
            raise ValueError("cache_reported must be boolean")
        provider_id = _meta(provider_id, "provider_id", max_len=128)
        model = _meta(model, "model", max_len=256)
        turn_id = _meta(turn_id, "turn_id", max_len=128)
        if duration_ms is not None:
            if (type(duration_ms) is not int or isinstance(duration_ms, bool)
                    or not 0 <= duration_ms <= 10 ** 9):
                raise ValueError("invalid usage duration")
        if call_index is not None:
            if (type(call_index) is not int or isinstance(call_index, bool)
                    or not 1 <= call_index <= 1_000_000):
                raise ValueError("invalid usage call index")
        if usage_reported:
            if cached_input is _UNSET:
                cached_input = 0 if cache_reported else None
            input_tokens = _tokens(input_tokens)
            output_tokens = _tokens(output_tokens)
            if cache_reported:
                cached_input = _tokens(cached_input)
                if cached_input > input_tokens:
                    raise ValueError("cached input exceeds input")
                if bar_tokens is None:
                    bar_tokens = input_tokens - cached_input + output_tokens
                bar_tokens = _tokens(bar_tokens)
            else:
                if cached_input is not None:
                    raise ValueError("unreported cache must not supply cached input")
                if bar_tokens is not None:
                    raise ValueError("unreported cache cannot derive bar tokens")
                cached_input = 0
                bar_tokens = 0
            cost_usd, not_billed_usd = _usd(cost_usd), _usd(not_billed_usd)
            if cost_usd is not None and not_billed_usd is not None:
                raise ValueError("conflicting billing amounts")
        else:
            cache_reported = False
            if cached_input is _UNSET:
                cached_input = None
            if not all(value is None for value in (
                    input_tokens, output_tokens, cached_input, bar_tokens,
                    cost_usd, not_billed_usd)):
                raise ValueError("unreported usage must not supply token or cost values")
            input_tokens = output_tokens = cached_input = bar_tokens = 0
            cost_usd = not_billed_usd = None
        payload = (thread_value, occurred, input_tokens, output_tokens, cached_input,
                   bar_tokens, cost_usd, not_billed_usd, provider_id, model,
                   duration_ms, turn_id, call_index, int(usage_reported),
                   int(cache_reported), room)
        with closing(sqlite3.connect(self._path)) as db, db:
            inserted = db.execute("""INSERT INTO fish_usage63(
                workspace, member, event_id, thread, occurred, input, output,
                cached_input, bar_tokens, cost_usd, not_billed_usd, provider_id,
                model, duration_ms, turn_id, call_index, usage_reported,
                cache_reported, room_id
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(workspace, member, event_id) DO NOTHING""",
                key + payload)
            if inserted.rowcount == 1:
                return True
            stored = db.execute("""SELECT thread, occurred, input, output, cached_input,
                bar_tokens, cost_usd, not_billed_usd, provider_id, model,
                duration_ms, turn_id, call_index, usage_reported, cache_reported,
                room_id
                FROM fish_usage63
                WHERE workspace = ? AND member = ? AND event_id = ?""", key).fetchone()
            if stored != payload:
                raise ValueError("usage event conflicts with an existing event")
            return False

    def list_calls(self, *, workspace, member, thread=None, room=None,
                   turn_id=None, limit=200):
        """Trusted host read of per-call metadata and usage (no content/secrets)."""
        workspace, member = _id(workspace), _id(member)
        if thread is not None and room is not None:
            raise ValueError("usage attribution requires one thread or room")
        if thread is not None:
            thread = _id(thread)
        if room is not None:
            room = _meta(room, "room", max_len=100)
        if turn_id is not None:
            turn_id = _meta(turn_id, "turn_id", max_len=128)
        if type(limit) is not int or isinstance(limit, bool) or not 1 <= limit <= 1000:
            raise ValueError("invalid limit")
        clauses = ["workspace = ?", "member = ?"]
        params = [workspace, member]
        if thread is not None:
            clauses.append("thread = ? AND room_id IS NULL")
            params.append(thread)
        if room is not None:
            clauses.append("room_id = ?")
            params.append(room)
        if turn_id is not None:
            clauses.append("turn_id = ?")
            params.append(turn_id)
        params.append(limit)
        with closing(sqlite3.connect(self._path)) as db:
            rows = db.execute(
                """SELECT workspace, member, event_id, thread, occurred, input,
                          output, cached_input, bar_tokens, cost_usd, not_billed_usd,
                          provider_id, model, duration_ms, turn_id, call_index,
                          usage_reported, cache_reported, room_id
                   FROM fish_usage63 WHERE """ + " AND ".join(clauses) +
                " ORDER BY occurred ASC, rowid ASC LIMIT ?", params).fetchall()
        out = []
        for (ws, mem, event_id, th, occurred, inp, outp, cached, bar, cost,
             waived, provider_id, model, duration_ms, turn, call_idx, reported,
             cache_rep, room_id) in rows:
            is_reported = bool(reported)
            cache_known = is_reported and bool(cache_rep)
            out.append({
                "workspace": ws,
                "member": mem,
                "eventId": event_id,
                "thread": None if room_id is not None else th,
                "roomId": room_id,
                "turnId": turn,
                "callIndex": call_idx,
                "occurredAt": occurred,
                "providerId": provider_id,
                "model": model,
                "durationMs": duration_ms,
                "usageReported": is_reported,
                "cacheReported": cache_known,
                "inputTokens": inp if is_reported else None,
                "outputTokens": outp if is_reported else None,
                "cachedInputTokens": cached if cache_known else None,
                "barTokens": bar if cache_known else None,
                "costUsd": cost,
                "notBilledUsd": waived,
            })
        return out

    def bind_reader(self, *, workspace, member, current_thread, visible_threads,
                    clock=lambda: datetime.now(timezone.utc), context=None):
        """Bind host-owned identity and callbacks for the internal usage63 adapter."""
        workspace, member = _id(workspace), _id(member)
        if current_thread is not None:
            current_thread = _id(current_thread)
        if (not callable(visible_threads) or not callable(clock)
                or (context is not None and not callable(context))):
            raise ValueError("invalid reader callback")

        def read(*, scope, period="today", thread=None):
            if (type(scope) is not str or scope != "bot"
                    or type(period) is not str or period not in ("today", "month")
                    or (thread is not None and (type(thread) is not str or thread != "this"))):
                raise ValueError("invalid bot usage query")
            visibility = visible_threads()
            if isinstance(visibility, (str, bytes, bytearray, Mapping)):
                raise ValueError("invalid visible thread collection")
            try:
                items = iter(visibility)
            except TypeError as exc:
                raise ValueError("invalid visible thread collection") from exc
            selected = frozenset(_id(item) for item in items)
            if thread == "this":
                if current_thread not in selected:
                    raise PermissionError("current thread is not visible")
                selected = frozenset((current_thread,))
            now = _utc(clock())
            start = now.replace(hour=0, minute=0, second=0, microsecond=0)
            if period == "month":
                start = start.replace(day=1)
            totals = self._totals(workspace, member, selected, start, now)
            host_context = context(selected) if context is not None and selected else None
            if host_context is not None:
                if type(host_context) is not dict or host_context.keys() - {
                    "contextTokens", "contextWindow"
                }:
                    raise ValueError("invalid usage context")
                host_context = {key: _tokens(value) for key, value in host_context.items()} or None
            # Step 127: the current thread's latest turn, apart from the totals.
            latest = (current_context(self._path, workspace, member, current_thread)
                      if current_thread is not None and current_thread in selected
                      else None)
            return {
                "period": period,
                "thread": "this" if thread == "this" else "visible",
                "timeZone": "UTC",
                "totals": totals,
                "currentContext": latest,
                "context": host_context,
                "caps": [],
                "capsComplete": False,
                "stops": None,
                "note": "未接用量上限來源。金額僅累計宿主提供的已知值。",
            }

        return read

    def _totals(self, workspace, member, selected, start, now):
        totals = dict.fromkeys(("turns", "reportedTurns", "unreportedTurns",
                                "cacheReportedTurns", "cacheUnreportedTurns",
                                "input", "output", "cachedInput",
                                "barTokens", "unpricedTurns"), 0)
        costs, not_billed = [], []
        if selected:
            with closing(sqlite3.connect(self._path)) as db:
                rows = db.execute("""SELECT thread, input, output, cached_input,
                    bar_tokens, cost_usd, not_billed_usd, usage_reported,
                    cache_reported
                    FROM fish_usage63
                    WHERE workspace = ? AND member = ? AND occurred >= ? AND occurred <= ?
                      AND room_id IS NULL""",
                    (workspace, member, _timestamp(start), _timestamp(now)))
                for (thread, tokens_in, tokens_out, cached, bar, cost, waived,
                     reported, cache_rep) in rows:
                    if thread not in selected:
                        continue
                    totals["turns"] += 1
                    if not reported:
                        totals["unreportedTurns"] += 1
                        totals["cacheUnreportedTurns"] += 1
                        totals["unpricedTurns"] += 1
                        continue
                    totals["reportedTurns"] += 1
                    totals["input"] += tokens_in
                    totals["output"] += tokens_out
                    if cache_rep:
                        totals["cacheReportedTurns"] += 1
                        totals["cachedInput"] += cached
                        totals["barTokens"] += bar
                    else:
                        totals["cacheUnreportedTurns"] += 1
                    if cost is not None:
                        costs.append(cost)
                    elif waived is not None:
                        not_billed.append(waived)
                    else:
                        totals["unpricedTurns"] += 1
        totals["costUsd"] = fsum(costs)
        totals["notBilled"] = {"usd": fsum(not_billed), "turns": len(not_billed)}
        totals["cachedInputComplete"] = totals["cacheUnreportedTurns"] == 0
        totals["barTokensComplete"] = totals["cacheUnreportedTurns"] == 0
        return totals

    def bind_room_reader(self, *, workspace, member, room,
                         clock=lambda: datetime.now(timezone.utc)):
        """Bind host-owned identity for one exact workspace/bot/room view.

        Room usage is never mixed with threads, other rooms, other bots or
        other workspaces. Unknown/unreported counts remain None and reported
        zeroes remain zeroes, matching the thread reader semantics.
        """
        workspace, member = _id(workspace), _id(member)
        room = _meta(room, "room", max_len=100)
        if room is None or not callable(clock):
            raise ValueError("invalid room usage identity")

        def read(*, scope, period="today", thread=None):
            if (type(scope) is not str or scope != "bot"
                    or type(period) is not str or period not in ("today", "month")
                    or (thread is not None and thread not in ("this",))):
                raise ValueError("invalid bot usage query")
            now = _utc(clock())
            start = now.replace(hour=0, minute=0, second=0, microsecond=0)
            if period == "month":
                start = start.replace(day=1)
            totals = self._room_totals(workspace, member, room, start, now)
            latest = current_room_context(self._path, workspace, member, room)
            return {
                "period": period,
                "thread": "room",
                "roomId": room,
                "timeZone": "UTC",
                "totals": totals,
                "currentContext": latest,
                "context": None,
                "caps": [],
                "capsComplete": False,
                "stops": None,
                "note": "未接用量上限來源。金額僅累計宿主提供的已知值。",
            }

        return read

    def _room_totals(self, workspace, member, room, start, now):
        totals = dict.fromkeys(("turns", "reportedTurns", "unreportedTurns",
                                "cacheReportedTurns", "cacheUnreportedTurns",
                                "input", "output", "cachedInput",
                                "barTokens", "unpricedTurns"), 0)
        costs, not_billed = [], []
        with closing(sqlite3.connect(self._path)) as db:
            rows = db.execute("""SELECT input, output, cached_input,
                bar_tokens, cost_usd, not_billed_usd, usage_reported,
                cache_reported
                FROM fish_usage63
                WHERE workspace = ? AND member = ? AND room_id = ?
                  AND occurred >= ? AND occurred <= ?""",
                (workspace, member, room, _timestamp(start), _timestamp(now)))
            for (tokens_in, tokens_out, cached, bar, cost, waived,
                 reported, cache_rep) in rows:
                totals["turns"] += 1
                if not reported:
                    totals["unreportedTurns"] += 1
                    totals["cacheUnreportedTurns"] += 1
                    totals["unpricedTurns"] += 1
                    continue
                totals["reportedTurns"] += 1
                totals["input"] += tokens_in
                totals["output"] += tokens_out
                if cache_rep:
                    totals["cacheReportedTurns"] += 1
                    totals["cachedInput"] += cached
                    totals["barTokens"] += bar
                else:
                    totals["cacheUnreportedTurns"] += 1
                if cost is not None:
                    costs.append(cost)
                elif waived is not None:
                    not_billed.append(waived)
                else:
                    totals["unpricedTurns"] += 1
        totals["costUsd"] = fsum(costs)
        totals["notBilled"] = {"usd": fsum(not_billed), "turns": len(not_billed)}
        totals["cachedInputComplete"] = totals["cacheUnreportedTurns"] == 0
        totals["barTokensComplete"] = totals["cacheUnreportedTurns"] == 0
        return totals
