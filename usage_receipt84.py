"""Trusted receiver must persist the unique ticket atomically with delivery.
lookup(workspace, attempt, ticket) returns that exact ticket only for durable
delivery, None when unknown. Each job attempt (job, version) has its own intent,
ticket, inbox row, usage event and steps entry, so a redo never reuses an older
attempt's receipt. No client-provided receipts. Recovery never unblocks uncertain
steps or sends messages.
"""
from contextlib import closing
from datetime import datetime
import sqlite3
import time
import uuid

from attempt90 import attempt_key
from usage_host82 import _identity, reported_usage_counts
from usage_recovery83 import ConfirmedUsage
from live_model74 import bind_live_model_worker, _extract_usage_counts, _to_utc_datetime
from usage_ledger63 import _db_path, _meta, _utc
from steps51 import Uncertain


class ReceiptJournal:
    def __init__(self, journal, workspace, ledger, lookup):
        if not callable(lookup):
            raise ValueError("trusted receipt lookup required")
        self.confirmed = ConfirmedUsage(journal, workspace, ledger)
        self.path = self.confirmed.path
        self.ws = workspace
        self.lookup = lookup
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS intents84(
                ws TEXT, job TEXT, ticket TEXT UNIQUE, member TEXT, thread TEXT,
                stamp TEXT, inp INTEGER, outp INTEGER, cached INTEGER,
                done INTEGER DEFAULT 0, PRIMARY KEY(ws,job))""")
            cols = {row[1] for row in db.execute(
                "PRAGMA table_info(intents84)").fetchall()}
            for column, ddl in (
                ("usage_reported", "INTEGER NOT NULL DEFAULT 1"),
                ("cache_reported", "INTEGER NOT NULL DEFAULT 1"),
            ):
                if column not in cols:
                    db.execute(
                        "ALTER TABLE intents84 ADD COLUMN " + column + " " + ddl)

    def stage(self, job, version, member, thread, when, counts,
              *, usage_reported=True, cache_reported=True):
        if type(usage_reported) is not bool or type(cache_reported) is not bool:
            raise ValueError("invalid usage flags")
        if not usage_reported:
            cache_reported = False
            stored = (0, 0, 0)
        else:
            if type(counts) not in (tuple, list) or len(counts) != 3:
                raise ValueError("invalid usage counts")
            inp, outp, cached = counts
            if any(type(value) is not int or isinstance(value, bool) or value < 0
                   for value in (inp, outp)):
                raise ValueError("invalid token count")
            if cache_reported:
                if (type(cached) is not int or isinstance(cached, bool)
                        or cached < 0 or cached > inp):
                    raise ValueError("invalid cached token count")
                stored = (inp, outp, cached)
            else:
                if cached is not None:
                    raise ValueError("unreported cache must not supply cached input")
                stored = (inp, outp, 0)
        key = attempt_key(job, version)
        ticket = uuid.uuid4().hex
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""INSERT INTO intents84(
                ws, job, ticket, member, thread, stamp, inp, outp, cached,
                done, usage_reported, cache_reported
            ) VALUES(?,?,?,?,?,?,?,?,?,0,?,?)""",
                (self.ws, key, ticket, member, thread, when.isoformat(),
                 *stored, int(usage_reported), int(cache_reported)))
        return ticket

    def reconcile(self, job, version=1):
        return self._reconcile_key(attempt_key(job, version))

    def _reconcile_key(self, key):
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute("""SELECT ticket,member,thread,stamp,inp,outp,cached,done,
                usage_reported,cache_reported
                FROM intents84 WHERE ws=? AND job=?""", (self.ws, key)).fetchone()
        if row is None:
            raise Uncertain("missing usage intent")
        (ticket, member, thread, stamp, inp, outp, cached, done,
         usage_reported, cache_reported) = row
        if done:
            return True
        ack = self.lookup(self.ws, key, ticket)
        if ack is None:
            return False
        if type(ack) is not str or ack != ticket:
            raise Uncertain("invalid delivery receipt")
        if usage_reported:
            self.confirmed.record(
                workspace=self.ws, member=member, thread=thread,
                event_id="model82:" + key,
                occurred_at=datetime.fromisoformat(stamp),
                input_tokens=inp, output_tokens=outp,
                cached_input=cached if cache_reported else None,
                usage_reported=True, cache_reported=bool(cache_reported))
        else:
            self.confirmed.record(
                workspace=self.ws, member=member, thread=thread,
                event_id="model82:" + key,
                occurred_at=datetime.fromisoformat(stamp),
                input_tokens=None, output_tokens=None, cached_input=None,
                usage_reported=False, cache_reported=False)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE intents84 SET done=1 WHERE ws=? AND job=? AND ticket=?",
                       (self.ws, key, ticket))
        return True

    def recover(self):
        self.confirmed.recover()
        with closing(sqlite3.connect(self.path)) as db:
            jobs = db.execute("SELECT job FROM intents84 WHERE ws=? AND done=0",
                              (self.ws,)).fetchall()
        failed = False
        for (job,) in jobs:
            try:
                self._reconcile_key(job)
            except Exception:
                failed = True
        if failed:
            raise Uncertain("receipt reconciliation incomplete")


class CallUsageJournal135:
    """Durable per-model-call usage intent/receipt journal for Step 135.

    A model call is staged first (idempotently by workspace + event id), then
    reconciled into UsageLedger. A failed ledger write stays auditable here and
    can be recovered later without re-running the model or storing content.
    """

    def __init__(self, journal, workspace, ledger):
        if not callable(getattr(ledger, "record", None)):
            raise ValueError("expected idempotent ledger")
        self.path = _db_path(journal)
        self.workspace = _identity(workspace)
        self.ledger = ledger
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS call_usage135(
                ws TEXT NOT NULL, event_id TEXT NOT NULL, member TEXT NOT NULL,
                thread TEXT NOT NULL, turn_id TEXT NOT NULL, call_index INTEGER,
                provider_id TEXT, model TEXT, occurred TEXT NOT NULL,
                input_tokens INTEGER, output_tokens INTEGER, cached_input INTEGER,
                duration_ms INTEGER, usage_reported INTEGER NOT NULL,
                cache_reported INTEGER NOT NULL DEFAULT 1,
                state TEXT NOT NULL, failure TEXT,
                attempts INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(ws, event_id))""")
            cols = {row[1] for row in db.execute(
                "PRAGMA table_info(call_usage135)").fetchall()}
            if "cache_reported" not in cols:
                db.execute(
                    "ALTER TABLE call_usage135 ADD COLUMN "
                    "cache_reported INTEGER NOT NULL DEFAULT 1")
            if "room_id" not in cols:
                db.execute(
                    "ALTER TABLE call_usage135 ADD COLUMN room_id TEXT")

    @staticmethod
    def _validate_tokens(reported, cache_reported, inp, outp, cached):
        if type(reported) is not bool:
            raise ValueError("usage_reported must be boolean")
        if type(cache_reported) is not bool:
            raise ValueError("cache_reported must be boolean")
        if reported:
            for value in (inp, outp):
                if type(value) is not int or isinstance(value, bool) or value < 0:
                    raise ValueError("invalid token count")
            if cache_reported:
                if type(cached) is not int or isinstance(cached, bool) or cached < 0:
                    raise ValueError("invalid cached token count")
                if cached > inp:
                    raise ValueError("cached input exceeds input")
            elif cached is not None:
                raise ValueError("unreported cache must not supply cached input")
        else:
            if any(value is not None for value in (inp, outp, cached)):
                raise ValueError("unreported usage must not supply token counts")
            if cache_reported:
                raise ValueError("unreported usage cannot report cache")

    def stage(self, *, event_id, member, thread=None, room=None, turn_id, call_index,
              provider_id, model, occurred_at, input_tokens, output_tokens,
              cached_input, duration_ms, usage_reported, cache_reported=None):
        event_id = _meta(event_id, "event_id", max_len=256)
        if event_id is None:
            raise ValueError("invalid usage event")
        member = _identity(member)
        if (thread is None) == (room is None):
            raise ValueError("usage attribution requires one thread or room")
        if room is not None:
            room_id = _meta(room, "room", max_len=100)
            thread_value = ""
        else:
            thread_value = _identity(thread)
            room_id = None
        turn_id = _identity(turn_id)
        provider_id = _meta(provider_id, "provider_id", max_len=128)
        model = _meta(model, "model", max_len=256)
        occurred = _utc(occurred_at).isoformat(timespec="microseconds")
        if type(usage_reported) is not bool:
            raise ValueError("usage_reported must be boolean")
        if cache_reported is None:
            cache_reported = bool(usage_reported)
        if not usage_reported:
            cache_reported = False
        self._validate_tokens(
            usage_reported, cache_reported, input_tokens, output_tokens,
            cached_input)
        if duration_ms is not None:
            if (type(duration_ms) is not int or isinstance(duration_ms, bool)
                    or not 0 <= duration_ms <= 10 ** 9):
                raise ValueError("invalid duration")
        if call_index is not None:
            if (type(call_index) is not int or isinstance(call_index, bool)
                    or not 1 <= call_index <= 1_000_000):
                raise ValueError("invalid call index")
        payload = (member, thread_value, turn_id, call_index, provider_id, model,
                   occurred, input_tokens, output_tokens, cached_input,
                   duration_ms, int(usage_reported), int(cache_reported),
                   room_id)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""INSERT INTO call_usage135(
                ws, event_id, member, thread, turn_id, call_index, provider_id,
                model, occurred, input_tokens, output_tokens, cached_input,
                duration_ms, usage_reported, cache_reported, state, failure,
                attempts, room_id
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'staged',NULL,0,?)
                ON CONFLICT(ws, event_id) DO NOTHING""",
                (self.workspace, event_id) + payload)
            row = db.execute("""SELECT member, thread, turn_id, call_index,
                provider_id, model, occurred, input_tokens, output_tokens,
                cached_input, duration_ms, usage_reported, cache_reported,
                room_id
                FROM call_usage135 WHERE ws=? AND event_id=?""",
                (self.workspace, event_id)).fetchone()
        if row != payload:
            raise ValueError("usage call conflicts with an existing event")
        return True

    def _row(self, event_id):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute("""SELECT member, thread, turn_id, call_index,
                provider_id, model, occurred, input_tokens, output_tokens,
                cached_input, duration_ms, usage_reported, cache_reported,
                state, failure, attempts, room_id
                FROM call_usage135 WHERE ws=? AND event_id=?""",
                (self.workspace, event_id)).fetchone()

    def reconcile(self, event_id):
        row = self._row(event_id)
        if row is None:
            raise ValueError("missing usage intent")
        (member, thread, turn_id, call_index, provider_id, model, occurred,
         inp, outp, cached, duration_ms, reported, cache_rep, state, failure,
         attempts, room_id) = row
        if state == "done":
            return False
        try:
            common = dict(
                workspace=self.workspace, member=member, event_id=event_id,
                occurred_at=datetime.fromisoformat(occurred),
                provider_id=provider_id, model=model, duration_ms=duration_ms,
                turn_id=turn_id, call_index=call_index)
            if room_id is not None:
                common["room"] = room_id
            else:
                common["thread"] = thread
            if reported:
                if cache_rep:
                    result = self.ledger.record(
                        **common, input_tokens=inp, output_tokens=outp,
                        cached_input=cached, usage_reported=True,
                        cache_reported=True)
                else:
                    result = self.ledger.record(
                        **common, input_tokens=inp, output_tokens=outp,
                        cached_input=None, usage_reported=True,
                        cache_reported=False)
            else:
                result = self.ledger.record(
                    **common, input_tokens=None, output_tokens=None,
                    cached_input=None, usage_reported=False,
                    cache_reported=False)
            if type(result) is not bool:
                raise ValueError("invalid ledger acknowledgement")
        except Exception:
            with closing(sqlite3.connect(self.path)) as db, db:
                db.execute("""UPDATE call_usage135
                    SET state='failed', failure='ledger_write_failed',
                        attempts=attempts+1 WHERE ws=? AND event_id=?""",
                    (self.workspace, event_id))
            raise
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""UPDATE call_usage135
                SET state='done', failure=NULL, attempts=attempts+1
                WHERE ws=? AND event_id=?""", (self.workspace, event_id))
        return result

    def recover(self):
        with closing(sqlite3.connect(self.path)) as db:
            rows = db.execute("""SELECT event_id FROM call_usage135
                WHERE ws=? AND state IN ('staged','failed') ORDER BY rowid ASC""",
                (self.workspace,)).fetchall()
        recovered = failed = 0
        for (event_id,) in rows:
            try:
                self.reconcile(event_id)
                recovered += 1
            except Exception:
                failed += 1
        return {"recovered": recovered, "failed": failed}

    def list_events(self):
        with closing(sqlite3.connect(self.path)) as db:
            rows = db.execute("""SELECT event_id, member, thread, turn_id,
                call_index, provider_id, model, occurred, input_tokens,
                output_tokens, cached_input, duration_ms, usage_reported,
                cache_reported, state, failure, attempts, room_id
                FROM call_usage135 WHERE ws=? ORDER BY rowid ASC""",
                (self.workspace,)).fetchall()
        out = []
        for row in rows:
            reported = bool(row[12])
            cache_rep = reported and bool(row[13])
            room_id = row[17]
            out.append({
                "eventId": row[0], "member": row[1],
                "thread": None if room_id is not None else row[2],
                "roomId": room_id,
                "turnId": row[3], "callIndex": row[4],
                "providerId": row[5], "model": row[6],
                "occurredAt": row[7],
                "inputTokens": row[8] if reported else None,
                "outputTokens": row[9] if reported else None,
                "cachedInputTokens": row[10] if cache_rep else None,
                "durationMs": row[11], "usageReported": reported,
                "cacheReported": cache_rep,
                "state": row[14], "failure": row[15], "attempts": row[16],
            })
        return out

    def list_failures(self):
        return [event for event in self.list_events() if event["state"] == "failed"]


def bind_receipted_worker(registry, steps, quota, bindings, resolve, deliver, *,
                          workspace, journal, ledger, lookup, clock=time.time,
                          ttl=300, request_timeout=120.0):
    if not all(map(callable, (resolve, deliver, clock))):
        raise ValueError("invalid host callback")
    store = ReceiptJournal(journal, workspace, ledger, lookup)
    store.recover()

    def execute(job, version):
        _identity(job)
        order, prompt, destination, member, thread = resolve(job)
        inputs = ["metered82", workspace, _identity(member), _identity(thread), destination]

        def confirm(j, v, receipt):
            try:
                when = _to_utc_datetime(clock(), field="clock")
                reported, counts = reported_usage_counts(receipt)
                if reported:
                    ticket = store.stage(
                        j, v, member, thread, when, counts,
                        usage_reported=True,
                        cache_reported=counts[2] is not None)
                else:
                    ticket = store.stage(
                        j, v, member, thread, when, None,
                        usage_reported=False, cache_reported=False)
                deliver(j, v, receipt, ticket)
                return store.reconcile(j, v)
            except Exception:
                raise Uncertain("delivery needs receipt reconciliation") from None

        worker = bind_live_model_worker(
            registry, steps, quota, bindings, lambda _: (order, prompt, inputs),
            confirm, clock=clock, ttl=ttl, request_timeout=request_timeout)
        return worker(job, version)

    return execute
