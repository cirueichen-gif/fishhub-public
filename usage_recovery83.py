"""Trusted host only. Reuse the same journal, steps and idempotent ledger on restart.
Only confirmed events reaching the first durable commit can be recovered.
Recovery repairs accounting only. Uncertain delivery steps remain blocked.
"""
from contextlib import closing
from datetime import datetime
import sqlite3
from usage_host82 import bind_metered_worker, _identity
from usage_ledger63 import _db_path
from steps51 import Uncertain


class ConfirmedUsage:
    def __init__(self, journal, workspace, ledger):
        self.path = _db_path(journal)
        self.workspace = _identity(workspace)
        if not callable(getattr(ledger, "record", None)):
            raise ValueError("expected idempotent ledger")
        self.ledger = ledger
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS confirmed83(
                ws TEXT, event TEXT, member TEXT, thread TEXT, stamp TEXT,
                inp INTEGER, outp INTEGER, cached INTEGER, done INTEGER DEFAULT 0,
                PRIMARY KEY(ws,event))""")
            cols = {row[1] for row in db.execute(
                "PRAGMA table_info(confirmed83)").fetchall()}
            for column, ddl in (
                ("provider_id", "TEXT"),
                ("model", "TEXT"),
                ("duration_ms", "INTEGER"),
                ("turn_id", "TEXT"),
                ("call_index", "INTEGER"),
                ("usage_reported", "INTEGER NOT NULL DEFAULT 1"),
                ("cache_reported", "INTEGER NOT NULL DEFAULT 1"),
            ):
                if column not in cols:
                    db.execute(
                        "ALTER TABLE confirmed83 ADD COLUMN " + column + " " + ddl)

    def record(self, *, workspace, member, thread, event_id, occurred_at,
               input_tokens, output_tokens, cached_input, provider_id=None,
               model=None, duration_ms=None, turn_id=None, call_index=None,
               usage_reported=True, cache_reported=True):
        if workspace != self.workspace:
            raise ValueError("wrong workspace")
        if type(usage_reported) is not bool or type(cache_reported) is not bool:
            raise ValueError("invalid usage flags")
        key = (workspace, event_id)
        if not usage_reported:
            cache_reported = False
        if usage_reported:
            if any(type(value) is not int or isinstance(value, bool) or value < 0
                   for value in (input_tokens, output_tokens)):
                raise ValueError("invalid token count")
            if cache_reported:
                if (type(cached_input) is not int or isinstance(cached_input, bool)
                        or cached_input < 0 or cached_input > input_tokens):
                    raise ValueError("invalid cached token count")
            elif cached_input is not None:
                raise ValueError("unreported cache must not supply cached input")
        else:
            if any(value is not None for value in (input_tokens, output_tokens, cached_input)):
                raise ValueError("unreported usage must not supply token counts")
        stored_inp = input_tokens if usage_reported else 0
        stored_outp = output_tokens if usage_reported else 0
        stored_cached = cached_input if usage_reported and cache_reported else 0
        row = (_identity(member), _identity(thread), occurred_at.isoformat(),
               stored_inp, stored_outp, stored_cached, provider_id, model,
               duration_ms, turn_id, call_index, int(usage_reported),
               int(cache_reported))
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""INSERT INTO confirmed83(
                ws, event, member, thread, stamp, inp, outp, cached, done,
                provider_id, model, duration_ms, turn_id, call_index,
                usage_reported, cache_reported
            ) VALUES(?,?,?,?,?,?,?,?,0,?,?,?,?,?,?,?)
                       ON CONFLICT(ws,event) DO NOTHING""", key + row)
            existing = db.execute("SELECT * FROM confirmed83 WHERE ws=? AND event=?", key).fetchone()
            if existing[2:8] != row[:6] or existing[9:16] != row[6:]:
                raise ValueError("conflicting confirmed event")
        return self._post(existing)

    def _post(self, row):
        (ws, event, member, thread, stamp, inp, outp, cached, done,
         provider_id, model, duration_ms, turn_id, call_index,
         usage_reported, cache_reported) = row
        if done:
            return False
        common = dict(
            workspace=ws, member=member, thread=thread, event_id=event,
            occurred_at=datetime.fromisoformat(stamp), provider_id=provider_id,
            model=model, duration_ms=duration_ms, turn_id=turn_id,
            call_index=call_index)
        if usage_reported:
            if cache_reported:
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
            raise Uncertain("invalid ledger acknowledgement")
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE confirmed83 SET done=1 WHERE ws=? AND event=?", (ws, event))
        return result

    def recover(self):
        with closing(sqlite3.connect(self.path)) as db:
            rows = db.execute("SELECT * FROM confirmed83 WHERE ws=? AND done=0",
                              (self.workspace,)).fetchall()
        failed = False
        for row in rows:
            try:
                self._post(row)
            except Exception:
                failed = True
        if failed:
            raise Uncertain("usage reconciliation incomplete")
        return len(rows)


def bind_recovering_worker(*args, workspace, journal, ledger, **kwargs):
    durable = ConfirmedUsage(journal, workspace, ledger)
    worker = bind_metered_worker(*args, workspace=workspace, ledger=durable, **kwargs)
    durable.recover()
    return worker
