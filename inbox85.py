"""Trusted local host only. Delivery means durable inbox acceptance, not a read.
Bind each recipient on startup for reconciliation. Keep job IDs unique per
workspace and retain the same steps, journal, inbox and ledger on restart.
Each job attempt (job, version) is stored separately so redoing a job cannot
reuse or overwrite an earlier attempt's delivered message or ticket.
Only expose read() through an authorized recipient context.
"""
from contextlib import closing
from dataclasses import dataclass
import re
import sqlite3

from attempt90 import attempt_key, attempt_version
from live_model74 import _has_secret
from usage_host82 import _identity
from usage_ledger63 import _db_path
from usage_receipt84 import bind_receipted_worker


@dataclass(frozen=True)
class Inbox:
    path: object
    workspace: str
    recipient: str

    def __post_init__(self):
        _identity(self.workspace)
        _identity(self.recipient)
        object.__setattr__(self, "path", _db_path(self.path))
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS inbox85(
                ws TEXT NOT NULL, job TEXT NOT NULL, recipient TEXT NOT NULL,
                ticket TEXT NOT NULL UNIQUE, body TEXT NOT NULL,
                PRIMARY KEY(ws,job))""")

    def deliver(self, job, version, receipt, ticket):
        _identity(job)
        body = receipt["reply"]
        if type(body) is not str or not body.strip() or _has_secret(body):
            raise ValueError("invalid reply")
        if type(ticket) is not str or not re.fullmatch("[0-9a-f]{32}", ticket):
            raise ValueError("invalid ticket")
        key = (self.workspace, attempt_key(job, version))
        payload = (self.recipient, ticket, body)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""INSERT INTO inbox85(ws,job,recipient,ticket,body)
                VALUES(?,?,?,?,?) ON CONFLICT(ws,job) DO NOTHING""", key + payload)
            persisted = db.execute("""SELECT recipient,ticket,body FROM inbox85
                WHERE ws=? AND job=?""", key).fetchone()
            if persisted != payload:
                raise ValueError("conflicting delivery")

    def lookup(self, workspace, job, ticket):
        if _identity(workspace) != self.workspace or type(ticket) is not str:
            return None
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute("""SELECT ticket FROM inbox85
                WHERE ws=? AND job=? AND recipient=? AND ticket=?""",
                (self.workspace, _identity(job), self.recipient, ticket)).fetchone()
            return row[0] if row else None

    def read(self, job, version=None):
        job = _identity(job)
        with closing(sqlite3.connect(self.path)) as db:
            if version is not None:
                row = db.execute("""SELECT body FROM inbox85
                    WHERE ws=? AND job=? AND recipient=?""",
                    (self.workspace, attempt_key(job, version), self.recipient)).fetchone()
                return row[0] if row else None
            rows = db.execute("""SELECT job,body FROM inbox85
                WHERE ws=? AND recipient=?""", (self.workspace, self.recipient)).fetchall()
        best = None
        for stored, body in rows:
            found = attempt_version(job, stored)
            if found is not None and (best is None or found > best[0]):
                best = (found, body)
        return best[1] if best is not None else None

    def bind(self, registry, steps, quota, bindings, resolve, *, journal, ledger, **options):
        def checked(job):
            order, prompt, destination, member, thread = resolve(job)
            if _identity(destination) != self.recipient:
                raise ValueError("wrong destination")
            return order, prompt, destination, member, thread

        return bind_receipted_worker(
            registry, steps, quota, bindings, checked, self.deliver,
            workspace=self.workspace, journal=journal, ledger=ledger,
            lookup=self.lookup, **options)
