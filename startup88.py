"""Optional offline startup. Caller holds exclusive workspace ownership through
handover. Fixed stores and routing, attempt-scoped evidence for every pending
job version, no job ID reuse. The stopped probe must attest that ALL prior
workers are stopped.
"""
from contextlib import closing
import sqlite3

from inbox_host86 import inbox_daemon
from settle87 import _settle, settle
from usage_host82 import _identity
from usage_ledger63 import _db_path


def recovered_daemon(*, workspace, hub_path, worker, all_stopped, recipients,
                     route, resolve, steps, journal, inbox, ledger, **options):
    ws, owner = _identity(workspace), _identity(worker)
    if all_stopped(ws) is not True:
        raise RuntimeError("exclusive offline startup required")
    if isinstance(recipients, (str, bytes)):
        raise ValueError("recipient list required")
    names = tuple(recipients)
    path = _db_path(hub_path)
    with closing(sqlite3.connect(path.as_uri()+"?mode=rw", uri=True)) as db:
        marker = db.execute("SELECT name FROM workflow71_workspace WHERE id=1").fetchone()
        if marker != (ws,):
            raise ValueError("wrong workspace")
        initialized = db.execute("SELECT 1 FROM sqlite_master WHERE name='jobs'").fetchone()
        jobs = db.execute("""SELECT id,version FROM jobs WHERE owner=?
            AND state IN ('busy','unknown') ORDER BY id""", (owner,)).fetchall() if initialized else []
    config = dict(workspace=ws, steps=steps, journal=journal, inbox=inbox,
                  ledger=ledger, route=route, resolve=resolve)
    daemon = inbox_daemon(hub_path=path, worker=owner, recipients=names,
                          **config, **options)
    if _db_path(steps).is_file():
        for job, version in jobs:
            try:
                dest = _identity(route(_identity(job)))
                if dest not in names:
                    continue
                resolved = resolve(job)
                # Commit the delivery step first. Recheck its full evidence
                # under lock before writing only the queue in phase two.
                bound = dict(config, route=lambda _: dest, resolve=lambda _: resolved)
                settle(job, version=version, **bound)
                _settle(job, queue=(path, owner), version=version, **bound)
            except (KeyError, ValueError, TypeError, OverflowError):
                # Unresolvable jobs stay pending. Storage failures abort startup.
                continue
    return daemon
