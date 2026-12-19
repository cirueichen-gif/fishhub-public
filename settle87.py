"""Trusted offline maintenance after inbox_host86 recovery, before workers start.
Use fixed existing stores, a dedicated steps DB per workspace, never recycled
job IDs and trusted stable routing. Every record is scoped to the exact job
attempt (job, version), so a redo cannot reuse an older attempt's step, receipt,
inbox message or usage event. Only closes this attempt's delivery step and, when
queued, its hub job. False leaves unknown, mismatched or finished attempts alone.
"""
from contextlib import closing
from datetime import datetime
import hashlib
import json
import re
import sqlite3

from attempt90 import attempt_key
from usage_host82 import _identity
from usage_ledger63 import UsageLedger, _db_path, _timestamp, _utc


def settle(job, *, workspace, steps, journal, inbox, ledger, resolve, route, version=1):
    return _settle(job, workspace=workspace, steps=steps, journal=journal, inbox=inbox,
                   ledger=ledger, resolve=resolve, route=route, version=version)


def _settle(job, *, workspace, steps, journal, inbox, ledger, resolve, route, queue=None, version=1):
    ws = _identity(workspace)
    _identity(job)
    attempt = attempt_key(job, version)
    _, prompt, dest, member, thread = resolve(job)
    if _identity(route(job)) != _identity(dest) or type(prompt) is not str:
        return False
    inputs = ["metered82", ws, _identity(member), _identity(thread), dest]
    data = json.dumps(["completion-v1", prompt, inputs], separators=(",", ":"))
    digest = hashlib.sha256(data.encode()).hexdigest()
    if type(ledger) is not UsageLedger:
        raise ValueError("local usage ledger required")
    paths = [_db_path(p).as_uri() + "?mode=rw" for p in
             (steps, journal, inbox, ledger._path)]
    event = "model82:" + attempt
    with closing(sqlite3.connect(paths[0], uri=True)) as db, db:
        for alias, path in zip(("audit", "box", "usage"), paths[1:]):
            db.execute("ATTACH DATABASE ? AS " + alias, (path,))
        if queue is not None:
            hub, worker = queue
            db.execute("ATTACH DATABASE ? AS hub", (_db_path(hub).as_uri()+"?mode=rw",))
            if db.execute("PRAGMA hub.journal_mode=PERSIST").fetchone() != ("persist",):
                raise RuntimeError("queue journal unavailable")
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("""SELECT ticket,stamp,inp,outp,cached FROM audit.intents84
            WHERE ws=? AND job=? AND member=? AND thread=? AND done=1""",
            (ws, attempt, member, thread)).fetchone()
        if not row:
            return False
        ticket, stamp, inp, outp, cached = row
        if type(ticket) is not str or not re.fullmatch("[0-9a-f]{32}", ticket):
            return False
        if not db.execute("""SELECT 1 FROM box.inbox85 WHERE ws=? AND job=?
                AND recipient=? AND ticket=?""", (ws, attempt, dest, ticket)).fetchone():
            return False
        confirmed = db.execute("""SELECT member,thread,stamp,inp,outp,cached,done
            FROM audit.confirmed83 WHERE ws=? AND event=?""", (ws, event)).fetchone()
        if confirmed != (member, thread, stamp, inp, outp, cached, 1):
            return False
        occurred = _timestamp(_utc(datetime.fromisoformat(stamp)))
        actual = db.execute("""SELECT member,thread,occurred,input,output,cached_input,
            bar_tokens,cost_usd,not_billed_usd FROM usage.fish_usage63
            WHERE workspace=? AND event_id=?""", (ws, event)).fetchall()
        if actual != [(member, thread, occurred, inp, outp, cached, inp-cached+outp, None, None)]:
            return False
        step = db.execute("""SELECT done FROM main.fish_steps51
            WHERE task=? AND step='model-delivery-v1' AND digest=?""",
            (attempt, digest)).fetchone()
        if queue is None and step != (0,):
            return False
        if step not in ((0,), (1,)):
            return False
        if queue is not None:
            if step != (1,):
                return False
            changed = db.execute("""UPDATE hub.jobs SET state='done',progress='worker result'
                WHERE id=? AND owner=? AND version=? AND state IN ('busy','unknown')
                AND EXISTS(SELECT 1 FROM hub.workflow71_workspace WHERE id=1 AND name=?)
                AND EXISTS(SELECT 1 FROM hub.audit WHERE job=? AND actor=?
                           AND version=? AND action='ready>busy')
                AND NOT EXISTS(SELECT 1 FROM hub.outputs WHERE job=? AND version=?)""",
                (job, worker, version, ws, job, worker, version, job, version)).rowcount
            if changed != 1:
                return False
            # busy>done already fires capture_output, unknown>done does not.
            db.execute("""INSERT INTO hub.outputs(job,version,actor,body)
                SELECT id,version,owner,progress FROM hub.jobs WHERE id=? AND version=?
                AND NOT EXISTS(SELECT 1 FROM hub.outputs WHERE job=? AND version=?)""",
                (job, version, job, version))
        if step == (0,):
            db.execute("""UPDATE main.fish_steps51 SET done=1
                WHERE task=? AND step='model-delivery-v1'""", (attempt,))
        return True
