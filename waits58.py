"""Optional durable waits (wait_until / check_back / list_waits / cancel_wait equivalent).
A wait is a 'held' gate job; dependants use it as a parent, so core/tasks need no change.
Time waits fire when due <= now (caller supplies the clock). Condition waits call a
registered, trusted, local callback and fire only on an explicit True.
Cancelling leaves the gate 'cancelled': dependants stay blocked and nothing re-runs.
"""
import re
from math import isfinite
from idle_backoff156 import notify_wake
from tasks import Tasks

_ID = re.compile('[a-zA-Z0-9_-]{1,60}')


def _num(value, name):
    if type(value) not in (int, float):
        raise ValueError("invalid " + name)
    try:
        number = float(value)  # huge ints (e.g. 10**400) overflow here
    except OverflowError:
        raise ValueError("invalid " + name) from None
    if not isfinite(number):
        raise ValueError("invalid " + name)
    return number


class Waits:
    _poll_managed = False

    def __init__(self, hub, conditions=None):
        self.hub = hub
        self.db = hub.db
        self.conditions = dict(conditions or {})
        for name, fn in self.conditions.items():
            if not isinstance(name, str) or not name or not callable(fn):
                raise ValueError("invalid condition")
        self.errors = []
        self.db.execute("""CREATE TABLE IF NOT EXISTS waits58(
            id TEXT PRIMARY KEY, due REAL, cond TEXT, note TEXT NOT NULL,
            state TEXT NOT NULL DEFAULT 'pending')""")
        # A metadata row marks an adapter-owned gate. Keep this schema available
        # even when the optional adapter is absent, including for backend60 databases.
        self.db.execute("""CREATE TABLE IF NOT EXISTS wait60(
            id TEXT PRIMARY KEY, owner TEXT NOT NULL, conv TEXT NOT NULL, type TEXT NOT NULL,
            label TEXT NOT NULL, note TEXT, cond_if TEXT, follow_up TEXT, spec TEXT NOT NULL,
            created REAL NOT NULL, expires REAL NOT NULL, notified INTEGER NOT NULL DEFAULT 0, ended TEXT)""")

    def register(self, name, fn):
        if not isinstance(name, str) or not name or not callable(fn):
            raise ValueError("invalid condition")
        self.conditions[name] = fn

    @staticmethod
    def gate_id(wait_id):
        return "wait-" + wait_id

    def create(self, wait_id, *, due=None, condition=None, note="", extra=None):
        if type(wait_id) is not str or not _ID.fullmatch(wait_id) or type(note) is not str or len(note) > 200:
            raise ValueError("invalid wait")
        if (due is None) == (condition is None):
            raise ValueError("give exactly one of due or condition")
        if due is not None:
            due = _num(due, "due")
        elif condition not in self.conditions:
            raise ValueError("unknown condition")
        self.db.execute("BEGIN IMMEDIATE")
        try:
            if self.db.execute("SELECT 1 FROM waits58 WHERE id=?", (wait_id,)).fetchone():
                raise ValueError("wait exists")
            gate = self.gate_id(wait_id)
            Tasks(self.hub).add(gate, "wait " + wait_id + ((": " + note) if note else ""))
            if not self.hub.change("UPDATE jobs SET state='held' WHERE id=? AND state='ready'", gate):
                raise RuntimeError("gate not created")
            self.db.execute("INSERT INTO waits58(id,due,cond,note) VALUES(?,?,?,?)",
                            (wait_id, due, condition, note))
            if extra is not None:  # caller's rows join this same transaction
                extra(self.db)
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise
        notify_wake()
        return gate

    def listing(self):
        c = self.db.execute("SELECT id,due,cond,note,state FROM waits58 ORDER BY rowid")
        return [dict(zip(("id", "due", "condition", "note", "state"), r)) for r in c]

    def cancel(self, wait_id, extra=None):
        if type(wait_id) is not str:
            raise ValueError("invalid wait")
        self.db.execute("BEGIN IMMEDIATE")
        try:
            ok = (self.hub.change("""UPDATE waits58 SET state='cancelled' WHERE id=? AND state='pending'
                      AND (? OR NOT EXISTS (SELECT 1 FROM wait60 WHERE id=waits58.id))""",
                                  wait_id, self._poll_managed)
                  and self.hub.change("UPDATE jobs SET state='cancelled' WHERE id=? AND state='held'",
                                      self.gate_id(wait_id)))
            if not ok:
                self.db.rollback()
                return False
            if extra is not None:
                extra(self.db)
            self.db.commit()
            notify_wake()
            return True
        except BaseException:
            self.db.rollback()
            raise

    def _fire(self, wait_id, now):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            ok = (self.hub.change("""UPDATE waits58 SET state='fired' WHERE id=? AND state='pending'
                      AND NOT EXISTS (SELECT 1 FROM wait60 WHERE id=waits58.id AND (NOT ? OR expires<=?))""",
                                  wait_id, self._poll_managed, now)
                  and self.hub.change("""UPDATE jobs SET state='done',progress='wait fired',version=version+1
                      WHERE id=? AND state='held'""", self.gate_id(wait_id)))
            if not ok:
                self.db.rollback()
                return False
            self.db.commit()
            return True
        except BaseException:
            self.db.rollback()
            raise

    def poll(self, now):
        """Fire every due or satisfied wait once; return the fired ids in due order."""
        now = _num(now, "now")
        self.errors = []
        fired = []
        rows = self.db.execute("""SELECT id,due,cond FROM waits58 WHERE state='pending'
                                  AND NOT EXISTS (SELECT 1 FROM wait60 WHERE id=waits58.id AND (NOT ? OR expires<=?))
                                  ORDER BY due IS NULL, due, rowid""", (self._poll_managed, now)).fetchall()
        for wait_id, due, cond in rows:
            if due is not None:
                ready = due <= now
            else:
                fn = self.conditions.get(cond)
                if fn is None:  # e.g. after a restart, before the host re-registers it
                    self.errors.append((wait_id, "unregistered"))
                    continue
                try:
                    ready = fn() is True
                except Exception as exc:
                    self.errors.append((wait_id, type(exc).__name__))
                    continue
            if ready and self._fire(wait_id, now):
                fired.append(wait_id)
        return fired
