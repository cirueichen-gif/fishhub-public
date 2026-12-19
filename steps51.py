"""One ledger per workspace. Keys are stable across model changes.
Only pass non-secret JSON inputs. Callbacks must return normally only on success.
"""
import hashlib
import json
import sqlite3
from contextlib import closing

class Uncertain(RuntimeError):
    """Check external outcome before proceeding. Never auto-replay."""

def run_once(path, task, step, inputs, action, *, prepare=None):
    if not all(isinstance(k, str) and k.strip() for k in (task, step)):
        raise ValueError("missing task or step")
    data = json.dumps(inputs, sort_keys=True, allow_nan=False, separators=(",", ":"))
    digest = hashlib.sha256(data.encode()).hexdigest()
    if str(path) in ("", ":memory:"):
        raise ValueError("persistent workspace ledger required")
    key = task, step
    with closing(sqlite3.connect(path, timeout=5)) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS fish_steps51(
            task TEXT, step TEXT, digest TEXT NOT NULL, done INTEGER NOT NULL,
            PRIMARY KEY(task,step))""")
        def already_done():
            row = db.execute("SELECT digest,done FROM fish_steps51 WHERE task=? AND step=?", key).fetchone()
            if row:
                if row[0] != digest:
                    raise ValueError("step inputs changed")
                if not row[1]:
                    raise Uncertain("in progress or outcome unknown")
                return True
            return False

        if already_done():
            return "skipped"
        # Preparation may repeat on concurrent requests; never put writes here.
        if prepare is not None:
            prepared = prepare()
        with db:
            db.execute("BEGIN IMMEDIATE")
            if already_done():
                return "skipped"
            db.execute("INSERT INTO fish_steps51 VALUES(?,?,?,0)", (*key,digest))
        # Commit the claim before doing external work. Crash leaves it blocked.
        action() if prepare is None else action(prepared)
        with db:
            change = db.execute("UPDATE fish_steps51 SET done=1 WHERE task=? AND step=? AND digest=? AND done=0", (*key,digest))
            if change.rowcount != 1:
                raise Uncertain("claim changed")
        return "completed"
