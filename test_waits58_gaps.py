"""Close the 8 mutation gaps found by the independent re-verifier: each redundant guard,
rollback and BEGIN IMMEDIATE is exercised with a state only that guard can reject."""
import tempfile
import threading
import unittest
from pathlib import Path
from core import Hub
from waits58 import Waits


def hub(path):
    return Hub(path, {"w": lambda _: True})


def wstate(db, wid):
    return db.execute("SELECT state FROM waits58 WHERE id=?", (wid,)).fetchone()[0]


def gstate(db, wid):
    return db.execute("SELECT state FROM jobs WHERE id=?", ("wait-" + wid,)).fetchone()[0]


class Gaps(unittest.TestCase):
    def mk(self, **conds):
        p = str(Path(tempfile.mkdtemp()) / "t.db")
        h = hub(p)
        self.addCleanup(h.db.close)
        w = Waits(h, conds)
        peek = hub(p)  # second connection: sees only committed data
        self.addCleanup(peek.db.close)
        return h, w, peek

    # cancel: wait-row guard (wait already fired/cancelled, gate still held)
    def test_cancel_wait_row_guard(self):
        h, w, peek = self.mk()
        w.create("a", due=1)
        h.db.execute("UPDATE waits58 SET state='fired' WHERE id='a'")
        self.assertFalse(w.cancel("a"))
        self.assertFalse(h.db.in_transaction)
        self.assertEqual((wstate(peek.db, "a"), gstate(peek.db, "a")), ("fired", "held"))

    # cancel: gate guard + rollback + opened transaction (gate no longer held, wait pending)
    def test_cancel_gate_guard_rollback_and_transaction(self):
        h, w, peek = self.mk()
        w.create("a", due=1)
        h.db.execute("UPDATE jobs SET state='done' WHERE id='wait-a'")
        self.assertFalse(w.cancel("a"))
        self.assertFalse(h.db.in_transaction)
        self.assertEqual((wstate(peek.db, "a"), gstate(peek.db, "a")), ("pending", "done"))
        self.assertEqual(w.listing()[0]["state"], "pending")

    def test_cancel_error_rolls_back(self):
        h, w, peek = self.mk()
        w.create("a", due=1)
        h.db.execute("CREATE TRIGGER t BEFORE UPDATE ON jobs WHEN NEW.state='cancelled' BEGIN SELECT RAISE(ABORT,'x'); END")
        with self.assertRaises(Exception):
            w.cancel("a")
        self.assertFalse(h.db.in_transaction)
        self.assertEqual((wstate(peek.db, "a"), gstate(peek.db, "a")), ("pending", "held"))

    # fire: wait-pending guard (wait cancelled by someone between poll's read and its commit)
    def test_fire_wait_pending_guard(self):
        box = {}
        def cond():
            box["h"].db.execute("UPDATE waits58 SET state='cancelled' WHERE id='a'")  # gate stays held
            return True
        h, w, peek = self.mk(c=cond)
        box["h"] = h
        w.create("a", condition="c")
        self.assertEqual(w.poll(0), [])
        self.assertFalse(h.db.in_transaction)
        self.assertEqual((wstate(peek.db, "a"), gstate(peek.db, "a")), ("cancelled", "held"))

    # fire: gate-held guard + rollback (gate changed, wait still pending -> nothing may persist)
    def test_fire_gate_guard_and_rollback(self):
        box = {}
        def cond():
            box["h"].db.execute("UPDATE jobs SET state='cancelled' WHERE id='wait-a'")
            return True
        h, w, peek = self.mk(c=cond)
        box["h"] = h
        w.create("a", condition="c")
        self.assertEqual(w.poll(0), [])
        self.assertFalse(h.db.in_transaction)
        self.assertEqual((wstate(peek.db, "a"), gstate(peek.db, "a")), ("pending", "cancelled"))
        self.assertEqual(peek.db.execute("SELECT count(*) FROM audit WHERE action='held>done'").fetchone()[0], 0)

    # create: BEGIN IMMEDIATE. Both creators reach the existence check together; only IMMEDIATE
    # serialises them, so the loser must see "wait exists" (ValueError), never a lock error.
    def test_create_serialised(self):
        p = str(Path(tempfile.mkdtemp()) / "t.db")
        hub(p).db.close()
        barrier = threading.Barrier(2)
        out = []
        def go():
            h = hub(p)
            def trace(sql):
                if sql.startswith("SELECT 1 FROM waits58"):
                    try:
                        barrier.wait(1.0)
                    except threading.BrokenBarrierError:
                        pass
            h.db.set_trace_callback(trace)
            try:
                Waits(h).create("a", due=1)
                out.append("ok")
            except ValueError as e:
                out.append("ValueError:" + str(e))
            except Exception as e:
                out.append(type(e).__name__)
            finally:
                h.db.set_trace_callback(None)
                h.db.close()
        ts = [threading.Thread(target=go) for _ in range(2)]
        for t in ts: t.start()
        for t in ts: t.join(20)
        self.assertCountEqual(out, ["ok", "ValueError:wait exists"])


if __name__ == "__main__":
    unittest.main()
