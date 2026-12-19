import multiprocessing as mp
import tempfile
import unittest
from pathlib import Path
from core import Hub
from tasks import Tasks
from waits58 import Waits
from worker53 import run_once
from admin52 import bind


def hub(path=":memory:"):
    return Hub(path, {"w": lambda _: True})


def state(h, job):
    return h.db.execute("SELECT state,version FROM jobs WHERE id=?", (job,)).fetchone()


def racer(path, barrier):
    h = hub(path)
    def cond():
        barrier.wait(timeout=8)
        return True
    fired = Waits(h, {"c": cond}).poll(0)
    h.db.close()
    raise SystemExit(0 if fired == ["a"] else 3)


class Local(unittest.TestCase):
    def mk(self, path=":memory:", **conds):
        h = hub(path)
        self.addCleanup(h.db.close)
        return h, Waits(h, conds)

    def test_time(self):
        h, w = self.mk()
        w.create("a", due=100)
        Tasks(h).add("c", "child", [w.gate_id("a")])
        self.assertEqual(state(h, "wait-a")[0], "held")
        self.assertEqual(w.poll(99.9), [])
        self.assertFalse(h.claim("c", "w"))
        self.assertEqual(w.poll(100), ["a"])
        self.assertEqual(state(h, "wait-a"), ("done", 1))
        self.assertEqual(w.poll(10**6), [])
        calls = []
        self.assertEqual(run_once(h, "w", lambda j, v: calls.append(j) or True), ("c", "done"))
        self.assertEqual(calls, ["c"])
        self.assertEqual(w.listing()[0]["state"], "fired")
        acts = [r[0] for r in h.db.execute("SELECT action FROM audit WHERE job='wait-a' ORDER BY seq")]
        self.assertEqual(acts, ["created", "ready>held", "held>done"])

    def test_condition(self):
        flag = [False]
        h, w = self.mk(c=lambda: flag[0], bad=lambda: 1 / 0, sloppy=lambda: "yes", boom=lambda: {}["k"])
        for n, c in (("a", "c"), ("b", "bad"), ("s", "sloppy"), ("k", "boom")):
            w.create(n, condition=c)
        self.assertEqual(w.poll(0), [])
        self.assertEqual(w.errors, [("b", "ZeroDivisionError"), ("k", "KeyError")])
        flag[0] = True
        self.assertEqual(w.poll(0), ["a"])
        self.assertEqual([r["state"] for r in w.listing()], ["fired", "pending", "pending", "pending"])
        self.assertEqual(state(h, "wait-s")[0], "held")

    def test_validation_and_atomic_create(self):
        h, w = self.mk(c=lambda: True)
        w.create("a", due=1)
        n = h.db.execute("SELECT count(*) FROM jobs").fetchone()[0]
        bad = [dict(wait_id="a", due=2), dict(wait_id="b"), dict(wait_id="b", due=1, condition="c"),
               dict(wait_id="b", due=True), dict(wait_id="b", due="1"), dict(wait_id="b", due=float("nan")),
               dict(wait_id="b", due=float("inf")), dict(wait_id="b", condition="nope"),
               dict(wait_id="x y", due=1), dict(wait_id="", due=1), dict(wait_id=5, due=1),
               dict(wait_id="b", due=1, note="n" * 201), dict(wait_id="b", due=1, note=3)]
        for kw in bad:
            with self.assertRaises(ValueError, msg=kw):
                w.create(**kw)
        self.assertEqual(h.db.execute("SELECT count(*) FROM jobs").fetchone()[0], n)
        self.assertFalse(h.db.in_transaction)
        for now in (True, "1", float("nan"), None):
            with self.assertRaises(ValueError):
                w.poll(now)
        h.db.execute("CREATE TRIGGER t BEFORE INSERT ON waits58 BEGIN SELECT RAISE(ABORT,'x'); END")
        with self.assertRaises(Exception):
            w.create("z", due=1)
        self.assertFalse(h.db.in_transaction)
        self.assertEqual(h.db.execute("SELECT count(*) FROM jobs").fetchone()[0], n)
        h.db.execute("DROP TRIGGER t")
        w.create("z", due=1)

    def test_cancel(self):
        h, w = self.mk()
        w.create("a", due=1)
        w.create("f", due=1)
        Tasks(h).add("c", "child", [w.gate_id("a")])
        self.assertTrue(w.cancel("a"))
        self.assertFalse(w.cancel("a"))
        self.assertFalse(w.cancel("nope"))
        self.assertEqual(w.poll(5), ["f"])
        self.assertFalse(w.cancel("f"))
        self.assertEqual(state(h, "wait-a")[0], "cancelled")
        self.assertFalse(h.claim("c", "w"))
        self.assertEqual([r["state"] for r in w.listing()], ["cancelled", "fired"])

    def test_gate_is_not_workable(self):
        h, w = self.mk()
        w.create("a", due=1)
        self.assertFalse(h.claim("wait-a", "w"))
        calls = []
        self.assertIsNone(run_once(h, "w", lambda j, v: calls.append(j) or True))
        self.assertEqual(calls, [])
        key = object()
        adm = bind(h, key, review=lambda *x: "confirmed")
        self.assertFalse(adm(key, "review", job="wait-a", worker="w", version=0))
        self.assertFalse(h.reconcile("wait-a", 0, "confirmed"))
        self.assertFalse(h.quarantine("wait-a", "gone", 0))
        self.assertFalse(Tasks(h).redo("wait-a"))
        self.assertEqual(state(h, "wait-a"), ("held", 0))

    def test_order_and_isolation(self):
        d = Path(tempfile.mkdtemp())
        ha, wa = self.mk(str(d / "a.db"), c=lambda: True)
        hb, wb = self.mk(str(d / "b.db"))
        wa.create("late", due=20)
        wa.create("cond", condition="c")
        wa.create("early", due=10)
        wb.create("other", due=1)
        self.assertEqual(wa.poll(50), ["early", "late", "cond"])
        self.assertEqual(state(hb, "wait-other")[0], "held")
        self.assertEqual(wb.poll(50), ["other"])
        self.assertIsNone(hb.db.execute("SELECT 1 FROM jobs WHERE id='wait-early'").fetchone())

    def test_restart(self):
        p = str(Path(tempfile.mkdtemp()) / "t.db")
        h = hub(p); Waits(h).create("a", due=5); h.db.close()
        h, w = self.mk(p)
        self.assertEqual(w.listing()[0]["state"], "pending")
        self.assertEqual(w.poll(6), ["a"])

    def test_fire_vs_cancel(self):
        p = str(Path(tempfile.mkdtemp()) / "t.db")
        h, w = self.mk(p)
        other = hub(p); self.addCleanup(other.db.close)
        w2 = Waits(other, {"c": lambda: other_cancel() or True})
        def other_cancel():
            return w.cancel("a")
        w2.create("a", condition="c")
        self.assertEqual(w2.poll(0), [])
        self.assertEqual(state(h, "wait-a")[0], "cancelled")
        self.assertEqual(w.listing()[0]["state"], "cancelled")

    def test_rollback_on_fire(self):
        h, w = self.mk()
        w.create("a", due=1)
        n = h.db.execute("SELECT count(*) FROM audit").fetchone()[0]
        h.db.execute("CREATE TRIGGER t BEFORE UPDATE ON jobs WHEN NEW.state='done' BEGIN SELECT RAISE(ABORT,'x'); END")
        with self.assertRaises(Exception):
            w.poll(5)
        self.assertFalse(h.db.in_transaction)
        self.assertEqual(w.listing()[0]["state"], "pending")
        self.assertEqual(state(h, "wait-a"), ("held", 0))
        self.assertEqual(h.db.execute("SELECT count(*) FROM audit").fetchone()[0], n)
        h.db.execute("DROP TRIGGER t")
        self.assertEqual(w.poll(5), ["a"])

    def test_two_processes_fire_once(self):
        p = str(Path(tempfile.mkdtemp()) / "t.db")
        h = hub(p)
        self.addCleanup(h.db.close)
        Waits(h, {"c": lambda: True}).create("a", condition="c")
        ctx = mp.get_context("spawn")
        b = ctx.Barrier(2)
        ps = [ctx.Process(target=racer, args=(p, b)) for _ in range(2)]
        for x in ps: x.start()
        for x in ps: x.join(15)
        self.assertCountEqual([x.exitcode for x in ps], [0, 3])
        self.assertEqual(state(h, "wait-a"), ("done", 1))
        self.assertEqual(h.db.execute("SELECT count(*) FROM audit WHERE action='held>done'").fetchone()[0], 1)


if __name__ == "__main__":
    unittest.main()
