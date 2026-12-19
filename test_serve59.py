import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from core import Hub
from tasks import Tasks
from waits58 import Waits
from service59 import serve


def hub(path):
    return Hub(path, {"w": lambda _: True})


class Clock:
    def __init__(self): self.t = 0.0
    def __call__(self): return self.t


class BoundedEvent(threading.Event):
    """Limit idle iterations independently of poll, claim and the stop check."""
    def __init__(self, limit=4):
        super().__init__()
        self.remaining = limit

    def wait(self, timeout=None):
        self.remaining -= 1
        if self.remaining < 0:
            raise AssertionError("serve exceeded idle budget")
        return super().wait(timeout)


class FakeStop:
    """Finite stand-in for threading.Event: is_set() turns True after `ticks` loop checks,
    wait() only records its argument and returns at once. A loop that ignores it still ends
    only when the test itself fails, never hangs."""
    def __init__(self, ticks, on_check=None):
        self.ticks, self.checks, self.waits, self.on_check = ticks, 0, [], on_check
    def is_set(self):
        # only the serve loop's own check advances the tick count; run_once's check just reads it
        if sys._getframe(1).f_code.co_name == "serve":
            self.checks += 1
            if self.on_check: self.on_check(self.checks)
        return self.checks > self.ticks
    def wait(self, timeout=None):
        if len(self.waits) >= self.ticks + 1:
            raise AssertionError("serve ignored stop")
        self.waits.append(timeout)
        return False


def run_serve(path, conds, execute, clock, cleanups, **kw):
    """Hub and Waits are built inside the serving thread (sqlite connections are per thread).
    Failure cleanup (stop.set + bounded join + confirm exit) is registered the moment the
    thread starts."""
    stop = BoundedEvent(500)
    box = {"ready": threading.Event()}
    def go():
        h = hub(path)
        box["w"] = w = Waits(h, conds)
        box["ready"].set()
        try:
            box["r"] = serve(h, "w", execute, stop, w, clock=clock, interval=0.01, **kw)
        except BaseException as e:
            box["e"] = e
        finally:
            box["in_tx"] = h.db.in_transaction
            h.db.close()
    t = threading.Thread(target=go, daemon=True)
    t.start()
    def cleanup():
        stop.set(); t.join(5)
        if t.is_alive(): raise AssertionError("serve thread did not exit")
    cleanups(cleanup)
    box["ready"].wait(5)
    return stop, t, box


def until(pred, secs=3):
    end = time.time() + secs
    while time.time() < end:
        if pred(): return True
        time.sleep(0.01)
    return False


class Base(unittest.TestCase):
    def db(self, **conds):
        path = str(Path(tempfile.mkdtemp()) / "t.db")
        h = hub(path); self.addCleanup(h.db.close)
        return path, h, Waits(h, conds)

    def mem(self, **conds):
        h = hub(":memory:"); self.addCleanup(h.db.close)
        return h, Waits(h, conds)

    def go(self, path, conds, execute, clock, **kw):
        return run_serve(path, conds, execute, clock, self.addCleanup, **kw)

    def finish(self, stop, t, box):
        stop.set(); t.join(5)
        self.assertFalse(t.is_alive())
        self.assertNotIn("e", box, box.get("e"))
        self.assertFalse(box["in_tx"])
        return box["r"]

    def stopped(self):
        s = BoundedEvent(); s.set(); return s


class Serve(Base):
    def test_time_wait_released_by_serve(self):
        p, h, w = self.db()
        w.create("a", due=100)
        Tasks(h).add("c", "child", [w.gate_id("a")])
        clock, ran = Clock(), []
        stop, t, box = self.go(p, {}, lambda j, v: ran.append(j) or True, clock)
        time.sleep(0.15)
        self.assertEqual(ran, [])
        clock.t = 100
        self.assertTrue(until(lambda: ran == ["c"]))
        self.assertEqual(self.finish(stop, t, box), (1, 1))
        self.assertEqual(ran, ["c"])

    def test_unregistered_condition_after_restart(self):
        p, h, w = self.db(c=lambda: True)
        w.create("a", condition="c")
        Tasks(h).add("k", "child", [w.gate_id("a")])
        ran, errs = [], []
        stop, t, box = self.go(p, {}, lambda j, v: ran.append(j) or True, Clock(),
                               on_error=lambda *a: errs.append(a))
        self.assertTrue(until(lambda: errs))
        time.sleep(0.15)
        self.assertTrue(t.is_alive())
        self.assertEqual(w.listing()[0]["state"], "pending")
        self.assertEqual(ran, [])
        n = h.db.execute("SELECT count(*) FROM audit WHERE action='poll-error:unregistered' AND actor='serve59'").fetchone()[0]
        self.assertEqual((errs, n), ([("a", "unregistered")], 1))
        box["w"].register("c", lambda: True)
        self.assertTrue(until(lambda: ran == ["k"]))
        self.assertEqual(self.finish(stop, t, box), (1, 1))

    def test_callback_error_does_not_crash(self):
        p, h, w = self.db()
        w2 = Waits(h, {"bad": lambda: 1 / 0}); w2.create("a", condition="bad")
        stop, t, box = self.go(p, {"bad": lambda: 1 / 0}, lambda *a: True, Clock())
        self.assertTrue(until(lambda: box["w"].errors == [("a", "ZeroDivisionError")]))
        self.assertEqual(self.finish(stop, t, box), (0, 0))
        self.assertEqual(w2.listing()[0]["state"], "pending")

    def test_two_servers_one_fire_one_run(self):
        p, h0, w0 = self.db()
        w0.create("a", due=1)
        Tasks(h0).add("c", "child", ["wait-a"])
        ran, lock = [], threading.Lock()
        def execute(j, v):
            with lock: ran.append(j)
            return True
        runs = [self.go(p, {}, execute, lambda: 5.0) for _ in range(2)]
        self.assertTrue(until(lambda: ran))
        time.sleep(0.2)
        res = [self.finish(*r) for r in runs]
        self.assertEqual(ran, ["c"])
        self.assertEqual((sum(r[0] for r in res), sum(r[1] for r in res)), (1, 1))
        self.assertEqual(h0.db.execute("SELECT count(*) FROM audit WHERE action='held>done'").fetchone()[0], 1)

    def test_poll_failure_propagates_unless_isolated(self):
        p, h, w = self.db()
        w.create("a", due=1)
        h.db.execute("CREATE TRIGGER t BEFORE UPDATE ON jobs WHEN NEW.state='done' BEGIN SELECT RAISE(ABORT,'x'); END")
        stop, t, box = self.go(p, {}, lambda *a: True, lambda: 5.0)
        t.join(5)
        self.assertFalse(t.is_alive())
        self.assertIn("e", box)
        self.assertFalse(box["in_tx"])
        stop, t, box = self.go(p, {}, lambda *a: True, lambda: 5.0, isolate=True)
        time.sleep(0.2)
        self.assertTrue(t.is_alive())
        self.assertEqual(w.listing()[0]["state"], "pending")
        self.assertEqual(self.finish(stop, t, box), (0, 0))
        h.db.execute("DROP TRIGGER t")
        stop, t, box = self.go(p, {}, lambda *a: True, lambda: 5.0)
        self.assertTrue(until(lambda: w.listing()[0]["state"] == "fired"))
        self.finish(stop, t, box)


class Deterministic(Base):
    """Main-thread, finite-loop tests: no timing, no thread, cannot hang."""

    def test_immediate_stop_does_not_poll_or_run(self):
        h, w = self.mem()
        w.create("a", due=1)
        Tasks(h).add("c", "child", [])
        calls = []
        w.poll = lambda now: calls.append(now) or []
        ran = []
        r = serve(h, "w", lambda j, v: ran.append(j) or True, self.stopped(), w, clock=lambda: 9)
        self.assertEqual((r, calls, ran), ((0, 0), [], []))
        self.assertEqual(w.listing()[0]["state"], "pending")

    def test_poll_precedes_claim(self):
        h, w = self.mem()
        Tasks(h).add("c", "child", [])
        order = []
        def poll(now):
            order.append("poll")
            return []
        def execute(*args):
            order.append("execute")
            return True
        w.poll = poll
        self.assertEqual(serve(h, "w", execute, FakeStop(1), w), (1, 0))
        self.assertEqual(order, ["poll", "execute"])

    def test_poll_sets_stop_with_ready_job_runs_nothing(self):
        # supervisor's audit59stop case: original (0, 0); run_once without stop gives (1, 0)
        h, w = self.mem()
        Tasks(h).add("c", "child", [])
        stop = BoundedEvent()
        def poll(now):
            stop.set(); return []
        w.poll = poll
        ran = []
        r = serve(h, "w", lambda j, v: ran.append(j) or True, stop, w, interval=.01)
        self.assertEqual((r, ran), ((0, 0), []))

    def test_run_once_receives_this_stop(self):
        h, w = self.mem()
        Tasks(h).add("c", "child", [])
        import service59
        seen = []
        real = service59.run_once
        def spy(*a, **kw):
            seen.append(kw.get("stop")); return real(*a, **kw)
        stop = FakeStop(1)
        service59.run_once = spy
        try:
            serve(h, "w", lambda *a: True, stop, w)
        finally:
            service59.run_once = real
        self.assertEqual(len(seen), 1)
        self.assertIs(seen[0], stop)

    def test_stop_set_by_job_ends_after_that_job(self):
        h, w = self.mem()
        t = Tasks(h); t.add("c1", "one", []); t.add("c2", "two", [])
        stop, ran = BoundedEvent(), []
        def execute(j, v):
            ran.append(j); stop.set(); return True
        self.assertEqual(serve(h, "w", execute, stop, w), (1, 0))
        self.assertEqual(ran, ["c1"])

    def test_idle_tick_waits_interval_once_per_tick(self):
        h, w = self.mem()
        stop = FakeStop(3)
        self.assertEqual(serve(h, "w", lambda *a: True, stop, w, interval=0.25), (0, 0))
        self.assertEqual(stop.waits, [0.25, 0.25, 0.25])
        self.assertEqual(stop.checks, 4)

    def test_wait_only_when_idle_no_busy_spin_no_sleep(self):
        h, w = self.mem()
        w.create("a", due=1)
        Tasks(h).add("c", "child", [w.gate_id("a")])
        import service59
        sleeps = []
        real = service59.time.sleep
        service59.time.sleep = lambda s: sleeps.append(s)
        stop = FakeStop(2)
        try:
            r = serve(h, "w", lambda *a: True, stop, w, clock=lambda: 5.0, interval=0.5)
        finally:
            service59.time.sleep = real
        # tick1 fires the wait and runs the child (progress, no wait), tick2 idle -> one wait
        self.assertEqual(r, (1, 1))
        self.assertEqual(stop.waits, [0.5])
        self.assertEqual(sleeps, [])

    def test_progress_by_fire_alone_skips_wait(self):
        h, w = self.mem()
        w.create("a", due=1)
        stop = FakeStop(1)
        self.assertEqual(serve(h, "w", lambda *a: True, stop, w, clock=lambda: 5.0), (0, 1))
        self.assertEqual(stop.waits, [])

    def test_progress_by_job_alone_skips_wait(self):
        h, w = self.mem()
        Tasks(h).add("c", "child", [])
        stop = FakeStop(1)
        self.assertEqual(serve(h, "w", lambda *a: True, stop, w), (1, 0))
        self.assertEqual(stop.waits, [])

    def test_clock_value_is_passed_to_poll(self):
        h, w = self.mem()
        got = []
        w.poll = lambda now: got.append(now) or []
        serve(h, "w", lambda *a: True, FakeStop(2), w, clock=lambda: 42.5)
        self.assertEqual(got, [42.5, 42.5])

    def test_isolate_reaches_run_once(self):
        def boom(j, v): raise RuntimeError("x")
        h, w = self.mem()
        Tasks(h).add("c", "child", [])
        self.assertEqual(serve(h, "w", boom, FakeStop(2), w, isolate=True), (1, 0))
        self.assertEqual(h.db.execute("SELECT state FROM jobs WHERE id='c'").fetchone()[0], "unknown")
        h2, w2 = self.mem()
        Tasks(h2).add("c", "child", [])
        with self.assertRaises(RuntimeError):
            serve(h2, "w", boom, FakeStop(2), w2)
        with self.assertRaises(RuntimeError):  # only an explicit True isolates
            h3, w3 = self.mem(); Tasks(h3).add("c", "child", [])
            serve(h3, "w", boom, FakeStop(2), w3, isolate=1)

    def test_poll_failure_isolate_only_when_true(self):
        def bad(now): raise RuntimeError("db")
        h, w = self.mem(); w.poll = bad
        with self.assertRaises(RuntimeError):
            serve(h, "w", lambda *a: True, FakeStop(2), w)
        with self.assertRaises(RuntimeError):
            serve(h, "w", lambda *a: True, FakeStop(2), w, isolate=1)
        stop = FakeStop(2)
        self.assertEqual(serve(h, "w", lambda *a: True, stop, w, isolate=True), (0, 0))
        self.assertEqual(stop.waits, [0.5, 0.5])  # a failed poll is not progress

    def test_error_dedupe_audit_and_callback(self):
        h, w = self.mem(c=lambda: True)
        w.create("a", condition="c")
        w.conditions.clear()
        errs = []
        stop = FakeStop(3)
        serve(h, "w", lambda *a: True, stop, w, on_error=lambda *x: errs.append(x))
        self.assertEqual(errs, [("a", "unregistered")])
        rows = h.db.execute("SELECT job,actor,action FROM audit WHERE actor='serve59'").fetchall()
        self.assertEqual(rows, [("wait-a", "serve59", "poll-error:unregistered")])

    def test_audit_written_without_callback(self):
        h, w = self.mem(c=lambda: True)
        w.create("a", condition="c"); w.conditions.clear()
        serve(h, "w", lambda *a: True, FakeStop(1), w)
        self.assertEqual(h.db.execute("SELECT count(*) FROM audit WHERE action='poll-error:unregistered'").fetchone()[0], 1)

    def test_validation_with_stopped_event(self):
        h, w = self.mem()
        h2, w2 = self.mem()
        ok = lambda *a: True
        s = self.stopped()
        cases = {
            "cross hub": dict(waits=w2),
            "waits not Waits": dict(waits=object()),
            "waits None": dict(waits=None),
            "clock not callable": dict(clock=5),
            "execute not callable": dict(execute=None),
            "worker unknown": dict(worker="nobody"),
            "interval 0": dict(interval=0),
            "interval negative": dict(interval=-1),
            "interval bool True": dict(interval=True),
            "interval bool False": dict(interval=False),
            "interval str": dict(interval="1"),
            "interval nan": dict(interval=float("nan")),
            "interval inf": dict(interval=float("inf")),
            "interval just above 60": dict(interval=60.001),
            "interval 61": dict(interval=61),
            "interval None": dict(interval=None),
        }
        for label, over in cases.items():
            args = dict(worker="w", execute=ok, waits=w, clock=lambda: 0, interval=0.1); args.update(over)
            with self.subTest(label), self.assertRaises(ValueError):
                serve(h, args.pop("worker"), args.pop("execute"), s, args.pop("waits"), **args)

    def test_valid_boundaries_accepted(self):
        h, w = self.mem()
        for iv in (60, 60.0, 1, 0.001, 1e-9):
            with self.subTest(iv):
                self.assertEqual(serve(h, "w", lambda *a: True, self.stopped(), w, interval=iv), (0, 0))

    def test_validation_runs_before_any_work(self):
        h, w = self.mem()
        Tasks(h).add("c", "child", [])
        ran = []
        with self.assertRaises(ValueError):
            serve(h, "w", lambda j, v: ran.append(j) or True, FakeStop(2), w, interval=0)
        self.assertEqual(ran, [])


class Register(Base):
    def test_register_validation_and_effect(self):
        h, w = self.mem()
        for name in ("", None, 5, b"x", ("a",)):
            with self.subTest(name=name), self.assertRaises(ValueError):
                w.register(name, lambda: True)
        for fn in (None, 5, "f"):
            with self.subTest(fn=fn), self.assertRaises(ValueError):
                w.register("ok", fn)
        self.assertEqual(w.conditions, {})
        w.register("ok", lambda: True)
        self.assertIn("ok", w.conditions)

    def test_register_replaces_and_takes_effect_on_next_poll(self):
        h, w = self.mem(c=lambda: False)
        w.create("a", condition="c")
        self.assertEqual(w.poll(0), [])
        w.register("c", lambda: True)
        self.assertEqual(w.poll(0), ["a"])

    def test_constructor_validation(self):
        h, _ = self.mem()
        for bad in ({"": lambda: True}, {"x": 5}, {5: lambda: True}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                Waits(h, bad)


if __name__ == "__main__":
    unittest.main()
