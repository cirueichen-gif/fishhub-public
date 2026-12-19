import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from test_toolwaits60 import A1, A2, B1, Base, Clock, Svc, T0
from core import Hub
from tasks import Tasks
from waits58 import Waits
from toolwaits60 import Context, WaitTools, Waits60


class Regression60a(Base):
    def time_wait(self, tools, ctx=A1):
        return self.ok(tools, ctx, "check_back", {"when": "in 1 minute"})["id"]

    def condition(self, tools, ctx=A1, **kwargs):
        return self.ok(tools, ctx, "wait_until",
                       dict(kind="file_exists", path="/fake", label="file", **kwargs))["id"]

    def path(self):
        return Path(tempfile.mkdtemp()) / "waits.sqlite"

    def new_hub(self, path):
        hub = Hub(path, {"w": lambda _: True})
        self.addCleanup(hub.db.close)
        return hub

    def test_hours_overflow_is_input_error(self):
        _, waits, tools, svc, _ = self.mk()
        for hours in (10**400, -10**400):
            with self.subTest(positive=hours > 0):
                try:
                    answer = tools.call(A1, "wait_until",
                                        dict(kind="bot_idle", bot="demo", label="demo", hours=hours))
                except OverflowError:
                    self.fail("hours leaked OverflowError")
                self.assertEqual(answer, {"ok": False, "error": "invalid hours"})
        self.assertEqual(waits.listing(), [])
        self.assertEqual(svc.calls, [])

    def test_check_back_lists_only_own_active_time_waits(self):
        _, waits, tools, _, _ = self.mk()
        self.condition(tools)
        own = self.time_wait(tools)
        cancelled = self.time_wait(tools)
        self.ok(tools, A1, "check_back", {"cancel": cancelled})
        self.time_wait(tools, A2)
        self.time_wait(tools, B1)
        before = waits.listing()
        got = self.ok(tools, A1, "check_back", {})["waits"]
        self.assertEqual([row["id"] for row in got], [own])
        self.assertEqual(waits.listing(), before)

    def test_list_waits_excludes_check_back(self):
        _, _, tools, _, _ = self.mk()
        cond = self.condition(tools)
        self.time_wait(tools)
        got = self.ok(tools, A1, "list_waits", {})["waits"]
        self.assertEqual([row["id"] for row in got], [cond])

    def test_weekday_uses_only_trusted_timezone(self):
        clock = Clock(datetime(2027, 1, 14, 18, tzinfo=timezone.utc).timestamp())
        _, waits, tools, _, _ = self.mk(clock=clock)
        self.bad(tools, A1, "check_back", {"when": "Fri 9am", "timezone": "Asia/Taipei"})
        self.bad(tools, A1, "check_back", {"when": "Fri 9am"})
        self.assertEqual(waits.listing(), [])
        taipei = Context("alice", "c1", timezone="Asia/Taipei")
        r = self.ok(tools, taipei, "check_back", {"when": "Fri 9am"})
        self.assertEqual(r["due_at"], "2027-01-15T01:00:00+00:00")
        clock.t += 7 * 3600  # exactly at 9am Friday in Taipei
        r = self.ok(tools, taipei, "check_back", {"when": "Fri 9am"})
        self.assertEqual(r["due_at"], "2027-01-22T01:00:00+00:00")
        west = Context("alice", "c1", timezone=timezone(-timedelta(hours=5)))
        r = self.ok(tools, west, "check_back", {"when": "fri 9:30 am"})
        self.assertEqual(r["due_at"], "2027-01-15T14:30:00+00:00")

    def test_process_requires_string_and_preserves_numeric_string(self):
        _, waits, tools, svc, _ = self.mk()
        args = {"kind": "process_running", "label": "pid", "process": 123}
        self.bad(tools, A1, "wait_until", args)
        self.assertEqual(waits.listing(), [])
        args["process"] = "123"
        wid = self.ok(tools, A1, "wait_until", args)["id"]
        svc.procs["123"] = True
        self.assertEqual(waits.poll(T0), [wid])
        self.assertEqual(svc.calls, [("proc", "123")])

    def test_base_already_open_skips_managed_waits_and_releases_ordinary(self):
        path = self.path()
        base = Waits(self.new_hub(path), {"ordinary": lambda: True})
        self.assertEqual(base.poll(T0), [])
        h, managed, tools, svc, clock = self.mk(path)
        timed = self.time_wait(tools)
        cond = self.condition(tools, hours=1)
        svc.files["/fake"] = "ready"
        base.register("c60-" + cond, lambda: self.fail("base evaluated managed condition"))
        base.create("ordinary-time", due=T0 + 60)
        base.create("ordinary-cond", condition="ordinary")
        Tasks(h).add("child", "managed child", [base.gate_id(timed)])
        clock.t = T0 + 60
        self.assertEqual(base.poll(clock.t), ["ordinary-time", "ordinary-cond"])
        self.assertEqual(base.errors, [])
        self.assertFalse(base.cancel(timed))
        self.assertFalse(base.cancel(cond))
        self.assertEqual(managed.notices(), [])
        self.assertEqual(h.db.execute("SELECT state FROM jobs WHERE id=?", (base.gate_id(timed),)).fetchone(),
                         ("held",))
        self.assertFalse(h.claim("child", "w"))
        self.assertEqual(managed.poll(clock.t), [timed, cond])
        self.assertEqual([n["id"] for n in managed.notices()], [timed, cond])
        self.assertTrue(h.claim("child", "w"))
        self.assertEqual(base.poll(clock.t), [])
        self.assertEqual(managed.poll(clock.t), [])

    def test_restart_base_skips_expired_and_managed_sweeps_at_boundary(self):
        path = self.path()
        h, _, tools, _, _ = self.mk(path)
        timed = self.time_wait(tools)
        h.db.close()
        expires = T0 + 60 + 86400
        base = Waits(self.new_hub(path))
        base.create("ordinary", due=expires)
        self.assertEqual(base.poll(expires), ["ordinary"])
        self.assertEqual(self.state(base, timed), "pending")
        _, recovered, _, _, _ = self.mk(path, clock=Clock(expires))
        self.assertEqual(recovered.poll(expires), [])
        self.assertEqual(self.state(recovered, timed), "cancelled")
        self.assertEqual(recovered.notices(), [])

    def test_grace_is_configurable_and_persisted_until_exact_expiry(self):
        path = self.path()
        h = self.new_hub(path)
        clock = Clock()
        waits = Waits60(h, Svc(), clock=clock, check_back_grace=15)
        tools = WaitTools(waits)
        before = self.time_wait(tools)
        clock.t += 1
        at = self.time_wait(tools)
        h.db.close()
        _, recovered, tools, _, _ = self.mk(path, clock=clock)
        clock.t = T0 + 74
        self.assertEqual(recovered.poll(clock.t), [before, at])
        self.assertTrue(recovered.ack(before))
        self.assertTrue(recovered.ack(at))
        clock.t = T0
        another = Waits60(self.new_hub(path), clock=clock, check_back_grace=15)
        expired = self.time_wait(WaitTools(another))
        clock.t = T0 + 75
        self.assertEqual(self.ok(tools, A1, "check_back", {})["waits"], [])
        self.assertEqual(recovered.poll(clock.t), [])
        self.assertEqual(self.state(recovered, expired), "cancelled")
        self.assertEqual(recovered.notices(), [])

    def test_expired_committed_between_sweep_and_poll_cannot_fire(self):
        path = self.path()
        _, waits, _, _, _ = self.mk(path)
        _, _, second, _, _ = self.mk(path, ids=["late"])
        now = T0 + 60 + 86400
        original = waits._recover

        def recover():
            self.time_wait(second)
            original()

        waits._recover = recover
        self.assertEqual(waits.poll(now), [])
        self.assertEqual(waits.notices(), [])
        waits._recover = original
        self.assertEqual(waits.poll(now), [])
        self.assertEqual(self.state(waits, "late"), "cancelled")

    def test_two_managed_connections_release_and_notify_once(self):
        path = self.path()
        _, first, tools, svc, _ = self.mk(path)
        _, second, _, alternate, _ = self.mk(path)
        wid = self.condition(tools)
        alternate.files["/fake"] = "ready"
        fired = []

        def file_state(path):
            fired.extend(second.poll(T0))
            return "ready"

        svc.file_state = file_state
        self.assertEqual(first.poll(T0), [])
        self.assertEqual(fired, [wid])
        self.assertEqual([n["id"] for n in first.notices()], [wid])
        self.assertTrue(second.ack(wid))
        self.assertEqual(first.notices(), [])

    def test_write_guard_rechecks_expiry_after_condition_read(self):
        path = self.path()
        _, waits, tools, svc, _ = self.mk(path)
        other = self.new_hub(path)
        wid = self.condition(tools)

        def file_state(path):
            other.db.execute("UPDATE wait60 SET expires=? WHERE id=?", (T0, wid))
            return "ready"

        svc.file_state = file_state
        self.assertEqual(waits.poll(T0), [])
        self.assertEqual(waits.notices(), [])
        self.assertEqual(waits.poll(T0), [])
        self.assertEqual(self.state(waits, wid), "cancelled")

    def test_base_write_rejects_managed_candidate(self):
        h, waits, tools, _, _ = self.mk()
        wid = self.time_wait(tools)
        self.assertFalse(Waits(h)._fire(wid, T0 + 60))
        self.assertEqual(self.state(waits, wid), "pending")
        self.assertEqual(waits.notices(), [])

    def test_expired_cond_committed_between_sweep_and_poll_is_not_evaluated(self):
        path = self.path()
        _, waits, _, svc, _ = self.mk(path)
        _, _, second, _, _ = self.mk(path, ids=["late"])
        original = waits._recover

        def recover():
            self.condition(second, hours=1)
            original()

        waits._recover = recover
        self.assertEqual(waits.poll(T0 + 3600), [])
        self.assertEqual(svc.calls, [])
        self.assertEqual(waits.notices(), [])
