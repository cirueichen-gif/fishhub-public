from datetime import datetime, timedelta, timezone

from test_toolwaits60 import A1, A2, Base, Clock, T0
from toolwaits60 import Context


LAST_SECOND = datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone.utc).timestamp()
CONDITION = {"kind": "file_changed", "label": "fake change", "path": "/fake"}


class Regression60b(Base):
    def snapshot(self, h, waits):
        tables = ("waits58", "wait60", "jobs", "audit")
        return ([h.db.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall() for table in tables],
                dict(waits.conditions), waits.notices())

    def input_error(self, tools, ctx, tool, args, field):
        try:
            result = tools.call(ctx, tool, args)
        except (OSError, OverflowError) as exc:
            self.fail(f"{tool} leaked {type(exc).__name__}")
        self.assertFalse(result["ok"], result)
        self.assertIn(field, result["error"])

    def test_condition_created_outside_calendar_has_no_side_effects(self):
        for invalid in (1e20, -1e20, float("inf")):
            with self.subTest(clock=invalid):
                h, waits, tools, svc, clock = self.mk(clock=Clock(invalid), ids=["retry"])
                empty = self.snapshot(h, waits)
                self.input_error(tools, A1, "wait_until", CONDITION, "created")
                self.assertEqual(svc.calls, [])
                self.assertEqual(self.snapshot(h, waits), empty)
                clock.t = T0
                self.assertEqual(self.ok(tools, A1, "wait_until", CONDITION)["id"], "retry")

    def test_condition_expiry_checked_before_registering_or_writing(self):
        h, waits, tools, svc, clock = self.mk(clock=Clock(LAST_SECOND), ids=["retry"])
        empty = self.snapshot(h, waits)
        self.input_error(tools, A1, "wait_until", CONDITION, "expires")
        self.assertEqual(svc.calls, [])
        self.assertEqual(self.snapshot(h, waits), empty)
        clock.t = LAST_SECOND - 3600
        r = self.ok(tools, A1, "wait_until", dict(CONDITION, hours=1))
        self.assertEqual((r["id"], r["expires_at"]), ("retry", "9999-12-31T23:59:59+00:00"))
        self.assertEqual(self.ok(tools, A1, "list_waits", {})["waits"][0]["expires_at"], r["expires_at"])

    def test_check_back_invalid_created_time_is_an_input_error_for_each_form(self):
        h, waits, tools, _, clock = self.mk(clock=Clock(1e20), ids=["retry"])
        empty = self.snapshot(h, waits)
        ctx = Context("alice", "c1", timezone=timezone(timedelta(hours=8)))
        for when in ("Fri 9am", "in 1 minute", "2027-01-15T09:00:00+00:00"):
            with self.subTest(when=when):
                self.input_error(tools, ctx, "check_back", {"when": when}, "created")
                self.assertEqual(self.snapshot(h, waits), empty)
        clock.t = T0
        self.assertEqual(self.ok(tools, ctx, "check_back", {"when": "Fri 9am"})["id"], "retry")

    def test_check_back_weekday_local_calendar_overflow(self):
        ctx = Context("alice", "c1", timezone=timezone(timedelta(hours=8)))
        h, waits, tools, _, clock = self.mk(clock=Clock(LAST_SECOND), ids=["retry"])
        empty = self.snapshot(h, waits)
        self.input_error(tools, ctx, "check_back", {"when": "Fri 9am"}, "when")
        self.assertEqual(self.snapshot(h, waits), empty)
        clock.t = T0
        self.assertEqual(self.ok(tools, ctx, "check_back", {"when": "Fri 9am"})["id"], "retry")

    def test_check_back_valid_weekday_near_calendar_end(self):
        ctx = Context("alice", "c1", timezone=timezone.utc)
        _, _, tools, _, _ = self.mk(clock=Clock(LAST_SECOND - 2 * 86400))
        result = self.ok(tools, ctx, "check_back", {"when": "Thu 9am"})
        self.assertEqual(result["due_at"], "9999-12-30T09:00:00+00:00")
        row = self.ok(tools, ctx, "check_back", {})["waits"][0]
        self.assertEqual(row["expires_at"], "9999-12-31T09:00:00+00:00")

    def test_check_back_due_overflow(self):
        h, waits, tools, _, clock = self.mk(clock=Clock(LAST_SECOND), ids=["retry"])
        empty = self.snapshot(h, waits)
        self.input_error(tools, A1, "check_back", {"when": "in 2 seconds"}, "due")
        self.assertEqual(self.snapshot(h, waits), empty)
        clock.t = T0
        self.assertEqual(self.ok(tools, A1, "check_back", {"when": "in 2 seconds"})["id"], "retry")

    def test_check_back_grace_overflow_with_representable_due(self):
        h, waits, tools, _, clock = self.mk(clock=Clock(LAST_SECOND - 2), ids=["retry"])
        empty = self.snapshot(h, waits)
        self.input_error(tools, A1, "check_back", {"when": "in 1 second"}, "expires")
        self.assertEqual(self.snapshot(h, waits), empty)
        clock.t = LAST_SECOND - 86401
        result = self.ok(tools, A1, "check_back", {"when": "in 1 second"})
        self.assertEqual(result["id"], "retry")
        listed = self.ok(tools, A1, "check_back", {})["waits"][0]
        self.assertEqual(listed["expires_at"], "9999-12-31T23:59:59+00:00")

    def test_check_back_and_condition_use_one_clock_sample_per_call(self):
        for tool, args in (("check_back", {"when": "in 1 minute"}), ("wait_until", CONDITION)):
            with self.subTest(tool=tool):
                ticks = iter((T0, T0 + 600))
                h, _, tools, _, _ = self.mk(clock=lambda: next(ticks))
                r = self.ok(tools, A1, tool, args)
                self.assertEqual(next(ticks, None), T0 + 600)
                self.assertEqual(h.db.execute("SELECT created FROM wait60").fetchone(), (T0,))
                expected = ("due_at", "2027-01-15T08:01:00+00:00") if tool == "check_back" else (
                    "expires_at", "2027-01-16T08:00:00+00:00")
                self.assertEqual(r[expected[0]], expected[1])

    def test_listing_rejects_invalid_clock_then_can_retry(self):
        h, waits, tools, _, clock = self.mk()
        self.ok(tools, A1, "wait_until", CONDITION)
        self.ok(tools, A1, "check_back", {"when": "in 5 minutes"})
        before = self.snapshot(h, waits)
        clock.t = 1e20
        for tool in ("list_waits", "check_back"):
            self.input_error(tools, A1, tool, {}, "now")
        self.assertEqual(self.snapshot(h, waits), before)
        clock.t = T0
        for tool in ("list_waits", "check_back"):
            self.assertEqual(len(self.ok(tools, A1, tool, {})["waits"]), 1)

    def test_listing_invalid_legacy_rows_returns_input_error_without_writes(self):
        for tool, field in (("list_waits", "created"), ("list_waits", "expires"), ("check_back", "due")):
            with self.subTest(tool=tool, field=field):
                h, waits, tools, _, _ = self.mk()
                if tool == "list_waits":
                    self.ok(tools, A1, "wait_until", CONDITION)
                    h.db.execute(f"UPDATE wait60 SET {field} = ?", (1e20,))
                else:
                    self.ok(tools, A1, "check_back", {"when": "in 1 minute"})
                    h.db.execute('UPDATE wait60 SET spec=?', ('{"due": 1e20}',))
                before = self.snapshot(h, waits)
                self.input_error(tools, A1, tool, {}, field)
                self.assertEqual(self.snapshot(h, waits), before)
                self.assertEqual(self.ok(tools, A2, tool, {})["waits"], [])
