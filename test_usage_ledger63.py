from datetime import date, datetime, timedelta, timezone, tzinfo
from math import copysign, fsum
from pathlib import Path
from tempfile import mkdtemp
import unittest
from unittest.mock import Mock, patch

from providers29 import ProviderRegistry
from quota62 import subscription_executor
from usage63 import usage_limits
from usage_ledger63 import MAX_EVENT_USD, MAX_TOKENS, UsageLedger


TPE = timezone(timedelta(hours=8))


class _NullOffsetTZ(tzinfo):
    def utcoffset(self, dt):
        return None

    def dst(self, dt):
        return None

    def tzname(self, dt):
        return "NULL"


def _quota_row(account, *values):
    return {
        "account": account,
        "engine": "engine",
        "status": "ok",
        "checkedAt": "2027-01-15T08:00:00Z",
        "windows": [
            {"name": str(i), "usedPercent": v, "resetsAt": "2027-01-16T08:00:00Z"}
            for i, v in enumerate(values)
        ],
    }


class UsageLedgerTests(unittest.TestCase):
    def setUp(self):
        self.db_path = Path(mkdtemp()) / "usage63.sqlite3"
        self.ledger = UsageLedger(self.db_path)

    def _record(self, **overrides):
        params = {
            "workspace": "ws-alpha",
            "member": "bot-one",
            "thread": "t-main",
            "event_id": "evt-1",
            "occurred_at": datetime(2026, 12, 15, 8, 0, 0, tzinfo=timezone.utc),
            "input_tokens": 20,
            "output_tokens": 6,
            "cached_input": 4,
        }
        params.update(overrides)
        return self.ledger.record(**params)

    def test_db_path_validation_and_persistence(self):
        for bad in (
            "",
            "   ",
            ":memory:",
            " :memory: ",
            ":MEMORY:",
            "file::memory:",
            "FILE:memdb1?mode=memory",
            Path(":memory:"),
            None,
            123,
            True,
            b"usage.db",
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                UsageLedger(bad)

        self.assertTrue(self._record(event_id="persist-1", cost_usd=0.25))
        reopened = UsageLedger(self.db_path)
        self.assertFalse(
            reopened.record(
                workspace="ws-alpha",
                member="bot-one",
                thread="t-main",
                event_id="persist-1",
                occurred_at=datetime(2026, 12, 15, 8, 0, 0, tzinfo=timezone.utc),
                input_tokens=20,
                output_tokens=6,
                cached_input=4,
                cost_usd=0.25,
            )
        )
        reader = reopened.bind_reader(
            workspace="ws-alpha",
            member="bot-one",
            current_thread="t-main",
            visible_threads=lambda: ["t-main"],
            clock=lambda: datetime(2026, 12, 15, 9, 0, 0, tzinfo=timezone.utc),
        )
        snap = reader(scope="bot", period="today", thread="this")
        self.assertEqual(snap["totals"]["turns"], 1)
        self.assertEqual(snap["totals"]["costUsd"], 0.25)

    def test_record_idempotency_and_conflict(self):
        self.assertTrue(self._record(event_id="e1", cost_usd=0))
        # Exact retry, timezone-equivalent timestamp, explicit bar_tokens, -0.0 normalization
        self.assertFalse(
            self._record(
                event_id="e1",
                occurred_at=datetime(2026, 12, 15, 16, 0, 0, tzinfo=TPE),
                bar_tokens=22,
                cost_usd=-0.0,
            )
        )

        # Any differing field with the same (workspace, member, event_id) must fail
        conflicts = [
            {"thread": "t-other"},
            {"occurred_at": datetime(2026, 12, 15, 8, 0, 0, 1, tzinfo=timezone.utc)},
            {"input_tokens": 21},
            {"output_tokens": 7},
            {"cached_input": 3},
            {"bar_tokens": 99},
            {"cost_usd": 0.01},
            {"cost_usd": None},
            {"cost_usd": None, "not_billed_usd": 0.0},
        ]
        for change in conflicts:
            with self.subTest(change=change), self.assertRaises(ValueError):
                self._record(event_id="e1", **change)

        # Same event_id in another workspace or another member is isolated and allowed
        self.assertTrue(self._record(workspace="ws-beta", event_id="e1", input_tokens=99))
        self.assertTrue(self._record(member="bot-two", event_id="e1", input_tokens=88))

    def test_record_input_validation(self):
        for field in ("workspace", "member", "thread", "event_id"):
            for bad in ("", "   ", "\t\n", None, 123, True, "\ud800"):
                with self.subTest(field=field, bad=bad), self.assertRaises(ValueError):
                    self._record(**{field: bad})

        bad_times = [
            datetime(2026, 12, 15, 8, 0, 0),  # naive
            datetime(2026, 12, 15, 8, 0, 0, tzinfo=_NullOffsetTZ()),
            date(2026, 12, 15),
            "2026-12-15T08:00:00Z",
            1800000000,
            None,
            datetime.min.replace(tzinfo=timezone(timedelta(hours=1))),
            datetime.max.replace(tzinfo=timezone(timedelta(hours=-1))),
        ]
        for bad_time in bad_times:
            with self.subTest(bad_time=bad_time), self.assertRaises(ValueError):
                self._record(occurred_at=bad_time)

        for field in ("input_tokens", "output_tokens", "cached_input", "bar_tokens"):
            for bad in (True, False, -1, 1.5, "10", MAX_TOKENS + 1):
                with self.subTest(field=field, bad=bad), self.assertRaises(ValueError):
                    self._record(**{field: bad})

        # cached_input > input_tokens
        with self.assertRaises(ValueError):
            self._record(input_tokens=10, cached_input=11)

        # default bar_tokens overflow
        with self.assertRaises(ValueError):
            self._record(input_tokens=MAX_TOKENS, output_tokens=1, cached_input=0, bar_tokens=None)

        for field in ("cost_usd", "not_billed_usd"):
            for bad in (
                True,
                False,
                -0.01,
                float("nan"),
                float("inf"),
                float("-inf"),
                MAX_EVENT_USD + 1,
                "0.5",
            ):
                with self.subTest(field=field, bad=bad), self.assertRaises(ValueError):
                    self._record(**{field: bad})

        # cost_usd and not_billed_usd are mutually exclusive (including zeros)
        for pair in ((0, 0), (0.0, 0.0), (1.0, 0.0), (0.0, 1.0), (0.5, 0.5)):
            with self.subTest(pair=pair), self.assertRaises(ValueError):
                self._record(cost_usd=pair[0], not_billed_usd=pair[1])

    def test_totals_pricing_and_bar_tokens(self):
        t0 = datetime(2026, 12, 15, 5, 0, 0, tzinfo=timezone.utc)
        # 1) unpriced (no price inferred)
        self.assertTrue(
            self._record(
                event_id="p1",
                occurred_at=t0,
                input_tokens=20,
                output_tokens=6,
                cached_input=4,
            )
        )
        # 2) priced 0.1 with explicit custom bar_tokens != input + output - cached
        self.assertTrue(
            self._record(
                event_id="p2",
                occurred_at=t0,
                input_tokens=100,
                output_tokens=50,
                cached_input=10,
                bar_tokens=123,
                cost_usd=0.1,
            )
        )
        # 3) priced 0.2
        self.assertTrue(
            self._record(
                event_id="p3",
                occurred_at=t0,
                input_tokens=10,
                output_tokens=5,
                cached_input=0,
                cost_usd=0.2,
            )
        )
        # 4) priced 0 (-0.0 normalized to +0.0, still priced so NOT unpriced)
        self.assertTrue(
            self._record(
                event_id="p4",
                occurred_at=t0,
                input_tokens=5,
                output_tokens=5,
                cached_input=0,
                cost_usd=-0.0,
            )
        )
        # 5) not billed 1.25
        self.assertTrue(
            self._record(
                event_id="p5",
                occurred_at=t0,
                input_tokens=30,
                output_tokens=10,
                cached_input=5,
                not_billed_usd=1.25,
            )
        )
        # 6) not billed 0 (still counts in notBilled.turns, NOT unpriced)
        self.assertTrue(
            self._record(
                event_id="p6",
                occurred_at=t0,
                input_tokens=8,
                output_tokens=2,
                cached_input=0,
                not_billed_usd=-0.0,
            )
        )

        reader = self.ledger.bind_reader(
            workspace="ws-alpha",
            member="bot-one",
            current_thread="t-main",
            visible_threads=lambda: ["t-main"],
            clock=lambda: datetime(2026, 12, 15, 6, 0, 0, tzinfo=timezone.utc),
        )
        res = reader(scope="bot", period="today", thread="this")
        self.assertEqual(res["period"], "today")
        self.assertEqual(res["thread"], "this")
        self.assertEqual(res["timeZone"], "UTC")
        self.assertEqual(res["caps"], [])
        self.assertIs(res["capsComplete"], False)
        self.assertIsNone(res["stops"])
        self.assertIsNone(res["context"])
        self.assertIsInstance(res["note"], str)
        self.assertTrue(res["note"].strip())

        totals = res["totals"]
        self.assertEqual(totals["turns"], 6)
        self.assertEqual(totals["input"], 20 + 100 + 10 + 5 + 30 + 8)
        self.assertEqual(totals["output"], 6 + 50 + 5 + 5 + 10 + 2)
        self.assertEqual(totals["cachedInput"], 4 + 10 + 0 + 0 + 5 + 0)
        self.assertEqual(totals["barTokens"], 22 + 123 + 15 + 10 + 35 + 10)
        self.assertEqual(totals["unpricedTurns"], 1)
        self.assertEqual(totals["costUsd"], fsum([0.1, 0.2, 0.0]))
        self.assertEqual(totals["notBilled"], {"usd": 1.25, "turns": 2})

        # Separate zero-event check for +0.0 sign stability
        empty_reader = self.ledger.bind_reader(
            workspace="ws-zero",
            member="bot-zero",
            current_thread="t-zero",
            visible_threads=lambda: ["t-zero"],
            clock=lambda: datetime(2026, 12, 15, 6, 0, 0, tzinfo=timezone.utc),
        )
        self.assertTrue(
            self._record(
                workspace="ws-zero",
                member="bot-zero",
                thread="t-zero",
                event_id="z1",
                occurred_at=t0,
                input_tokens=1,
                output_tokens=0,
                cached_input=0,
                cost_usd=-0.0,
            )
        )
        zero_res = empty_reader(scope="bot", period="today")
        self.assertEqual(copysign(1.0, zero_res["totals"]["costUsd"]), 1.0)
        self.assertEqual(copysign(1.0, zero_res["totals"]["notBilled"]["usd"]), 1.0)

        # Large integer summation does not overflow 64-bit SQLite integer
        self.assertTrue(
            self._record(
                workspace="ws-big",
                member="bot-big",
                thread="t-big",
                event_id="b1",
                occurred_at=t0,
                input_tokens=MAX_TOKENS,
                output_tokens=0,
                cached_input=0,
            )
        )
        self.assertTrue(
            self._record(
                workspace="ws-big",
                member="bot-big",
                thread="t-big",
                event_id="b2",
                occurred_at=t0,
                input_tokens=MAX_TOKENS,
                output_tokens=0,
                cached_input=0,
            )
        )
        big_reader = self.ledger.bind_reader(
            workspace="ws-big",
            member="bot-big",
            current_thread="t-big",
            visible_threads=lambda: ["t-big"],
            clock=lambda: datetime(2026, 12, 15, 6, 0, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(big_reader(scope="bot")["totals"]["input"], MAX_TOKENS * 2)

    def test_utc_today_and_month_boundaries(self):
        # Clock in UTC+8: 2026-12-16 01:30:00+08:00 == 2026-12-15 17:30:00 UTC
        now_tpe = datetime(2026, 12, 16, 1, 30, 0, tzinfo=TPE)
        now_utc = now_tpe.astimezone(timezone.utc)
        events = [
            ("prev-month", datetime(2026, 11, 30, 23, 59, 59, 999999, tzinfo=timezone.utc), 1),
            ("month-start", datetime(2026, 12, 1, 0, 0, 0, 0, tzinfo=timezone.utc), 2),
            ("yesterday-end", datetime(2026, 12, 14, 23, 59, 59, 999999, tzinfo=timezone.utc), 4),
            ("today-start", datetime(2026, 12, 15, 0, 0, 0, 0, tzinfo=timezone.utc), 8),
            ("exact-now", now_utc, 16),
            ("future-1us", now_utc + timedelta(microseconds=1), 32),
        ]
        for eid, ts, tokens in events:
            self.assertTrue(
                self._record(
                    event_id=eid,
                    occurred_at=ts,
                    input_tokens=tokens,
                    output_tokens=0,
                    cached_input=0,
                )
            )

        reader = self.ledger.bind_reader(
            workspace="ws-alpha",
            member="bot-one",
            current_thread="t-main",
            visible_threads=lambda: ["t-main"],
            clock=lambda: now_tpe,
        )
        today = reader(scope="bot", period="today")
        month = reader(scope="bot", period="month")
        self.assertEqual(today["totals"]["turns"], 2)
        self.assertEqual(today["totals"]["input"], 8 + 16)
        self.assertEqual(month["totals"]["turns"], 4)
        self.assertEqual(month["totals"]["input"], 2 + 4 + 8 + 16)

        # Year-start boundary (Jan 1 00:00:00 UTC excludes Dec 31 23:59:59.999999 UTC)
        self.assertTrue(
            self._record(
                workspace="ws-year",
                member="bot-year",
                thread="t-year",
                event_id="dec31",
                occurred_at=datetime(2026, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc),
                input_tokens=5,
                output_tokens=0,
                cached_input=0,
            )
        )
        self.assertTrue(
            self._record(
                workspace="ws-year",
                member="bot-year",
                thread="t-year",
                event_id="jan1",
                occurred_at=datetime(2027, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc),
                input_tokens=7,
                output_tokens=0,
                cached_input=0,
            )
        )
        year_reader = self.ledger.bind_reader(
            workspace="ws-year",
            member="bot-year",
            current_thread="t-year",
            visible_threads=lambda: ["t-year"],
            clock=lambda: datetime(2027, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(year_reader(scope="bot", period="today")["totals"]["input"], 7)
        self.assertEqual(year_reader(scope="bot", period="month")["totals"]["input"], 7)

        # Default clock works without error on empty member
        default_clock_reader = self.ledger.bind_reader(
            workspace="ws-empty-clock",
            member="bot-empty",
            current_thread="t-empty",
            visible_threads=lambda: ["t-empty"],
        )
        empty_snap = default_clock_reader(scope="bot", period="today", thread="this")
        self.assertEqual(empty_snap["totals"]["turns"], 0)
        self.assertEqual(empty_snap["timeZone"], "UTC")

    def test_isolation_and_thread_visibility_permissions(self):
        t0 = datetime(2026, 12, 15, 8, 0, 0, tzinfo=timezone.utc)
        rows = [
            ("ws-a", "m-1", "t-1", "e1", 10),
            ("ws-a", "m-1", "t-2", "e2", 20),
            ("ws-a", "m-1", "t-secret", "e3", 40),
            ("ws-a", "m-2", "t-1", "e4", 80),
            ("ws-b", "m-1", "t-1", "e5", 160),
        ]
        for ws, mem, th, eid, tok in rows:
            self.assertTrue(
                self._record(
                    workspace=ws,
                    member=mem,
                    thread=th,
                    event_id=eid,
                    occurred_at=t0,
                    input_tokens=tok,
                    output_tokens=0,
                    cached_input=0,
                )
            )

        visible = ["t-1", "t-2"]
        clock_mock = Mock(return_value=datetime(2026, 12, 15, 9, 0, 0, tzinfo=timezone.utc))
        ctx_mock = Mock(return_value={"contextTokens": 50, "contextWindow": 200})
        reader = self.ledger.bind_reader(
            workspace="ws-a",
            member="m-1",
            current_thread="t-1",
            visible_threads=lambda: list(visible),
            clock=clock_mock,
            context=ctx_mock,
        )

        # Omitting thread returns "visible" across visible threads only
        vis_res = reader(scope="bot", period="today")
        self.assertEqual(vis_res["thread"], "visible")
        self.assertEqual(vis_res["totals"]["turns"], 2)
        self.assertEqual(vis_res["totals"]["input"], 30)
        ctx_mock.assert_called_once_with(frozenset({"t-1", "t-2"}))

        # thread="this" narrows strictly to current_thread
        ctx_mock.reset_mock()
        this_res = reader(scope="bot", period="today", thread="this")
        self.assertEqual(this_res["thread"], "this")
        self.assertEqual(this_res["totals"]["turns"], 1)
        self.assertEqual(this_res["totals"]["input"], 10)
        ctx_mock.assert_called_once_with(frozenset({"t-1"}))

        # Revoke current_thread visibility -> PermissionError before touching clock/context
        visible[:] = ["t-2"]
        clock_mock.reset_mock()
        ctx_mock.reset_mock()
        with self.assertRaises(PermissionError):
            reader(scope="bot", period="today", thread="this")
        clock_mock.assert_not_called()
        ctx_mock.assert_not_called()

        # Visible query still succeeds for remaining visible thread
        after_revoke = reader(scope="bot", period="today")
        self.assertEqual(after_revoke["totals"]["turns"], 1)
        self.assertEqual(after_revoke["totals"]["input"], 20)

        # Empty visible set -> zero totals, context skipped, thread="this" denied
        visible[:] = []
        ctx_mock.reset_mock()
        empty_vis = reader(scope="bot", period="today")
        self.assertEqual(empty_vis["totals"]["turns"], 0)
        self.assertEqual(empty_vis["totals"]["input"], 0)
        self.assertIsNone(empty_vis["context"])
        ctx_mock.assert_not_called()
        with self.assertRaises(PermissionError):
            reader(scope="bot", period="today", thread="this")

        # current_thread=None allows visible but rejects thread="this"
        no_current = self.ledger.bind_reader(
            workspace="ws-a",
            member="m-1",
            current_thread=None,
            visible_threads=lambda: ["t-1"],
            clock=clock_mock,
        )
        self.assertEqual(no_current(scope="bot")["totals"]["input"], 10)
        with self.assertRaises(PermissionError):
            no_current(scope="bot", thread="this")

    def test_reader_callbacks_and_context_validation(self):
        # Invalid bind_reader arguments
        for kwargs in (
            {"workspace": ""},
            {"member": " "},
            {"current_thread": ""},
            {"current_thread": 123},
            {"visible_threads": ["t-1"]},
            {"clock": "not-callable"},
            {"context": {"contextTokens": 1}},
        ):
            base = {
                "workspace": "ws-a",
                "member": "m-1",
                "current_thread": "t-1",
                "visible_threads": lambda: ["t-1"],
                "clock": lambda: datetime(2026, 12, 15, 9, 0, 0, tzinfo=timezone.utc),
                "context": None,
            }
            base.update(kwargs)
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                self.ledger.bind_reader(**base)

        # Direct read() rejects invalid query values
        reader = self.ledger.bind_reader(
            workspace="ws-a",
            member="m-1",
            current_thread="t-1",
            visible_threads=lambda: ["t-1"],
            clock=lambda: datetime(2026, 12, 15, 9, 0, 0, tzinfo=timezone.utc),
        )
        for bad_q in (
            {"scope": "subscription"},
            {"scope": None},
            {"scope": "bot", "period": "week"},
            {"scope": "bot", "period": False},
            {"scope": "bot", "thread": "visible"},
            {"scope": "bot", "thread": "other"},
            {"scope": "bot", "thread": False},
        ):
            with self.subTest(bad_q=bad_q), self.assertRaises(ValueError):
                reader(**bad_q)

        # Bad visible_threads() return types
        for bad_vis in ("t-1", b"t-1", bytearray(b"t-1"), {"t-1": True}, None, 42, [""], [123]):
            bad_reader = self.ledger.bind_reader(
                workspace="ws-a",
                member="m-1",
                current_thread="t-1",
                visible_threads=lambda v=bad_vis: v,
                clock=lambda: datetime(2026, 12, 15, 9, 0, 0, tzinfo=timezone.utc),
            )
            with self.subTest(bad_vis=bad_vis), self.assertRaises(ValueError):
                bad_reader(scope="bot")

        # Bad clock() return values
        for bad_now in (datetime(2026, 12, 15, 9, 0, 0), "2026-12-15T09:00:00Z", None):
            bad_clock_reader = self.ledger.bind_reader(
                workspace="ws-a",
                member="m-1",
                current_thread="t-1",
                visible_threads=lambda: ["t-1"],
                clock=lambda v=bad_now: v,
            )
            with self.subTest(bad_now=bad_now), self.assertRaises(ValueError):
                bad_clock_reader(scope="bot")

        # Valid context variants: None, {}, single key, both keys
        for raw_ctx, expected_ctx in (
            (None, None),
            ({}, None),
            ({"contextTokens": 50}, {"contextTokens": 50}),
            ({"contextTokens": 50, "contextWindow": 200}, {"contextTokens": 50, "contextWindow": 200}),
        ):
            ctx_reader = self.ledger.bind_reader(
                workspace="ws-a",
                member="m-1",
                current_thread="t-1",
                visible_threads=lambda: ["t-1"],
                clock=lambda: datetime(2026, 12, 15, 9, 0, 0, tzinfo=timezone.utc),
                context=lambda sel, v=raw_ctx: v,
            )
            with self.subTest(raw_ctx=raw_ctx):
                self.assertEqual(ctx_reader(scope="bot")["context"], expected_ctx)

        # Invalid context payloads
        for bad_ctx in (
            [],
            "50/200",
            {"contextTokens": 50, "unknown": 1},
            {"contextTokens": True},
            {"contextTokens": -1},
            {"contextTokens": None},
            {"contextWindow": 1.5},
            {"contextWindow": MAX_TOKENS + 1},
        ):
            bad_ctx_reader = self.ledger.bind_reader(
                workspace="ws-a",
                member="m-1",
                current_thread="t-1",
                visible_threads=lambda: ["t-1"],
                clock=lambda: datetime(2026, 12, 15, 9, 0, 0, tzinfo=timezone.utc),
                context=lambda sel, v=bad_ctx: v,
            )
            with self.subTest(bad_ctx=bad_ctx), self.assertRaises(ValueError):
                bad_ctx_reader(scope="bot")

    def test_end_to_end_usage63_ledger_and_quota62_separation(self):
        # Record synthetic member usage across two threads
        t_today = datetime(2027, 1, 15, 7, 30, 0, tzinfo=timezone.utc)
        t_month = datetime(2027, 1, 2, 12, 0, 0, tzinfo=timezone.utc)
        self.assertTrue(
            self._record(
                workspace="ws-prod",
                member="member-a",
                thread="th-1",
                event_id="e-today",
                occurred_at=t_today,
                input_tokens=20,
                output_tokens=6,
                cached_input=4,
            )
        )
        self.assertTrue(
            self._record(
                workspace="ws-prod",
                member="member-a",
                thread="th-2",
                event_id="e-month",
                occurred_at=t_month,
                input_tokens=100,
                output_tokens=40,
                cached_input=20,
                cost_usd=0.5,
            )
        )

        # Subscription source for quota62: account one exhausted (100%), account two ok (30%)
        sub_rows = [_quota_row("one", 10, 100), _quota_row("two", 30)]
        sub_reader = Mock(return_value={"accounts": sub_rows})
        bot_reader_impl = self.ledger.bind_reader(
            workspace="ws-prod",
            member="member-a",
            current_thread="th-1",
            visible_threads=lambda: ["th-1", "th-2"],
            clock=lambda: datetime(2027, 1, 15, 8, 0, 0, tzinfo=timezone.utc),
            context=lambda sel: (
                {"contextTokens": 50, "contextWindow": 200} if sel == frozenset({"th-1"}) else None
            ),
        )
        bot_reader = Mock(side_effect=bot_reader_impl)

        # 1) quota62 uses usage63 with scope="subscription" and never touches bot ledger
        delivered = []
        reg = ProviderRegistry()
        for pid in ("a", "b"):
            reg.add(pid, base_url="http://127.0.0.1:1/v1", model=pid)
        run_job = subscription_executor(
            reg,
            Path(mkdtemp()) / "steps62",
            lambda *, scope: usage_limits({"scope": scope}, subscription=sub_reader, bot=bot_reader),
            {"a": ("engine", "one"), "b": ("engine", "two")},
            lambda j: (["a", "b"], "hi", "dest"),
            lambda j, v, r: delivered.append(r) is None,
            clock=lambda: 1800000000,
        )
        with patch(
            "providers29._call_chat_endpoint",
            return_value=(200, None, '{"choices":[{"message":{"content":"ok"}}]}', []),
        ):
            self.assertTrue(run_job("job-1", 1))
        self.assertEqual(delivered[-1]["provider_id"], "b")
        sub_reader.assert_called_once_with(scope="subscription")
        bot_reader.assert_not_called()

        # 2) usage63 bot queries hit UsageLedger and never touch subscription reader
        sub_reader.reset_mock()
        bot_today_this = usage_limits(
            {"scope": "bot", "period": "today", "thread": "this"},
            subscription=sub_reader,
            bot=bot_reader,
        )
        self.assertEqual(bot_today_this["period"], "today")
        self.assertEqual(bot_today_this["thread"], "this")
        self.assertEqual(bot_today_this["totals"]["turns"], 1)
        self.assertEqual(bot_today_this["totals"]["barTokens"], 22)
        self.assertEqual(bot_today_this["totals"]["unpricedTurns"], 1)
        self.assertEqual(bot_today_this["context"], {"contextTokens": 50, "contextWindow": 200})

        bot_month_vis = usage_limits(
            {"scope": "bot", "period": "month"},
            subscription=sub_reader,
            bot=bot_reader,
        )
        self.assertEqual(bot_month_vis["period"], "month")
        self.assertEqual(bot_month_vis["thread"], "visible")
        self.assertEqual(bot_month_vis["totals"]["turns"], 2)
        self.assertEqual(bot_month_vis["totals"]["input"], 120)
        self.assertEqual(bot_month_vis["totals"]["costUsd"], 0.5)
        self.assertEqual(bot_month_vis["totals"]["unpricedTurns"], 1)
        self.assertIsNone(bot_month_vis["context"])
        sub_reader.assert_not_called()

        # 3) Untrusted caller cannot override host-bound workspace/member/thread via usage63
        bot_reader.reset_mock()
        for forbidden in (
            {"scope": "bot", "workspace": "ws-other"},
            {"scope": "bot", "member": "member-b"},
            {"scope": "bot", "thread": "th-2"},
            {"scope": "bot", "thread": "visible"},
            {"scope": "subscription", "period": "today"},
        ):
            with self.subTest(forbidden=forbidden), self.assertRaises(ValueError):
                usage_limits(forbidden, subscription=sub_reader, bot=bot_reader)
        sub_reader.assert_not_called()
        bot_reader.assert_not_called()


if __name__ == "__main__":
    unittest.main()
