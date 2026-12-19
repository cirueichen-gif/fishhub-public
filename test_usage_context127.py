"""Step 127: cumulative usage and current context are reported apart."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from unittest import TestCase

from admin91 import admin_snapshot
from test_daemon_host75 import Hub, TempWorkspaceMixin
from usage_context127 import MAX_CONTEXT_ITEMS, current_context, largest_contexts
from usage_ledger63 import UsageLedger

NOW = datetime(2026, 12, 17, 6, 0, 0, tzinfo=timezone.utc)
YESTERDAY = NOW - timedelta(days=1)
SECRET = "password=topSecretPassword99"


class ReaderTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="usage127_"))
        self.path = self.root / "usage.db"
        self.ledger = UsageLedger(self.path)
        self.n = 0

    def _turn(self, thread, prompt, output, cached=0, when=NOW, member="miki"):
        self.n += 1
        self.ledger.record(workspace="home", member=member, thread=thread,
                           event_id="e%d" % self.n, occurred_at=when,
                           input_tokens=prompt, output_tokens=output, cached_input=cached)

    def _reader(self, current="room", visible=("room", "side")):
        return self.ledger.bind_reader(workspace="home", member="miki",
                                       current_thread=current,
                                       visible_threads=lambda: list(visible),
                                       clock=lambda: NOW)

    def test_growing_thread_shows_in_current_context_not_only_totals(self):
        # Ten rounds where the prompt keeps growing: totals add up, current shows the size now.
        for n in range(10):
            self._turn("room", prompt=1000 * (n + 1), output=200, cached=500 * n)
        self._turn("side", prompt=50, output=10)
        out = self._reader()(scope="bot", period="today", thread="this")
        self.assertEqual(out["totals"]["turns"], 10)
        self.assertEqual(out["totals"]["input"], sum(1000 * (n + 1) for n in range(10)))
        self.assertEqual(out["currentContext"], {
            "occurredAt": out["currentContext"]["occurredAt"],
            "promptTokens": 10000, "cachedPromptTokens": 4500, "outputTokens": 200})
        self.assertIsNone(out["context"])  # host-supplied only, unchanged

    def test_current_context_ignores_the_period(self):
        self._turn("room", prompt=7000, output=300, when=YESTERDAY)
        out = self._reader()(scope="bot", period="today", thread="this")
        self.assertEqual(out["totals"]["turns"], 0)
        self.assertEqual(out["currentContext"]["promptTokens"], 7000)

    def test_latest_turn_wins_on_equal_times(self):
        self._turn("room", prompt=10, output=1)
        self._turn("room", prompt=20, output=2)
        self.assertEqual(current_context(self.path, "home", "miki", "room")["promptTokens"], 20)

    def test_scope_and_visibility(self):
        self._turn("room", prompt=10, output=1)
        self._turn("room", prompt=99, output=9, member="other")
        visible = self._reader()(scope="bot", period="today")
        self.assertEqual(visible["currentContext"]["promptTokens"], 10)
        hidden = self._reader(visible=("side",))(scope="bot", period="today")
        self.assertIsNone(hidden["currentContext"])
        nothing = self._reader(current=None)(scope="bot", period="today")
        self.assertIsNone(nothing["currentContext"])
        self.assertIsNone(self._reader(current="side")(scope="bot")["currentContext"])

    def test_host_context_still_independent(self):
        self._turn("room", prompt=10, output=1)
        read = self.ledger.bind_reader(workspace="home", member="miki", current_thread="room",
                                       visible_threads=lambda: ["room"], clock=lambda: NOW,
                                       context=lambda sel: {"contextWindow": 200000})
        out = read(scope="bot", thread="this")
        self.assertEqual(out["context"], {"contextWindow": 200000})
        self.assertEqual(out["currentContext"]["promptTokens"], 10)

    def test_largest_contexts_order_and_limit(self):
        for n in range(MAX_CONTEXT_ITEMS + 5):
            self._turn("t%02d" % n, prompt=n * 10, output=1)
        self._turn("t03", prompt=5, output=1)  # newer, smaller turn replaces the old one
        with sqlite3.connect(self.path) as db:
            items, total = largest_contexts(db, "home")
            with self.assertRaises(ValueError):
                largest_contexts(db, "home", limit=0)
        self.assertEqual(total, MAX_CONTEXT_ITEMS + 5)
        self.assertEqual(len(items), MAX_CONTEXT_ITEMS)
        prompts = [item["promptTokens"] for item in items]
        self.assertEqual(prompts, sorted(prompts, reverse=True))
        self.assertEqual(items[0]["thread"], "t24")
        self.assertNotIn("t03", [item["thread"] for item in items])


class AdminTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="usage127_admin_"))
        self.hub = TempWorkspaceMixin().init_team_workspace(self.root / "hub.db", "home")
        hub = Hub(str(self.hub), {"w": lambda _: True})
        self.addCleanup(hub.db.close)
        self.ledger_path = self.root / "usage.db"
        ledger = UsageLedger(self.ledger_path)
        ledger.record(workspace="home", member="miki-cloud", thread="room", event_id="a",
                      occurred_at=YESTERDAY, input_tokens=90000, output_tokens=800,
                      cached_input=80000)
        ledger.record(workspace="home", member="miki-local", thread=SECRET, event_id="b",
                      occurred_at=NOW, input_tokens=1200, output_tokens=100)
        ledger.record(workspace="away", member="x", thread="room", event_id="c",
                      occurred_at=NOW, input_tokens=999999, output_tokens=1)

    def test_snapshot_lists_contexts_apart_from_today_totals(self):
        snap = admin_snapshot(hub_path=self.hub, ledger_path=self.ledger_path,
                              workspace="home", clock=lambda: NOW.timestamp())
        usage = snap["usage"]
        self.assertEqual(usage["totals"]["input"], 1200)  # today only
        contexts = usage["currentContexts"]
        self.assertEqual((contexts["total"], contexts["truncated"]), (2, False))
        self.assertEqual([(c["member"], c["promptTokens"], c["cachedPromptTokens"])
                          for c in contexts["items"]],
                         [("miki-cloud", 90000, 80000), ("miki-local", 1200, 0)])
        self.assertNotIn("topSecretPassword99", str(snap))
