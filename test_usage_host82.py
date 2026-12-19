import unittest
from datetime import datetime, timezone
from pathlib import Path
from tempfile import mkdtemp
from unittest.mock import Mock

from test_live_model74 import NOW_EPOCH, SAMPLE_TSV_EXHAUSTED
from live_model74 import AgyQuotaReader, LocalAgyLoopbackServer
from providers29 import ProviderRegistry
from steps51 import Uncertain
from usage_ledger63 import UsageLedger
from usage_host82 import bind_metered_worker


class MeteredTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="meter82_"))
        self.calls = []
        self.sent = []
        self.owner = ("alice", "chat")
        self.now = NOW_EPOCH
        self.confirm = True

        def runner(model, messages):
            self.calls.append(model)
            return {"reply": "ok", "usage": {"input_tokens": 13, "output_tokens": 4,
                                             "cache_read_input_tokens": 3}}

        server = LocalAgyLoopbackServer(runner=runner)
        server.start()
        self.addCleanup(server.close)
        self.reg = ProviderRegistry()
        self.reg.add("hydrogen", base_url=server.base_url, model="gemini-4-hydrogen-high", priority=1)

    def worker(self, ws="east", ledger=None):
        def deliver(j, v, receipt):
            self.sent.append((j, v))
            receipt.clear()
            return self.confirm

        clock = lambda: self.now
        quota = AgyQuotaReader("agy.exe", clock=clock, runner=lambda cmd, cwd: SAMPLE_TSV_EXHAUSTED)
        return bind_metered_worker(
            self.reg, self.root / (ws + ".steps"), quota,
            {"hydrogen": ("agy-hydrogen", "local")},
            lambda j: (["hydrogen"], "hello", "dest", *self.owner), deliver,
            workspace=ws, ledger=ledger or UsageLedger(self.root / "shared.db"), clock=clock)

    def totals(self, ws="east", member="alice", thread="chat", db="shared.db"):
        read = UsageLedger(self.root / db).bind_reader(
            workspace=ws, member=member, current_thread=thread, visible_threads=lambda: [thread],
            clock=lambda: datetime.fromtimestamp(self.now, timezone.utc))
        return read(scope="bot", thread="this")["totals"]

    def test_restart_and_scope(self):
        self.assertTrue(self.worker()("job", 1))
        self.now += 10
        # Repeating the same attempt stays idempotent.
        self.assertTrue(self.worker()("job", 1))
        self.assertEqual((len(self.calls), self.sent), (1, [("job", 1)]))
        t = self.totals()
        self.assertEqual((t["turns"], t["input"], t["output"], t["barTokens"]), (1, 13, 4, 14))
        self.assertEqual(t["unpricedTurns"], 1)
        for args in (dict(ws="west"), dict(member="hydrogen"), dict(thread="job"), dict(db="other.db")):
            self.assertEqual(self.totals(**args)["turns"], 0)
        self.assertTrue(self.worker("west")("job", 1))
        self.assertEqual(self.totals("west")["turns"], 1)
        self.assertEqual(self.totals()["turns"], 1)
        # A redo is a new attempt and must run and account separately.
        self.assertTrue(self.worker()("job", 2))
        self.assertEqual((len(self.calls), self.sent),
                         (3, [("job", 1), ("job", 1), ("job", 2)]))
        self.assertEqual(self.totals()["turns"], 2)

    def test_changed_owner(self):
        run = self.worker()
        run("job", 1)
        for self.owner in (("bob", "chat"), ("alice", "other"), ("", "chat")):
            with self.assertRaises(ValueError):
                run("job", 1)
        self.assertEqual(len(self.calls), 1)

    def test_unconfirmed(self):
        self.confirm = 1
        with self.assertRaises(Uncertain):
            self.worker()("job", 1)
        self.assertEqual(self.totals()["turns"], 0)

    def test_accounting_failure_blocks_replay(self):
        broken = Mock()
        broken.record.side_effect = OSError("private detail")
        with self.assertRaisesRegex(Uncertain, "reconciliation"):
            self.worker(ledger=broken)("job", 1)
        with self.assertRaises(Uncertain):
            self.worker()("job", 1)
        self.assertEqual(self.sent, [("job", 1)])
        self.assertEqual(self.totals()["turns"], 0)
