import unittest
from unittest.mock import Mock, patch
import test_usage_host82 as base
from usage_ledger63 import UsageLedger
from usage_recovery83 import ConfirmedUsage, bind_recovering_worker
from steps51 import Uncertain


class RecoveryTests(unittest.TestCase):
    setUp = base.MeteredTests.setUp
    totals = base.MeteredTests.totals

    def worker(self, ws="east", ledger=None):
        def bind(*args, **kwargs):
            return bind_recovering_worker(*args, journal=self.root / "pending.db", **kwargs)
        with patch.object(base, "bind_metered_worker", bind):
            return base.MeteredTests.worker(self, ws, ledger)

    def queue(self, job="job", after=False):
        def interrupt(**event):
            if after:
                UsageLedger(self.root / "shared.db").record(**event)
            raise OSError("private detail")
        broken = Mock()
        broken.record.side_effect = interrupt
        with self.assertRaises(Uncertain):
            self.worker(ledger=broken)(job, 1)
        self.assertEqual(self.totals()["turns"], int(after))
        return broken.record.call_args.kwargs

    def test_before(self):
        e = self.queue()
        self.worker("west")
        self.assertEqual(self.totals()["turns"], 0)
        self.owner = ("bob", "other")
        self.worker()
        self.assertEqual(self.totals()["input"], 13)
        self.assertEqual(self.totals(member="bob", thread="other")["turns"], 0)
        self.owner = ("alice", "chat")
        with self.assertRaises(Uncertain):
            self.worker()("job", 1)
        self.assertEqual((len(self.calls), len(self.sent)), (1, 1))
        self.assertEqual(self.totals()["turns"], 1)
        self.assertEqual(e["workspace"], "east")

    def test_after(self):
        self.queue(after=True)
        self.worker()
        self.assertEqual(self.totals()["turns"], 1)
        self.assertEqual(self.store().recover(), 0)

    def store(self):
        return ConfirmedUsage(self.root / "pending.db", "east", UsageLedger(self.root / "shared.db"))

    def test_invalid_ack(self):
        self.queue()
        broken = Mock()
        broken.record.return_value = None
        with self.assertRaises(Uncertain):
            self.worker(ledger=broken)
        self.assertEqual(self.store().recover(), 1)

    def test_conflict(self):
        e = self.queue()
        store = self.store()
        with self.assertRaises(ValueError):
            store.record(**dict(e, member="bob"))
        with self.assertRaises(ValueError):
            store.record(**dict(e, workspace="west"))
        self.assertEqual(store.recover(), 1)

    def test_unconfirmed(self):
        self.confirm = 1
        with self.assertRaises(Uncertain):
            self.worker()("job", 1)
        self.worker()
        self.assertEqual(self.totals()["turns"], 0)
        self.assertEqual(self.store().recover(), 0)

    def test_persistent(self):
        with self.assertRaises(ValueError):
            ConfirmedUsage(":memory:", "east", Mock())
