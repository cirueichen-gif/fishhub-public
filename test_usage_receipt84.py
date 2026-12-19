import unittest
from unittest.mock import patch
import test_usage_host82 as base
from usage_receipt84 import bind_receipted_worker, ReceiptJournal
from steps51 import Uncertain


class ReceiptTests(unittest.TestCase):
    totals = base.MeteredTests.totals

    def setUp(self):
        base.MeteredTests.setUp(self)
        self.acks = {}
        self.halt = False
        self.save = True
        self.lookup = lambda w, j, t: self.acks.get((w, j))

    def worker(self, ws="east", ledger=None):
        def bind(reg, steps, quota, bindings, resolve, send, **kwargs):
            def deliver(j, v, receipt, ticket):
                send(j, v, receipt)
                if self.save:
                    self.acks[ws, j] = ticket
                if self.halt:
                    raise OSError("private")
            return bind_receipted_worker(reg, steps, quota, bindings, resolve, deliver,
                lookup=self.lookup, journal=self.root / "journal.db", **kwargs)
        with patch.object(base, "bind_metered_worker", bind):
            return base.MeteredTests.worker(self, ws, ledger)

    def interrupt(self):
        self.halt = True
        with self.assertRaises(Uncertain):
            self.worker()("job", 1)
        self.assertEqual(self.totals()["turns"], 0)

    def test_restart(self):
        self.interrupt()
        self.worker("west")
        self.assertEqual(self.totals()["turns"], 0)
        self.owner = ("bob", "other")
        self.worker()
        self.owner = ("alice", "chat")
        with self.assertRaises(Uncertain):
            self.worker()("job", 1)
        self.assertEqual((len(self.sent), len(self.calls)), (1, 1))
        self.assertEqual(self.totals()["input"], 13)
        self.assertEqual(self.totals()["turns"], 1)
        self.assertEqual(self.totals("west")["turns"], 0)

    def test_missing(self):
        self.save = False
        with self.assertRaises(Uncertain):
            self.worker()("job", 1)
        self.worker()
        self.assertEqual(self.totals()["turns"], 0)

    def test_mismatch(self):
        self.interrupt()
        for value in (True, "wrong"):
            self.acks["east", "job"] = value
            with self.assertRaises(Uncertain):
                self.worker()
            self.assertEqual(self.totals()["turns"], 0)

    def test_ticket_scope(self):
        for ws in ("east", "west"):
            self.assertTrue(self.worker(ws)("job", 1))
            self.assertEqual(self.totals(ws)["turns"], 1)
        self.assertNotEqual(*self.acks.values())

    def test_no_stage_no_send(self):
        with patch.object(ReceiptJournal, "stage", side_effect=OSError):
            with self.assertRaises(Uncertain):
                self.worker()("job", 1)
        self.assertEqual(self.sent, [])

    def test_lookup_error(self):
        self.interrupt()
        self.lookup = lambda *a: 1/0
        with self.assertRaises(Uncertain):
            self.worker()
        self.assertEqual(self.totals()["turns"], 0)
