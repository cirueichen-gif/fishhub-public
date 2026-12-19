from contextlib import closing
import sqlite3
import unittest
from unittest.mock import patch

import test_inbox_host86 as host
from inbox85 import Inbox
from inbox_host86 import bind_inbox_worker
from settle87 import settle
from steps51 import Uncertain


class Settlement(unittest.TestCase):
    def setUp(self):
        h = self.host = host.HostTests()
        h.setUp()
        self.addCleanup(h.doCleanups)
        self.args = {k:h.cfg[k] for k in
                     ("workspace","steps","journal","inbox","ledger","resolve","route")}
        with patch.object(Inbox, "lookup", return_value=None):
            with self.assertRaises(Uncertain):
                bind_inbox_worker(**h.cfg)("first", 1)

    def change(self, key, sql):
        path = self.host.root/"shared.db" if key == "ledger" else self.args[key]
        with closing(sqlite3.connect(path)) as db, db:
            db.execute(sql)

    def test_restart(self):
        self.assertFalse(settle("first", **self.args))
        worker = bind_inbox_worker(**self.host.cfg)
        for override in (dict(workspace="west"), dict(route=lambda j:"bob"),
                         dict(resolve=lambda j:([], "changed", "alice", "alice", "chat"))):
            self.assertFalse(settle("first", **dict(self.args, **override)))
        with self.assertRaises(Uncertain):
            worker("first", 1)
        self.assertTrue(settle("first", **self.args))
        self.assertFalse(settle("first", **self.args))
        self.assertTrue(worker("first", 1))
        self.assertEqual(len(self.host.t.calls), 1)
        self.assertEqual(self.host.t.totals()["turns"], 1)

    def test_mismatch(self):
        worker = bind_inbox_worker(**self.host.cfg)
        for key, table, bad, restore in [
            ("inbox","inbox85","recipient='bob'","recipient='alice'"),
            ("inbox","inbox85","ticket='x'||ticket","ticket=substr(ticket,2)"),
            ("journal","intents84","done=0","done=1"),
            ("journal","confirmed83","done=0","done=1"),
            ("ledger","fish_usage63","input=input+1","input=input-1")][::-1]:
            with self.subTest(bad=bad):
                self.change(key, "UPDATE "+table+" SET "+bad)
                self.assertFalse(settle("first", **self.args))
                with self.assertRaises(Uncertain):
                    worker("first", 1)
                if restore:
                    self.change(key, "UPDATE "+table+" SET "+restore)


    def test_invalid_ticket_types(self):
        worker = bind_inbox_worker(**self.host.cfg)
        for bad in ("NULL", "x'00'", "''", "'A' || hex(randomblob(15))"):
            with self.subTest(bad=bad):
                self.change("journal", "UPDATE intents84 SET ticket=" + bad)
                self.assertIs(settle("first", **self.args), False)
                with self.assertRaises(Uncertain):
                    worker("first", 1)
        self.assertEqual(len(self.host.t.calls), 1)
        self.assertEqual(self.host.t.totals()["turns"], 1)
