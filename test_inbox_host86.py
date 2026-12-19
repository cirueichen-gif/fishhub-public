from contextlib import closing
import sqlite3
import threading
from unittest.mock import patch
import unittest

import test_usage_host82 as base
from test_daemon_host75 import TempWorkspaceMixin, Hub, Tasks
from inbox85 import Inbox
from inbox_host86 import bind_inbox_worker, inbox_daemon


class HostTests(unittest.TestCase):
    def setUp(self):
        self.t = t = base.MeteredTests()
        t.setUp()
        self.addCleanup(t.doCleanups)
        self.root = r = t.root
        self.jobs = {"first": "alice", "second": "bob"}
        self.cfg = dict(registry=t.reg, steps=r/"east.steps",
                        quota=base.AgyQuotaReader("agy.exe", clock=lambda: t.now,
                            runner=lambda cmd, cwd: base.SAMPLE_TSV_EXHAUSTED),
                        bindings={"hydrogen": ("agy-hydrogen", "local")},
                        resolve=lambda j: (["hydrogen"], "hello", self.jobs[j], self.jobs[j], "chat"),
                        route=self.jobs.__getitem__, recipients=["alice","bob"],
                        workspace="east", journal=r/"journal.db", inbox=r/"inbox.db",
                        ledger=base.UsageLedger(r/"shared.db"), clock=lambda: t.now)

    def daemon(self):
        return inbox_daemon(**self.cfg, worker="w", hub_path=self.root/"hub.db",
                            notification_store=self.root/"notify.db", authenticate=lambda _: None)

    def test_policy(self):
        for names in ([], ["alice","alice"], "alice", ["alice"," "]):
            with self.assertRaises(ValueError):
                bind_inbox_worker(**dict(self.cfg, recipients=names))
        with self.assertRaises(ValueError):
            bind_inbox_worker(**dict(self.cfg, resolve=None))
        for dest in ("bob", "other"):
            w = bind_inbox_worker(**dict(self.cfg, route=lambda j: dest))
            with self.assertRaises(ValueError):
                w("first", 1)
        self.assertEqual(self.t.calls, [])

    def test_recovery(self):
        with patch.object(Inbox, "lookup", return_value=None):
            w = bind_inbox_worker(**self.cfg)
            for job in self.jobs:
                with self.assertRaises(base.Uncertain):
                    w(job, 1)
        self.assertEqual(len(self.t.calls), 2)
        for name in self.jobs.values():
            self.assertEqual(self.t.totals(member=name)["turns"], 0)
        with patch.object(Inbox, "lookup", side_effect=OSError):
            with self.assertRaises(base.Uncertain):
                self.daemon()
        with patch.dict(self.cfg, workspace="west", steps=self.root/"west.steps"):
            self.daemon()
        for name in self.jobs.values():
            self.assertEqual(self.t.totals(member=name)["turns"], 0)
        for _ in range(2):
            self.daemon()
            for name in self.jobs.values():
                self.assertEqual(self.t.totals(member=name)["turns"], 1)
        self.assertEqual(len(self.t.calls), 2)

    def test_headless(self):
        db = TempWorkspaceMixin().init_team_workspace(self.root/"hub.db", "east")
        h = Hub(str(db), {"w":lambda _: True})
        try:
            Tasks(h).add("first", "first task")
            Tasks(h).add("second", "second task", ["first"])
        finally:
            h.db.close()
        done = threading.Event()
        step = Hub.step
        def observed(hub, job, *args, **kwargs):
            result = step(hub, job, *args, **kwargs)
            if job == "second":
                done.set()
            return result
        with patch.object(Hub, "step", observed), self.daemon() as daemon:
            self.assertTrue(done.wait(5), daemon.background_errors)
        self.assertFalse(daemon.background_errors)
        with closing(sqlite3.connect(db)) as conn:
            self.assertEqual(dict(conn.execute("SELECT id,state FROM jobs")),
                             dict.fromkeys(self.jobs, "done"))
        for name in self.jobs.values():
            box = Inbox(self.cfg["inbox"], "east", name)
            for j, to in self.jobs.items():
                self.assertEqual(box.read(j), "ok" if name == to else None)
            self.assertEqual(self.t.totals(member=name)["turns"], 1)
