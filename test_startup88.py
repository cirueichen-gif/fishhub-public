from unittest import TestCase
from unittest.mock import patch
import threading
import sqlite3

import test_inbox_host86 as base
from worker53 import run_once
from settle87 import settle
from startup88 import recovered_daemon


class StartupTests(TestCase):
    def setUp(self):
        self.t = t = base.HostTests()
        t.setUp()
        self.addCleanup(t.doCleanups)
        self.path = base.TempWorkspaceMixin().init_team_workspace(t.root/"hub.db","east")
        self.h = base.Hub(str(self.path), {"w": lambda _:True})
        self.db = self.h.db
        self.addCleanup(self.db.close)
        base.Tasks(self.h).add("first","first task")
        base.Tasks(self.h).add("second","second task",["first"])
        self.cfg = dict(t.cfg, worker="w", hub_path=self.path, authenticate=lambda _:None,
                        notification_store=t.root/"notify.db", all_stopped=lambda _:True)

    def interrupt(self, commit=True, busy=False):
        deliver = base.Inbox.deliver if commit else lambda *a: None
        with patch.object(base.Inbox,"lookup",return_value=None), patch.object(base.Inbox,"deliver",deliver):
            worker = base.bind_inbox_worker(**self.t.cfg)
            if busy:
                self.assertTrue(self.h.claim("first","w"))
                with self.assertRaises(base.base.Uncertain):
                    worker("first",1)
            else:
                self.assertEqual(run_once(self.h,"w",worker,isolate=True),("first","unknown"))

    def boot(self, **kwargs):
        return recovered_daemon(**dict(self.cfg,**kwargs))

    def states(self):
        return dict(self.db.execute("SELECT id,state FROM jobs"))

    def test_dependency(self):
        self.interrupt()
        self.boot()
        self.assertEqual(self.states(),dict(first="done",second="ready"))
        done = threading.Event()
        step = base.Hub.step
        def observe(h,job,*args):
            result = step(h,job,*args)
            if job=="second":
                done.set()
            return result
        with patch.object(base.Hub,"step",observe), self.boot() as daemon:
            self.assertTrue(done.wait(5))
        self.assertFalse(daemon.background_errors)
        self.assertEqual(self.states(),dict(first="done",second="done"))
        self.assertEqual(len(self.t.t.calls),2)
        self.assertEqual(self.t.t.totals()["turns"],1)
        self.assertEqual(self.db.execute("SELECT actor,version,body FROM outputs WHERE job='first'").fetchall(),
                         [("w",1,"worker result")])

    def test_no_ticket(self):
        self.interrupt(False)
        self.boot()
        self.boot()
        self.assertEqual(self.states(),dict(first="unknown",second="ready"))
        self.assertEqual(self.t.t.totals()["turns"],0)
        self.assertEqual(len(self.t.t.calls),1)

    def test_busy_finished_step(self):
        self.interrupt(busy=True)
        base.bind_inbox_worker(**self.t.cfg)
        self.assertTrue(settle("first",**{k:self.cfg[k] for k in
            ("workspace","steps","journal","inbox","ledger","resolve","route")}))
        self.boot(resolve=lambda _: ([], "changed", "alice","alice","chat"))
        self.assertEqual(self.states()["first"],"busy")
        self.boot()
        self.assertEqual(self.states()["first"],"done")
        self.assertEqual(self.db.execute("SELECT count(*) FROM outputs").fetchone(),(1,))

    def test_guards(self):
        self.interrupt()
        with self.assertRaises(RuntimeError):
            self.boot(all_stopped=lambda _:1)
        west = base.TempWorkspaceMixin().init_team_workspace(self.t.root/"west.db","west")
        with self.assertRaises(ValueError):
            self.boot(hub_path=west)
        self.boot(worker="other")
        self.boot(recipients=["bob"])
        self.boot(route=lambda _:"bob")
        self.assertEqual(self.states()["first"],"unknown")
        self.db.execute("UPDATE jobs SET version=2 WHERE id='first'")
        self.boot()
        self.assertEqual(self.states()["first"],"unknown")
        self.db.execute("UPDATE jobs SET version=1 WHERE id='first'")
        self.db.execute("UPDATE audit SET actor='other' WHERE action='ready>busy'")
        self.boot()
        self.assertEqual(self.states()["first"],"unknown")

    def test_rollback(self):
        self.interrupt()
        self.db.execute("""CREATE TRIGGER fail BEFORE INSERT ON outputs
                        BEGIN SELECT RAISE(ABORT,'test'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.boot()
        self.assertEqual(self.states()["first"],"unknown")
        self.assertEqual(self.db.execute("SELECT count(*) FROM audit WHERE action='unknown>done'").fetchone(),(0,))
