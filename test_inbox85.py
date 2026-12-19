import sqlite3
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import mkdtemp
from unittest.mock import patch
import test_usage_host82 as base
from inbox85 import Inbox

T = "a"*32
R = {"reply":"hello"}


class InboxTests(unittest.TestCase):
    def setUp(self):
        self.path = Path(mkdtemp())/"inbox.db"
        self.a = Inbox(self.path,"east","dest")

    def test_isolation(self):
        self.a.deliver("j",1,R,T)
        for b in (Inbox(self.path,"east","other"), Inbox(self.path,"west","dest"),
                  Inbox(self.path.with_name("b.db"),"east","dest")):
            self.assertIsNone(b.read("j"))
            self.assertIsNone(b.lookup(b.workspace,"j",T))
        self.assertIsNone(self.a.lookup("west","j",T))
        self.assertIsNone(self.a.lookup("east","j","b"*32))
        self.assertIsNone(self.a.lookup("east","other",T))
        Inbox(self.path,"west","dest").deliver("j",1,{"reply":"west"},"b"*32)
        self.assertEqual(Inbox(self.path,"east","dest").read("j"),"hello")
        self.assertEqual(self.a.lookup("east","j",T),T)

    def test_replay(self):
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda v:self.a.deliver("j",1,R,T),range(1,9)))
        for box,r,t in [(self.a,R,"b"*32),(self.a,{"reply":"changed"},T),
                        (Inbox(self.path,"east","other"),R,T)]:
            with self.assertRaises(ValueError):
                box.deliver("j",1,r,t)
        with self.assertRaises(sqlite3.IntegrityError):
            self.a.deliver("other",2,R,T)
        self.assertEqual(self.a.read("j"),"hello")
        self.assertIsNone(self.a.read("other"))
        # A redo is a distinct attempt with its own row and ticket.
        T2 = "c"*32
        self.a.deliver("j",2,{"reply":"second"},T2)
        self.assertEqual(self.a.read("j"),"second")
        self.assertEqual(self.a.read("j",1),"hello")
        self.assertEqual(self.a.read("j",2),"second")
        self.assertEqual(self.a.lookup("east","j@v2",T2),T2)
        with self.assertRaises(ValueError):
            self.a.deliver("j",2,{"reply":"third"},T)

    def test_validation(self):
        with self.assertRaises(ValueError):
            Inbox(":memory:","east","dest")
        for body,t in [(" ",T),("ok","bad")]:
            with self.assertRaises(ValueError):
                self.a.deliver("j",1,{"reply":body},t)
        self.assertIsNone(self.a.read("j"))

    def test_worker(self):
        t = base.MeteredTests()
        t.setUp()
        self.addCleanup(t.doCleanups)
        def bind(reg,steps,quota,bindings,resolve,send,*,workspace,**kw):
            return box.bind(reg,steps,quota,bindings,resolve,journal=t.root/"j.db",**kw)
        with patch.object(base,"bind_metered_worker",bind):
            box = Inbox(self.path,"east","other")
            with self.assertRaises(ValueError):
                t.worker()("job",1)
            self.assertFalse(t.calls)
            box = self.a
            self.assertTrue(t.worker()("job",1))
            self.assertTrue(t.worker()("job",2))
            self.assertEqual(self.a.read("job"),"ok")
            self.assertEqual(self.a.read("job",1),"ok")
            self.assertEqual(self.a.read("job",2),"ok")
            self.assertEqual((len(t.calls),t.totals()["turns"]),(2,2))
