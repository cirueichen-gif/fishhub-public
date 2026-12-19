import unittest
from threading import Event
from pathlib import Path
from tempfile import mkdtemp
from core import Hub
from tasks import Tasks
from service54 import serve
from worker53 import run_once

class Faults(unittest.TestCase):
    def open(self,path=":memory:"):
        h=Hub(path,{"a":lambda j:True})
        self.addCleanup(h.db.close)
        return h

    def test_interrupt(self):
        path=Path(mkdtemp())/"a.db"
        h=self.open(path)
        Tasks(h).add("x","x")
        def cancel(*args): raise KeyboardInterrupt
        with self.assertRaises(KeyboardInterrupt):
            serve(h,"a",cancel,Event(),isolate=True)
        h.db.close()
        h=self.open(path)
        self.assertEqual(Tasks(h).listing()[0]["state"],"unknown")
        self.assertIsNone(run_once(h,"a",self.fail))
        self.assertEqual(Tasks(self.open(path.with_name("b.db"))).listing(),[])

    def test_failure(self):
        h=self.open()
        t=Tasks(h)
        t.add("x","x")
        t.add("y","y",["x"])
        t.add("z","z")
        seen=[]
        stop=Event()
        class Guard(Event):
            def wait(self,interval): self.set()
        stop=Guard()
        def work(j,v):
            seen.append(j)
            if j=="x": raise ValueError("private detail")
            stop.set()
            return True
        self.assertEqual(serve(h,"a",work,stop,isolate=True),2)
        self.assertEqual(seen,["x","z"])
        self.assertEqual([r["state"] for r in t.listing()],["unknown","ready","done"])
        self.assertNotIn("private detail",str(t.listing())+str(t.history("x")))

    def test_stop(self):
        h=self.open()
        Tasks(h).add("x","x")
        class Guard(Event):
            checks=0
            def is_set(self):
                self.checks+=1
                return self.checks>1
        self.assertEqual(serve(h,"a",lambda *_:True,Guard()),0)
        self.assertEqual(Tasks(h).listing()[0]["state"],"ready")

    def test_lost(self):
        h=self.open()
        Tasks(h).add("x","x")
        def lose(*args):
            h.step=lambda *args:False
            raise ValueError()
        with self.assertRaisesRegex(RuntimeError,"lost claim"):
            run_once(h,"a",lose,isolate=True)
