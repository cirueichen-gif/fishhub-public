import multiprocessing as mp
import os
import tempfile
import unittest
from pathlib import Path
from core import Hub
from tasks import Tasks
from results57 import Results
from admin52 import bind
from worker53 import run_once


def open_hub(path):
    return Hub(path, {"w": lambda _: True})


def crash(path):
    h = open_hub(path)
    def write(job, version):
        if Results(h).publish(job,"w",version,"saved"):
            os._exit(17)
    run_once(h,"w",write)


def contender(path, barrier):
    h = open_hub(path)
    key = object()
    def stopped(*args):
        barrier.wait(timeout=8)
        return True
    admin = bind(h,key,review=Results(h).verifier(stopped))
    accepted = admin(key,"review",job="j",worker="w",version=1)
    h.db.close()
    raise SystemExit(0 if accepted else 3)


class Local(unittest.TestCase):
    def setup_job(self,path=":memory:",claim=True):
        h = open_hub(path)
        self.addCleanup(h.db.close)
        Tasks(h).add("j","job")
        Tasks(h).add("k","child",["j"])
        if claim:
            self.assertTrue(h.claim("j","w"))
        return h

    def test_race(self):
        path = str(Path(tempfile.mkdtemp())/"jobs.db")
        h = self.setup_job(path,False)
        ctx = mp.get_context("spawn")
        p = ctx.Process(target=crash,args=(path,))
        p.start()
        p.join(10)
        self.assertEqual(p.exitcode,17)
        self.assertFalse(h.claim("k","w"))
        barrier = ctx.Barrier(2)
        pair = [ctx.Process(target=contender,args=(path,barrier)) for _ in range(2)]
        for proc in pair:
            proc.start()
        for proc in pair:
            proc.join(12)
        self.assertCountEqual([proc.exitcode for proc in pair],[0,3])
        self.assertTrue(h.claim("k","w"))
        self.assertEqual(Results(h).read("j","w",1),"saved")

    def test_binding(self):
        d = Path(tempfile.mkdtemp())
        for a,b in [(d/"a.db",d/"b.db"),(":memory:",":memory:")]:
            h = self.setup_job(a)
            r = Results(h)
            self.assertFalse(r.publish("j","x",1,"bad"))
            self.assertFalse(r.publish("j","w",2,"bad"))
            self.assertTrue(r.publish("j","w",1,"first"))
            self.assertFalse(r.publish("j","w",1,"second"))
            self.assertEqual(r.read("j","w",1),"first")
            self.assertIsNone(r.read("j","x",1))
            self.assertIsNone(r.read("j","w",2))
            self.assertIsNone(Results(self.setup_job(b)).read("j","w",1))
            with self.assertRaises(ValueError):
                r.publish("j","w",True,"bad")

    def test_missing(self):
        h = self.setup_job()
        r = Results(h)
        key = object()
        def check(status):
            return bind(h,key,review=r.verifier(lambda *args: status))(
                key,"review",job="j",worker="w",version=1)
        self.assertFalse(check(1))
        self.assertTrue(check(True))
        self.assertEqual(h.db.execute("SELECT state FROM jobs WHERE id='j'").fetchone(),("unknown",))
        self.assertFalse(r.publish("j","w",1,"late"))
        self.assertFalse(h.claim("j","w"))
        self.assertFalse(h.claim("k","w"))
