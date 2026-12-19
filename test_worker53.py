import multiprocessing as mp
import unittest
from pathlib import Path
from tempfile import mkdtemp
from contextlib import closing
from core import Hub
from tasks import Tasks
from worker53 import run_once

def compete(path, worker, gate):
    h = Hub(path, {worker: lambda j: True})
    with closing(h.db):
        def execute(job, version):
            with path.with_suffix("." + worker).open("a") as f:
                print(job, version, file=f)
            return True
        listing = Tasks.listing
        def synchronized(tasks):
            rows = listing(tasks)
            gate.wait(10)
            return rows
        Tasks.listing = synchronized
        for _ in range(12):
            gate.wait(10)
            run_once(h, worker, execute)

class Workers(unittest.TestCase):
    def test_processes(self):
        path = Path(mkdtemp()) / "jobs.db"
        h = Hub(path, {})
        with closing(h.db):
            for i in range(12):
                Tasks(h).add(str(i), "job", [str(i-1)] if i else [])
        ctx = mp.get_context("spawn")
        gate = ctx.Barrier(2)
        ps = [ctx.Process(target=compete,args=(path,w,gate)) for w in ("a","b")]
        for p in ps: p.start()
        for p in ps: p.join(25)
        self.assertEqual([p.exitcode for p in ps], [0,0])
        lines = [s for w in ("a","b") if (f:=path.with_suffix("."+w)).exists()
                 for s in f.read_text().splitlines()]
        self.assertCountEqual(lines,[f"{i} 1" for i in range(12)])
        h = Hub(path,{})
        with closing(h.db):
            for r in Tasks(h).listing():
                self.assertEqual((r["state"],r["version"]),("done",1))
                self.assertEqual([a["action"] for a in Tasks(h).history(r["id"])["audit"]],
                                 ["created","ready>busy","busy>done"])

    def test_uncertain(self):
        def error(*args): raise OSError()
        for fn in (error, lambda *args: 1):
            h = Hub(":memory:", {"a": lambda j: True})
            with closing(h.db):
                Tasks(h).add("j","job")
                Tasks(h).add("child","child",["j"])
                if fn is error:
                    with self.assertRaises(OSError): run_once(h,"a",fn)
                else:
                    self.assertEqual(run_once(h,"a",fn),("j","unknown"))
                self.assertIsNone(run_once(h,"a",lambda *args: self.fail("unexpected replay")))
                self.assertEqual([r["state"] for r in Tasks(h).listing()], ["unknown","ready"])

