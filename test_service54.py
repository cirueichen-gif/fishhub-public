import unittest
from pathlib import Path
from threading import Event
from tempfile import mkdtemp
from core import Hub
from tasks import Tasks
from service54 import serve
from chat import offline
from conversation54 import Conversation, Conflict


class Tests(unittest.TestCase):
    def hub(self, path=":memory:"):
        h = Hub(path, {"a": lambda j: True})
        self.addCleanup(h.db.close)
        return h

    def test_idle(self):
        path = Path(mkdtemp()) / "work.db"
        h, producer = self.hub(path), self.hub(path)
        class Signal(Event):
            checks = 0
            def is_set(self):
                self.checks += 1
                if self.checks > 8:
                    raise AssertionError("idle loop failed to wait")
                return super().is_set()
            def wait(self, interval):
                Tasks(producer).add("one","first")
                Tasks(producer).add("two","second")
        signal = Signal()
        def execute(job, v):
            signal.set()
            return True
        self.assertEqual(serve(h,"a",execute,signal),1)
        self.assertEqual([r["state"] for r in Tasks(h).listing()],["done","ready"])
        self.assertEqual(serve(h,"a",execute,signal),0)

    def test_unknown_worker(self):
        stop = Event()
        stop.set()
        with self.assertRaisesRegex(ValueError, "invalid worker"):
            serve(self.hub(), "unknown", offline, stop)

    def test_interval(self):
        stop = Event()
        stop.set()
        for bad in (True, 0, -1, float("nan"), 61):
            with self.assertRaises(ValueError):
                serve(self.hub(),"a",offline,stop,bad)

    def test_restart(self):
        path = Path(mkdtemp()) / "a.db"
        h = self.hub(path)
        c = Conversation(h,"e")
        a = c.ask("早安",offline)
        branch = c.fork()
        h.db.close()
        h = self.hub(path)
        d = Conversation(h,"e",branch)
        self.assertEqual(d.history(),(("早安",a),))
        self.assertIn("第 2 輪",d.ask("晚安",offline))
        self.assertEqual(Conversation(h,"e").history(),(("早安",a),))
        self.assertFalse(Conversation(h,"other").history())
        self.assertFalse(Conversation(self.hub(path.with_name("b.db")),"e").history())
        with self.assertRaises(KeyError):
            Conversation(h,"e",99)

    def test_conflict(self):
        path = Path(mkdtemp()) / "a.db"
        c,d = [Conversation(self.hub(path),"e") for _ in range(2)]
        with self.assertRaises(Conflict):
            c.ask("slow",lambda *_: d.ask("fast",offline))
        self.assertEqual([q for q,a in c.history()],["fast"])

    def test_invalid(self):
        h = self.hub()
        c = Conversation(h,"e")
        with self.assertRaises(ValueError):
            c.ask("q",lambda *_: "")
        c.ask("q",offline)
        self.assertFalse(Conversation(self.hub(),"e").history())
        h.db.execute("UPDATE chat07 SET body='[42]'")
        with self.assertRaises(ValueError):
            c.history()

