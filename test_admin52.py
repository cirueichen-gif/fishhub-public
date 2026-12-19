import unittest
from pathlib import Path
from tempfile import mkdtemp
from core import Hub
from tasks import Tasks
from admin52 import bind


class Recovery(unittest.TestCase):
    def connect(self, path=":memory:"):
        h = Hub(path, {"backup": lambda job: True})
        self.addCleanup(h.db.close)
        return h

    def test_restart(self):
        root = Path(mkdtemp())
        h = self.connect(root / "a.db")
        Tasks(h).add("j", "job")
        h.db.close()
        a, b = (self.connect(root / name) for name in ("a.db", "b.db"))
        key = object()
        admin = bind(a, key)
        args = dict(job="j", version=0, worker="backup")
        other = object()
        with self.assertRaises(PermissionError):
            bind(b, other)(key, "claim", **args)
        self.assertFalse(bind(b, other)(other, "claim", **args))
        self.assertEqual(Tasks(b).listing(), [])
        self.assertTrue(admin(key, "claim", **args))
        self.assertFalse(admin(key, "claim", **dict(args, version=1)))
        self.assertTrue(a.step("j", "backup", 1, "ready", "released"))
        self.assertFalse(admin(key, "claim", **args))
        self.assertTrue(admin(key, "claim", **dict(args, version=1)))
        self.assertFalse(a.step("j", "backup", 1, "done", "late"))
        self.assertTrue(a.step("j", "backup", 2, "done", "ok"))
        self.assertEqual(admin(key, "status")[0]["state"], "done")

    def test_closed(self):
        h = self.connect()
        Tasks(h).add("j", "job")
        self.assertEqual(Tasks(self.connect()).listing(), [])
        key = object()
        admin = bind(h, key)
        with self.assertRaises(PermissionError):
            admin(None, "status")
        with self.assertRaises(ValueError):
            admin(key, "force", job="j", version=0, worker="backup")
        h.claim("j", "backup")
        h.step("j", "backup", 1, "unknown", "pending")
        self.assertFalse(admin(key, "claim", job="j", version=1, worker="backup"))

    def test_services(self):
        import chat, room26, members, toolbox
        h = self.connect()
        self.assertIn("echo", chat.offline("echo", []))
        self.assertEqual(room26.summarize_rooms([{"id":"r"}])[0]["id"], "r")
        uid = members.Profiles(h.db).save(None,"demo","tester","offline",True)
        Tasks(h).add("j","job")
        reg = toolbox.Registry(h.db)
        name = next(iter(toolbox.TOOLS))
        reg.register(name)
        reg.enable(name,True)
        reg.grant(uid,name,True)
        self.assertEqual(reg.run(uid,name,{"text":"a   b"},("j",0))[2],"a b")
