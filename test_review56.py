import os, sys, subprocess, unittest
from pathlib import Path
from tempfile import mkdtemp
from core import Hub
from tasks import Tasks
from admin52 import bind
from worker53 import run_once

class Review(unittest.TestCase):
    def hub(self, path=":memory:"):
        h = Hub(path, {"w": lambda _: True})
        self.addCleanup(h.db.close)
        return h

    def setUp(self):
        self.key = object()
        self.h = self.hub()
        Tasks(self.h).add("j","job")
        self.assertTrue(self.h.claim("j","w"))

    def check(self, outcome, **kw):
        return bind(self.h,self.key,review=lambda *a: outcome)(self.key,"review",
            **dict(dict(job="j",worker="w",version=1),**kw))

    def test_crash(self):
        root = Path(mkdtemp())
        path = root/"a.db"
        code = """import os,sys
sys.modules['tkinter']=sys.modules['home']=None
from core import Hub
from tasks import Tasks
from worker53 import run_once
h=Hub(sys.argv[1],{'w':lambda _:True})
Tasks(h).add('j','job')
Tasks(h).add('k','child',['j'])
def act(j,v):
    with open(sys.argv[2],'a') as f: f.write('x')
    os._exit(17)
run_once(h,'w',act)
"""
        marker=root/"effect"
        p=subprocess.run([sys.executable,"-B","-c",code,str(path),str(marker)],timeout=10)
        self.assertEqual(p.returncode,17)
        self.h=self.hub(path)
        self.assertIsNone(run_once(self.h,"w",lambda j,v:self.fail(f"unexpected execution {j} v{v}")))
        self.assertTrue(self.check("uncertain"))
        self.assertIsNone(run_once(self.h,"w",lambda j,v:self.fail(f"unexpected execution {j} v{v}")))
        self.h.db.close()
        self.h=self.hub(path)
        self.assertEqual(marker.read_text(),"x")
        self.assertTrue(self.check("confirmed"))
        self.assertFalse(self.check("confirmed"))
        self.assertEqual(run_once(self.h,"w",lambda *_:True),("k","done"))
        self.assertEqual([a["action"] for a in Tasks(self.h).history("j")["audit"]],
                         ["created","ready>busy","busy>unknown","unknown>done"])
        self.assertEqual(Tasks(self.hub(root/"b.db")).listing(),[])

    def test_guard(self):
        admin=bind(self.h,self.key)
        with self.assertRaises(PermissionError):
            admin(self.key,"review",version=1,job="j",worker="w")
        for bad in (True,None,"done",1):
            self.assertFalse(self.check(bad))
        for args in (dict(worker="other"),dict(version=0)):
            self.assertFalse(self.check("confirmed",**args))
        self.assertEqual(Tasks(self.h).listing()[0]["state"],"busy")
        self.assertEqual(Tasks(self.hub()).listing(),[])

    def test_retry(self):
        self.assertTrue(self.check("never_started"))
        self.assertEqual(run_once(self.h,"w",lambda j,v:v==2),("j","done"))
        self.assertFalse(self.h.step("j","w",1,"done","late"))

    def test_race(self):
        def concurrent(*a):
            self.assertTrue(self.check("uncertain"))
            return "never_started"
        self.assertFalse(bind(self.h,self.key,review=concurrent)(self.key,"review",job="j",worker="w",version=1))
        self.assertEqual(Tasks(self.h).listing()[0]["state"],"unknown")

    def test_rollback(self):
        self.h.db.execute("""CREATE TRIGGER fail BEFORE UPDATE ON jobs WHEN NEW.state='done'
            BEGIN SELECT RAISE(IGNORE); END""")
        self.assertFalse(self.check("confirmed"))
        self.assertEqual(Tasks(self.h).listing()[0]["state"],"busy")

