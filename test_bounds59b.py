import threading
import unittest
import service54, service59
from core import Hub
from waits58 import Waits

class Bounds(unittest.TestCase):
    def test_large_intervals(self):
        h=Hub(":memory:", {"w": lambda _: True})
        self.addCleanup(h.db.close)
        stop=threading.Event()
        stop.set()
        for module, args in [(service54,()), (service59,(Waits(h),))]:
            for value in (10**400,-10**400):
                with self.subTest(module=module.__name__, sign=value>0):
                    with self.assertRaisesRegex(ValueError, "invalid idle interval"):
                        module.serve(h,"w",lambda *a:True,stop,*args,interval=value)
