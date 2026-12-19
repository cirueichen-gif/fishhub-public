import unittest
from tempfile import mkdtemp
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from steps51 import run_once, Uncertain

class Tests(unittest.TestCase):
    def setUp(self):
        folder = mkdtemp()
        
        self.p = Path(folder)/'a.db'
        self.calls = []
    def runstep(self, step='send', action=None, path=None, data=None):
        return run_once(path or self.p,'job',step,data or {},action or (lambda:self.calls.append(step)))
    def test_resume(self):
        self.runstep()
        self.assertEqual(self.runstep(),'skipped')
        self.runstep('next')
        self.assertEqual(self.calls,['send','next'])
    def test_unknown(self):
        def crash():
            self.calls.append('send')
            raise TimeoutError
        with self.assertRaises(TimeoutError): self.runstep(action=crash)
        with self.assertRaises(Uncertain): self.runstep()
        self.assertEqual(len(self.calls),1)
    def test_conflict(self):
        self.runstep(data={'a':1,'b':2})
        self.assertEqual(self.runstep(data={'b':2,'a':1}),'skipped')
        with self.assertRaises(ValueError): self.runstep(data={'a':2})
    def test_isolated(self):
        self.runstep()
        self.runstep(path=self.p.with_name('b.db'))
        self.assertEqual(len(self.calls),2)
    def test_race(self):
        def worker(i):
            try: return self.runstep()
            except Uncertain: return 'blocked'
        with ThreadPoolExecutor(4) as pool:
            self.assertEqual(list(pool.map(worker,range(12))).count('completed'),1)
        self.assertEqual(len(self.calls),1)
