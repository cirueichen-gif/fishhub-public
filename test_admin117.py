import sqlite3
import threading
import unittest
from contextlib import closing
from unittest.mock import patch
import test_state114 as base
from test_daemon_host75 import Tasks


class FakeCursor:
    def __init__(self, rows, rowcount=0):
        self._rows = rows
        self.rowcount = rowcount

    def fetchone(self):
        return self._rows[0] if self._rows else None


class FakeConn:
    def __init__(self, real, calls):
        self._real = real
        self._calls = calls

    def execute(self, sql, *args):
        self._calls.append(sql)
        upper = sql.strip().upper()
        if upper.startswith("PRAGMA JOURNAL_MODE=PERSIST"):
            return FakeCursor([("delete",)])
        if upper.startswith("UPDATE"):
            # Pretend the write worked without touching the real DB.
            return FakeCursor([], 1)
        return self._real.execute(sql, *args)

    def close(self):
        self._real.close()


class Admin117Tests(unittest.TestCase):
    def setUp(self):
        self.fixture = base.StateTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.case = self.fixture.case

    def test_persist_required(self):
        self.case.interrupt()
        self.case.h.db.execute("PRAGMA journal_mode=PERSIST")
        Tasks(self.case.h).add('third', 'third task')
        import startup89
        real = sqlite3.connect
        calls = []

        def fake(*args, **kwargs):
            return FakeConn(real(*args, **kwargs), calls)

        with patch('startup89.sqlite3.connect', side_effect=fake):
            self.assertFalse(startup89._abort_ready_job(self.case.path, 'third'))
        self.assertFalse(any(s.strip().upper().startswith('UPDATE') for s in calls))
        self.assertEqual(self.case.states()['third'], 'ready')
        self.assertTrue(startup89._abort_ready_job(self.case.path, 'third'))
        self.assertEqual(self.case.states()['third'], 'aborted')
        self.assertEqual(self.case.h.db.execute(
            "SELECT COUNT(*) FROM audit WHERE job='third' "
            "AND action='ready>aborted'").fetchone()[0], 1)

    def test_abort_claim_race(self):
        self.case.interrupt()
        self.case.h.db.execute("PRAGMA journal_mode=PERSIST")
        import startup89
        path = self.case.path
        for i in range(8):
            job = 'race%d' % i
            Tasks(self.case.h).add(job, 'race task')
            barrier = threading.Barrier(2)
            out = {}

            def do_abort():
                barrier.wait(5)
                try:
                    out['abort'] = startup89._abort_ready_job(path, job)
                except BaseException as exc:
                    out['err'] = repr(exc)

            def do_claim():
                barrier.wait(5)
                try:
                    with closing(sqlite3.connect(path, isolation_level=None,
                                                 timeout=5.0)) as db:
                        db.execute("PRAGMA busy_timeout=30000")
                        db.execute("PRAGMA journal_mode=PERSIST")
                        cur = db.execute(
                            "UPDATE jobs SET state='busy',owner='w',version=version+1 "
                            "WHERE id=? AND state='ready'", (job,))
                        out['claim'] = cur.rowcount == 1
                except BaseException as exc:
                    out['err'] = repr(exc)

            t1 = threading.Thread(target=do_abort)
            t2 = threading.Thread(target=do_claim)
            t1.start()
            t2.start()
            t1.join(10)
            t2.join(10)
            self.assertFalse(t1.is_alive() or t2.is_alive())
            self.assertNotIn('err', out, (job, out))
            won = [k for k in ('abort', 'claim') if out.get(k)]
            self.assertEqual(len(won), 1, (job, out))
            expected = 'aborted' if won[0] == 'abort' else 'busy'
            self.assertEqual(self.case.states()[job], expected, (job, out))
            action = 'ready>aborted' if expected == 'aborted' else 'ready>busy'
            self.assertEqual(self.case.h.db.execute(
                "SELECT COUNT(*) FROM audit WHERE job=? AND action=?",
                (job, action)).fetchone()[0], 1, (job, out))
