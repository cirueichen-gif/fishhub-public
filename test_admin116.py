import secrets
import time
import unittest
from unittest.mock import patch
import test_state114 as base
from test_daemon_host75 import Tasks, _http_json, _until


class AdminControlTests(unittest.TestCase):
    def setUp(self):
        self.fixture = base.StateTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.case = self.fixture.case
        self.key = secrets.token_hex(24)
        self.admin = {'Authorization': 'Bearer ' + self.key}

    def test_reload(self):
        self.case.interrupt()
        real = __import__('startup89').preflight_stores
        calls = []

        def spy(**kwargs):
            calls.append(1)
            return real(**kwargs)

        with patch('daemon_host75.run_once', return_value=None), \
                patch('startup89.preflight_stores', side_effect=spy):
            with self.case.boot(admin_token=self.key, **self.fixture.cfg) as host:
                url = host.admin_url + '/admin/v1/reload'
                self.assertEqual(len(calls), 1)
                status, _, data, _ = _http_json(url, method='POST',
                                                headers=self.admin, body=b'')
                self.assertEqual(status, 200)
                self.assertEqual(data, {'ok': True, 'result': {'stores': 'ok'}})
                self.assertEqual(len(calls), 2)
                self.assertEqual(_http_json(url, method='POST', body=b'')[0], 401)
                self.assertEqual(_http_json(url, method='POST', headers=self.admin,
                                            body={'x': 1})[0], 400)
                with patch('startup89.preflight_stores',
                           side_effect=ValueError('injected')):
                    status, _, data, _ = _http_json(url, method='POST',
                                                    headers=self.admin, body=b'')
                self.assertEqual((status, data),
                                 (500, {'ok': False, 'error': 'reload failed'}))
                self.assertEqual(self.case.states(),
                                 {'first': 'done', 'second': 'ready'})
        with self.case.boot(**self.fixture.cfg) as host:
            self.assertTrue(_until(lambda: self.case.states()['second'] == 'done'))
            self.assertFalse(host.background_errors)

    def test_abort_ready_and_dependents(self):
        self.case.interrupt()
        Tasks(self.case.h).add('third', 'third task', ['second'])
        with patch('daemon_host75.run_once', return_value=None):
            with self.case.boot(admin_token=self.key, **self.fixture.cfg) as host:
                url = host.admin_url + '/admin/v1/abort'
                states = {'first': 'done', 'second': 'ready', 'third': 'ready'}
                self.assertEqual(self.case.states(), states)
                self.assertEqual(_http_json(url, method='POST',
                                            body={'job': 'second'})[0], 401)
                self.assertEqual(_http_json(url, method='POST', headers=self.admin,
                                            body={})[0], 400)
                self.assertEqual(_http_json(url, method='POST', headers=self.admin,
                                            body={'job': 5})[0], 400)
                status, _, data, _ = _http_json(url, method='POST', headers=self.admin,
                                                body={'job': 'second'})
                self.assertEqual((status, data), (200, {'ok': True, 'job': 'second'}))
                after = {'first': 'done', 'second': 'aborted', 'third': 'ready'}
                self.assertEqual(self.case.states(), after)
                for job in ('second', 'first', 'nope'):
                    self.assertEqual(_http_json(url, method='POST', headers=self.admin,
                                                body={'job': job})[0], 409)
                self.assertEqual(self.case.states(), after)
                audit = self.case.h.db.execute(
                    "SELECT COUNT(*) FROM audit WHERE job='second' "
                    "AND action='ready>aborted'").fetchone()[0]
                self.assertEqual(audit, 1)
                self.assertEqual(_http_json(host.admin_url + '/admin/v1/reload',
                                            method='POST', headers=self.admin,
                                            body=b'')[0], 200)
        with self.case.boot(**self.fixture.cfg) as host:
            time.sleep(0.3)
            self.assertEqual(self.case.states(),
                             {'first': 'done', 'second': 'aborted', 'third': 'ready'})
            self.assertFalse(host.background_errors)
        self.assertEqual(len(self.case.t.t.calls), 1)
        with self.case.boot(**self.fixture.cfg) as host:
            self.assertEqual(self.case.states(),
                             {'first': 'done', 'second': 'aborted', 'third': 'ready'})

    def test_abort_refuses_busy(self):
        self.case.interrupt()
        with patch('daemon_host75.run_once', return_value=None):
            with self.case.boot(admin_token=self.key, **self.fixture.cfg) as host:
                self.case.h.db.execute("PRAGMA journal_mode=PERSIST")
                self.case.h.db.execute(
                    "UPDATE jobs SET state='busy', owner='w' WHERE id='second'")
                url = host.admin_url + '/admin/v1/abort'
                status, _, data, _ = _http_json(url, method='POST', headers=self.admin,
                                                body={'job': 'second'})
                self.assertEqual(status, 409)
                self.assertEqual(data, {'ok': False, 'error': 'abort refused',
                                        'job': 'second'})
                self.assertEqual(self.case.states()['second'], 'busy')
                self.case.h.db.execute(
                    "UPDATE jobs SET state='unknown' WHERE id='second'")
                self.assertEqual(_http_json(url, method='POST', headers=self.admin,
                                            body={'job': 'second'})[0], 409)
                self.assertEqual(self.case.states()['second'], 'unknown')
