import secrets
import threading
import unittest
from unittest.mock import patch
import test_state114 as base
from test_daemon_host75 import _http_json, _until
from startup89 import WorkspaceBusy


class AdminTests(unittest.TestCase):
    def setUp(self):
        self.fixture = base.StateTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.case = self.fixture.case
        self.key = secrets.token_hex(24)

    def test_offline(self):
        self.case.interrupt()
        host = self.case.boot(admin_token=self.key, state_readers=['alice'], **self.fixture.cfg)
        self.assertIsNone(host.admin_url)
        with host:
            self.assertTrue(_until(lambda: self.case.states()['second']=='done'))
            url = host.admin_url+'/admin/v1/snapshot'
            admin = {'Authorization':'Bearer '+self.key}
            status,_,data,_ = _http_json(url,headers=admin)
            self.assertEqual(status,200)
            self.assertEqual(data['snapshot']['jobs']['counts'],{'done':2})
            self.assertEqual(_http_json(url)[0],401)
            user = self.fixture.login(host,'alice')
            self.assertEqual(_http_json(url,headers=user)[0],401)
            self.assertEqual(_http_json(host.base_url+'/api/v1/state',headers=admin)[0],401)
            self.assertEqual(_http_json(host.base_url+'/api/v1/state',headers=user)[2]['jobs']['counts'],
                             data['snapshot']['jobs']['counts'])
            with self.assertRaises(RuntimeError):
                host.start()
            self.assertEqual(url,host.admin_url+'/admin/v1/snapshot')
        self.assertIsNone(host.admin_url)
        self.assertEqual(len(self.case.t.t.calls),2)
        with self.case.boot() as other:
            self.assertIsNone(other.admin_url)

    def test_config(self):
        self.case.interrupt()
        for bad in ('',False,1,'short'):
            with self.assertRaises(ValueError):
                self.case.boot(admin_token=bad)
            self.assertEqual(self.case.states()['first'],'unknown')

    def test_start_errors(self):
        real = threading.Thread.start
        for target in (1,2,3):
            started = []
            def attempt(thread):
                started.append(thread)
                if len(started)==target:
                    raise RuntimeError('injected')
                return real(thread)
            host = self.case.boot(admin_token=self.key)
            with patch.object(threading.Thread,'start',attempt):
                with self.assertRaisesRegex(RuntimeError,'injected'):
                    host.start()
            self.assertFalse(any(t.is_alive() for t in started))
            self.assertIsNone(host.admin_url)
            self.assertFalse(host._lock.held)
        self.case.boot().stop()

    def test_retry(self):
        for part, method in (('_admin','close'),('_daemon','stop')):
            host = self.case.boot(admin_token=self.key)
            self.addCleanup(host.stop)
            host.start()
            with patch.object(getattr(host,part),method,side_effect=RuntimeError('injected')):
                with self.assertRaisesRegex(RuntimeError,'injected'):
                    host.stop()
                with self.assertRaises(WorkspaceBusy):
                    self.case.boot()
                if part=='_daemon':
                    self.assertIsNone(host.admin_url)
            host.stop()
            self.assertIsNone(host.admin_url)
            self.assertFalse(host._lock.held)
