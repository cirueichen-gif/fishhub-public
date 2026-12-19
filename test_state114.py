import unittest
from unittest.mock import patch
import test_startup89 as fixtures
from eventstream92 import EventLog92
from test_daemon_host75 import _http_json, _until


class StateTests(unittest.TestCase):
    def setUp(self):
        self.case = fixtures.ExclusiveStartupTests()
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)
        self.cfg = dict(session_log=EventLog92(self.case.t.root/'events.db'), authenticate=None)

    def login(self, host, bot):
        status, _, data, _ = _http_json(host.base_url+'/api/v1/login',
            method='POST', body={'code':host.prepare_login(bot)})
        self.assertEqual(status, 200)
        return {'Authorization':'Bearer '+data['token']}

    def test_invalid_before_recovery(self):
        self.case.interrupt()
        for readers in ('alice', [], ['alice','alice'], [None], [' '], [1]):
            with self.assertRaises(ValueError):
                self.case.boot(**self.cfg, state_readers=readers)
        with self.assertRaises(ValueError):
            self.case.boot(state_readers=['alice'])
        self.assertEqual(self.case.states()['first'], 'unknown')

    def test_default(self):
        with self.case.boot(**self.cfg) as host:
            self.assertEqual(_http_json(host.base_url+'/api/v1/state',
                headers=self.login(host,'alice'))[0],501)

    def test_state(self):
        self.case.interrupt()
        readers = ['alice']
        with self.case.boot(**self.cfg, state_readers=readers) as host:
            readers.append('bob')
            url = host.base_url+'/api/v1/state'
            self.assertTrue(_until(lambda:self.case.states()['second']=='done'))
            a,b = self.login(host,'alice'), self.login(host,'bob')
            with patch('home_state94._hub_state') as read:
                self.assertEqual(_http_json(url)[0],401)
                self.assertEqual(_http_json(url,headers=b)[0],403)
                self.assertEqual(_http_json(url+'?x=1',headers=a)[0],400)
                read.assert_not_called()
            status,_,state,_ = _http_json(url,headers=a)
            self.assertEqual(status,200)
            self.assertEqual(state['workspace'],'east')
            self.assertEqual(state['jobs']['counts'],{'done':2})
            for key in ('rooms','threads','members','approvals'):
                self.assertFalse(state[key]['available'])
        with self.case.boot(**self.cfg, state_readers=['bob']) as successor:
            url = successor.base_url+'/api/v1/state'
            self.assertEqual(_http_json(url,headers=a)[0],403)
            self.assertEqual(_http_json(url,headers=b)[0],200)
        self.assertEqual(len(self.case.t.t.calls),2)
