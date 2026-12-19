import unittest
from unittest.mock import patch
import test_startup89 as fixtures
from eventstream92 import EventLog92
from startup89 import WorkspaceBusy
from test_daemon_host75 import _http_json, _until


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.case = fixtures.ExclusiveStartupTests()
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)

    def test_duplicate_start(self):
        with self.case.boot() as host:
            with self.assertRaises(RuntimeError):
                host.start()
            self.assertTrue(host._lock.held)
            with self.assertRaises(WorkspaceBusy):
                self.case.boot()
        self.case.boot().stop()

    def test_stop_retry(self):
        host = self.case.boot()
        self.addCleanup(host.stop)
        host.start()
        with patch.object(host._daemon, "stop", side_effect=RuntimeError("not stopped")):
            with self.assertRaises(RuntimeError):
                host.stop()
            self.assertTrue(host._lock.held)
        host.stop()
        self.assertFalse(host._lock.held)

    def test_recovered_session(self):
        case = self.case
        case.interrupt()
        log = EventLog92(case.t.root / "events.db")
        with self.assertRaises(ValueError):
            case.boot(session_log=log)
        self.assertEqual(case.states()["first"], "unknown")
        config = dict(session_log=log, authenticate=None)
        host = case.boot(**config)
        self.addCleanup(host.stop)
        self.assertEqual(case.states()["first"], "done")
        self.assertEqual(len(case.t.t.calls), 1)
        with host:
            self.assertTrue(_until(lambda: case.states()["second"] == "done"))
            with self.assertRaises(WorkspaceBusy):
                case.boot(**config)
            status, _, data, _ = _http_json(host.base_url + "/api/v1/login",
                method="POST", body={"code":host.prepare_login("alice")})
            self.assertEqual(status, 200)
            headers = {"Authorization":"Bearer " + data["token"]}
            for path in ["/notifications", "/api/v1/events"]:
                self.assertEqual(_http_json(host.base_url + path, headers=headers)[0], 200)
            self.assertFalse(host.background_errors)
        with case.boot(**config) as successor:
            self.assertEqual(_http_json(successor.base_url + "/notifications", headers=headers)[0], 200)
        self.assertEqual(case.db.execute("SELECT count(*) FROM outputs WHERE job='first'").fetchone(), (1,))
        self.assertEqual(len(case.t.t.calls), 2)

