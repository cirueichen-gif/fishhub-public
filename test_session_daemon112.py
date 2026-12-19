import http.client
import json
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import mkdtemp

from daemon_host75 import HostLogins75, NotificationStore75
from eventstream92 import EventLog92
from session_daemon112 import SessionDaemon112
from team_gov67 import TeamGovStore
from workflow_host71 import WorkflowHost


class SharedTests(unittest.TestCase):
    def setUp(self):
        root = Path(mkdtemp())
        db = root / "east.db"
        TeamGovStore(db).register_bot(bot_id="alice", name="Alice")
        paths = {"east": db}
        WorkflowHost(paths, lambda ctx: ctx)
        self.notes = NotificationStore75(root / "notes.db")
        self.host = SessionDaemon112(workspace="east", logins=HostLogins75(paths),
            log=EventLog92(root / "events.db"), notification_store=self.notes,
            state_provider=lambda: {"available": True})
        self.addCleanup(self.host.stop)

    def call(self, path, key=None, data=None, **headers):
        if key:
            headers["Authorization"] = "Bearer " + key
        with closing(http.client.HTTPConnection("127.0.0.1", self.host.port, timeout=4)) as c:
            c.request("GET" if data is None else "POST", path,
                      None if data is None else json.dumps(data), headers)
            with c.getresponse() as r:
                return r.status, json.loads(r.read())

    def login(self):
        code = self.host.prepare_login("alice")
        status, data = self.call("/api/v1/login", data={"code": code})
        self.assertEqual(status, 200)
        return data["token"]

    def test_same_listener(self):
        self.host.start()
        self.assertIsNone(self.host._events._httpd)
        self.assertEqual(self.call("/health")[0], 200)
        self.notes.record("east", "alice", "d1", "trigger", "manual", "Hello")
        key = self.login()
        for path in ["/notifications", "/api/v1/events", "/api/v1/state"]:
            self.assertEqual(self.call(path)[0], 401)
            self.assertEqual(self.call(path, key, Host="invalid")[0], 400)
            self.assertEqual(self.call(path, key)[0], 200)
        item = self.call("/notifications", key)[1]["notifications"][0]
        self.assertEqual(self.call("/notifications/ack", key,
                                   {"notification_id": item["id"]})[0], 200)
        self.assertFalse(self.call("/notifications", key)[1]["notifications"])
        self.assertEqual(self.call("/api/v1/logout", key, {})[0], 200)
        self.assertEqual(self.call("/notifications", key)[0], 401)
        self.assertEqual(self.call("/health")[0], 200)
        self.assertFalse(self.host.background_errors)

    def test_restart(self):
        with self.assertRaises(RuntimeError):
            self.host.prepare_login("alice")
        self.host.start()
        key = self.login()
        unused = self.host.prepare_login("alice")
        with closing(http.client.HTTPConnection("127.0.0.1", self.host.port, timeout=4)) as c:
            c.request("GET", "/api/v1/events/stream", headers={"Authorization": "Bearer " + key})
            with c.getresponse() as r:
                self.assertEqual(r.status, 200)
                self.host.stop()
                self.assertEqual(r.readline(), b"")
        self.assertEqual(self.host._events._active_streams, 0)
        self.host.start()
        self.assertEqual(self.call("/api/v1/login", data={"code": unused})[0], 401)
        self.assertEqual(self.call("/notifications", self.login())[0], 200)

