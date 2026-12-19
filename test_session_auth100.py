from contextlib import closing
import http.client
import json
from pathlib import Path
from tempfile import mkdtemp
from unittest import TestCase

from eventapi93 import EventApi93
from eventstream92 import EventLog92
from host_auth72 import HostLogins
from session_auth100 import EventSessionAuth, from_host_logins
from team_gov67 import TeamGovStore
from workflow_host71 import WorkflowHost


class SessionAuthTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="sessionauth100_"))
        self.paths = {w: self.root / (w + ".db") for w in ("east", "west")}
        for w, path in self.paths.items():
            team = TeamGovStore(path)
            team.register_bot(bot_id="owner", name="Owner")
            team.register_bot(bot_id="other", name=w)
            team.register_engine(instance_id="local", name="Local", models=[w])
        WorkflowHost(self.paths, lambda ctx: ctx)
        self.now = [1000]
        self.logins = HostLogins(self.paths, clock=lambda: self.now[0])
        self.log = EventLog92(self.root / "events.db")


    def test_open_stream_loses_session(self):
        auth = from_host_logins(self.logins, workspace="east")
        for reason in ("revoke", "expire", "changed"):
            with self.subTest(reason=reason):
                switched = [False]
                def validate(value):
                    return ("east", "other") if switched[0] else auth(value)
                server = EventApi93(log=self.log, workspace="east", authenticate=validate,
                                    poll_interval=0.05, heartbeat_interval=None)
                server.start()
                try:
                    key = self.logins.issue("east", "owner", ttl_seconds=60)
                    cursor = self.log.read(workspace="east", after=0, limit=10)["lastSeq"]
                    path = "/api/v1/events/stream?after=" + str(cursor)
                    with closing(http.client.HTTPConnection("127.0.0.1", server.port, timeout=4)) as c:
                        c.request("GET", path, headers={"Authorization": "Bearer " + key})
                        with c.getresponse() as response:
                            self.assertEqual(response.status, 200)
                            if reason == "revoke":
                                self.logins.revoke(key)
                            elif reason == "expire":
                                self.now[0] += 61
                            else:
                                switched[0] = True
                            self.log.append(workspace="east", kind="completed", data={"n": 1})
                            self.assertEqual(response.readline(), b"")
                    switched[0] = False
                    fresh = self.logins.issue("east", "owner", ttl_seconds=60)
                    with closing(http.client.HTTPConnection("127.0.0.1", server.port, timeout=4)) as c:
                        c.request("GET", path, headers={"Authorization": "Bearer " + fresh})
                        with c.getresponse() as response:
                            self.assertEqual(response.status, 200)
                            self.assertTrue(response.readline().startswith(b"id:"))
                finally:
                    server.close()

    def test_adapter_validation_and_workspace_binding(self):
        auth = from_host_logins(self.logins, workspace="east")
        self.assertIsInstance(auth, EventSessionAuth)
        self.assertEqual(auth.workspace, "east")
        east = self.logins.issue("east", "owner", ttl_seconds=60)
        west = self.logins.issue("west", "owner", ttl_seconds=60)
        self.assertEqual(auth(east), ("east", "owner"))
        self.assertIsNone(auth(west))
        for bad in (None, "", " has space ", "non\ttab", "x" * 1000, 123, []):
            self.assertIsNone(auth(bad), bad)
        short = self.logins.issue("east", "other", ttl_seconds=1)
        self.assertEqual(auth(short), ("east", "other"))
        self.now[0] += 2
        self.assertIsNone(auth(short))
        revoked = self.logins.issue("east", "owner", ttl_seconds=600)
        self.logins.revoke(revoked)
        self.assertIsNone(auth(revoked))
        original = self.logins.authenticate

        def boom(token):
            raise RuntimeError("secret=topSecretPassword99")

        self.logins.authenticate = boom
        self.assertIsNone(auth("a" * 64))
        self.logins.authenticate = original
        for bad_logins in (None, object(), {"east": self.paths["east"]}):
            with self.assertRaises(ValueError):
                EventSessionAuth(bad_logins, workspace="east")
        for bad_ws in (None, "", " ", "password=topSecretPassword99"):
            with self.assertRaises(ValueError):
                EventSessionAuth(self.logins, workspace=bad_ws)

    @staticmethod
    def call(port, path, token=None, host=None):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        headers = {"Host": host or f"127.0.0.1:{port}"}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        try:
            conn.request("GET", path, headers=headers)
            resp = conn.getresponse()
            return resp.status, resp.read()
        finally:
            conn.close()

    def test_real_logins_eventapi_integration(self):
        provider_calls = []

        def provider():
            provider_calls.append(1)
            return {"apiVersion": 1, "workspace": "east", "ok": True}

        self.log.append(workspace="east", kind="completed", data={"ok": True},
                        key="done-1")
        auth = from_host_logins(self.logins, workspace="east")
        server = EventApi93(log=self.log, workspace="east", token=None,
                            authenticate=auth, poll_interval=0.05,
                            max_streams=2, heartbeat_interval=None,
                            state_provider=provider)
        server.start()
        self.addCleanup(server.close)
        east = self.logins.issue("east", "owner", ttl_seconds=60)
        status, raw = self.call(server.port, "/api/v1/state", east)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["workspace"], "east")
        self.assertEqual(provider_calls, [1])
        status, raw = self.call(server.port, "/api/v1/events?limit=5", east)
        self.assertEqual(status, 200)
        self.assertEqual(len(json.loads(raw)["events"]), 1)
        west = self.logins.issue("west", "owner", ttl_seconds=60)
        for token in (None, west, "not-a-session", east + " "):
            status, raw = self.call(server.port, "/api/v1/state", token)
            self.assertEqual(status, 401)
            self.assertEqual(json.loads(raw), {"ok": False, "error": "unauthorized"})
            self.assertNotIn(b"topSecret", raw)
        self.assertEqual(provider_calls, [1])
        status, _ = self.call(server.port, "/api/v1/state", east,
                              host="evil.example")
        self.assertEqual(status, 400)
        self.now[0] += 61
        self.assertEqual(self.call(server.port, "/api/v1/state", east)[0], 401)
        self.assertEqual(provider_calls, [1])
        fresh = self.logins.issue("east", "owner", ttl_seconds=600)
        self.assertEqual(self.call(server.port, "/api/v1/state", fresh)[0], 200)
        self.logins.revoke(fresh)
        self.assertEqual(self.call(server.port, "/api/v1/state", fresh)[0], 401)
        self.assertEqual(len(provider_calls), 2)

    def _home(self, auth):
        server = EventApi93(log=self.log, workspace="east", authenticate=auth,
                            poll_interval=0.05, heartbeat_interval=None)
        server.start()
        self.addCleanup(server.close)
        return server.port

    def _post(self, port, path, data, key=None, **headers):
        if key:
            headers["Authorization"] = "Bearer " + key
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=4)) as c:
            c.request("POST", "/api/v1/" + path, json.dumps(data), headers)
            with c.getresponse() as r:
                self.assertEqual(r.getheader("Cache-Control"), "no-store")
                return r.status, json.loads(r.read())

    def test_home_exchange(self):
        from session_auth100 import HomeSessions111
        auth = HomeSessions111(self.logins, workspace="east")
        port = self._home(auth)
        code = auth.prepare("owner")
        body = {"code": code}
        for bad in ({}, {"code": []}, dict(body, botId="other"), dict(body, workspace="west")):
            self.assertEqual(self._post(port, "login", bad)[0], 400)
        for headers in ({"Host": "invalid"}, {"Origin": "null"}, {"Authorization": "x"}):
            self.assertEqual(self._post(port, "login", body, **headers)[0], 400)
        for adapter in (EventSessionAuth(self.logins, workspace="east"),
                        HomeSessions111(self.logins, workspace="west")):
            self.assertEqual(self._post(self._home(adapter), "login", body)[0], 401)
        status, response = self._post(port, "login", body)
        self.assertEqual(status, 200)
        key = response["token"]
        self.assertEqual(auth(key), ("east", "owner"))
        self.assertEqual(self._post(port, "login", body)[0], 401)
        self.now[0] += 3600
        self.assertIsNone(auth(key))

    def test_home_single_use(self):
        from session_auth100 import HomeSessions111
        from concurrent.futures import ThreadPoolExecutor
        from unittest.mock import patch
        auth = HomeSessions111(self.logins, workspace="east")
        with patch("time.monotonic", return_value=10):
            code = auth.prepare("owner")
        with patch("time.monotonic", return_value=70):
            self.assertIsNone(auth.exchange(code))
        self.assertIsNone(auth.exchange(auth.prepare("ghost")))
        code = auth.prepare("other")
        with ThreadPoolExecutor(4) as pool:
            self.assertEqual(sum(map(bool, pool.map(auth.exchange, [code]*4))), 1)

    def test_home_logout(self):
        from session_auth100 import HomeSessions111
        auth = HomeSessions111(self.logins, workspace="east")
        port = self._home(auth)
        key = self._post(port, "login", {"code": auth.prepare("owner")})[1]["token"]
        other = auth.exchange(auth.prepare("owner"))
        self.assertEqual(self._post(port, "logout", {})[0], 401)
        self.assertEqual(self._post(port, "logout", {"token": other}, key)[0], 400)
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=4)) as c:
            c.request("GET", "/api/v1/events/stream", headers={"Authorization": "Bearer " + key})
            with c.getresponse() as r:
                self.assertEqual(r.status, 200)
                self.assertEqual(self._post(port, "logout", {}, key), (200, {"ok": True}))
                self.assertEqual(r.readline(), b"")
        self.assertEqual(self.call(port, "/api/v1/events", key)[0], 401)
        self.assertEqual(self.call(port, "/api/v1/events", other)[0], 200)
