from contextlib import redirect_stderr
from datetime import datetime, timezone
import hashlib
import http.client
import io
import json
from pathlib import Path
import socket
import sqlite3
from tempfile import mkdtemp
import time
from unittest import TestCase

from admin91 import AdminFallbackServer, MAX_BODY, admin_snapshot
from test_daemon_host75 import Hub, Tasks, TempWorkspaceMixin
from test_usage_host82 import NOW_EPOCH
from usage_ledger63 import UsageLedger

TOKEN = "test-admin-token-0123456789"
SECRET = "password=topSecretPassword99"


class AdminSnapshotTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="admin91_"))
        self.hub_path = TempWorkspaceMixin().init_team_workspace(
            self.root / "hub.db", "east")
        self.h = Hub(str(self.hub_path), {"w": lambda _: True})
        self.addCleanup(self.h.db.close)
        Tasks(self.h).add("job-a", "job a")
        Tasks(self.h).add("job-b", "job b")
        self.assertTrue(self.h.claim("job-a", "w"))
        self.h.db.execute("UPDATE jobs SET progress=? WHERE id='job-a'", (SECRET,))
        self.steps_path = self.root / "east.steps"
        with sqlite3.connect(self.steps_path) as db:
            db.execute("""CREATE TABLE fish_steps51(task TEXT, step TEXT,
                digest TEXT NOT NULL, done INTEGER NOT NULL, PRIMARY KEY(task,step))""")
            db.execute("INSERT INTO fish_steps51 VALUES('job-a','model-delivery-v1','d1',0)")
            db.execute("INSERT INTO fish_steps51 VALUES('job-b','model-delivery-v1','d2',1)")
        self.ledger_path = self.root / "usage.db"
        ledger = UsageLedger(self.ledger_path)
        now = datetime.fromtimestamp(NOW_EPOCH, timezone.utc)
        yesterday = now.replace(day=now.day - 1) if now.day > 1 else now.replace(month=now.month - 1, day=28)
        ledger.record(workspace="east", member="alice", thread="chat", event_id="e1",
                      occurred_at=now, input_tokens=10, output_tokens=5, cached_input=2)
        ledger.record(workspace="east", member="bob", thread="chat", event_id="e2",
                      occurred_at=now, input_tokens=20, output_tokens=7, cached_input=0,
                      cost_usd=0.25)
        ledger.record(workspace="east", member="alice", thread="chat", event_id="e3",
                      occurred_at=yesterday, input_tokens=99, output_tokens=99)
        ledger.record(workspace="west", member="alice", thread="chat", event_id="e4",
                      occurred_at=now, input_tokens=88, output_tokens=88)
        self.args = dict(hub_path=self.hub_path, steps_path=self.steps_path,
                         ledger_path=self.ledger_path, workspace="east",
                         modules=["read_bridge79", "memory_search66"],
                         hub_version="0.40-rc1+91", clock=lambda: NOW_EPOCH)

    def test_snapshot_contents_and_redaction(self):
        before = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                  for p in (self.hub_path, self.steps_path, self.ledger_path)}
        snap = admin_snapshot(**self.args)
        after = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                 for p in (self.hub_path, self.steps_path, self.ledger_path)}
        self.assertEqual(before, after)
        self.assertEqual(snap["apiVersion"], 1)
        self.assertEqual(snap["hubVersion"], "0.40-rc1+91")
        self.assertEqual(snap["workspace"], "east")
        self.assertEqual(snap["modules"], ["memory_search66", "read_bridge79"])
        self.assertEqual(snap["jobs"]["total"], 2)
        self.assertEqual(snap["jobs"]["counts"], {"busy": 1, "ready": 1})
        self.assertFalse(snap["jobs"]["truncated"])
        self.assertEqual([j["id"] for j in snap["jobs"]["items"]], ["job-a", "job-b"])
        self.assertEqual(snap["jobs"]["items"][0]["state"], "busy")
        self.assertEqual(snap["steps"]["total"], 2)
        self.assertEqual(snap["steps"]["items"][0],
                         {"task": "job-a", "step": "model-delivery-v1", "done": False})
        self.assertEqual(snap["steps"]["items"][1]["done"], True)
        usage = snap["usage"]
        self.assertTrue(usage["available"])
        self.assertEqual(usage["totals"], {
            "turns": 2, "input": 30, "output": 12, "cachedInput": 2,
            "barTokens": 40, "costUsd": 0.25, "notBilledUsd": 0.0, "unpricedTurns": 1})
        self.assertEqual([m["member"] for m in usage["byMember"]], ["alice", "bob"])
        blob = json.dumps(snap, ensure_ascii=False)
        self.assertNotIn("topSecretPassword99", blob)

    def test_optional_stores_missing_or_incomplete_are_reported(self):
        missing_steps = self.root / "absent.steps"
        missing_ledger = self.root / "absent.ledger"
        snap = admin_snapshot(hub_path=self.hub_path, steps_path=missing_steps,
                              ledger_path=missing_ledger, workspace="east")
        self.assertEqual(snap["steps"], {"available": False, "error": "missing", "items": []})
        self.assertEqual(snap["usage"]["available"], False)
        self.assertEqual(snap["usage"]["error"], "missing")
        self.assertFalse(missing_steps.exists())
        self.assertFalse(missing_ledger.exists())

        bad_steps = self.root / "bad.steps"
        with sqlite3.connect(bad_steps) as db:
            db.execute("CREATE TABLE unrelated(x)")
        bad_ledger = self.root / "bad.ledger"
        with sqlite3.connect(bad_ledger) as db:
            db.execute("CREATE TABLE unrelated(x)")
        snap = admin_snapshot(**dict(self.args, steps_path=bad_steps,
                                     ledger_path=bad_ledger))
        self.assertEqual(snap["steps"]["error"], "schema incomplete")
        self.assertEqual(snap["usage"]["error"], "schema incomplete")

        junk = self.root / "junk.steps"
        junk.write_bytes(b"not sqlite")
        snap = admin_snapshot(**dict(self.args, steps_path=junk))
        self.assertEqual(snap["steps"]["error"], "unreadable")

    def test_bad_hub_and_arguments(self):
        missing = self.root / "missing.db"
        with self.assertRaises(ValueError):
            admin_snapshot(**dict(self.args, hub_path=missing))
        self.assertFalse(missing.exists())
        bad = self.root / "bad.db"
        with sqlite3.connect(bad) as db:
            db.execute("CREATE TABLE jobs(id TEXT)")
        with self.assertRaises(ValueError):
            admin_snapshot(**dict(self.args, hub_path=bad))
        junk = self.root / "junk.db"
        junk.write_bytes(b"junk")
        with self.assertRaises(ValueError):
            admin_snapshot(**dict(self.args, hub_path=junk))
        for bad_args in (
            dict(workspace=" "),
            dict(clock=lambda: float("nan")),
            dict(modules="not-a-list"),
            dict(modules=["bad name"]),
        ):
            with self.assertRaises(ValueError):
                admin_snapshot(**dict(self.args, **bad_args))


class AdminServerTests(TestCase):
    def setUp(self):
        self.fake_snapshot = {
            "apiVersion": 1, "hubVersion": "0.40-rc1+91",
            "modules": ["read_bridge79"],
            "note": SECRET,
        }
        self.calls = []
        self.snapshot = lambda: self.fake_snapshot
        self.reload = lambda: {"reloaded": True, "note": SECRET}
        self.abort = lambda job: self.calls.append(job) or True
        self.server = AdminFallbackServer(
            token=TOKEN, snapshot=self.snapshot, reload=self.reload,
            abort=self.abort, port=0)
        self.server.start()
        self.addCleanup(self.server.close)

    def raw(self, request_bytes, recv_all=True):
        with socket.create_connection(("127.0.0.1", self.server.port), timeout=5) as sock:
            sock.sendall(request_bytes)
            chunks = []
            while True:
                data = sock.recv(4096)
                if not data:
                    break
                chunks.append(data)
                if not recv_all and b"\r\n\r\n" in b"".join(chunks):
                    break
        return b"".join(chunks)

    def call(self, method, path, *, body=None, token=TOKEN, host=None, extra=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.server.port, timeout=5)
        headers = {}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        if host is not None:
            headers["Host"] = host
        if extra:
            headers.update(extra)
        conn.request(method, path, body=body, headers=headers)
        resp = conn.getresponse()
        raw = resp.read()
        conn.close()
        return resp.status, dict(resp.getheaders()), raw

    def test_host_auth_and_headers(self):
        for token in (None, "wrong-token-0123456789"):
            status, headers, raw = self.call("GET", "/admin/v1/health", token=token)
            self.assertEqual(status, 401)
            self.assertEqual(json.loads(raw), {"ok": False, "error": "unauthorized"})
        status, headers, raw = self.call("GET", "/admin/v1/health",
                                         host="evil.example")
        self.assertEqual(status, 400)
        self.assertEqual(json.loads(raw)["error"], "invalid host")
        status, headers, raw = self.call("GET", "/admin/v1/health")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw), {
            "ok": True, "apiVersion": 1, "hubVersion": "0.40-rc1+91",
            "modules": ["read_bridge79"]})
        self.assertEqual(headers["Content-Type"], "application/json; charset=utf-8")
        self.assertEqual(headers["Cache-Control"], "no-store")
        self.assertEqual(headers["X-Content-Type-Options"], "nosniff")
        self.assertNotIn(TOKEN.encode(), raw)
        upper = f"LOCALHOST:{self.server.port}"
        self.assertEqual(self.call("GET", "/admin/v1/health", host=upper)[0], 200)

        status, _, raw = self.call("GET", "/admin/v1/snapshot")
        self.assertEqual(status, 200)
        body = json.loads(raw)
        self.assertTrue(body["ok"])
        self.assertNotIn("topSecretPassword99", raw.decode())
        self.assertNotIn(TOKEN, raw.decode())
        self.assertEqual(self.call("GET", "/admin/v1/nope")[0], 404)
        self.assertEqual(self.call("GET", "/admin/v1/health?x=1")[0], 404)
        for method in ("PUT", "DELETE", "PATCH", "OPTIONS"):
            status, _, raw = self.call(method, "/admin/v1/health")
            self.assertEqual(status, 405)
            self.assertEqual(json.loads(raw)["error"], "method not allowed")

    def test_framing_and_body_validation(self):
        base = (f"POST /admin/v1/reload HTTP/1.1\r\nHost: 127.0.0.1:{self.server.port}"
                f"\r\nAuthorization: Bearer {TOKEN}\r\n")
        for value, code in (("-5", b"400"), ("5x", b"400"), ("+5", b"400"),
                            (str(MAX_BODY + 1), b"413")):
            raw = self.raw((base + f"Content-Length: {value}\r\n\r\n").encode())
            self.assertIn(b"HTTP/1.1 " + code, raw.split(b"\r\n", 1)[0])
            self.assertIn(b"Content-Type: application/json", raw)
        missing = self.raw((base + "\r\n").encode())
        self.assertIn(b"HTTP/1.1 400", missing)
        self.assertIn(b"invalid content length", missing)
        for body in (b"not json", b"[1,2]", b'"text"'):
            status, _, raw = self.call("POST", "/admin/v1/reload", body=body)
            self.assertEqual(status, 400)
        status, _, raw = self.call("POST", "/admin/v1/reload", body=b'{"x":1}')
        self.assertEqual(status, 400)
        status, _, raw = self.call("POST", "/admin/v1/reload", body=b"")
        self.assertEqual(status, 200)
        parsed = json.loads(raw)
        self.assertTrue(parsed["ok"])
        self.assertNotIn("topSecretPassword99", raw.decode())
        self.assertEqual(self.call("POST", "/admin/v1/unknown", body=b"{}")[0], 404)

    def test_abort_and_reload_callbacks(self):
        status, _, raw = self.call("POST", "/admin/v1/abort",
                                   body=json.dumps({"job": "job-a"}).encode())
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw), {"ok": True, "job": "job-a"})
        self.assertEqual(self.calls, ["job-a"])
        for bad_body in (b"{}", b'{"job":"../x"}', b'{"job":"job-a","extra":1}',
                         b'{"job":1}', b'{"job":""}'):
            status, _, raw = self.call("POST", "/admin/v1/abort", body=bad_body)
            self.assertEqual(status, 400)
        self.assertEqual(self.calls, ["job-a"])

        self.server._abort = lambda job: False
        status, _, raw = self.call("POST", "/admin/v1/abort",
                                   body=b'{"job":"job-a"}')
        self.assertEqual(status, 409)
        self.assertEqual(json.loads(raw)["error"], "abort refused")

        def boom(job):
            raise RuntimeError(TOKEN + " " + SECRET)

        self.server._abort = boom
        status, _, raw = self.call("POST", "/admin/v1/abort",
                                   body=b'{"job":"job-a"}')
        self.assertEqual(status, 500)
        self.assertEqual(json.loads(raw)["error"], "abort failed")
        self.assertNotIn(TOKEN.encode(), raw)
        self.assertNotIn(b"topSecretPassword99", raw)

        self.server._reload = None
        status, _, raw = self.call("POST", "/admin/v1/reload", body=b"")
        self.assertEqual(status, 501)
        self.server._abort = None
        status, _, raw = self.call("POST", "/admin/v1/abort",
                                   body=b'{"job":"job-a"}')
        self.assertEqual(status, 501)

    def test_snapshot_failure_and_log_suppression(self):
        def boom():
            raise RuntimeError(TOKEN + " " + SECRET)

        self.server._snapshot = boom
        captured = io.StringIO()
        with redirect_stderr(captured):
            status, _, raw = self.call("GET", "/admin/v1/health")
        self.assertEqual(status, 500)
        self.assertEqual(json.loads(raw)["error"], "snapshot failed")
        self.assertNotIn(TOKEN, captured.getvalue())
        self.assertNotIn("topSecretPassword99", captured.getvalue())
        self.assertEqual(self.call("GET", "/admin/v1/unknown")[0], 404)
        self.server._snapshot = lambda: ["not", "a", "dict"]
        self.assertEqual(self.call("GET", "/admin/v1/health")[0], 500)

    def test_constructor_and_lifecycle(self):
        good = dict(token=TOKEN, snapshot=lambda: {"apiVersion": 1})
        bads = [
            dict(good, host="0.0.0.0"),
            dict(good, host="localhost"),
            dict(good, host="127.0.0.2"),
            dict(good, port=-1),
            dict(good, port=70000),
            dict(good, port=True),
            dict(good, port="80"),
            dict(good, token="short"),
            dict(good, token="has space 0123456789"),
            dict(good, token="T" * 513),
            dict(good, snapshot=None),
            dict(good, reload=1),
            dict(good, abort="x"),
        ]
        for kwargs in bads:
            with self.assertRaises(ValueError):
                AdminFallbackServer(**kwargs)
        server = AdminFallbackServer(**good)
        with self.assertRaises(RuntimeError):
            _ = server.base_url
        self.assertEqual(server.start(), server)
        first_port = server.port
        self.assertIsInstance(first_port, int)
        self.assertEqual(server.base_url, f"http://127.0.0.1:{first_port}")
        self.assertEqual(server.start(), server)
        self.assertEqual(server.port, first_port)
        server.close()
        server.close()
        self.assertIsNone(server.port)
        with self.assertRaises(RuntimeError):
            _ = server.base_url
        with AdminFallbackServer(**good) as ctx:
            self.assertIsInstance(ctx.port, int)
        self.assertIsNone(ctx.port)

    def test_partial_body_read_timeout(self):
        handler_cls = self.server._httpd.RequestHandlerClass
        self.assertEqual(handler_cls.timeout, 10)
        old = handler_cls.timeout
        handler_cls.timeout = 0.3
        try:
            with socket.create_connection(("127.0.0.1", self.server.port),
                                          timeout=4) as sock:
                request = (
                    f"POST /admin/v1/unknown HTTP/1.1\r\n"
                    f"Host: 127.0.0.1:{self.server.port}\r\n"
                    f"Authorization: Bearer {TOKEN}\r\n"
                    f"Content-Length: 100\r\n\r\n12345")
                sock.sendall(request.encode("ascii"))
                sock.settimeout(3)
                start = time.monotonic()
                chunks = []
                while True:
                    data = sock.recv(4096)
                    if not data:
                        break
                    chunks.append(data)
                elapsed = time.monotonic() - start
            raw = b"".join(chunks)
            self.assertLess(elapsed, 2.0)
            self.assertTrue(raw.startswith(b"HTTP/1.1 404"), raw[:80])
        finally:
            handler_cls.timeout = old
