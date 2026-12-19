from contextlib import redirect_stderr
import http.client
import io
import json
from pathlib import Path
import socket
from tempfile import mkdtemp
import time
from unittest import TestCase

from eventapi93 import EventApi93, _MAX_DRAIN_BODY
from eventstream92 import EventLog92
from test_usage_host82 import NOW_EPOCH
from threads65 import ThreadRoomStore

TOKEN = "test-events-token-0123456789"
SECRET = "password=topSecretPassword99"


class StreamReader:
    def __init__(self, port, path, token=TOKEN):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        request = (f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
                   f"Authorization: Bearer {token}\r\n\r\n")
        self.sock.sendall(request.encode("utf-8"))
        self.buf = b""

    def read_until(self, predicate, timeout=5):
        deadline = time.monotonic() + timeout
        while not predicate(self.buf):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError("timeout waiting for socket data: " + repr(self.buf[-300:]))
            self.sock.settimeout(remaining)
            chunk = self.sock.recv(4096)
            if not chunk:
                break
            self.buf += chunk
        return self.buf

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


def sse_events(raw):
    text = raw.split(b"\r\n\r\n", 1)[-1].decode("utf-8", "replace")
    events = []
    for block in text.split("\n\n"):
        if not block.strip() or block.lstrip().startswith(":"):
            continue
        fields = {}
        lines = block.split("\n")
        if not all(": " in line for line in lines):
            continue
        for line in lines:
            key, value = line.split(": ", 1)
            fields[key] = value
        if {"id", "event", "data"} <= set(fields):
            events.append({
                "id": int(fields["id"]),
                "event": fields["event"],
                "data": json.loads(fields["data"]),
            })
    return events


class EventApiTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="eventapi93_"))
        self.log = EventLog92(self.root / "events.db")
        self.api = EventApi93(log=self.log, workspace="east", token=TOKEN,
                              poll_interval=0.05, max_streams=4,
                              heartbeat_interval=0.1)
        self.api.start()
        self.addCleanup(self.api.close)
        self.seq = 0

    def add(self, kind="reasoning", data=None, ws="east", clock=lambda: NOW_EPOCH):
        self.seq += 1
        return self.log.append(workspace=ws, kind=kind,
                               data={"n": self.seq} if data is None else data,
                               clock=clock)

    def call(self, method, path, *, token=TOKEN, host=None, body=None, headers=None, port=None):
        conn = http.client.HTTPConnection("127.0.0.1", port or self.api.port, timeout=5)
        hdrs = {}
        if token is not None:
            hdrs["Authorization"] = "Bearer " + token
        if host is not None:
            hdrs["Host"] = host
        if headers:
            hdrs.update(headers)
        conn.request(method, path, body=body, headers=hdrs)
        resp = conn.getresponse()
        raw = resp.read()
        status = resp.status
        response_headers = dict(resp.getheaders())
        conn.close()
        return status, response_headers, raw

    def test_constructor_and_lifecycle(self):
        good = dict(log=self.log, workspace="east", token=TOKEN)
        bads = [
            dict(good, log=object()), dict(good, log=None),
            dict(good, workspace=" "), dict(good, workspace="password=topSecretPassword99"),
            dict(good, token="short"), dict(good, token="has space token 123456"),
            dict(good, token="T" * 513),
            dict(good, host="0.0.0.0"), dict(good, host="localhost"), dict(good, host="::1"),
            dict(good, port=-1), dict(good, port=70000), dict(good, port=True),
            dict(good, port="80"),
            dict(good, poll_interval=0), dict(good, poll_interval=6),
            dict(good, poll_interval=True), dict(good, poll_interval=float("nan")),
            dict(good, poll_interval="0.1"),
            dict(good, max_streams=0), dict(good, max_streams=65),
            dict(good, max_streams=True), dict(good, max_streams="2"),
            dict(good, heartbeat_interval=0.01), dict(good, heartbeat_interval=301),
            dict(good, heartbeat_interval=True), dict(good, heartbeat_interval=float("inf")),
            dict(good, heartbeat_interval="1"),
            dict(good, state_provider=1), dict(good, state_provider="state"),
        ]
        for kwargs in bads:
            with self.assertRaises(ValueError):
                EventApi93(**kwargs)
        server = EventApi93(**good)
        with self.assertRaises(RuntimeError):
            _ = server.base_url
        self.assertEqual(server.start(), server)
        port = server.port
        self.assertIsInstance(port, int)
        self.assertEqual(server.base_url, f"http://127.0.0.1:{port}")
        self.assertEqual(server.start(), server)
        self.assertEqual(server.port, port)
        server.close()
        server.close()
        self.assertIsNone(server.port)
        with self.assertRaises(RuntimeError):
            _ = server.base_url
        with EventApi93(log=self.log, workspace="east", token=TOKEN,
                        heartbeat_interval=None) as ctx:
            self.assertIsInstance(ctx.port, int)
        self.assertIsNone(ctx.port)

    def test_auth_host_headers_and_methods(self):
        for token in (None, "wrong-token-0123456789"):
            status, _, raw = self.call("GET", "/api/v1/events", token=token)
            self.assertEqual(status, 401)
            self.assertEqual(json.loads(raw), {"ok": False, "error": "unauthorized"})
        status, _, raw = self.call("GET", "/api/v1/events", host="evil.example")
        self.assertEqual(status, 400)
        self.assertEqual(json.loads(raw)["error"], "invalid host")
        status, headers, raw = self.call("GET", "/api/v1/events")
        self.assertEqual(status, 200)
        page = json.loads(raw)
        self.assertEqual((page["apiVersion"], page["workspace"], page["events"]),
                         (1, "east", []))
        self.assertEqual(headers["Content-Type"], "application/json; charset=utf-8")
        self.assertEqual(headers["Cache-Control"], "no-store")
        self.assertEqual(headers["X-Content-Type-Options"], "nosniff")
        self.assertNotIn(TOKEN.encode(), raw)
        self.assertEqual(self.call("GET", "/api/v1/events",
                                   host=f"LOCALHOST:{self.api.port}")[0], 200)
        for path in ("/api/v1/nope", "/api/v1/events/extra"):
            self.assertEqual(self.call("GET", path)[0], 404)
        status, _, raw = self.call("GET", "/api/v1/events#x")
        self.assertEqual(status, 400)
        self.assertEqual(json.loads(raw)["error"], "invalid query")
        for path in ("/api/v1/events?", "/api/v1/events/stream?"):
            status, _, raw = self.call("GET", path)
            self.assertEqual(status, 400, path)
            self.assertEqual(json.loads(raw)["error"], "invalid query")
        for method in ("POST", "PUT", "DELETE", "PATCH", "OPTIONS"):
            status, _, raw = self.call(method, "/api/v1/events")
            self.assertEqual(status, 405)
            self.assertEqual(json.loads(raw)["error"], "method not allowed")
            self.assertEqual(self.call(method, "/api/v1/events", token=None)[0], 401)

    def test_json_cursor_pagination_validation_and_isolation(self):
        for i in range(5):
            self.add(kind="reasoning", data={"i": i})
        self.add(kind="completed", data={"i": 99}, ws="west")
        status, _, raw = self.call("GET", "/api/v1/events?after=1&limit=2")
        self.assertEqual(status, 200)
        page = json.loads(raw)
        self.assertEqual([e["seq"] for e in page["events"]], [2, 3])
        self.assertEqual((page["earliestSeq"], page["lastSeq"], page["hasMore"]),
                         (1, 5, True))
        self.assertEqual([e["seq"] for e in json.loads(
            self.call("GET", "/api/v1/events?after=5")[2])["events"]], [])
        self.assertEqual(len(json.loads(self.call("GET", "/api/v1/events?limit=500")[2])["events"]), 5)
        for query in ("after=-1", "after=1e2", "after=%2B1", "after=1.0", "after=",
                      "after=1234567890123456", "limit=0", "limit=501", "limit=-1",
                      "limit=abc", "limit=1.5", "unknown=1", "after=1&after=2",
                      "limit=1&limit=2", "after=1&x=2"):
            status, _, raw = self.call("GET", "/api/v1/events?" + query)
            self.assertEqual(status, 400, query)
            self.assertEqual(json.loads(raw)["error"], "invalid query")
        secret = self.add(kind="tool_call", data={"note": SECRET})
        _, _, raw = self.call("GET", "/api/v1/events?after=5")
        self.assertEqual(json.loads(raw)["events"][0]["seq"], secret["seq"])
        self.assertNotIn("topSecretPassword99", raw.decode())
        self.log.prune(workspace="east", keep=2)
        status, _, raw = self.call("GET", "/api/v1/events?after=1")
        self.assertEqual(status, 409)
        self.assertEqual(json.loads(raw), {"ok": False, "error": "cursor expired",
                                           "after": 1, "earliestSeq": 5})
        status, _, raw = self.call("GET", "/api/v1/events?after=4")
        page = json.loads(raw)
        self.assertEqual(status, 200)
        self.assertEqual([e["seq"] for e in page["events"]], [5, 6])
        page = json.loads(self.call("GET", "/api/v1/events?after=0")[2])
        self.assertEqual([e["seq"] for e in page["events"]], [5, 6])

    def test_sse_replay_live_redaction_and_headers(self):
        self.add(kind="reasoning", data={"text": "thinking"})
        self.add(kind="tool_call", data={"tool": "search", "note": SECRET})
        reader = StreamReader(self.api.port, "/api/v1/events/stream?after=0")
        self.addCleanup(reader.close)
        try:
            raw = reader.read_until(lambda b: b"id: 2\n" in b)
            header_blob = raw.split(b"\r\n\r\n", 1)[0].decode("utf-8", "replace")
            self.assertIn("HTTP/1.1 200", header_blob.split("\r\n")[0])
            self.assertIn("Content-Type: text/event-stream; charset=utf-8", header_blob)
            self.assertIn("Cache-Control: no-cache", header_blob)
            self.assertIn("X-Accel-Buffering: no", header_blob)
            self.assertNotIn("topSecretPassword99", raw.decode("utf-8", "replace"))
            events = sse_events(raw)
            self.assertEqual([e["id"] for e in events], [1, 2])
            self.assertEqual([e["event"] for e in events], ["reasoning", "tool_call"])
            self.assertEqual(events[0]["data"]["apiVersion"], 1)
            self.assertEqual(events[0]["data"]["seq"], 1)
            self.assertEqual(events[1]["data"]["data"]["tool"], "search")
            self.add(kind="awaiting_input", data={"prompt": "allow?"})
            raw = reader.read_until(lambda b: b"id: 3\n" in b)
            events = sse_events(raw)
            self.assertEqual([e["id"] for e in events], [1, 2, 3])
            self.assertEqual(events[2]["event"], "awaiting_input")
            self.assertNotIn("topSecretPassword99", raw.decode("utf-8", "replace"))
        finally:
            reader.close()
        status, _, raw = self.call("GET", "/api/v1/events?after=2")
        self.assertEqual([e["seq"] for e in json.loads(raw)["events"]], [3])

    def test_stream_cursor_expired_invalid_query_and_heartbeat(self):
        for _ in range(4):
            self.add()
        self.log.prune(workspace="east", keep=1)
        reader = StreamReader(self.api.port, "/api/v1/events/stream?after=1")
        self.addCleanup(reader.close)
        raw = reader.read_until(lambda b: b"earliestSeq" in b)
        self.assertIn(b"HTTP/1.1 409", raw.split(b"\r\n", 1)[0])
        self.assertIn(b"cursor expired", raw)
        self.assertIn(b"earliestSeq", raw)
        reader.close()
        for query in ("after=-1", "after=abc", "after=", "after=1&after=2", "x=1"):
            status, _, raw = self.call("GET", "/api/v1/events/stream?" + query)
            self.assertEqual(status, 400, query)
            self.assertEqual(json.loads(raw)["error"], "invalid query")

        root2 = Path(mkdtemp(prefix="eventapi93hb_"))
        log2 = EventLog92(root2 / "events.db")
        api2 = EventApi93(log=log2, workspace="east", token=TOKEN,
                          poll_interval=0.05, max_streams=1,
                          heartbeat_interval=0.05)
        api2.start()
        self.addCleanup(api2.close)
        reader2 = StreamReader(api2.port, "/api/v1/events/stream?after=0")
        self.addCleanup(reader2.close)
        try:
            raw = reader2.read_until(lambda b: b": ping" in b)
            self.assertIn(b"text/event-stream", raw.split(b"\r\n\r\n", 1)[0])
            # One stream allowed: a second stream must be refused cleanly.
            status, _, body = self.call("GET", "/api/v1/events/stream?after=0",
                                        port=api2.port)
            self.assertEqual(status, 503)
            self.assertEqual(json.loads(body)["error"], "stream capacity reached")
            reader2.close()
            deadline = time.monotonic() + 3
            accepted = False
            while time.monotonic() < deadline:
                probe = StreamReader(api2.port, "/api/v1/events/stream?after=0")
                try:
                    raw = probe.read_until(lambda b: b"\r\n" in b, timeout=1)
                    if b"HTTP/1.1 200" in raw.split(b"\r\n", 1)[0]:
                        accepted = True
                        break
                finally:
                    probe.close()
                time.sleep(0.05)
            self.assertTrue(accepted)
        finally:
            reader2.close()
        status, _, raw = self.call("GET", "/api/v1/events", port=api2.port)
        self.assertEqual(status, 200)

    def test_log_suppression(self):
        self.add(data={"note": SECRET})
        captured = io.StringIO()
        with redirect_stderr(captured):
            self.call("GET", "/api/v1/events")
            reader = StreamReader(self.api.port, "/api/v1/events/stream?after=0")
            try:
                reader.read_until(lambda b: b"id: 1\n" in b)
            finally:
                reader.close()
        output = captured.getvalue()
        self.assertNotIn(TOKEN, output)
        self.assertNotIn("topSecretPassword99", output)

    def test_message_pagination_endpoints(self):
        rooms_path = self.root / "rooms.db"
        store = ThreadRoomStore(rooms_path)
        store.register_member("east", "u1", "未晞", "姊姊", True)
        room = store.manage_room(workspace="east", bot_id="u1", action="create",
                                 name="魚缸大廳", member_bot_ids=["u1"], is_chief=True)
        rid = room["roomId"]
        for i in range(3):
            store.post_to_room(workspace="east", bot_id="u1", room_id=rid,
                               message=f"room-{i} " + (SECRET if i == 1 else ""))
        thread = store.start_thread(workspace="east", bot_id="u1",
                                    title="主對話", message="thread-0")
        tid = thread["threadId"]
        store.post_to_thread(workspace="east", bot_id="u1", thread_id=tid,
                             message="thread-1 " + SECRET, wake=True)
        server = EventApi93(log=self.log, workspace="east", token=TOKEN,
                            poll_interval=0.05, max_streams=2,
                            heartbeat_interval=None, rooms_path=rooms_path)
        server.start()
        self.addCleanup(server.close)
        before = rooms_path.read_bytes()
        status, _, raw = self.call("GET", f"/api/v1/rooms/{rid}/messages?limit=2",
                                   port=server.port)
        self.assertEqual(status, 200)
        page = json.loads(raw)
        self.assertEqual(page["roomId"], rid)
        self.assertEqual(page["total"], 3)
        self.assertTrue(page["hasMore"])
        self.assertEqual([m["seq"] for m in page["messages"]], [1, 2])
        self.assertEqual(page["nextCursor"], 2)
        self.assertNotIn("topSecretPassword99", raw.decode())
        status, _, raw = self.call(
            "GET", f"/api/v1/rooms/{rid}/messages?after=2&limit=2", port=server.port)
        page = json.loads(raw)
        self.assertEqual(status, 200)
        self.assertEqual([m["seq"] for m in page["messages"]], [3])
        self.assertFalse(page["hasMore"])
        self.assertEqual(page["nextCursor"], 3)
        status, _, raw = self.call("GET", f"/api/v1/threads/{tid}/messages",
                                   port=server.port)
        self.assertEqual(status, 200)
        page = json.loads(raw)
        self.assertEqual(page["threadId"], tid)
        self.assertEqual(page["total"], 2)
        self.assertEqual([m["seq"] for m in page["messages"]], [1, 2])
        self.assertNotIn("topSecretPassword99", raw.decode())
        self.assertEqual(rooms_path.read_bytes(), before)

        status, _, raw = self.call("GET", "/api/v1/rooms/room_missing/messages",
                                   port=server.port)
        self.assertEqual(status, 404)
        self.assertEqual(json.loads(raw)["error"], "room not found")
        status, _, raw = self.call("GET", "/api/v1/threads/thr_missing/messages",
                                   port=server.port)
        self.assertEqual(status, 404)
        self.assertEqual(json.loads(raw)["error"], "thread not found")
        for query in ("after=-1", "limit=0", "limit=201", "x=1", ""):
            path = f"/api/v1/rooms/{rid}/messages"
            if query != "":
                path += "?" + query
            else:
                path += "?"
            status, _, raw = self.call("GET", path, port=server.port)
            self.assertEqual(status, 400, path)
            self.assertEqual(json.loads(raw)["error"], "invalid query")
        self.assertEqual(self.call("GET", f"/api/v1/rooms/{rid}/messages",
                                   port=server.port, token=None)[0], 401)
        self.assertEqual(self.call("GET", f"/api/v1/rooms/{rid}/messages",
                                   port=server.port, host="evil.example")[0], 400)
        self.assertEqual(self.call("POST", f"/api/v1/rooms/{rid}/messages",
                                   port=server.port)[0], 405)
        status, _, raw = self.call("GET", f"/api/v1/rooms/{rid}/messages")
        self.assertEqual(status, 501)
        self.assertEqual(json.loads(raw)["error"], "messages unavailable")

        missing_rooms = self.root / "absent_rooms.db"
        missing_server = EventApi93(log=self.log, workspace="east", token=TOKEN,
                                    poll_interval=0.05, max_streams=1,
                                    heartbeat_interval=None, rooms_path=missing_rooms)
        missing_server.start()
        self.addCleanup(missing_server.close)
        status, _, raw = self.call("GET", f"/api/v1/rooms/{rid}/messages",
                                   port=missing_server.port)
        self.assertEqual(status, 503)
        self.assertEqual(json.loads(raw)["error"], "messages unavailable")
        self.assertFalse(missing_rooms.exists())

    def test_authenticator_session_binding(self):
        for extra in (
            dict(token=None, authenticate=None),
            dict(token=TOKEN, authenticate=123),
            dict(token=TOKEN, authenticate=lambda token: ("east", "u1")),
        ):
            with self.assertRaises(ValueError):
                EventApi93(log=self.log, workspace="east", **extra)
        calls = []
        provider_calls = []

        def provider():
            provider_calls.append(1)
            return {"apiVersion": 1, "workspace": "east"}

        def authenticate(candidate):
            calls.append(candidate)
            if candidate == "session-valid-123456":
                return ("east", "u1")
            if candidate == "session-west-123456":
                return ("west", "u1")
            if candidate == "session-badshape":
                return ["east", "u1"]
            if candidate == "session-raises":
                raise RuntimeError("boom")
            return None

        self.add(kind="completed", data={"ok": True})
        srv = EventApi93(log=self.log, workspace="east", token=None,
                         authenticate=authenticate, poll_interval=0.05,
                         max_streams=2, heartbeat_interval=None,
                         state_provider=provider)
        srv.start()
        self.addCleanup(srv.close)
        self.assertEqual(calls, [])
        status, _, raw = self.call("GET", "/api/v1/state",
                                   port=srv.port, token="session-valid-123456")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["workspace"], "east")
        self.assertEqual(provider_calls, [1])
        status, _, raw = self.call("GET", "/api/v1/events?limit=5",
                                   port=srv.port, token="session-valid-123456")
        self.assertEqual(status, 200)
        self.assertEqual(len(json.loads(raw)["events"]), 1)
        for bad in ("session-unknown-123456", "session-west-123456",
                    "session-badshape", "session-raises"):
            status, _, raw = self.call("GET", "/api/v1/state",
                                       port=srv.port, token=bad)
            self.assertEqual(status, 401, bad)
            self.assertNotIn(b"session-", raw)
        self.assertEqual(provider_calls, [1])
        status, _, raw = self.call("GET", "/api/v1/state", port=srv.port,
                                   token=None)
        self.assertEqual(status, 401)
        before = len(calls)
        self.assertEqual(self.call("GET", "/api/v1/state", port=srv.port,
                                   host="evil.example",
                                   token="session-valid-123456")[0], 400)
        self.assertEqual(len(calls), before)

    def test_state_endpoint_with_provider(self):
        self.add(kind="completed", data={"ok": True})
        status, _, raw = self.call("GET", "/api/v1/state")
        self.assertEqual(status, 501)
        self.assertEqual(json.loads(raw), {"ok": False, "error": "state unavailable"})
        calls = []
        snapshot = {"apiVersion": 1, "workspace": "east",
                    "jobs": {"total": 1, "items": [{"id": "job-1"}]},
                    "rooms": {"available": False, "items": []}}

        def provider():
            calls.append(1)
            return snapshot

        srv = EventApi93(log=self.log, workspace="east", token=TOKEN,
                         poll_interval=0.05, max_streams=2,
                         heartbeat_interval=None, state_provider=provider)
        srv.start()
        self.addCleanup(srv.close)
        status, headers, raw = self.call("GET", "/api/v1/state", port=srv.port)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw), snapshot)
        self.assertEqual(headers["Cache-Control"], "no-store")
        self.assertEqual(calls, [1])
        self.assertEqual(self.call("GET", "/api/v1/state", port=srv.port,
                                   token=None)[0], 401)
        self.assertEqual(self.call("GET", "/api/v1/state", port=srv.port,
                                   host="evil.example")[0], 400)
        self.assertEqual(calls, [1])
        status, _, raw = self.call("GET", "/api/v1/state?x=1", port=srv.port)
        self.assertEqual(status, 400)
        self.assertEqual(json.loads(raw)["error"], "invalid query")
        status, _, raw = self.call("GET", "/api/v1/state?", port=srv.port)
        self.assertEqual(status, 400)
        self.assertEqual(json.loads(raw)["error"], "invalid query")
        status, _, raw = self.call("POST", "/api/v1/state", port=srv.port)
        self.assertEqual(status, 405)

        def boom():
            raise RuntimeError(TOKEN + " " + SECRET)

        srv._state_provider = boom
        status, _, raw = self.call("GET", "/api/v1/state", port=srv.port)
        self.assertEqual(status, 500)
        self.assertEqual(json.loads(raw), {"ok": False, "error": "state failed"})
        self.assertNotIn(TOKEN.encode(), raw)
        self.assertNotIn(b"topSecretPassword99", raw)
        srv._state_provider = lambda: ["not", "a", "dict"]
        status, _, raw = self.call("GET", "/api/v1/state", port=srv.port)
        self.assertEqual(status, 500)
        self.assertNotIn(TOKEN.encode(), raw)

    def test_poll_disconnect_without_heartbeat_and_malformed_target(self):
        root2 = Path(mkdtemp(prefix="eventapi93poll_"))
        log2 = EventLog92(root2 / "events.db")
        api2 = EventApi93(log=log2, workspace="east", token=TOKEN,
                          poll_interval=0.05, max_streams=1,
                          heartbeat_interval=None)
        api2.start()
        self.addCleanup(api2.close)
        reader = StreamReader(api2.port, "/api/v1/events/stream?after=0")
        self.addCleanup(reader.close)
        try:
            raw = reader.read_until(lambda b: b"\r\n\r\n" in b)
            self.assertIn(b"HTTP/1.1 200", raw.split(b"\r\n", 1)[0])
            reader.close()
            deadline = time.monotonic() + 3
            accepted = False
            while time.monotonic() < deadline:
                probe = StreamReader(api2.port, "/api/v1/events/stream?after=0")
                try:
                    raw = probe.read_until(lambda b: b"\r\n" in b, timeout=1)
                    if b"HTTP/1.1 200" in raw.split(b"\r\n", 1)[0]:
                        accepted = True
                        break
                finally:
                    probe.close()
                time.sleep(0.05)
            self.assertTrue(accepted)
        finally:
            reader.close()
        request = (f"GET http://[::1 HTTP/1.1\r\nHost: 127.0.0.1:{self.api.port}\r\n"
                   f"Authorization: Bearer {TOKEN}\r\n\r\n")
        with socket.create_connection(("127.0.0.1", self.api.port), timeout=5) as sock:
            sock.sendall(request.encode("utf-8"))
            chunks = []
            while True:
                data = sock.recv(4096)
                if not data:
                    break
                chunks.append(data)
        raw = b"".join(chunks)
        self.assertIn(b"HTTP/1.1 400", raw.split(b"\r\n", 1)[0])
        self.assertIn(b"invalid query", raw)
        status, _, _ = self.call("GET", "/api/v1/events")
        self.assertEqual(status, 200)

    def test_message_write_endpoints(self):
        rooms_path = self.root / "rooms_write.db"
        store = ThreadRoomStore(rooms_path)
        store.register_member("east", "u1", "未晞", "姊姊", True)
        store.register_member("east", "u2", "未央", "妹妹", False)
        room = store.manage_room(workspace="east", bot_id="u1", action="create",
                                 name="魚缸大廳", member_bot_ids=["u1"], is_chief=True)
        rid = room["roomId"]
        thread = store.start_thread(workspace="east", bot_id="u1",
                                    title="主對話", message="開場")
        tid = thread["threadId"]
        tokens = {"session-writer-123456": ("east", "u1"),
                  "session-reader-123456": ("east", "u2"),
                  "session-ghost-123456": ("east", "ghost")}

        def auth(candidate):
            return tokens.get(candidate)

        good = dict(log=self.log, workspace="east", token=None, authenticate=auth,
                    rooms_path=rooms_path, allow_writes=True, poll_interval=0.05,
                    max_streams=2, heartbeat_interval=None)
        for bad in (
            dict(log=self.log, workspace="east", token=TOKEN, allow_writes=True),
            dict(good, rooms_path=None),
            dict(good, allow_writes=1),
        ):
            with self.assertRaises(ValueError):
                EventApi93(**bad)
        with self.assertRaises(ValueError):
            EventApi93(log=self.log, workspace="east", token=TOKEN, allow_writes=True,
                       rooms_path=rooms_path)
        srv = EventApi93(**good)
        srv.start()
        self.addCleanup(srv.close)
        writer = "session-writer-123456"
        reader = "session-reader-123456"
        readonly = EventApi93(log=self.log, workspace="east", token=None,
                              authenticate=auth, rooms_path=rooms_path,
                              poll_interval=0.05, max_streams=2,
                              heartbeat_interval=None)
        readonly.start()
        self.addCleanup(readonly.close)
        status, _, raw = self.call(
            "POST", f"/api/v1/rooms/{rid}/messages", port=readonly.port,
            token=writer, body=json.dumps({"message": "不可寫"}).encode())
        self.assertEqual(status, 405)
        body = json.dumps({"message": "新訊息 " + SECRET,
                           "mentionIds": ["u1"], "attachVoiceNote": True}).encode()
        status, _, raw = self.call("POST", f"/api/v1/rooms/{rid}/messages",
                                   port=srv.port, token=writer, body=body)
        self.assertEqual(status, 200)
        sent = json.loads(raw)
        self.assertEqual(sent["roomId"], rid)
        self.assertEqual(sent["senderBotId"], "u1")
        self.assertEqual(sent["mentionIds"], ["u1"])
        self.assertIs(sent["attachVoiceNote"], True)
        self.assertNotIn("topSecretPassword99", raw.decode())
        status, _, raw = self.call("GET", f"/api/v1/rooms/{rid}/messages",
                                   port=srv.port, token=writer)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["total"], 1)
        self.assertNotIn("topSecretPassword99", raw.decode())
        status, _, raw = self.call("POST", f"/api/v1/rooms/{rid}/messages",
                                   port=srv.port, token=reader,
                                   body=json.dumps({"message": "不可"}).encode())
        self.assertEqual(status, 403)
        self.assertEqual(json.loads(raw)["error"], "forbidden")
        status, _, raw = self.call("POST", "/api/v1/rooms/room_missing/messages",
                                   port=srv.port, token=writer,
                                   body=json.dumps({"message": "x"}).encode())
        self.assertEqual(status, 404)
        for payload in ({"message": "x", "extra": 1}, {}, {"message": ""}):
            status, _, raw = self.call("POST", f"/api/v1/rooms/{rid}/messages",
                                       port=srv.port, token=writer,
                                       body=json.dumps(payload).encode())
            self.assertEqual(status, 400, payload)
        status, _, _ = self.call("POST", f"/api/v1/rooms/{rid}/messages",
                                 port=srv.port, token=writer, body=b"{bad")
        self.assertEqual(status, 400)
        thread_body = json.dumps({"message": "回覆 " + SECRET, "wake": True,
                                  "deliveryId": "delivery-http-1"}).encode()
        status, _, raw = self.call("POST", f"/api/v1/threads/{tid}/messages",
                                   port=srv.port, token=writer, body=thread_body)
        self.assertEqual(status, 200)
        first = json.loads(raw)
        self.assertIs(first["wake"], True)
        self.assertIs(first["deduped"], False)
        self.assertNotIn("topSecretPassword99", raw.decode())
        status, _, raw = self.call("POST", f"/api/v1/threads/{tid}/messages",
                                   port=srv.port, token=writer, body=thread_body)
        self.assertEqual(status, 200)
        self.assertIs(json.loads(raw)["deduped"], True)
        self.assertEqual(json.loads(raw)["messageId"], first["messageId"])
        conflict = json.dumps({"message": "不同", "deliveryId": "delivery-http-1"}).encode()
        status, _, raw = self.call("POST", f"/api/v1/threads/{tid}/messages",
                                   port=srv.port, token=writer, body=conflict)
        self.assertEqual(status, 409)
        self.assertEqual(self.call("POST", f"/api/v1/rooms/{rid}/messages",
                                   port=srv.port, token=None, body=body)[0], 401)
        self.assertEqual(self.call("POST", f"/api/v1/rooms/{rid}/messages",
                                   port=srv.port, token=writer, body=body,
                                   host="evil.example")[0], 400)
        self.assertEqual(self.call("PUT", f"/api/v1/rooms/{rid}/messages",
                                   port=srv.port, token=writer, body=body)[0], 405)
        status, _, raw = self.call("GET", f"/api/v1/threads/{tid}/messages",
                                   port=srv.port, token=writer)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["total"], 2)
        self.assertGreaterEqual(_MAX_DRAIN_BODY, 262144)
        large = b'{"message":"' + b"x" * 200000 + b'"}'
        for _ in range(3):
            status, _, raw = self.call(
                "POST", f"/api/v1/rooms/{rid}/messages", port=srv.port,
                token=writer, body=large)
            self.assertEqual(status, 413)
            self.assertEqual(json.loads(raw), {"ok": False, "error": "body too large"})
        create_body = json.dumps({"title": "新串 " + SECRET,
                                  "message": "開始 " + SECRET,
                                  "helper": True, "reportBack": True}).encode()
        status, _, raw = self.call("POST", "/api/v1/threads", port=srv.port,
                                   token=writer, body=create_body)
        self.assertEqual(status, 200)
        created = json.loads(raw)
        new_tid = created["threadId"]
        self.assertEqual(created["botId"], "u1")
        self.assertEqual(created["messageCount"], 1)
        self.assertIs(created["helper"], True)
        self.assertIs(created["reportBack"], True)
        self.assertNotIn("topSecretPassword99", raw.decode())
        status, _, raw = self.call("GET", f"/api/v1/threads/{new_tid}/messages",
                                   port=srv.port, token=writer)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["total"], 1)
        status, _, raw = self.call(
            "POST", "/api/v1/threads", port=srv.port, token=reader,
            body=json.dumps({"title": "她的串", "message": "你好"}).encode())
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["botId"], "u2")
        for payload in ({"title": "t", "message": "m", "x": 1}, {"title": "t"},
                        {"message": "m"}, {"title": "", "message": "m"}):
            status, _, raw = self.call("POST", "/api/v1/threads", port=srv.port,
                                       token=writer, body=json.dumps(payload).encode())
            self.assertEqual(status, 400, payload)
        self.assertEqual(self.call("POST", "/api/v1/threads", port=srv.port,
                                   token=writer, body=b"{bad")[0], 400)
        self.assertEqual(self.call("POST", "/api/v1/threads", port=srv.port,
                                   token=None, body=create_body)[0], 401)
        self.assertEqual(self.call("POST", "/api/v1/threads", port=srv.port,
                                   token=writer, body=create_body,
                                   host="evil.example")[0], 400)
        status, _, raw = self.call("POST", "/api/v1/threads", port=readonly.port,
                                   token=writer, body=create_body)
        self.assertEqual(status, 405)
        status, _, raw = self.call("POST", "/api/v1/threads", port=srv.port,
                                   token="session-ghost-123456", body=create_body)
        self.assertEqual(status, 403)
        self.assertEqual(json.loads(raw)["error"], "forbidden")
        status, _, raw = self.call(
            "POST", "/api/v1/threads", port=srv.port, token=writer,
            body=json.dumps({"title": "t", "message": "m",
                             "parentThread": "thr_missing"}).encode())
        self.assertEqual(status, 404)
        self.assertEqual(json.loads(raw)["error"], "parent thread not found")
        room_body = json.dumps({"name": "新房 " + SECRET,
                                "memberBotIds": ["u1"],
                                "bulletin": "公告 " + SECRET}).encode()
        status, _, raw = self.call("POST", "/api/v1/rooms", port=srv.port,
                                   token=writer, body=room_body)
        self.assertEqual(status, 200)
        new_room = json.loads(raw)
        self.assertTrue(new_room["roomId"].startswith("room_"))
        self.assertEqual(new_room["memberBotIds"], ["u1"])
        self.assertNotIn("topSecretPassword99", raw.decode())
        status, _, raw = self.call("POST", "/api/v1/rooms", port=srv.port,
                                   token=reader, body=room_body)
        self.assertEqual(status, 403)
        self.assertEqual(json.loads(raw)["error"], "forbidden")
        status, _, raw = self.call("POST", "/api/v1/rooms", port=srv.port,
                                   token="session-ghost-123456", body=room_body)
        self.assertEqual(status, 403)
        for payload in ({"name": "x", "extra": 1}, {}, {"name": ""}):
            status, _, raw = self.call("POST", "/api/v1/rooms", port=srv.port,
                                       token=writer, body=json.dumps(payload).encode())
            self.assertEqual(status, 400, payload)
        self.assertEqual(self.call("POST", "/api/v1/rooms", port=srv.port,
                                   token=writer, body=b"{bad")[0], 400)
        self.assertEqual(self.call("POST", "/api/v1/rooms", port=srv.port,
                                   token=None, body=room_body)[0], 401)
        self.assertEqual(self.call("POST", "/api/v1/rooms", port=readonly.port,
                                   token=writer, body=room_body)[0], 405)
        rooms_missing = self.root / "rooms_missing.db"
        rooms_srv = EventApi93(log=self.log, workspace="east", token=None,
                               authenticate=auth, rooms_path=rooms_missing,
                               allow_writes=True, poll_interval=0.05,
                               max_streams=1, heartbeat_interval=None)
        rooms_srv.start()
        self.addCleanup(rooms_srv.close)
        status, _, raw = self.call("POST", "/api/v1/rooms", port=rooms_srv.port,
                                   token=writer, body=room_body)
        self.assertEqual(status, 503)
        self.assertEqual(json.loads(raw)["error"], "rooms unavailable")
        self.assertFalse(rooms_missing.exists())
        new_rid = new_room["roomId"]
        manage_path = f"/api/v1/rooms/{new_rid}/manage"
        before_invalid = rooms_path.read_bytes()
        for bad in (["x"], {"a": 1}, [], {}, None, True, 0, 1.5, "", "unknown"):
            with self.subTest(invalid_action=bad):
                status, _, raw = self.call("POST", manage_path, port=srv.port,
                    token=writer, body=json.dumps({"action": bad}).encode())
                self.assertEqual(status, 400)
                self.assertEqual(json.loads(raw), {"ok": False, "error": "invalid message"})
                self.assertEqual(rooms_path.read_bytes(), before_invalid)
        status, _, raw = self.call(
            "POST", manage_path, port=srv.port, token=writer,
            body=json.dumps({"action": "rename", "name": "改名 " + SECRET}).encode())
        self.assertEqual(status, 200)
        renamed = json.loads(raw)
        self.assertNotIn("topSecretPassword99", raw.decode())
        self.assertEqual(renamed["roomId"], new_rid)
        status, _, raw = self.call(
            "POST", manage_path, port=srv.port, token=writer,
            body=json.dumps({"action": "add_members",
                             "memberBotIds": ["u2"]}).encode())
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["memberBotIds"], ["u1", "u2"])
        status, _, raw = self.call(
            "POST", f"/api/v1/rooms/{new_rid}/messages", port=srv.port,
            token=reader, body=json.dumps({"message": "加入後發言"}).encode())
        self.assertEqual(status, 200)
        status, _, raw = self.call(
            "POST", manage_path, port=srv.port, token=writer,
            body=json.dumps({"action": "remove_members",
                             "memberBotIds": ["u2"]}).encode())
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["memberBotIds"], ["u1"])
        status, _, raw = self.call(
            "POST", manage_path, port=srv.port, token=writer,
            body=json.dumps({"action": "set_bulletin",
                             "bulletin": "新公告 " + SECRET}).encode())
        self.assertEqual(status, 200)
        self.assertNotIn("topSecretPassword99", raw.decode())
        status, _, raw = self.call(
            "POST", manage_path, port=srv.port, token=writer,
            body=json.dumps({"action": "new_thread"}).encode())
        self.assertEqual(status, 200)
        swapped = json.loads(raw)
        self.assertNotEqual(swapped["currentThreadId"], swapped["previousThreadId"])
        status, _, raw = self.call(
            "POST", manage_path, port=srv.port, token=reader,
            body=json.dumps({"action": "rename", "name": "不可"}).encode())
        self.assertEqual(status, 403)
        status, _, raw = self.call(
            "POST", manage_path, port=srv.port, token="session-ghost-123456",
            body=json.dumps({"action": "rename", "name": "不可"}).encode())
        self.assertEqual(status, 403)
        for payload in ({"action": "rename", "name": "x", "x": 1},
                        {"action": "evil"}, {"action": "rename"},
                        {"action": "add_members"}, {"action": "set_bulletin"}):
            status, _, raw = self.call("POST", manage_path, port=srv.port,
                                       token=writer, body=json.dumps(payload).encode())
            self.assertEqual(status, 400, payload)
        status, _, raw = self.call(
            "POST", "/api/v1/rooms/room_missing/manage", port=srv.port,
            token=writer, body=json.dumps({"action": "new_thread"}).encode())
        self.assertEqual(status, 404)
        self.assertEqual(self.call("POST", manage_path, port=readonly.port,
                                   token=writer,
                                   body=json.dumps({"action": "new_thread"}).encode())[0], 405)
        status, _, raw = self.call("POST", manage_path, port=rooms_srv.port,
                                   token=writer,
                                   body=json.dumps({"action": "new_thread"}).encode())
        self.assertEqual(status, 503)
        self.assertEqual(json.loads(raw)["error"], "rooms unavailable")
        missing = self.root / "threads_missing.db"
        missing_srv = EventApi93(log=self.log, workspace="east", token=None,
                                 authenticate=auth, rooms_path=missing,
                                 allow_writes=True, poll_interval=0.05,
                                 max_streams=1, heartbeat_interval=None)
        missing_srv.start()
        self.addCleanup(missing_srv.close)
        status, _, raw = self.call("POST", "/api/v1/threads", port=missing_srv.port,
                                   token=writer, body=create_body)
        self.assertEqual(status, 503)
        self.assertEqual(json.loads(raw)["error"], "threads unavailable")
        self.assertFalse(missing.exists())
