"""Step 160: live reply delta events on the #41 Home stream.

Everything runs offline with loopback fake SSE providers, temporary SQLite
stores and the offline host; no real provider, credential or remote host is
used.  Covers:
1. message.delta events during generation with threadId/botId/replyId/seq and
   a closing message.delta.done + formal message event sharing the replyId;
2. fragments never enter conversation history and delivery retries or a
   partial-stream disconnect never duplicate a formal reply;
3. thread-scoped visibility on JSON and SSE reads and secret redaction equal to
   the completed message;
4. write throttling (32 characters or 50 ms, remainder flushed on finish).
"""
from contextlib import closing
from datetime import datetime, timezone
import http.client
import json
import os
from pathlib import Path
from tempfile import mkdtemp
import threading
import time
from unittest import TestCase
from unittest.mock import patch

from agent_loop77 import AgentToolCatalog77, AgentTurnRunner77, ApprovalGateStore77
from daemon_host75 import NotificationStore75
from eventapi93 import EventApi93
from eventstream92 import EventLog92, format_sse
from host_auth72 import HostLogins
from host_model134 import HostModel134
from message_delta160 import (
    DELTA_DONE_KIND,
    DELTA_KIND,
    DeltaStream160,
    FLUSH_CHARS,
    FLUSH_INTERVAL_SECONDS,
    MAX_DELTA_CHARS,
    event_visible_to_principal,
)
from message_events126 import emit_message, message_event
from provider_host145 import ProviderRouter145
from providers29 import ProviderRegistry
from session_auth100 import EventSessionAuth
from session_daemon112 import SessionDaemon112
from team_gov67 import TeamGovStore
from thread_reply133 import ThreadReply133
from threads65 import ThreadRoomStore
from workflow_host71 import WorkflowHost

WS = "home"
CLOUD = "miki-cloud"
LOCAL = "miki-local"
OWNER = "cmeow"
GUEST = "guest"
PASSPHRASE = "correct-horse-battery-160"
MODEL = "fake-step160-model"
TOKEN_ENV = "FISHHUB_STEP160_TEST_TOKEN"
TOKEN = "sk-step160-verysecret-token-abc123"


def _sse_start(handler):
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream; charset=utf-8")
    handler.send_header("Cache-Control", "no-cache")
    handler.send_header("Connection", "close")
    handler.end_headers()
    handler.close_connection = True


def _sse_chunk(handler, piece, model=MODEL):
    payload = {
        "id": "chatcmpl-step160",
        "object": "chat.completion.chunk",
        "model": model,
        "choices": [{"index": 0, "delta": {"content": piece},
                     "finish_reason": None}],
    }
    handler.wfile.write(
        ("data: " + json.dumps(payload, ensure_ascii=False) + "\n\n")
        .encode("utf-8"))
    handler.wfile.flush()


def _sse_finish(handler, model=MODEL):
    final = {
        "id": "chatcmpl-step160",
        "object": "chat.completion.chunk",
        "model": model,
        "choices": [{"index": 0, "delta": {},
                     "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 4, "completion_tokens": 3},
    }
    handler.wfile.write(
        ("data: " + json.dumps(final, ensure_ascii=False) + "\n\n")
        .encode("utf-8"))
    handler.wfile.write(b"data: [DONE]\n\n")
    handler.wfile.flush()


class FakeProvider160:
    """Scripted loopback OpenAI-compatible SSE server."""

    def __init__(self, script):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        self.requests = []
        self.lock = threading.Lock()
        self.script = script
        self._httpd = None
        self._thread = None
        self.port = None
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                return

            def do_POST(self):
                try:
                    length = int(self.headers.get("Content-Length", "0"))
                except ValueError:
                    length = -1
                raw = b""
                if 0 < length <= 4_000_000:
                    raw = self.rfile.read(length)
                try:
                    body = json.loads(raw.decode("utf-8"))
                except Exception:
                    body = None
                entry = {
                    "path": self.path,
                    "headers": {k.lower(): v for k, v in self.headers.items()},
                    "body": body,
                }
                with owner.lock:
                    owner.requests.append(entry)
                    index = len(owner.requests)
                try:
                    owner.script(owner, entry, self, index)
                except Exception:
                    try:
                        self.close_connection = True
                    except Exception:
                        pass

        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._httpd.daemon_threads = True
        self.port = self._httpd.server_address[1]
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            kwargs={"poll_interval": 0.02}, daemon=True)
        self._thread.start()

    @property
    def base_url(self):
        return "http://127.0.0.1:%d/v1" % self.port

    def count(self):
        with self.lock:
            return len(self.requests)

    def close(self):
        httpd = self._httpd
        self._httpd = None
        if httpd is not None:
            try:
                httpd.shutdown()
            finally:
                httpd.server_close()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=3)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False


class DeltaUnitTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="step160unit_"))
        self.log = EventLog92(self.root / "events.db")
        self.now = [100.0]

    def _stream(self, reply_id="reply-1"):
        return DeltaStream160(
            log=self.log, workspace=WS, thread_id="thr-1", bot_id=LOCAL,
            reply_id=reply_id, clock=lambda: self.now[0])

    def test_throttle_by_chars_time_and_final_flush(self):
        self.assertEqual(FLUSH_INTERVAL_SECONDS, 0.05)
        self.assertEqual(FLUSH_CHARS, 32)
        stream = self._stream()
        self.assertEqual(stream.feed("a" * 31), 0)
        self.assertEqual(self.log.read(workspace=WS)["events"], [])
        # 32nd pending character flushes without waiting for the timer.
        self.assertEqual(stream.feed("b"), 1)
        events = self.log.read(workspace=WS)["events"]
        self.assertEqual(len(events), 1)
        data = events[0]["data"]
        self.assertEqual(events[0]["kind"], DELTA_KIND)
        self.assertEqual(data["delta"], "a" * 31 + "b")
        self.assertEqual(data["seq"], 1)
        self.assertEqual(data["offset"], 0)
        self.assertEqual(data["threadId"], "thr-1")
        self.assertEqual(data["botId"], LOCAL)
        self.assertEqual(data["replyId"], "reply-1")
        # Below both thresholds: still buffered.
        self.now[0] += 0.01
        self.assertEqual(stream.feed("xy"), 0)
        self.assertEqual(len(self.log.read(workspace=WS)["events"]), 1)
        # Time threshold reached: pending text flushes with the next piece.
        self.now[0] += 0.06
        self.assertEqual(stream.feed("z"), 1)
        events = self.log.read(workspace=WS)["events"]
        self.assertEqual(len(events), 2)
        self.assertEqual(events[1]["data"]["delta"], "xyz")
        self.assertEqual(events[1]["data"]["seq"], 2)
        self.assertEqual(events[1]["data"]["offset"], 32)
        summary = stream.finish(status="completed", message_id="tmsg_reply")
        self.assertEqual(summary["chunks"], 2)
        self.assertEqual(summary["chars"], 35)
        events = self.log.read(workspace=WS)["events"]
        self.assertEqual([e["kind"] for e in events],
                         [DELTA_KIND, DELTA_KIND, DELTA_DONE_KIND])
        done = events[-1]["data"]
        self.assertEqual((done["type"], done["replyId"], done["seq"],
                          done["status"], done["messageId"], done["botId"],
                          done["threadId"]),
                         (DELTA_DONE_KIND, "reply-1", 2, "completed",
                          "tmsg_reply", LOCAL, "thr-1"))
        # SSE formatting accepts both new kinds.
        for event in events:
            rendered = format_sse(event)
            self.assertIn("event: " + event["kind"], rendered)
        # Feeding after finish is ignored and done is emitted once.
        self.assertEqual(stream.feed("late"), 0)
        self.assertEqual(len(self.log.read(workspace=WS)["events"]), 3)

    def test_many_small_pieces_are_coalesced_and_huge_piece_is_split(self):
        stream = self._stream("reply-many")
        for _ in range(1000):
            stream.feed("x")
        events = self.log.read(workspace=WS)["events"]
        # 1000 chars / 32 chars per write = 31 writes, not 1000 SQLite writes.
        self.assertEqual(len(events), 31)
        self.assertTrue(all(e["kind"] == DELTA_KIND for e in events))
        self.assertTrue(all(len(e["data"]["delta"]) == 32 for e in events))
        self.assertEqual([e["data"]["seq"] for e in events],
                         list(range(1, 32)))
        stream.finish(status="completed")
        events = self.log.read(workspace=WS)["events"]
        self.assertEqual(events[-2]["data"]["delta"], "x" * 8)
        self.assertEqual(events[-1]["kind"], DELTA_DONE_KIND)
        self.assertEqual(events[-1]["data"]["seq"], 32)

        big = self._stream("reply-big")
        big.feed("Y" * (MAX_DELTA_CHARS + 50))
        big_events = [e for e in self.log.read(workspace=WS)["events"]
                      if e["data"].get("replyId") == "reply-big"]
        self.assertEqual([len(e["data"]["delta"]) for e in big_events],
                         [MAX_DELTA_CHARS, 50])
        big.finish(status="completed")

    def test_visibility_helper_owner_bot_and_opener_rules(self):
        # Visibility is also exercised over HTTP in the host test below.
        event = {"kind": DELTA_KIND, "data": {
            "threadId": "t1", "botId": LOCAL, "replyId": "r",
            "seq": 1, "delta": "hi"}}
        # A trusted host (no principal) sees everything.
        self.assertTrue(event_visible_to_principal(
            event, rooms_path=None, workspace=WS, principal_present=False,
            principal_kind="bot", principal_id=None, is_owner=False))
        # Without a readable store restricted principals fail closed.
        self.assertFalse(event_visible_to_principal(
            event, rooms_path=None, workspace=WS, principal_present=True,
            principal_kind="bot", principal_id=LOCAL, is_owner=False))
        self.assertFalse(event_visible_to_principal(
            event, rooms_path=None, workspace=WS, principal_present=True,
            principal_kind="person", principal_id=GUEST, is_owner=False))


class ReplyDeltaHostTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="step160host_"))
        self.team_db = self.root / (WS + ".db")
        team = TeamGovStore(self.team_db)
        team.register_bot(bot_id=CLOUD, name="雲端未晞")
        team.register_bot(bot_id=LOCAL, name="本地未晞")
        team.register_engine(instance_id="local", name="Local", models=["m"])
        WorkflowHost({WS: self.team_db}, lambda ctx: ctx)
        self.logins = HostLogins({WS: self.team_db})
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        self.logins.register_person(WS, GUEST, "訪客")
        self.rooms = self.root / "rooms.db"
        self.store = ThreadRoomStore(self.rooms)
        self.store.register_member(WS, CLOUD, "雲端未晞", "", True)
        self.store.register_member(WS, LOCAL, "本地未晞", "", False)
        clock = lambda: datetime(2026, 12, 19, 4, 0, tzinfo=timezone.utc)
        self.gate = ApprovalGateStore77(self.root / "agent.db", clock=clock)
        self.catalog = AgentToolCatalog77()
        self.log = EventLog92(self.root / "events.db")
        self.runner = AgentTurnRunner77(
            self.gate, self.catalog, clock=clock, events=self.log)
        self.servers = []
        self.host = None
        self.worker = None

    def tearDown(self):
        if self.host is not None:
            self.host.stop()
        for server in self.servers:
            server.close()

    def _serve(self, provider, *, key_ref=""):
        registry = ProviderRegistry()
        registry.add("p", base_url=provider.base_url, model=MODEL,
                     key_ref=key_ref)
        router = ProviderRouter145(
            registry, max_retries=2, backoff_seconds=0.01,
            max_backoff_seconds=0.02, read_timeout=5.0)
        model = HostModel134(router, timeout=5.0)
        self.worker = ThreadReply133(
            workspace=WS, store=self.store, runner=self.runner,
            model_fn=model, owner_id=OWNER, events=self.log, bot_id=LOCAL,
            owner_name="吸貓")
        self.host = SessionDaemon112(
            workspace=WS, logins=self.logins, log=self.log,
            notification_store=NotificationStore75(self.root / "notes.db"),
            state_provider=lambda: {"available": True},
            rooms_path=self.rooms, allow_writes=True, thread_reply=self.worker)
        self.host.set_owner_passphrase(OWNER, PASSPHRASE)
        self.host.start()
        self.servers.append(provider)

    def _call(self, method, path, token=None, body=None, timeout=8):
        headers = {}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        raw = None
        if body is not None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(raw))
        with closing(http.client.HTTPConnection(
                "127.0.0.1", self.host.port, timeout=timeout)) as conn:
            conn.request(method, path, raw, headers)
            with conn.getresponse() as resp:
                payload = resp.read()
                return resp.status, (json.loads(payload.decode("utf-8"))
                                     if payload else None)

    def _owner_login(self):
        status, out = self._call(
            "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": PASSPHRASE})
        self.assertEqual(status, 200, out)
        return out["token"]

    def _bot_login(self, bot_id):
        code = self.host.prepare_login(bot_id)
        status, out = self._call("POST", "/api/v1/login", body={"code": code})
        self.assertEqual(status, 200, out)
        return out["token"]

    def _events(self, token, after=0):
        status, page = self._call(
            "GET", "/api/v1/events?after=%d&limit=500" % after, token)
        self.assertEqual(status, 200, page)
        return page["events"]

    def _messages(self, token, thread_id):
        status, page = self._call(
            "GET", "/api/v1/threads/%s/messages?after=0&limit=100"
            % thread_id, token)
        self.assertEqual(status, 200, page)
        return page["messages"]

    def _stream_events(self, token, count, path="/api/v1/events/stream?after=0"):
        conn = http.client.HTTPConnection(
            "127.0.0.1", self.host.port, timeout=5)
        conn.request("GET", path, headers={"Authorization": "Bearer " + token})
        resp = conn.getresponse()
        self.assertEqual(resp.status, 200)
        events, block = [], {}
        try:
            while len(events) < count:
                line = resp.fp.readline()
                if not line:
                    break
                line = line.decode("utf-8").rstrip("\r\n")
                if line == "":
                    if "data" in block:
                        payload = json.loads(block["data"])
                        events.append({
                            "id": block.get("id"),
                            "event": block.get("event"),
                            "data": payload["data"],
                            "payload": payload,
                        })
                    block = {}
                elif line.startswith(":"):
                    continue
                else:
                    name, _, value = line.partition(": ")
                    block[name] = value
        finally:
            resp.close()
            conn.close()
        return events

    def test_streamed_reply_events_live_then_completed_message(self):
        gate = threading.Event()
        mid = threading.Event()
        prefix = "前半段已送出，這段內容要超過三十二個字元，讓節流門檻在生成途中就先觸發並寫入事件流，還沒完成。"
        suffix = "後半段完成，正式訊息只有一則。"
        self.assertGreaterEqual(len(prefix), FLUSH_CHARS)

        def script(server, entry, handler, index):
            _sse_start(handler)
            # Send enough text for at least one throttled delta, then pause
            # mid-generation so the test can observe events before completion.
            for i in range(0, len(prefix), 4):
                _sse_chunk(handler, prefix[i:i + 4])
            mid.set()
            gate.wait(5.0)
            for i in range(0, len(suffix), 4):
                _sse_chunk(handler, suffix[i:i + 4])
            _sse_finish(handler)

        provider = FakeProvider160(script).__enter__()
        self._serve(provider)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "逐字串流", "message": "請串流回答"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(mid.wait(4.0), "provider did not start streaming")

        # Wait until a delta event is visible while the provider is still
        # paused in the middle of generation.
        deadline = time.monotonic() + 4.0
        live = []
        while time.monotonic() < deadline:
            live = [e for e in self._events(owner)
                    if e["kind"] == DELTA_KIND]
            if live:
                break
            time.sleep(0.02)
        self.assertTrue(live, "no message.delta event during generation")
        self.assertFalse(gate.is_set())
        mid_messages = self._messages(owner, tid)
        self.assertEqual([m["message"] for m in mid_messages], ["請串流回答"])
        for event in live:
            data = event["data"]
            self.assertEqual(data["threadId"], tid)
            self.assertEqual(data["botId"], LOCAL)
            self.assertIsInstance(data["replyId"], str)
            self.assertTrue(data["replyId"])
            self.assertIsInstance(data["seq"], int)
            self.assertGreaterEqual(data["seq"], 1)
            self.assertTrue(data["delta"])
            self.assertFalse(any(e["kind"] == "message"
                                 and e["data"].get("senderKind") == "bot"
                                 for e in self._events(owner)))

        gate.set()
        self.assertTrue(self.worker.wait_idle(6.0))
        expected = prefix + suffix
        messages = self._messages(owner, tid)
        self.assertEqual([m["message"] for m in messages],
                         ["請串流回答", expected])
        bot_message = messages[-1]
        self.assertEqual((bot_message["senderKind"], bot_message["senderId"]),
                         ("bot", LOCAL))
        events = self._events(owner)
        deltas = [e for e in events if e["kind"] == DELTA_KIND]
        dones = [e for e in events if e["kind"] == DELTA_DONE_KIND]
        bot_events = [e for e in events if e["kind"] == "message"
                      and e["data"].get("messageId") == bot_message["messageId"]]
        self.assertEqual(len(bot_events), 1)
        self.assertEqual(len(dones), 1)
        reply_ids = {e["data"]["replyId"] for e in deltas + dones + bot_events}
        self.assertEqual(len(reply_ids), 1)
        reply_id = reply_ids.pop()
        self.assertEqual([e["data"]["seq"] for e in deltas],
                         list(range(1, len(deltas) + 1)))
        self.assertEqual("".join(e["data"]["delta"] for e in deltas), expected)
        self.assertEqual(dones[0]["data"]["status"], "completed")
        self.assertEqual(dones[0]["data"]["messageId"],
                         bot_message["messageId"])
        self.assertEqual(dones[0]["data"]["seq"], len(deltas))
        self.assertEqual(bot_events[0]["data"]["replyId"], reply_id)
        # All fragments arrive before the formal message, then the done event.
        for event in deltas:
            self.assertLess(event["seq"], bot_events[0]["seq"])
        self.assertLess(bot_events[0]["seq"], dones[0]["seq"])
        # Fragment events are not part of the thread conversation store.
        stored = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=tid)
        self.assertEqual([m["message"] for m in stored],
                         ["請串流回答", expected])
        self.assertEqual(len(stored), 2)

        # Delivery retry with the same turn/reply id does not duplicate the
        # formal message or its events.
        job = self.worker.list_jobs()[0]
        reply = self.worker._deliver_reply(
            WS, tid, LOCAL, expected, job["turnId"], reply_id=reply_id,
            delta=None)
        self.assertEqual((reply["status"], reply["delivery_status"]),
                         ("done", "delivered"))
        self.assertEqual(reply["reply_message_id"],
                         bot_message["messageId"])
        self.assertEqual(self._messages(owner, tid), messages)
        events_after = self._events(owner)
        self.assertEqual(
            len([e for e in events_after if e["kind"] == "message"
                 and e["data"].get("messageId") == bot_message["messageId"]]), 1)
        self.assertEqual(
            len([e for e in events_after if e["kind"] == DELTA_KIND
                 and e["data"].get("replyId") == reply_id]), len(deltas))

    def test_partial_stream_disconnect_keeps_no_formal_reply_and_no_retry(self):
        def script(server, entry, handler, index):
            _sse_start(handler)
            _sse_chunk(handler, "斷線前已生成的片段")
            # End the HTTP response without finish_reason or [DONE].
            handler.close_connection = True
            try:
                handler.connection.close()
            except Exception:
                pass

        provider = FakeProvider160(script).__enter__()
        self._serve(provider)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "斷線", "message": "會不會重送"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(self.worker.wait_idle(6.0))
        self.assertEqual(provider.count(), 1)
        messages = self._messages(owner, tid)
        self.assertEqual([m["message"] for m in messages], ["會不會重送"])
        self.assertEqual(sum(1 for m in messages if m["senderKind"] == "bot"), 0)
        job = self.worker.list_jobs()[0]
        self.assertEqual((job["status"], job["modelStatus"], job["deliveryStatus"],
                          job["failureReason"]),
                         ("failed", "failed", "not_attempted", "model_failed"))
        events = self._events(owner)
        dones = [e for e in events if e["kind"] == DELTA_DONE_KIND]
        self.assertEqual(len(dones), 1)
        self.assertEqual(dones[0]["data"]["status"], "failed")
        self.assertNotIn("messageId", dones[0]["data"])
        self.assertFalse(any(e["kind"] == "message"
                             and e["data"].get("senderKind") == "bot"
                             for e in events))

    def test_secret_split_across_chunks_is_redacted_in_deltas_and_message(self):
        pieces = ["前段 ", "sk-step160-", "verysecret-token", " 後段完成。"]
        expected = "前段 [REDACTED] 後段完成。"

        def script(server, entry, handler, index):
            _sse_start(handler)
            for piece in pieces:
                _sse_chunk(handler, piece)
            _sse_finish(handler)

        provider = FakeProvider160(script).__enter__()
        with patch.dict(os.environ, {TOKEN_ENV: TOKEN}, clear=False):
            self._serve(provider, key_ref="env:" + TOKEN_ENV)
            owner = self._owner_login()
            status, opened = self._call(
                "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "機密", "message": "說點秘密"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(self.worker.wait_idle(6.0))
            messages = self._messages(owner, tid)
            self.assertEqual([m["message"] for m in messages],
                             ["說點秘密", expected])
            events = self._events(owner)
            deltas = [e for e in events if e["kind"] == DELTA_KIND]
            self.assertTrue(deltas)
            self.assertEqual("".join(e["data"]["delta"] for e in deltas),
                             expected)
            blob = json.dumps({"messages": messages, "events": events},
                              ensure_ascii=False)
            self.assertNotIn(TOKEN, blob)
            self.assertNotIn("verysecret", blob)
            self.assertNotIn("sk-step160-", blob)
            self.assertEqual(provider.requests[0]["headers"].get(
                "authorization"), "Bearer " + TOKEN)

    def test_delta_visibility_follows_thread_read_permission_on_json_and_sse(self):
        # No provider is called here; events are appended directly.
        provider = FakeProvider160(
            lambda server, entry, handler, index: _sse_start(handler)).__enter__()
        self._serve(provider)
        owner = self._owner_login()
        local_token = self._bot_login(LOCAL)
        cloud_token = self._bot_login(CLOUD)
        guest_token = self.logins.issue_person(WS, GUEST)
        thread_local = self.store.start_thread(
            workspace=WS, bot_id=LOCAL, title="本地串", message="本地開場",
            opened_by=OWNER, owner_kind="person", opener_kind="person")["threadId"]
        thread_cloud = self.store.start_thread(
            workspace=WS, bot_id=CLOUD, title="雲端串", message="雲端開場",
            opened_by=OWNER, owner_kind="person", opener_kind="person")["threadId"]

        def add_delta(thread_id, bot_id, reply_id, text):
            event = self.log.append(
                workspace=WS, kind=DELTA_KIND,
                data={"type": DELTA_KIND, "threadId": thread_id,
                      "botId": bot_id, "replyId": reply_id, "seq": 1,
                      "offset": 0, "delta": text})
            return event["seq"]

        visible_seq = add_delta(thread_local, LOCAL, "reply-local",
                                "只給讀得到本地串的人")
        hidden_seq = add_delta(thread_cloud, CLOUD, "reply-cloud",
                               "只給讀得到雲端串的人")
        common_seq = self.log.append(
            workspace=WS, kind="reasoning", data={"step": 0})["seq"]
        # Thread message reference events follow the same thread ACL.
        msg_visible = emit_message(
            self.log, workspace=WS, scope="thread",
            result={"messageId": "tmsg_l", "senderKind": "bot",
                    "senderId": LOCAL, "createdAt": "2026-12-19T00:00:00Z",
                    "threadId": thread_local})
        msg_hidden = emit_message(
            self.log, workspace=WS, scope="thread",
            result={"messageId": "tmsg_c", "senderKind": "bot",
                    "senderId": CLOUD, "createdAt": "2026-12-19T00:00:00Z",
                    "threadId": thread_cloud})

        owner_events = self._events(owner)
        self.assertEqual([e["seq"] for e in owner_events],
                         sorted(e["seq"] for e in owner_events))
        self.assertIn(hidden_seq, [e["seq"] for e in owner_events])
        self.assertIn(visible_seq, [e["seq"] for e in owner_events])

        local_events = self._events(local_token)
        local_seqs = [e["seq"] for e in local_events]
        self.assertIn(visible_seq, local_seqs)
        self.assertIn(common_seq, local_seqs)
        self.assertIn(msg_visible, local_seqs)
        self.assertNotIn(hidden_seq, local_seqs)
        self.assertNotIn(msg_hidden, local_seqs)
        self.assertNotIn("雲端串", json.dumps(local_events, ensure_ascii=False))
        self.assertNotIn("只給讀得到雲端串的人",
                         json.dumps(local_events, ensure_ascii=False))

        cloud_events = self._events(cloud_token)
        cloud_seqs = [e["seq"] for e in cloud_events]
        self.assertIn(hidden_seq, cloud_seqs)
        self.assertNotIn(visible_seq, cloud_seqs)
        self.assertNotIn(msg_visible, cloud_seqs)
        self.assertIn(msg_hidden, cloud_seqs)

        status, out = self._call("GET", "/api/v1/events", guest_token)
        self.assertEqual((status, out),
                         (403, {"ok": False, "error": "forbidden"}))

        # SSE replay skips the hidden delta but still advances/pushes visible.
        expected_visible = sorted([visible_seq, common_seq, msg_visible])
        sse = self._stream_events(local_token, len(expected_visible))
        self.assertEqual([e["event"] for e in sse],
                         [DELTA_KIND, "reasoning", "message"])
        self.assertEqual([int(e["id"]) for e in sse], expected_visible)
        self.assertNotIn(hidden_seq, [int(e["id"]) for e in sse])

    def test_message_event_without_reply_id_stays_compatible(self):
        # Old non-streaming callers keep the exact reference-only payload.
        data, key = message_event(
            "thread", {"messageId": "tmsg_x", "senderKind": "bot",
                       "senderId": LOCAL, "createdAt": "t",
                       "threadId": "t1"})
        self.assertNotIn("replyId", data)
        self.assertTrue(key.startswith("msg:"))
        data2, key2 = message_event(
            "thread", {"messageId": "tmsg_x", "senderKind": "bot",
                       "senderId": LOCAL, "createdAt": "t",
                       "threadId": "t1"}, reply_id="reply-x")
        self.assertEqual(data2["replyId"], "reply-x")
        self.assertEqual(key2, key)


if __name__ == "__main__":
    import unittest
    unittest.main()
