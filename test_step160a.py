"""Step 160a: standalone host regression for live reply delta ordering.

Runs the real standalone host path (initialize_data_dir + serve_data_dir)
against a loopback fake OpenAI-compatible SSE provider.  No real provider,
credential or remote host is used.
"""
from contextlib import closing
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from tempfile import mkdtemp
import threading
import time
from unittest import TestCase

from fishhub_standalone138 import initialize_data_dir, serve_data_dir

WS = "home"
OWNER = "cmeow"
BOT = "miki-local"
BOT_NAME = "本地未晞"
PASSPHRASE = "correct-horse-battery-160a"
MODEL = "fake-step160a-model"


class FakeSSE160a:
    """Loopback OpenAI-compatible SSE server with timed content chunks."""

    def __init__(self, chunks, interval):
        self.chunks = list(chunks)
        self.interval = float(interval)
        self.requests = []
        self.lock = threading.Lock()
        self.httpd = None
        self.thread = None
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
                if 0 < length <= 2_000_000:
                    raw = self.rfile.read(length)
                try:
                    body = json.loads(raw.decode("utf-8"))
                except Exception:
                    body = None
                with owner.lock:
                    owner.requests.append(body)
                try:
                    self.send_response(200)
                    self.send_header(
                        "Content-Type", "text/event-stream; charset=utf-8")
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.close_connection = True
                    total = len(owner.chunks)
                    for i, piece in enumerate(owner.chunks):
                        payload = {
                            "id": "chatcmpl-step160a",
                            "object": "chat.completion.chunk",
                            "model": MODEL,
                            "choices": [{"index": 0,
                                         "delta": {"content": piece},
                                         "finish_reason": None}],
                        }
                        self.wfile.write(
                            ("data: " + json.dumps(payload, ensure_ascii=False)
                             + "\n\n").encode("utf-8"))
                        self.wfile.flush()
                        if i + 1 < total and owner.interval > 0:
                            time.sleep(owner.interval)
                    final = {
                        "id": "chatcmpl-step160a",
                        "object": "chat.completion.chunk",
                        "model": MODEL,
                        "choices": [{"index": 0, "delta": {},
                                     "finish_reason": "stop"}],
                        "usage": {"prompt_tokens": 3, "completion_tokens": 2},
                    }
                    self.wfile.write(
                        ("data: " + json.dumps(final, ensure_ascii=False)
                         + "\n\n").encode("utf-8"))
                    self.wfile.write(b"data: [DONE]\n\n")
                    self.wfile.flush()
                except Exception:
                    try:
                        self.close_connection = True
                    except Exception:
                        pass

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.httpd.daemon_threads = True
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(
            target=self.httpd.serve_forever, kwargs={"poll_interval": 0.02},
            daemon=True)
        self.thread.start()

    @property
    def base_url(self):
        return "http://127.0.0.1:%d/v1" % self.port

    def close(self):
        httpd = self.httpd
        self.httpd = None
        if httpd is not None:
            try:
                httpd.shutdown()
            finally:
                httpd.server_close()
        if self.thread is not None and self.thread.is_alive():
            self.thread.join(timeout=3)


class Step160aStandaloneTests(TestCase):
    def _start_env(self, chunks, interval):
        self.root = Path(mkdtemp(prefix="step160a_"))
        self.provider = FakeSSE160a(chunks, interval)
        self.addCleanup(self.provider.close)
        models_path = self.root / "models.json"
        models_path.write_text(json.dumps([
            {"id": "p", "baseUrl": self.provider.base_url,
             "model": MODEL, "priority": 1, "tier": "standard",
             "keyRef": ""},
        ], ensure_ascii=False), encoding="utf-8")
        self.data_dir = self.root / "data"
        initialize_data_dir(
            data_dir=self.data_dir, workspace=WS,
            owner_id=OWNER, owner_name="吸貓",
            bot_id=BOT, bot_name=BOT_NAME,
            models_path=models_path, passphrase=PASSPHRASE, port=0,
            provider_stream=True, provider_max_retries=1,
            provider_backoff_seconds=0.01,
            provider_max_backoff_seconds=0.05,
            provider_timeout_seconds=4.0, provider_cooldown_seconds=0.05)
        stop_event = threading.Event()
        ready = threading.Event()
        box = {}
        errors = []

        def target():
            try:
                serve_data_dir(
                    self.data_dir, port_override=0, stop_event=stop_event,
                    on_started=lambda info: (box.update(info), ready.set()))
            except Exception as exc:
                errors.append(exc)
                ready.set()

        self.host_stop = stop_event
        self.host_thread = threading.Thread(target=target, daemon=True)
        self.host_thread.start()
        if not ready.wait(12):
            self.fail("standalone host did not start")
        if errors:
            raise errors[0]
        self.base = box["baseUrl"]
        self.addCleanup(self._stop_host)
        return self._login()

    def _stop_host(self):
        self.host_stop.set()
        self.host_thread.join(timeout=12)

    def _call(self, method, path, token=None, body=None, timeout=8):
        headers = {"Host": self.base.split("://", 1)[1]}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        raw = None
        if body is not None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(raw))
        hostname = self.base.split("://", 1)[1].split(":")[0]
        port = int(self.base.rsplit(":", 1)[1])
        with closing(http.client.HTTPConnection(
                hostname, port, timeout=timeout)) as conn:
            conn.request(method, path, raw, headers)
            with conn.getresponse() as resp:
                payload = resp.read()
                return resp.status, (json.loads(payload.decode("utf-8"))
                                     if payload else None)

    def _login(self):
        status, out = self._call(
            "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": PASSPHRASE})
        self.assertEqual(status, 200, out)
        return out["token"]

    def _wait_messages(self, token, tid, count, timeout=8):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, page = self._call(
                "GET", "/api/v1/threads/%s/messages?after=0&limit=100" % tid,
                token)
            if status == 200:
                last = page
                if len(page["messages"]) >= count:
                    return page["messages"]
            time.sleep(0.03)
        self.fail("messages did not arrive: %r" % (last,))

    def _wait_events(self, token, tid, timeout=8):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, page = self._call(
                "GET", "/api/v1/events?after=0&limit=500", token)
            if status == 200:
                last = page
                events = [e for e in page["events"]
                          if e.get("data", {}).get("threadId") == tid]
                if (any(e["kind"] == "message"
                        and e["data"].get("scope") == "thread"
                        and e["data"].get("senderKind") == "bot"
                        for e in events)
                        and any(e["kind"] == "message.delta.done"
                                for e in events)):
                    return events
            time.sleep(0.03)
        self.fail("events did not arrive: %r" % (last,))

    def _run_reply(self, chunks, interval, expected_text, min_deltas=2):
        token = self._start_env(chunks, interval)
        status, opened = self._call(
            "POST", "/api/v1/threads", token,
            {"botId": BOT, "title": "160a 實機", "message": "請回答"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        messages = self._wait_messages(token, tid, 2)
        self.assertEqual([m["message"] for m in messages],
                         ["請回答", expected_text])
        events = self._wait_events(token, tid)
        for event in events:
            data = event.get("data", {})
            if event["kind"] in ("message.delta", "message.delta.done"):
                detail = {k: data.get(k) for k in
                          ("replyId", "seq", "status", "messageId")}
                detail["delta"] = (data.get("delta") or "")[:18]
            elif event["kind"] == "message":
                detail = {k: data.get(k) for k in
                          ("scope", "senderKind", "senderId", "messageId",
                           "replyId")}
            else:
                detail = {k: data.get(k) for k in
                          ("type", "status", "step")}
            print("STEP160A_EVENT seq=%d kind=%s %s" % (
                event["seq"], event["kind"],
                json.dumps(detail, ensure_ascii=False, sort_keys=True)))
        deltas = [e for e in events if e["kind"] == "message.delta"]
        dones = [e for e in events if e["kind"] == "message.delta.done"]
        bot_messages = [e for e in events if e["kind"] == "message"
                        and e["data"].get("scope") == "thread"
                        and e["data"].get("senderKind") == "bot"
                        and e["data"].get("senderId") == BOT]
        completed = [e for e in events if e["kind"] == "completed"
                     and e["data"].get("status") == "completed"]
        self.assertEqual(len(bot_messages), 1, events)
        self.assertTrue(completed, events)
        self.assertGreaterEqual(len(deltas), min_deltas, events)
        self.assertEqual(len(dones), 1, events)
        reply_ids = {e["data"].get("replyId") for e in deltas + dones
                     + bot_messages}
        self.assertEqual(len(reply_ids), 1, (reply_ids, events))
        reply_id = reply_ids.pop()
        self.assertIsInstance(reply_id, str)
        self.assertTrue(reply_id)
        self.assertEqual(bot_messages[0]["data"].get("replyId"), reply_id)
        self.assertEqual(dones[0]["data"].get("replyId"), reply_id)
        self.assertEqual(dones[0]["data"].get("status"), "completed")
        self.assertEqual(dones[0]["data"].get("messageId"),
                         bot_messages[0]["data"].get("messageId"))
        bot_seq = bot_messages[0]["seq"]
        completed_seq = completed[0]["seq"]
        for event in deltas:
            self.assertLess(event["seq"], bot_seq, events)
            self.assertLess(event["seq"], completed_seq, events)
        self.assertEqual([e["data"]["seq"] for e in deltas],
                         list(range(1, len(deltas) + 1)))
        self.assertEqual("".join(e["data"]["delta"] for e in deltas),
                         expected_text)
        return events

    def test_standalone_slow_chunks_deltas_before_completed_and_message(self):
        text = "生成途中逐字回覆：每個片段相隔超過一百毫秒送出，前端應先看到片段。"
        chunks = [text[i:i + 6] for i in range(0, len(text), 6)]
        events = self._run_reply(chunks, 0.12, text)
        deltas = [e for e in events if e["kind"] == "message.delta"]
        self.assertGreaterEqual(len(deltas), 2)

    def test_standalone_short_fast_reply_buffered_delta_ordering(self):
        # The selftest fake model sends a short reply in fast 4-char chunks;
        # the throttled remainder must still flush before completed/message.
        text = "短回覆也要先串流"
        chunks = [text[i:i + 4] for i in range(0, len(text), 4)]
        events = self._run_reply(chunks, 0.0, text, min_deltas=1)
        deltas = [e for e in events if e["kind"] == "message.delta"]
        self.assertGreaterEqual(len(deltas), 1)


if __name__ == "__main__":
    import unittest
    unittest.main()
