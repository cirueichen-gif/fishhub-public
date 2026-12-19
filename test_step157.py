"""Step 157: provider stream usage, partial-stream retry guard and timeouts.

Everything here runs offline against loopback fake OpenAI-compatible servers.
No real provider, key, remote destination or heavy computation is involved.
"""
from contextlib import closing
import json
from pathlib import Path
import socket
import sqlite3
import threading
import time
from unittest import TestCase
from unittest.mock import patch
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from provider_host145 import (
    DEFAULT_CONNECT_TIMEOUT_SECONDS,
    DEFAULT_INCLUDE_USAGE,
    DEFAULT_READ_TIMEOUT_SECONDS,
    DEFAULT_RETRY_ON_PARTIAL_STREAM,
    DEFAULT_TIMEOUT_SECONDS,
    ProviderRouter145,
    _call_chat_stream145,
    normalize_provider145,
    provider_options_from_config145,
    router_options_from_provider145,
)
from providers29 import ProviderRegistry
from thread_usage135 import CallUsageRecorder135
from usage_host82 import reported_usage_counts
from usage_ledger63 import UsageLedger

WS = "home"
MODEL = "deepseek-v4-flash"


def _send_json(handler, status, payload, headers=None):
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json; charset=utf-8")
    handler.send_header("Content-Length", str(len(raw)))
    handler.send_header("Connection", "close")
    for key, value in (headers or {}).items():
        handler.send_header(key, str(value))
    handler.end_headers()
    handler.close_connection = True
    handler.wfile.write(raw)
    handler.wfile.flush()


def _send_sse(handler, chunks, *, usage=None, model=MODEL,
              include_finish=True, include_done=True,
              usage_after_finish=False, content_length_extra=0):
    parts = []
    for chunk in chunks:
        payload = {
            "id": "chatcmpl-step157",
            "object": "chat.completion.chunk",
            "model": model,
            "choices": [{"index": 0, "delta": {"content": chunk},
                         "finish_reason": None}],
        }
        parts.append(("data: " + json.dumps(payload, ensure_ascii=False)
                      + "\n\n").encode("utf-8"))
    if include_finish:
        final = {
            "id": "chatcmpl-step157",
            "object": "chat.completion.chunk",
            "model": model,
            "choices": [{"index": 0, "delta": {},
                         "finish_reason": "stop"}],
        }
        if usage is not None and not usage_after_finish:
            final["usage"] = usage
        parts.append(("data: " + json.dumps(final, ensure_ascii=False)
                      + "\n\n").encode("utf-8"))
    if usage is not None and usage_after_finish:
        # OpenAI/DeepSeek include_usage style: final chunk has empty choices
        # and carries only prompt/completion/cache counts.
        usage_chunk = {
            "id": "chatcmpl-step157",
            "object": "chat.completion.chunk",
            "model": model,
            "choices": [],
            "usage": usage,
        }
        parts.append(("data: " + json.dumps(usage_chunk, ensure_ascii=False)
                      + "\n\n").encode("utf-8"))
    if include_done:
        parts.append(b"data: [DONE]\n\n")
    raw = b"".join(parts)
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream; charset=utf-8")
    handler.send_header("Cache-Control", "no-cache")
    handler.send_header("Connection", "close")
    if content_length_extra:
        handler.send_header(
            "Content-Length", str(len(raw) + content_length_extra))
    handler.end_headers()
    handler.close_connection = True
    handler.wfile.write(raw)
    handler.wfile.flush()


def _send_completion_json(handler, reply, *, usage=None, model=MODEL):
    payload = {
        "id": "chatcmpl-step157",
        "object": "chat.completion",
        "model": model,
        "choices": [{"index": 0, "message": {
            "role": "assistant", "content": reply}, "finish_reason": "stop"}],
    }
    if usage is not None:
        payload["usage"] = usage
    _send_json(handler, 200, payload)


class FakeProvider157:
    """Scripted loopback OpenAI-compatible HTTP provider."""

    def __init__(self, script):
        self.requests = []
        self.lock = threading.Lock()
        self.script = script
        self._httpd = None
        self._thread = None
        self.port = None

    def start(self):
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
                    "ts": time.monotonic(),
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
        return self

    @property
    def base_url(self):
        return "http://127.0.0.1:%d/v1" % self.port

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
        return self.start()

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def count(self):
        with self.lock:
            return len(self.requests)


def _closed_loopback_port():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]
    finally:
        sock.close()


def _registry_for(url, *, profile_id="p", model=MODEL):
    registry = ProviderRegistry()
    registry.add(profile_id, base_url=url, model=model)
    return registry


def _messages(text="hi"):
    return [{"role": "user", "content": text}]


class Step157Tests(TestCase):
    def test_include_usage_sent_for_stream_and_can_be_disabled(self):
        seen = []

        def script(server, entry, handler, index):
            seen.append(entry["body"])
            _send_sse(handler, ["好"], usage={
                "prompt_tokens": 2, "completion_tokens": 1})

        with FakeProvider157(script) as srv:
            router = ProviderRouter145(_registry_for(srv.base_url))
            receipt = router.complete_messages(_messages(), timeout=2)
            self.assertEqual(receipt["reply"], "好")
            self.assertEqual(seen[0]["stream"], True)
            self.assertEqual(seen[0]["stream_options"],
                             {"include_usage": True})

            # Turning the setting off omits stream_options entirely so a
            # provider that rejects the field keeps working.
            router_off = ProviderRouter145(
                _registry_for(srv.base_url), include_usage=False)
            router_off.complete_messages(_messages(), timeout=2)
            self.assertEqual(seen[1]["stream"], True)
            self.assertNotIn("stream_options", seen[1])

            # Non-streaming requests never carry stream_options.
            def json_script(server, entry, handler, index):
                seen.append(entry["body"])
                _send_completion_json(handler, "非串流")

        with FakeProvider157(json_script) as srv:
            router_json = ProviderRouter145(
                _registry_for(srv.base_url), stream=False)
            receipt_json = router_json.complete_messages(_messages(), timeout=2)
            self.assertEqual(receipt_json["reply"], "非串流")
            self.assertFalse(seen[2]["stream"])
            self.assertNotIn("stream_options", seen[2])
            seen.clear()
            router_json_off = ProviderRouter145(
                _registry_for(srv.base_url), stream=True, include_usage=False)
            seen_body = []
            def json_stream_off(server, entry, handler, index):
                seen_body.append(entry["body"])
                _send_completion_json(handler, "忽略串流")
            with FakeProvider157(json_stream_off) as srv2:
                r = ProviderRouter145(
                    _registry_for(srv2.base_url), stream=True,
                    include_usage=False)
                r.complete_messages(_messages(), timeout=2)
            self.assertNotIn("stream_options", seen_body[0])

    def test_stream_final_usage_and_deepseek_cache_fields_booked(self):
        usage = {
            "prompt_tokens": 100,
            "completion_tokens": 20,
            "prompt_cache_hit_tokens": 64,
            "prompt_cache_miss_tokens": 36,
        }

        def script(server, entry, handler, index):
            _send_sse(handler, ["快取", "測試"], usage=usage,
                      usage_after_finish=True)

        with FakeProvider157(script) as srv:
            router = ProviderRouter145(_registry_for(srv.base_url))
            receipt = router.complete_messages(_messages(), timeout=2)

        self.assertEqual(receipt["reply"], "快取測試")
        self.assertTrue(receipt["streamed"])
        self.assertEqual(receipt["usage"], usage)
        self.assertEqual(receipt["usage"]["prompt_cache_miss_tokens"], 36)
        reported, counts = reported_usage_counts(receipt)
        self.assertTrue(reported)
        self.assertEqual(counts, (100, 20, 64))

        base = Path(__file__).resolve().parent.parent / "tmp_step157"
        base.mkdir(parents=True, exist_ok=True)
        temp = base / ("run_" + str(time.monotonic_ns()))
        temp.mkdir()
        ledger_path = temp / "usage.db"
        ledger = UsageLedger(ledger_path)
        recorder = CallUsageRecorder135(
            workspace=WS, ledger=ledger, journal=temp / "journal.db")
        result = recorder(receipt, 12, {
            "workspace": WS, "botId": "bot-a", "threadId": "thr-a",
            "turnId": "turn-1", "callIndex": 1, "callToken": "t1",
        })
        self.assertTrue(result["recorded"])
        self.assertTrue(result["usageReported"])
        self.assertTrue(result["cacheReported"])
        calls = ledger.list_calls(workspace=WS, member="bot-a", thread="thr-a")
        self.assertEqual(len(calls), 1)
        call = calls[0]
        self.assertTrue(call["usageReported"])
        self.assertTrue(call["cacheReported"])
        self.assertEqual(call["inputTokens"], 100)
        self.assertEqual(call["outputTokens"], 20)
        self.assertEqual(call["cachedInputTokens"], 64)
        with closing(sqlite3.connect(str(ledger_path))) as db:
            row = db.execute(
                "SELECT input, output, cached_input FROM fish_usage63"
            ).fetchone()
        self.assertEqual(row, (100, 20, 64))

    def test_stream_usage_missing_stays_unreported_not_zero(self):
        def script(server, entry, handler, index):
            _send_sse(handler, ["沒有用量"])

        with FakeProvider157(script) as srv:
            router = ProviderRouter145(_registry_for(srv.base_url))
            receipt = router.complete_messages(_messages(), timeout=2)
        self.assertNotIn("usage", receipt)
        self.assertEqual(reported_usage_counts(receipt), (False, None))

    def test_nonstream_usage_includes_cache_miss(self):
        usage = {"prompt_tokens": 10, "completion_tokens": 3,
                 "prompt_cache_hit_tokens": 4,
                 "prompt_cache_miss_tokens": 6}

        def script(server, entry, handler, index):
            _send_completion_json(handler, "JSON 用量", usage=usage)

        with FakeProvider157(script) as srv:
            router = ProviderRouter145(
                _registry_for(srv.base_url), stream=False)
            receipt = router.complete_messages(_messages(), timeout=2)
        self.assertEqual(receipt["usage"], usage)

    def test_partial_stream_disconnect_does_not_resend_by_default(self):
        def script_first(server, entry, handler, index):
            _send_sse(handler, ["已收到片段"], include_finish=False,
                      include_done=False)

        def script_second(server, entry, handler, index):
            _send_sse(handler, ["不應送出的第二包"],
                      usage={"prompt_tokens": 1, "completion_tokens": 1})

        with FakeProvider157(script_first) as srv1, \
                FakeProvider157(script_second) as srv2:
            registry = ProviderRegistry()
            registry.add("first", base_url=srv1.base_url, model=MODEL,
                         priority=1)
            registry.add("second", base_url=srv2.base_url, model=MODEL,
                         priority=2)
            sleeps = []
            router = ProviderRouter145(
                registry, max_retries=2, backoff_seconds=0.01,
                max_backoff_seconds=0.05, sleep=sleeps.append)
            with self.assertRaises(RuntimeError) as err:
                router.complete_messages(_messages(), timeout=2)
            self.assertEqual(srv1.count(), 1)
            self.assertEqual(srv2.count(), 0)
            self.assertEqual(sleeps, [])
            self.assertIn("STREAM_INCOMPLETE", str(err.exception))
            self.assertEqual(len(router.history), 0)

    def test_partial_stream_tcp_cut_does_not_resend_by_default(self):
        def script(server, entry, handler, index):
            if index == 1:
                # Send one content token then end the body early: a broken
                # stream (connection cut) after content was received.
                _send_sse(handler, ["先收到的內容"], include_finish=False,
                          include_done=False, content_length_extra=500)
            else:
                _send_sse(handler, ["不應重送"],
                          usage={"prompt_tokens": 1, "completion_tokens": 1})

        with FakeProvider157(script) as srv:
            sleeps = []
            router = ProviderRouter145(
                _registry_for(srv.base_url), max_retries=2,
                backoff_seconds=0.01, max_backoff_seconds=0.05,
                sleep=sleeps.append)
            with self.assertRaises(RuntimeError) as err:
                router.complete_messages(_messages(), timeout=2)
            self.assertEqual(srv.count(), 1)
            self.assertEqual(sleeps, [])
            text = str(err.exception)
            self.assertTrue(
                "STREAM_DISCONNECTED" in text or "STREAM_INCOMPLETE" in text,
                text)

    def test_partial_stream_disconnect_can_opt_in_to_retry(self):
        def script(server, entry, handler, index):
            if index == 1:
                _send_sse(handler, ["半段"], include_finish=False,
                          include_done=False)
            else:
                _send_sse(handler, ["完整", "回覆"],
                          usage={"prompt_tokens": 6, "completion_tokens": 3})

        with FakeProvider157(script) as srv:
            sleeps = []
            router = ProviderRouter145(
                _registry_for(srv.base_url), max_retries=1,
                backoff_seconds=0.02, max_backoff_seconds=0.05,
                sleep=sleeps.append, retry_on_partial_stream=True)
            receipt = router.complete_messages(_messages(), timeout=2)
            self.assertEqual(receipt["reply"], "完整回覆")
            self.assertEqual(receipt["requestAttempts"], 2)
            self.assertEqual(receipt["retries"], 1)
            self.assertEqual(srv.count(), 2)
            self.assertEqual(sleeps, [0.02])

    def test_pre_response_failure_retries_before_any_token(self):
        def script(server, entry, handler, index):
            if index == 1:
                # Drop connection before sending any response/token.
                handler.close_connection = True
                try:
                    handler.connection.close()
                except Exception:
                    pass
                return
            _send_sse(handler, ["重試成功"],
                      usage={"prompt_tokens": 3, "completion_tokens": 2})

        with FakeProvider157(script) as srv:
            sleeps = []
            router = ProviderRouter145(
                _registry_for(srv.base_url), max_retries=1,
                backoff_seconds=0.02, max_backoff_seconds=0.05,
                sleep=sleeps.append)
            receipt = router.complete_messages(_messages(), timeout=2)
            self.assertEqual(receipt["reply"], "重試成功")
            self.assertEqual(receipt["requestAttempts"], 2)
            self.assertEqual(receipt["retries"], 1)
            self.assertEqual(srv.count(), 2)
            self.assertEqual(sleeps, [0.02])

        # Empty stream that ends before any content token is retried.
        def empty_then_ok(server, entry, handler, index):
            if index == 1:
                _send_sse(handler, [""], include_finish=False,
                          include_done=False)
            else:
                _send_sse(handler, ["空串流後成功"],
                          usage={"prompt_tokens": 3, "completion_tokens": 2})

        with FakeProvider157(empty_then_ok) as srv:
            router = ProviderRouter145(
                _registry_for(srv.base_url), max_retries=1,
                backoff_seconds=0.01, max_backoff_seconds=0.05,
                sleep=lambda _: None)
            receipt = router.complete_messages(_messages(), timeout=2)
            self.assertEqual(receipt["reply"], "空串流後成功")
            self.assertEqual(receipt["requestAttempts"], 2)

        # Connection refused before any request is sent also retries and can
        # fail over to the next candidate.
        dead_port = _closed_loopback_port()
        live_done = []

        def live_script(server, entry, handler, index):
            live_done.append(1)
            _send_sse(handler, ["備援成功"])

        with FakeProvider157(live_script) as live:
            registry = ProviderRegistry()
            registry.add("dead", base_url="http://127.0.0.1:%d/v1" % dead_port,
                         model=MODEL, priority=1)
            registry.add("live", base_url=live.base_url,
                         model=MODEL, priority=2)
            sleeps = []
            router = ProviderRouter145(
                registry, max_retries=1, backoff_seconds=0.01,
                max_backoff_seconds=0.05, sleep=sleeps.append)
            receipt = router.complete_messages(_messages(), timeout=2)
            self.assertEqual(receipt["provider_id"], "live")
            self.assertEqual(receipt["reply"], "備援成功")
            self.assertEqual(len(live_done), 1)
            # dead profile: 2 attempts (initial + 1 retry), then live succeeds.
            self.assertEqual(receipt["requestAttempts"], 3)
            self.assertEqual(len(sleeps), 1)

    def test_retry_after_header_is_respected(self):
        items = [
            ("status", 429, {"error": {"message": "limited"}},
             {"Retry-After": "0.37"}),
            ("status", 503, {"error": {"message": "busy"}},
             {"Retry-After": "0.11"}),
            ("stream", "成功"),
        ]

        def script(server, entry, handler, index):
            kind = items[index - 1]
            if kind[0] == "status":
                _send_json(handler, kind[1], kind[2], kind[3])
            else:
                _send_sse(handler, [kind[1]], usage={
                    "prompt_tokens": 4, "completion_tokens": 2})

        with FakeProvider157(script) as srv:
            sleeps = []
            router = ProviderRouter145(
                _registry_for(srv.base_url), max_retries=2,
                backoff_seconds=0.05, max_backoff_seconds=1.0,
                sleep=sleeps.append, now_fn=lambda: 1000.0)
            receipt = router.complete_messages(_messages(), timeout=2)
            self.assertEqual(receipt["reply"], "成功")
            self.assertEqual(receipt["requestAttempts"], 3)
            self.assertEqual(sleeps, [0.37, 0.11])
            self.assertEqual(srv.count(), 3)

    def test_split_connect_and_read_timeout_configurable(self):
        self.assertEqual(DEFAULT_CONNECT_TIMEOUT_SECONDS, 15.0)
        self.assertEqual(DEFAULT_READ_TIMEOUT_SECONDS, 120.0)
        self.assertEqual(DEFAULT_INCLUDE_USAGE, True)
        self.assertEqual(DEFAULT_RETRY_ON_PARTIAL_STREAM, False)

        events = []

        class FakeSock:
            def __init__(self):
                self.timeout = None

            def settimeout(self, value):
                self.timeout = value
                events.append(("settimeout", value))

        class FakeResp:
            status = 200

            def getheader(self, name):
                return None

            def read1(self, size):
                if events and events[-1][0] == "read":
                    return b""
                events.append(("read", size))
                return json.dumps({
                    "choices": [{"index": 0, "message": {
                        "role": "assistant", "content": "ok"},
                        "finish_reason": "stop"}],
                }).encode("utf-8")

        class FakeConn:
            def __init__(self, host, port, timeout=None):
                self.sock = None
                events.append(("init", timeout))

            def connect(self):
                self.sock = FakeSock()
                events.append(("connect",))

            def request(self, method, path, body, headers):
                events.append(("request", self.sock.timeout))

            def getresponse(self):
                return FakeResp()

            def close(self):
                events.append(("close",))

        registry = ProviderRegistry()
        registry.add("p", base_url="http://127.0.0.1:9/v1", model=MODEL)
        profile = registry.candidates()[0]
        with patch("provider_host145.http.client.HTTPConnection", FakeConn):
            result = _call_chat_stream145(
                profile, _messages(), stream=False,
                connect_timeout=0.7, read_timeout=3.4)
        self.assertEqual(result["reply"], "ok")
        self.assertEqual(events[0], ("init", 0.7))
        self.assertIn(("connect",), events)
        self.assertIn(("settimeout", 3.4), events)
        request_event = [e for e in events if e[0] == "request"][0]
        self.assertEqual(request_event, ("request", 3.4))
        self.assertTrue(any(e[0] == "read" for e in events))

        def slow_script(server, entry, handler, index):
            time.sleep(0.25)
            try:
                _send_completion_json(handler, "慢回覆", usage={
                    "prompt_tokens": 2, "completion_tokens": 1})
            except Exception:
                pass

        with FakeProvider157(slow_script) as srv:
            # Default read timeout is 120s: a 0.25s reasoning reply succeeds.
            router_default = ProviderRouter145(
                _registry_for(srv.base_url), stream=False)
            self.assertEqual(router_default.read_timeout, 120.0)
            self.assertEqual(router_default.connect_timeout, 15.0)
            receipt = router_default.complete_messages(_messages())
            self.assertEqual(receipt["reply"], "慢回覆")

            # Configurable read timeout aborts a non-streaming call promptly.
            sleeps = []
            router_short = ProviderRouter145(
                _registry_for(srv.base_url), stream=False,
                read_timeout=0.08, connect_timeout=2.0, max_retries=0,
                sleep=sleeps.append)
            started = time.monotonic()
            with self.assertRaises(RuntimeError) as err:
                router_short.complete_messages(_messages(), timeout=2)
            elapsed = time.monotonic() - started
            self.assertIn("TIMEOUT", str(err.exception))
            self.assertLess(elapsed, 1.0)
            self.assertEqual(sleeps, [])

            # Non-streaming read timeout is retried before succeeding.
            def slow_then_ok(server, entry, handler, index):
                if index == 1:
                    time.sleep(0.2)
                    try:
                        _send_completion_json(handler, "太慢")
                    except Exception:
                        pass
                else:
                    _send_completion_json(handler, "重試後成功", usage={
                        "prompt_tokens": 2, "completion_tokens": 1})

            with FakeProvider157(slow_then_ok) as srv2:
                sleeps2 = []
                router_retry = ProviderRouter145(
                    _registry_for(srv2.base_url), stream=False,
                    read_timeout=0.08, max_retries=1,
                    backoff_seconds=0.01, max_backoff_seconds=0.05,
                    sleep=sleeps2.append)
                receipt2 = router_retry.complete_messages(
                    _messages(), timeout=2)
                self.assertEqual(receipt2["reply"], "重試後成功")
                self.assertEqual(receipt2["requestAttempts"], 2)
                self.assertEqual(sleeps2, [0.01])

            # Legacy per-call timeout still works for old callers/tests.
            router_legacy = ProviderRouter145(
                _registry_for(srv.base_url), stream=False, max_retries=0)
            with self.assertRaises(RuntimeError) as legacy_err:
                router_legacy.complete_messages(_messages(), timeout=0.08)
            self.assertIn("TIMEOUT", str(legacy_err.exception))

    def test_old_config_compatible_and_new_fields_validated(self):
        old = {
            "mode": "http", "stream": True, "maxRetries": 2,
            "backoffSeconds": 0.25, "maxBackoffSeconds": 4.0,
            "timeoutSeconds": 15.0, "cooldownSeconds": 30.0,
        }
        normalized = normalize_provider145(old, has_models=True)
        for key, value in old.items():
            self.assertEqual(normalized[key], value)
        self.assertTrue(normalized["includeUsage"])
        self.assertFalse(normalized["retryOnPartialStream"])
        self.assertEqual(normalized["connectTimeoutSeconds"], 15.0)
        self.assertEqual(normalized["readTimeoutSeconds"], 120.0)
        self.assertEqual(normalized["timeoutSeconds"],
                         DEFAULT_TIMEOUT_SECONDS)
        self.assertEqual(router_options_from_provider145(normalized), {
            "include_usage": True,
            "retry_on_partial_stream": False,
            "connect_timeout": 15.0,
            "read_timeout": 120.0,
        })

        # A config without a provider section keeps the old defaults.
        legacy_cfg = provider_options_from_config145({
            "models": [{"id": "p"}],
        })
        self.assertEqual(legacy_cfg["mode"], "http")
        self.assertEqual(legacy_cfg["includeUsage"], True)
        self.assertEqual(legacy_cfg["readTimeoutSeconds"], 120.0)
        offline_cfg = provider_options_from_config145({"models": []})
        self.assertEqual(offline_cfg["mode"], "offline")

        custom = normalize_provider145({
            **old, "includeUsage": False, "retryOnPartialStream": True,
            "connectTimeoutSeconds": 4.5, "readTimeoutSeconds": 180.0,
        }, has_models=True)
        self.assertFalse(custom["includeUsage"])
        self.assertTrue(custom["retryOnPartialStream"])
        self.assertEqual(custom["connectTimeoutSeconds"], 4.5)
        self.assertEqual(custom["readTimeoutSeconds"], 180.0)

        for bad in (
                {"includeUsage": "yes"},
                {"retryOnPartialStream": 1},
                {"connectTimeoutSeconds": 0.01},
                {"connectTimeoutSeconds": True},
                {"readTimeoutSeconds": 0.01},
                {"readTimeoutSeconds": 601},
                {"readTimeoutSeconds": True},
                {"unknownNewField": 1}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                normalize_provider145({**old, **bad}, has_models=True)

        for bad_provider in (
                None,
                {"includeUsage": "yes"},
                {"retryOnPartialStream": 0},
                {"connectTimeoutSeconds": "15"},
                {"readTimeoutSeconds": 0.01}):
            with self.subTest(bad_provider=bad_provider), \
                    self.assertRaises(ValueError):
                router_options_from_provider145(bad_provider)

        registry = ProviderRegistry()
        registry.add("p", base_url="http://127.0.0.1:9/v1", model=MODEL)
        for kwargs in (
                {"include_usage": "yes"},
                {"retry_on_partial_stream": 1},
                {"connect_timeout": 0.01},
                {"read_timeout": 0.01},
                {"read_timeout": True}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                ProviderRouter145(registry, **kwargs)

        router_default = ProviderRouter145(registry)
        self.assertEqual(router_default.connect_timeout, 15.0)
        self.assertEqual(router_default.read_timeout, 120.0)
        router_custom = ProviderRouter145(
            registry, connect_timeout=2.5, read_timeout=240.0)
        self.assertEqual(router_custom.connect_timeout, 2.5)
        self.assertEqual(router_custom.read_timeout, 240.0)


if __name__ == "__main__":
    import unittest
    unittest.main()
