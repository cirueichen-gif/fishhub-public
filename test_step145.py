"""Step 145: provider connection in the standalone host with streaming, retry,
backoff, secret hygiene, 32000-char replies, usage accounting and restart."""
from contextlib import closing
import copy
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
from tempfile import mkdtemp
import threading
import time
from unittest import TestCase
from unittest.mock import patch
import uuid

from fishhub_standalone138 import (
    FISHHUB_VERSION,
    check_data_dir,
    initialize_data_dir,
    load_config,
    serve_data_dir,
    validate_config,
)
from model_security136 import ModelEndpointDenied136
from provider_host145 import (
    OFFLINE_MODEL_NAME,
    OFFLINE_PROFILE_ID,
    OFFLINE_REPLY,
    OfflineFakeModel145,
    ProviderRouter145,
    normalize_provider145,
    redact_with_secrets145,
)
from providers29 import ProviderRegistry

ROOT = Path(__file__).resolve().parent
CLI = ROOT / "fishhub138.py"
WS = "home"
OWNER = "cmeow"
PRIMARY = "miki-local"
SECOND = "worker-2"
SECOND_NAME = "第二小幫手"
PASSPHRASE = "correct-horse-battery-pass"
ENV_PRIMARY = "FISHHUB_TEST145_PRIMARY_KEY"
ENV_WORKER = "FISHHUB_TEST145_WORKER_KEY"
TOKEN_PRIMARY = "test-provider-token-primary-145-abcdef"
TOKEN_WORKER = "test-provider-token-worker-145-ghijkl"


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


def _send_sse(handler, chunks, *, usage=None, model="fake-model",
              byte_chunks=None, include_finish=True, include_done=True):
    parts = []
    for chunk in chunks:
        payload = {
            "id": "chatcmpl-test",
            "object": "chat.completion.chunk",
            "model": model,
            "choices": [{"index": 0, "delta": {"content": chunk},
                         "finish_reason": None}],
        }
        parts.append(("data: " + json.dumps(payload, ensure_ascii=False)
                      + "\n\n").encode("utf-8"))
    if include_finish:
        final = {
            "id": "chatcmpl-test",
            "object": "chat.completion.chunk",
            "model": model,
            "choices": [{"index": 0, "delta": {},
                         "finish_reason": "stop"}],
        }
        if usage is not None:
            final["usage"] = usage
        parts.append(("data: " + json.dumps(final, ensure_ascii=False)
                      + "\n\n").encode("utf-8"))
    if include_done:
        parts.append(b"data: [DONE]\n\n")
    raw = b"".join(parts)
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream; charset=utf-8")
    handler.send_header("Cache-Control", "no-cache")
    handler.send_header("Connection", "close")
    handler.end_headers()
    handler.close_connection = True
    if byte_chunks:
        for offset in range(0, len(raw), byte_chunks):
            handler.wfile.write(raw[offset:offset + byte_chunks])
            handler.wfile.flush()
    else:
        handler.wfile.write(raw)
        handler.wfile.flush()


def _send_completion_json(handler, reply, *, usage=None, model="fake-model"):
    payload = {
        "id": "chatcmpl-test",
        "object": "chat.completion",
        "model": model,
        "choices": [{"index": 0, "message": {
            "role": "assistant", "content": reply}, "finish_reason": "stop"}],
    }
    if usage is not None:
        payload["usage"] = usage
    _send_json(handler, 200, payload)


class FakeProvider145:
    """Scripted loopback OpenAI-compatible HTTP provider for tests."""

    def __init__(self, script=None):
        self.requests = []
        self.lock = threading.Lock()
        self.script = script or self._default_script
        self._httpd = None
        self._thread = None
        self.port = None

    def _default_script(self, server, entry, handler, index):
        _send_completion_json(handler, "一般 JSON 回覆",
                              usage={"prompt_tokens": 1, "completion_tokens": 1})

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
            target=self._httpd.serve_forever, kwargs={"poll_interval": 0.02},
            daemon=True)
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

    def count(self, keyword=None):
        with self.lock:
            if keyword is None:
                return len(self.requests)
            return sum(1 for r in self.requests
                       if keyword in json.dumps(
                           r.get("body") or {}, ensure_ascii=False))

    def last_user(self, entry):
        messages = (entry.get("body") or {}).get("messages") or []
        return messages[-1].get("content", "") if messages else ""


class Step145Tests(TestCase):
    def setUp(self):
        candidates = []
        configured = os.environ.get("FISHHUB_TEST_TMPDIR")
        if configured:
            candidates.append(Path(configured))
        candidates.extend([ROOT.parent / "tmp_step145",
                           Path.cwd() / "tmp_step145"])
        self.root = None
        for base in candidates:
            try:
                base.mkdir(parents=True, exist_ok=True)
                path = base / ("step145_" + uuid.uuid4().hex[:12])
                path.mkdir()
                (path / "probe.txt").write_text("ok", encoding="utf-8")
                self.root = path
                break
            except OSError:
                continue
        if self.root is None:
            self.fail("no writable test temp directory")

    def _models_file(self, primary_url, worker_url, *, key_refs=True):
        profiles = [
            {"id": "primary-prof", "baseUrl": primary_url,
             "model": "fake-primary-model", "priority": 1,
             "tier": "standard",
             "keyRef": ("env:" + ENV_PRIMARY if key_refs else "")},
            {"id": "worker-prof", "baseUrl": worker_url,
             "model": "fake-worker-model", "priority": 2,
             "tier": "standard",
             "keyRef": ("env:" + ENV_WORKER if key_refs else "")},
        ]
        path = self.root / ("models_%d.json" % time.monotonic_ns())
        path.write_text(json.dumps(profiles, ensure_ascii=False),
                        encoding="utf-8")
        return path

    def _init(self, models_path, *, bot_models=None, **kwargs):
        params = dict(
            data_dir=self.root / ("data_%d" % time.monotonic_ns()),
            workspace=WS, owner_id=OWNER, owner_name="吸貓",
            bot_id=PRIMARY, bot_name="本地未晞",
            extra_bots=[{"id": SECOND, "name": SECOND_NAME}],
            models_path=models_path, passphrase=PASSPHRASE, port=0,
            provider_stream=True, provider_max_retries=2,
            provider_backoff_seconds=0.01, provider_max_backoff_seconds=0.05,
            provider_timeout_seconds=1.5,
            provider_cooldown_seconds=0.06,
        )
        if bot_models is None:
            bot_models = {PRIMARY: "primary-prof", SECOND: "worker-prof"}
        params["bot_models"] = bot_models
        params.update(kwargs)
        return initialize_data_dir(**params), params["data_dir"]

    def _call(self, base_url, method, path, token=None, body=None, timeout=8):
        hostport = base_url.split("://", 1)[1]
        host, port = hostport.split(":", 1)
        headers = {}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        raw = None
        if body is not None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(raw))
        with closing(http.client.HTTPConnection(
                host, int(port), timeout=timeout)) as conn:
            conn.request(method, path, raw, headers)
            with conn.getresponse() as resp:
                payload = resp.read()
                return resp.status, (json.loads(payload.decode("utf-8"))
                                     if payload else None)

    def _start_host(self, data_dir, **kwargs):
        stop_event = threading.Event()
        ready = threading.Event()
        box = {}
        errors = []

        def target():
            try:
                serve_data_dir(
                    data_dir, port_override=0, stop_event=stop_event,
                    on_started=lambda info: (box.update(info), ready.set()),
                    **kwargs)
            except Exception as exc:
                errors.append(exc)
                ready.set()

        thread = threading.Thread(target=target, daemon=True)
        thread.start()
        if not ready.wait(12):
            self.fail("host did not start")
        if errors:
            raise errors[0]
        return {
            "base": box["baseUrl"], "stop": stop_event, "thread": thread,
            "info": box, "errors": errors,
        }

    def _stop_host(self, host):
        host["stop"].set()
        host["thread"].join(timeout=12)
        self.assertFalse(host["thread"].is_alive(), "host did not stop")
        if host["errors"]:
            raise host["errors"][0]

    def _login(self, base):
        status, out = self._call(
            base, "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": PASSPHRASE})
        self.assertEqual(status, 200, out)
        return out["token"]

    def _wait_messages(self, base, token, tid, count, timeout=8):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, page = self._call(
                base, "GET",
                "/api/v1/threads/%s/messages?after=0&limit=200" % tid, token)
            if status == 200:
                last = page
                if len(page["messages"]) >= count:
                    return page["messages"]
            time.sleep(0.03)
        self.fail("messages did not arrive: %r" % (last,))

    def _wait_event_status(self, base, token, tid, status_wanted, timeout=8):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, page = self._call(
                base, "GET", "/api/v1/events?after=0&limit=500", token)
            if status == 200:
                last = page["events"]
                completed = [e for e in last
                             if e.get("kind") == "completed"
                             and e.get("data", {}).get("threadId") == tid
                             and e.get("data", {}).get("status")
                             == status_wanted]
                if completed:
                    return last
            time.sleep(0.04)
        self.fail("event status %r did not arrive: %r" % (status_wanted, last))

    def _usage(self, base, token, tid):
        status, out = self._call(
            base, "GET", "/api/v1/threads/%s/usage" % tid, token)
        self.assertEqual(status, 200, out)
        return out["usage"]

    def _wait_dispatch(self, base, token, did, timeout=8):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, out = self._call(
                base, "GET", "/api/v1/dispatches/%s" % did, token)
            if status == 200:
                last = out
                if out["status"] in ("completed", "failed"):
                    return out
            time.sleep(0.04)
        self.fail("dispatch did not finish: %r" % (last,))

    def _scan_tree(self, directory, secret):
        raw = secret.encode("utf-8")
        hits = []
        for path in Path(directory).rglob("*"):
            if path.is_file():
                try:
                    if raw in path.read_bytes():
                        hits.append(str(path))
                except OSError:
                    pass
        return hits

    def _job_row(self, data_dir, message_id):
        db_path = Path(data_dir) / "state" / "rooms.db"
        with closing(sqlite3.connect(str(db_path))) as db:
            return db.execute(
                """SELECT status, model_status, delivery_status, failure_reason
                   FROM fish_thread_reply_queue133
                   WHERE trigger_message_id=?""",
                (message_id,)).fetchone()

    def _wait_job_reason(self, data_dir, message_id, reason, timeout=15):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                last = self._job_row(data_dir, message_id)
            except sqlite3.Error:
                last = None
            if last is not None and last[3] == reason:
                return last
            time.sleep(0.04)
        self.fail("job reason %r did not arrive: %r" % (reason, last))

    # -- Test 1 ---------------------------------------------------------
    def test_streaming_per_bot_models_secrets_usage_and_restart(self):
        secrets_env = {ENV_PRIMARY: TOKEN_PRIMARY, ENV_WORKER: TOKEN_WORKER}
        with patch.dict(os.environ, secrets_env):
            def script(server, entry, handler, index):
                last = server.last_user(entry)
                if "TOKEN_ECHO" in last:
                    reply = "回覆含憑證 " + TOKEN_PRIMARY + " 結束。"
                elif "WORKER_STREAM" in last:
                    reply = "第二小幫手串流回覆。"
                else:
                    reply = "主要串流回覆，含中文與換行\n第二行。"
                chunks = [reply[i:i + 3] for i in range(0, len(reply), 3)]
                model = (entry.get("body") or {}).get("model", "fake-model")
                if "WORKER_STREAM" in last:
                    usage = {"prompt_tokens": 14, "completion_tokens": 6,
                             "prompt_cache_hit_tokens": 0}
                else:
                    usage = {"prompt_tokens": 11, "completion_tokens": 5,
                             "prompt_cache_hit_tokens": 2}
                _send_sse(handler, chunks, usage=usage, model=model)

            primary = FakeProvider145(script).start()
            worker = FakeProvider145(script).start()
            self.addCleanup(primary.close)
            self.addCleanup(worker.close)
            models = self._models_file(primary.base_url, worker.base_url)
            init_out, data_dir = self._init(models)
            self.assertEqual(init_out["providerMode"], "http")
            self.assertTrue(init_out["provider"]["stream"])
            config_text = (Path(data_dir) / "config.json").read_text(
                encoding="utf-8")
            self.assertNotIn(TOKEN_PRIMARY, config_text)
            self.assertNotIn(TOKEN_WORKER, config_text)
            self.assertIn("env:" + ENV_PRIMARY, config_text)
            checked = check_data_dir(data_dir)
            self.assertTrue(checked["streaming"])
            self.assertEqual(checked["provider"]["maxRetries"], 2)

            host = self._start_host(data_dir)
            try:
                owner = self._login(host["base"])
                status, opened = self._call(
                    host["base"], "POST", "/api/v1/threads", owner,
                    {"botId": PRIMARY, "title": "主要串流",
                     "message": "串流主要測試"})
                self.assertEqual(status, 200, opened)
                tid = opened["threadId"]
                messages = self._wait_messages(host["base"], owner, tid, 2)
                self.assertEqual(messages[1]["message"],
                                 "主要串流回覆，含中文與換行\n第二行。")
                self.assertEqual(primary.count(), 1)
                self.assertEqual(worker.count(), 0)
                req = primary.requests[0]
                self.assertEqual(req["path"], "/v1/chat/completions")
                self.assertTrue(req["body"]["stream"])
                self.assertEqual(req["headers"].get("authorization"),
                                 "Bearer " + TOKEN_PRIMARY)
                self.assertNotIn(TOKEN_PRIMARY, req["path"])
                usage_a = self._usage(host["base"], owner, tid)
                self.assertEqual(len(usage_a["calls"]), 1)
                self.assertEqual(usage_a["calls"][0]["providerId"], "primary-prof")
                self.assertEqual(usage_a["calls"][0]["model"], "fake-primary-model")
                self.assertEqual(
                    (usage_a["totals"]["input"], usage_a["totals"]["output"]),
                    (11, 5))

                # Second bot uses its own profile and credential.
                status, created = self._call(
                    host["base"], "POST", "/api/v1/dispatches", owner,
                    {"botId": SECOND, "threadId": tid,
                     "title": "worker 串流", "message": "WORKER_STREAM 任務",
                     "dedupKey": "stream-worker-1"})
                self.assertEqual(status, 200, created)
                done = self._wait_dispatch(host["base"], owner,
                                           created["dispatchId"])
                self.assertEqual(done["status"], "completed", done)
                self.assertEqual(done["dispatch"]["reply"],
                                 "第二小幫手串流回覆。")
                self.assertEqual(primary.count(), 1)
                self.assertEqual(
                    worker.count(), 1,
                    [(round(r["ts"], 4), worker.last_user(r),
                      (r.get("body") or {}).get("stream"))
                     for r in worker.requests])
                self.assertEqual(
                    worker.requests[0]["headers"].get("authorization"),
                    "Bearer " + TOKEN_WORKER)
                usage_w = self._usage(host["base"], owner,
                                      created["threadId"])
                self.assertEqual(usage_w["member"], SECOND)
                self.assertEqual(usage_w["calls"][0]["providerId"], "worker-prof")
                self.assertEqual(
                    (usage_w["totals"]["input"], usage_w["totals"]["output"]),
                    (14, 6))

                # A provider reply echoed credential is redacted before storage.
                status, posted = self._call(
                    host["base"], "POST",
                    "/api/v1/threads/%s/messages" % tid, owner,
                    {"message": "TOKEN_ECHO 請回答"})
                self.assertEqual(status, 200, posted)
                messages = self._wait_messages(host["base"], owner, tid, 5)
                last = messages[-1]["message"]
                self.assertIn("[REDACTED]", last)
                self.assertNotIn(TOKEN_PRIMARY, last)
                self.assertEqual(len(primary.requests), 2)
                self.assertEqual(
                    worker.count(), 1,
                    [(r["body"].get("model") if isinstance(r.get("body"), dict) else None,
                      worker.last_user(r)) for r in worker.requests])
                usage_a2 = self._usage(host["base"], owner, tid)
                self.assertEqual(len(usage_a2["calls"]), 2)
                self.assertEqual(
                    (usage_a2["totals"]["input"], usage_a2["totals"]["output"]),
                    (22, 10))

                # Everything user-readable and on disk stays credential-free.
                status, events = self._call(
                    host["base"], "GET", "/api/v1/events?after=0&limit=500",
                    owner)
                self.assertEqual(status, 200)
                status, notes = self._call(
                    host["base"], "GET", "/api/v1/notifications?limit=200",
                    owner)
                self.assertEqual(status, 200)
                status, state = self._call(
                    host["base"], "GET", "/api/v1/state", owner)
                self.assertIn(status, (200, 501))
                for payload in (events, notes, state,
                                self._call(host["base"], "GET",
                                           "/api/v1/dispatches/%s"
                                           % created["dispatchId"], owner)[1]):
                    dumped = json.dumps(payload, ensure_ascii=False)
                    self.assertNotIn(TOKEN_PRIMARY, dumped)
                    self.assertNotIn(TOKEN_WORKER, dumped)
                self.assertEqual(self._scan_tree(data_dir, TOKEN_PRIMARY), [])
                self.assertEqual(self._scan_tree(data_dir, TOKEN_WORKER), [])
                self.assertEqual(primary.requests[1]["headers"].get(
                    "authorization"), "Bearer " + TOKEN_PRIMARY)
            finally:
                self._stop_host(host)

            # Restart: same provider config, no duplicate readback/usage, new
            # call increments exactly once.
            host2 = self._start_host(data_dir)
            try:
                owner2 = self._login(host2["base"])
                messages = self._wait_messages(host2["base"], owner2, tid, 5)
                self.assertEqual(len(messages), 5)
                usage_before = self._usage(host2["base"], owner2, tid)
                self.assertEqual(len(usage_before["calls"]), 2)
                status, posted = self._call(
                    host2["base"], "POST",
                    "/api/v1/threads/%s/messages" % tid, owner2,
                    {"message": "重啟後一般訊息"})
                self.assertEqual(status, 200, posted)
                messages = self._wait_messages(host2["base"], owner2, tid, 7)
                self.assertEqual(messages[-1]["message"],
                                 "主要串流回覆，含中文與換行\n第二行。")
                self.assertEqual(len(primary.requests), 3)
                self.assertEqual(worker.count(), 1)
                usage_after = self._usage(host2["base"], owner2, tid)
                self.assertEqual(len(usage_after["calls"]), 3)
                self.assertEqual(
                    (usage_after["totals"]["input"],
                     usage_after["totals"]["output"]),
                    (33, 15))
                self.assertTrue(host2["info"]["provider"]["stream"])
                self.assertEqual(host2["info"]["providerMode"], "http")
            finally:
                self._stop_host(host2)

    # -- Test 2 ---------------------------------------------------------
    def test_router_stream_json_retry_backoff_timeout_disconnect_secrets(self):
        with patch.dict(os.environ, {"ROUTER_KEY145": "router-secret-value-145"}):
            # JSON fallback when a server ignores stream=true, and stream=false.
            def json_script(server, entry, handler, index):
                self.assertTrue(entry["body"]["stream"])
                _send_completion_json(
                    handler, "JSON 相容回覆",
                    usage={"prompt_tokens": 4, "completion_tokens": 2})
            with FakeProvider145(json_script) as srv:
                reg = ProviderRegistry()
                reg.add("p", base_url=srv.base_url, model="fake-model",
                        key_ref="env:ROUTER_KEY145")
                router = ProviderRouter145(reg, stream=True, max_retries=2,
                                           backoff_seconds=0.01,
                                           max_backoff_seconds=0.05)
                receipt = router.complete_messages(
                    [{"role": "user", "content": "hi"}], timeout=2)
                self.assertEqual(receipt["reply"], "JSON 相容回覆")
                self.assertFalse(receipt["streamed"])
                self.assertEqual(receipt["usage"]["prompt_tokens"], 4)

            def no_stream_script(server, entry, handler, index):
                self.assertFalse(entry["body"]["stream"])
                _send_completion_json(handler, "非串流回覆")
            with FakeProvider145(no_stream_script) as srv:
                reg = ProviderRegistry()
                reg.add("p", base_url=srv.base_url, model="fake-model")
                router = ProviderRouter145(reg, stream=False)
                receipt = router.complete_messages(
                    [{"role": "user", "content": "hi"}], timeout=2)
                self.assertEqual(receipt["reply"], "非串流回覆")

            # 429 twice -> success; Retry-After delays are bounded and carried
            # error bodies with the token never leak into receipt/error text.
            script_items = [
                ("status", 429, {"error": {"message": "rate limit " + "router-secret-value-145"}},
                 {"Retry-After": "0.30"}),
                ("status", 429, {"error": {"message": "still rate limited"}},
                 {"Retry-After": "0.10"}),
                ("stream", "429 後成功", {"prompt_tokens": 3, "completion_tokens": 2}),
            ]
            state = {"index": 0}

            def retry_script(server, entry, handler, index):
                item = script_items[index - 1]
                if item[0] == "status":
                    _send_json(handler, item[1], item[2], item[3])
                else:
                    _send_sse(handler, [item[1]], usage=item[2])

            with FakeProvider145(retry_script) as srv:
                reg = ProviderRegistry()
                reg.add("p", base_url=srv.base_url, model="fake-model",
                        key_ref="env:ROUTER_KEY145")
                sleeps = []
                router = ProviderRouter145(
                    reg, stream=True, max_retries=2, backoff_seconds=0.1,
                    max_backoff_seconds=0.5, sleep=sleeps.append,
                    now_fn=lambda: 1000.0)
                receipt = router.complete_messages(
                    [{"role": "user", "content": "retry"}], timeout=2)
                self.assertEqual(receipt["reply"], "429 後成功")
                self.assertEqual(receipt["failovers"], 2)
                self.assertEqual(receipt["retries"], 2)
                self.assertEqual(receipt["requestAttempts"], 3)
                self.assertEqual(sleeps, [0.30, 0.10])
                self.assertEqual(srv.count(), 3)
                for attempt in receipt["attempts"]:
                    self.assertTrue(attempt["retry"])
                    self.assertNotIn("router-secret-value-145",
                                     json.dumps(receipt, ensure_ascii=False))
                self.assertNotIn("router-secret-value-145",
                                 json.dumps(list(router.history),
                                            ensure_ascii=False))

            # 5xx twice -> exponential backoff without Retry-After.
            state500 = {"count": 0}

            def script500(server, entry, handler, index):
                state500["count"] += 1
                if state500["count"] <= 2:
                    _send_json(handler, 500,
                               {"error": {"message": "temporary " + "router-secret-value-145"}})
                else:
                    _send_sse(handler, ["500 後成功"],
                              usage={"prompt_tokens": 2, "completion_tokens": 1})

            with FakeProvider145(script500) as srv:
                reg = ProviderRegistry()
                reg.add("p", base_url=srv.base_url, model="fake-model",
                        key_ref="env:ROUTER_KEY145")
                sleeps = []
                router = ProviderRouter145(
                    reg, max_retries=2, backoff_seconds=0.1,
                    max_backoff_seconds=0.5, sleep=sleeps.append)
                receipt = router.complete_messages(
                    [{"role": "user", "content": "backoff"}], timeout=2)
                self.assertEqual(receipt["reply"], "500 後成功")
                self.assertEqual(sleeps, [0.1, 0.2])
                self.assertEqual(srv.count(), 3)

            # Retry bound exhausted: exactly 1 + maxRetries requests, no loop.
            def always429(server, entry, handler, index):
                _send_json(handler, 429,
                           {"error": {"message": "limit " + "router-secret-value-145"}},
                           {"Retry-After": "5"})

            with FakeProvider145(always429) as srv:
                reg = ProviderRegistry()
                reg.add("p", base_url=srv.base_url, model="fake-model",
                        key_ref="env:ROUTER_KEY145")
                sleeps = []
                router = ProviderRouter145(
                    reg, max_retries=2, backoff_seconds=0.05,
                    max_backoff_seconds=0.5, sleep=sleeps.append,
                    now_fn=lambda: 2000.0)
                with self.assertRaises(RuntimeError) as err:
                    router.complete_messages(
                        [{"role": "user", "content": "bound"}], timeout=2)
                self.assertEqual(srv.count(), 3)
                self.assertEqual(sleeps, [0.5, 0.5])
                self.assertNotIn("router-secret-value-145", str(err.exception))
                self.assertEqual(
                    reg.list_profiles(now=2000.0)[0]["status"], "cooldown")
                self.assertEqual(list(router.history), [])

            # Timeout then success; bounded retry.
            def timeout_then_ok(server, entry, handler, index):
                if index == 1:
                    time.sleep(0.5)
                    try:
                        _send_completion_json(handler, "too late")
                    except Exception:
                        pass
                else:
                    _send_sse(handler, ["逾時後成功"],
                              usage={"prompt_tokens": 5, "completion_tokens": 1})

            with FakeProvider145(timeout_then_ok) as srv:
                reg = ProviderRegistry()
                reg.add("p", base_url=srv.base_url, model="fake-model")
                sleeps = []
                router = ProviderRouter145(
                    reg, max_retries=1, backoff_seconds=0.02,
                    max_backoff_seconds=0.05, sleep=sleeps.append)
                receipt = router.complete_messages(
                    [{"role": "user", "content": "timeout"}], timeout=0.12)
                self.assertEqual(receipt["reply"], "逾時後成功")
                self.assertEqual(receipt["requestAttempts"], 2)
                self.assertEqual(sleeps, [0.02])
                self.assertEqual(srv.count(), 2)

            # Stream disconnected after partial content, then complete.
            def partial_then_full(server, entry, handler, index):
                if index == 1:
                    _send_sse(handler, ["partial-前半"],
                              include_finish=False, include_done=False)
                else:
                    _send_sse(handler, ["完整", "回覆"],
                              usage={"prompt_tokens": 6, "completion_tokens": 3})

            with FakeProvider145(partial_then_full) as srv:
                reg = ProviderRegistry()
                reg.add("p", base_url=srv.base_url, model="fake-model")
                sleeps = []
                router = ProviderRouter145(
                    reg, max_retries=1, backoff_seconds=0.02,
                    max_backoff_seconds=0.05, sleep=sleeps.append,
                    retry_on_partial_stream=True)
                receipt = router.complete_messages(
                    [{"role": "user", "content": "disconnect"}], timeout=2)
                self.assertEqual(receipt["reply"], "完整回覆")
                self.assertNotIn("partial", receipt["reply"])
                self.assertEqual(receipt["requestAttempts"], 2)
                self.assertEqual(receipt["retries"], 1)
                self.assertEqual(sleeps, [0.02])

            # Non-retryable 400: one attempt, error body redacted.
            def bad_request(server, entry, handler, index):
                _send_json(handler, 400,
                           {"error": {"message": "bad key " + "router-secret-value-145"}})

            with FakeProvider145(bad_request) as srv:
                reg = ProviderRegistry()
                reg.add("p", base_url=srv.base_url, model="fake-model",
                        key_ref="env:ROUTER_KEY145")
                sleeps = []
                router = ProviderRouter145(
                    reg, max_retries=3, backoff_seconds=0.02,
                    max_backoff_seconds=0.05, sleep=sleeps.append)
                with self.assertRaises(RuntimeError) as err:
                    router.complete_messages(
                        [{"role": "user", "content": "bad"}], timeout=2)
                self.assertEqual(srv.count(), 1)
                self.assertEqual(sleeps, [])
                self.assertNotIn("router-secret-value-145", str(err.exception))

        # Missing environment credential fails closed without any request.
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("ROUTER_MISSING_KEY145", None)

            def never_called(server, entry, handler, index):
                self.fail("request sent without credential")

            with FakeProvider145(never_called) as srv:
                reg = ProviderRegistry()
                reg.add("p", base_url=srv.base_url, model="fake-model",
                        key_ref="env:ROUTER_MISSING_KEY145")
                sleeps = []
                router = ProviderRouter145(
                    reg, max_retries=2, backoff_seconds=0.02,
                    max_backoff_seconds=0.05, sleep=sleeps.append)
                with self.assertRaises(RuntimeError) as err:
                    router.complete_messages(
                        [{"role": "user", "content": "missing"}], timeout=2)
                self.assertEqual(srv.count(), 0)
                self.assertEqual(sleeps, [])
                self.assertIn("MISSING_ENV_KEY", str(err.exception))

        # Remote destinations remain denied before any socket/credential use.
        reg = ProviderRegistry()
        reg.add("remote", base_url="https://api.example.com/v1",
                model="remote-model")
        with patch.object(socket, "create_connection",
                          side_effect=AssertionError("network attempted")):
            with self.assertRaises(ModelEndpointDenied136):
                ProviderRouter145(reg, allow_remote=False)

        # Parameter and config validation.
        reg_ok = ProviderRegistry()
        reg_ok.add("p", base_url="http://127.0.0.1:9/v1", model="m")
        for kwargs in (
                {"max_retries": 9}, {"max_retries": True},
                {"stream": "yes"}, {"backoff_seconds": -1},
                {"backoff_seconds": 1, "max_backoff_seconds": 0.5},
                {"default_cooldown": 0}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                ProviderRouter145(reg_ok, **kwargs)
        for bad, has_models in (
                ({"mode": "cloud"}, True),
                ({"stream": "yes"}, True),
                ({"maxRetries": 9}, True),
                ({"maxRetries": True}, True),
                ({"backoffSeconds": 2, "maxBackoffSeconds": 1}, True),
                ({"timeoutSeconds": 0.01}, True),
                ({"cooldownSeconds": 0.001}, True),
                ({"unknown": 1}, True),
                ({"mode": "offline"}, True),
                ({"mode": "http"}, False)):
            with self.subTest(bad=bad, has_models=has_models), \
                    self.assertRaises(ValueError):
                normalize_provider145(bad, has_models=has_models)
        self.assertEqual(
            normalize_provider145(None, has_models=False)["mode"], "offline")
        self.assertEqual(
            normalize_provider145(None, has_models=True)["mode"], "http")

    # -- Test 3 ---------------------------------------------------------
    def test_host_stream_interrupt_fail_closed_no_duplicate_and_restart(self):
        with patch.dict(os.environ, {ENV_PRIMARY: TOKEN_PRIMARY,
                                     ENV_WORKER: TOKEN_WORKER}):
            counts = {"disconnect": 0, "always_partial": 0,
                      "429": 0, "timeout": 0, "long": 0, "over": 0}
            long_text = (("白銀澪龍娘測試🐉\n" * 2400) + "x" * 32000)[:32000]
            over_text = long_text + "多"

            def script(server, entry, handler, index):
                last = server.last_user(entry)
                model = (entry.get("body") or {}).get("model", "fake-model")
                if "斷線重試145" in last:
                    counts["disconnect"] += 1
                    if counts["disconnect"] == 1:
                        _send_sse(handler, [""],
                                  include_finish=False, include_done=False)
                    else:
                        _send_sse(handler, ["斷線後", "完整回覆145。"],
                                  usage={"prompt_tokens": 9,
                                         "completion_tokens": 4},
                                  model=model)
                    return
                if "串流全斷145" in last:
                    counts["always_partial"] += 1
                    _send_sse(handler, [""],
                              include_finish=False, include_done=False)
                    return
                if "429重試145" in last:
                    counts["429"] += 1
                    if counts["429"] == 1:
                        _send_json(handler, 429,
                                   {"error": {"message": "rate limited"}},
                                   {"Retry-After": "0.04"})
                    else:
                        _send_sse(handler, ["429後成功145。"],
                                  usage={"prompt_tokens": 7,
                                         "completion_tokens": 3},
                                  model=model)
                    return
                if "逾時重試145" in last:
                    counts["timeout"] += 1
                    if counts["timeout"] == 1:
                        time.sleep(0.5)
                        try:
                            _send_completion_json(handler, "too late")
                        except Exception:
                            pass
                    else:
                        _send_sse(handler, ["逾時後成功145。"],
                                  usage={"prompt_tokens": 5,
                                         "completion_tokens": 2},
                                  model=model)
                    return
                if "長回覆32001" in last:
                    counts["over"] += 1
                    _send_sse(handler, [over_text],
                              usage={"prompt_tokens": 8,
                                     "completion_tokens": 6},
                              model=model, byte_chunks=7)
                    return
                if "長回覆32000" in last:
                    counts["long"] += 1
                    _send_sse(handler, [long_text],
                              usage={"prompt_tokens": 8,
                                     "completion_tokens": 6},
                              model=model, byte_chunks=7)
                    return
                _send_sse(handler, ["一般回覆"], model=model)

            primary = FakeProvider145(script).start()
            worker = FakeProvider145(script).start()
            self.addCleanup(primary.close)
            self.addCleanup(worker.close)
            models = self._models_file(primary.base_url, worker.base_url)
            self.assertTrue(models.exists())
            _, data_dir = self._init(
                models, provider_max_retries=1, provider_backoff_seconds=0.02,
                provider_max_backoff_seconds=0.1,
                provider_timeout_seconds=0.25)

            host = self._start_host(data_dir)
            try:
                owner = self._login(host["base"])
                # Stream interrupted once, then completed: one complete reply,
                # one usage row, partial text never stored.
                status, opened = self._call(
                    host["base"], "POST", "/api/v1/threads", owner,
                    {"botId": PRIMARY, "title": "斷線", "message": "斷線重試145"})
                self.assertEqual(status, 200, opened)
                tid = opened["threadId"]
                messages = self._wait_messages(host["base"], owner, tid, 2)
                self.assertEqual([m["message"] for m in messages],
                                 ["斷線重試145", "斷線後完整回覆145。"])
                self.assertEqual(counts["disconnect"], 2)
                usage = self._usage(host["base"], owner, tid)
                self.assertEqual(len(usage["calls"]), 1)
                self.assertEqual(
                    (usage["totals"]["input"], usage["totals"]["output"]),
                    (9, 4))

                # All stream attempts interrupted: job fails, no reply, no usage.
                status, posted = self._call(
                    host["base"], "POST",
                    "/api/v1/threads/%s/messages" % tid, owner,
                    {"message": "串流全斷145"})
                self.assertEqual(status, 200, posted)
                events = self._wait_event_status(host["base"], owner, tid,
                                                 "failed")
                self.assertEqual(counts["always_partial"], 2)
                messages = self._wait_messages(host["base"], owner, tid, 3)
                self.assertEqual(messages[-1]["message"], "串流全斷145")
                self.assertEqual(len(messages), 3)
                self.assertEqual(
                    self._job_row(data_dir, posted["messageId"]),
                    ("failed", "failed", "not_attempted", "model_failed"))
                usage = self._usage(host["base"], owner, tid)
                self.assertEqual(len(usage["calls"]), 1)
                dumped_events = json.dumps(events, ensure_ascii=False)
                self.assertNotIn(TOKEN_PRIMARY, dumped_events)
                self.assertNotIn("永不完成", dumped_events)

                # 429 retry with real backoff delay in host.
                time.sleep(0.12)
                status, opened429 = self._call(
                    host["base"], "POST", "/api/v1/threads", owner,
                    {"botId": PRIMARY, "title": "429",
                     "message": "429重試145"})
                self.assertEqual(status, 200, opened429)
                tid429 = opened429["threadId"]
                messages429 = self._wait_messages(host["base"], owner, tid429, 2)
                self.assertEqual(messages429[-1]["message"], "429後成功145。")
                self.assertEqual(counts["429"], 2)
                reqs = [r for r in primary.requests
                        if "429重試145" in primary.last_user(r)]
                self.assertEqual(len(reqs), 2)
                self.assertGreaterEqual(reqs[1]["ts"] - reqs[0]["ts"], 0.03)
                usage429 = self._usage(host["base"], owner, tid429)
                self.assertEqual(len(usage429["calls"]), 1)
                self.assertEqual(
                    (usage429["totals"]["input"], usage429["totals"]["output"]),
                    (7, 3))

                # Timeout then retry success.
                status, opened_to = self._call(
                    host["base"], "POST", "/api/v1/threads", owner,
                    {"botId": PRIMARY, "title": "逾時",
                     "message": "逾時重試145"})
                self.assertEqual(status, 200, opened_to)
                tid_to = opened_to["threadId"]
                messages_to = self._wait_messages(host["base"], owner, tid_to, 2,
                                                  timeout=10)
                self.assertEqual(messages_to[-1]["message"], "逾時後成功145。")
                self.assertEqual(counts["timeout"], 2)
                usage_to = self._usage(host["base"], owner, tid_to)
                self.assertEqual(len(usage_to["calls"]), 1)
                self.assertEqual(
                    (usage_to["totals"]["input"], usage_to["totals"]["output"]),
                    (5, 2))

                # Exact 32000-character streamed reply survives byte-split UTF-8.
                status, opened_long = self._call(
                    host["base"], "POST", "/api/v1/threads", owner,
                    {"botId": PRIMARY, "title": "32000",
                     "message": "長回覆32000"})
                self.assertEqual(status, 200, opened_long)
                tid_long = opened_long["threadId"]
                messages_long = self._wait_messages(
                    host["base"], owner, tid_long, 2, timeout=15)
                self.assertEqual(len(messages_long[-1]["message"]), 32000)
                self.assertEqual(messages_long[-1]["message"], long_text)
                usage_long = self._usage(host["base"], owner, tid_long)
                self.assertEqual(len(usage_long["calls"]), 1)
                self.assertEqual(
                    (usage_long["totals"]["input"],
                     usage_long["totals"]["output"]), (8, 6))

                # 32001 characters is rejected as reply_too_long, never stored.
                status, opened_over = self._call(
                    host["base"], "POST", "/api/v1/threads", owner,
                    {"botId": PRIMARY, "title": "32001",
                     "message": "長回覆32001"})
                self.assertEqual(status, 200, opened_over)
                tid_over = opened_over["threadId"]
                over_initial = self._wait_messages(
                    host["base"], owner, tid_over, 1)
                over_message_id = over_initial[0]["messageId"]
                over_row = self._wait_job_reason(
                    data_dir, over_message_id, "reply_too_long",
                    timeout=15)
                messages_over = self._wait_messages(
                    host["base"], owner, tid_over, 1)
                self.assertEqual(len(messages_over), 1)
                self.assertEqual(
                    over_row,
                    ("failed", "completed", "failed", "reply_too_long"))
                usage_over = self._usage(host["base"], owner, tid_over)
                self.assertEqual(len(usage_over["calls"]), 1)
                status, events_over = self._call(
                    host["base"], "GET", "/api/v1/events?after=0&limit=500",
                    owner)
                self.assertEqual(status, 200)
                self.assertNotIn(TOKEN_PRIMARY,
                                 json.dumps(events_over, ensure_ascii=False))
                self.assertEqual(counts["over"], 1)
            finally:
                self._stop_host(host)

            # Restart: done replies and failed jobs are not re-run; usage and
            # provider configuration read back consistently.
            snapshot_counts = dict(counts)
            host2 = self._start_host(data_dir)
            try:
                owner2 = self._login(host2["base"])
                messages = self._wait_messages(host2["base"], owner2, tid, 3)
                self.assertEqual(len(messages), 3)
                self.assertEqual(counts, snapshot_counts)
                self.assertEqual(
                    self._job_row(data_dir, posted["messageId"])[0], "failed")
                usage = self._usage(host2["base"], owner2, tid)
                self.assertEqual(len(usage["calls"]), 1)
                status, to_msgs = self._call(
                    host2["base"], "GET",
                    "/api/v1/threads/%s/messages?after=0&limit=10" % tid_to,
                    owner2)
                self.assertEqual(status, 200)
                self.assertEqual(len(to_msgs["messages"]), 2)
                self.assertEqual(counts, snapshot_counts)
                self.assertEqual(host2["info"]["provider"]["maxRetries"], 1)
                self.assertEqual(host2["info"]["provider"]["timeoutSeconds"], 0.25)
            finally:
                self._stop_host(host2)

    # -- Test 4 ---------------------------------------------------------
    def test_offline_default_no_network_legacy_config_and_cli(self):
        # Direct offline model never touches network or credentials.
        calls = []
        model = OfflineFakeModel145(on_call=lambda *a: calls.append(a))
        with patch("provider_host145.http.client.HTTPConnection",
                   side_effect=AssertionError("network attempted")), \
             patch("provider_host145.http.client.HTTPSConnection",
                   side_effect=AssertionError("network attempted")):
            reply = model([{"role": "user", "content": "你好"}],
                          call_context={"botId": PRIMARY})
        self.assertEqual(reply, OFFLINE_REPLY)
        self.assertEqual(len(calls), 1)
        self.assertTrue(calls[0][0]["offline"])

        # Default init without --models/models_path is offline: no sockets,
        # plugin profile, or credential resolution needed.
        result = initialize_data_dir(
            data_dir=self.root / "offline",
            workspace=WS, owner_id=OWNER, owner_name="吸貓",
            bot_id=PRIMARY, bot_name="本地未晞",
            passphrase=PASSPHRASE, port=0)
        self.assertEqual(result["providerMode"], "offline")
        self.assertEqual(result["models"], [])
        self.assertEqual(result["provider"]["mode"], "offline")
        checked = check_data_dir(self.root / "offline")
        self.assertEqual(checked["providerMode"], "offline")
        self.assertEqual(checked["models"], [])
        self.assertEqual(
            checked["botModelBindings"][PRIMARY],
            {"profileId": None, "model": OFFLINE_MODEL_NAME, "default": True,
             "candidateIds": [OFFLINE_PROFILE_ID]})
        self.assertFalse(checked["security"]["allowRemote"])

        # Offline host flow: streaming/provider network must never be invoked.
        with patch("provider_host145._call_chat_stream145",
                   side_effect=AssertionError("provider call attempted")):
            host = self._start_host(self.root / "offline")
            try:
                owner = self._login(host["base"])
                status, opened = self._call(
                    host["base"], "POST", "/api/v1/threads", owner,
                    {"botId": PRIMARY, "title": "離線預設",
                     "message": "離線訊息"})
                self.assertEqual(status, 200, opened)
                tid = opened["threadId"]
                messages = self._wait_messages(host["base"], owner, tid, 2)
                self.assertEqual(messages[-1]["message"], OFFLINE_REPLY)
                usage = self._usage(host["base"], owner, tid)
                self.assertEqual(len(usage["calls"]), 1)
                self.assertEqual(usage["calls"][0]["providerId"],
                                 OFFLINE_PROFILE_ID)
                self.assertEqual(usage["calls"][0]["model"],
                                 OFFLINE_MODEL_NAME)
            finally:
                self._stop_host(host)
        host2 = self._start_host(self.root / "offline")
        try:
            owner2 = self._login(host2["base"])
            status, page = self._call(
                host2["base"], "GET",
                "/api/v1/threads/%s/usage" % tid, owner2)
            self.assertEqual(status, 200)
            self.assertEqual(len(page["usage"]["calls"]), 1)
            self.assertEqual(host2["info"]["providerMode"], "offline")
            self.assertEqual(host2["info"]["provider"]["mode"], "offline")
        finally:
            self._stop_host(host2)

        # Legacy config without provider key gets defaults on load.
        with FakeProvider145() as srv:
            models = self._models_file(srv.base_url, srv.base_url,
                                       key_refs=False)
            _, legacy_dir = self._init(models)
            cfg_path = Path(legacy_dir) / "config.json"
            raw = json.loads(cfg_path.read_text(encoding="utf-8"))
            self.assertIn("provider", raw)
            raw.pop("provider")
            cfg_path.write_text(json.dumps(raw, ensure_ascii=False),
                                encoding="utf-8")
            _, loaded = load_config(legacy_dir)
            self.assertEqual(loaded["provider"]["mode"], "http")
            self.assertTrue(loaded["provider"]["stream"])
            self.assertEqual(loaded["provider"]["maxRetries"], 2)
            checked_legacy = check_data_dir(legacy_dir)
            self.assertTrue(checked_legacy["streaming"])

            # Config rejects offline+remote, offline+profiles, bad fields.
            base = validate_config(raw)
            tampered = copy.deepcopy(base)
            tampered["provider"] = {"mode": "offline"}
            with self.assertRaises(ValueError):
                validate_config(tampered)
            tampered = copy.deepcopy(base)
            tampered["models"] = []
            tampered["provider"] = {"mode": "offline"}
            tampered["security"] = {"allowRemote": True,
                                    "allowedRemoteDestinations":
                                        ["https://api.example.com"]}
            with self.assertRaises(ValueError):
                validate_config(tampered)
            tampered = copy.deepcopy(base)
            tampered["provider"] = {"mode": "http", "maxRetries": 99}
            with self.assertRaises(ValueError):
                validate_config(tampered)

        # CLI: offline init without --models, check, and invalid flags.
        cli_dir = self.root / "cli_offline"
        proc = subprocess.run(
            [sys.executable, "-B", "-X", "utf8", str(CLI), "init",
             "--data-dir", str(cli_dir), "--workspace", WS,
             "--owner-id", OWNER, "--owner-name", "吸貓",
             "--bot-id", PRIMARY, "--bot-name", "本地未晞"],
            cwd=str(ROOT), input=PASSPHRASE + "\n" + PASSPHRASE + "\n",
            capture_output=True, text=True, encoding="utf-8", timeout=30)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        out = json.loads(proc.stdout.strip().splitlines()[-1])
        self.assertEqual(out["providerMode"], "offline")
        self.assertEqual(out["version"] if "version" in out else
                         FISHHUB_VERSION, FISHHUB_VERSION)
        check = subprocess.run(
            [sys.executable, "-B", "-X", "utf8", str(CLI), "check",
             "--data-dir", str(cli_dir)],
            cwd=str(ROOT), capture_output=True, text=True, encoding="utf-8",
            timeout=30)
        self.assertEqual(check.returncode, 0, check.stderr)
        checked_cli = json.loads(check.stdout.strip().splitlines()[-1])
        self.assertEqual(checked_cli["providerMode"], "offline")
        self.assertEqual(checked_cli["provider"]["mode"], "offline")

        # --models with offline-only bot model, and invalid retry bound.
        with FakeProvider145() as srv:
            models = self._models_file(srv.base_url, srv.base_url,
                                       key_refs=False)
            bad_offline_dir = self.root / "cli_bad_offline"
            proc2 = subprocess.run(
                [sys.executable, "-B", "-X", "utf8", str(CLI), "init",
                 "--data-dir", str(bad_offline_dir), "--workspace", WS,
                 "--owner-id", OWNER, "--owner-name", "吸貓",
                 "--bot-id", PRIMARY, "--bot-name", "本地未晞",
                 "--bot-model", PRIMARY + "=primary-prof"],
                cwd=str(ROOT), input=PASSPHRASE + "\n" + PASSPHRASE + "\n",
                capture_output=True, text=True, encoding="utf-8", timeout=30)
            self.assertEqual(proc2.returncode, 2)
            self.assertFalse(bad_offline_dir.exists())
            bad_retry_dir = self.root / "cli_bad_retry"
            proc3 = subprocess.run(
                [sys.executable, "-B", "-X", "utf8", str(CLI), "init",
                 "--data-dir", str(bad_retry_dir), "--workspace", WS,
                 "--owner-id", OWNER, "--owner-name", "吸貓",
                 "--bot-id", PRIMARY, "--bot-name", "本地未晞",
                 "--models", str(models), "--max-retries", "9"],
                cwd=str(ROOT), input=PASSPHRASE + "\n" + PASSPHRASE + "\n",
                capture_output=True, text=True, encoding="utf-8", timeout=30)
            self.assertEqual(proc3.returncode, 2)
            self.assertFalse(bad_retry_dir.exists())
            # stream off init writes provider.stream false and JSON path works.
            nostream_dir = self.root / "cli_nostream"
            proc4 = subprocess.run(
                [sys.executable, "-B", "-X", "utf8", str(CLI), "init",
                 "--data-dir", str(nostream_dir), "--workspace", WS,
                 "--owner-id", OWNER, "--owner-name", "吸貓",
                 "--bot-id", PRIMARY, "--bot-name", "本地未晞",
                 "--models", str(models), "--no-stream",
                 "--backoff-seconds", "0.01",
                 "--max-backoff-seconds", "0.05",
                 "--max-retries", "1", "--model-timeout", "2"],
                cwd=str(ROOT), input=PASSPHRASE + "\n" + PASSPHRASE + "\n",
                capture_output=True, text=True, encoding="utf-8", timeout=30)
            self.assertEqual(proc4.returncode, 0, proc4.stderr)
            out4 = json.loads(proc4.stdout.strip().splitlines()[-1])
            self.assertFalse(out4["provider"]["stream"])
            self.assertEqual(out4["provider"]["maxRetries"], 1)


if __name__ == "__main__":
    import unittest
    unittest.main()
