"""Step 136: loopback-default model endpoint policy, exact HTTPS allowlist, offline startup."""
from contextlib import closing
from datetime import datetime, timezone
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import threading
from tempfile import mkdtemp
from unittest import TestCase
from unittest.mock import patch

from host_assembly135 import assemble_thread_host135
from host_auth72 import HostLogins
from host_model134 import HostModel134
from host_startup136 import (
    prepare_host136,
    start_host136,
    validate_model_security136,
)
from live_model74 import LocalAgyLoopbackServer
from model_security136 import (
    ModelConnectionPolicy136,
    ModelEndpointDenied136,
)
from providers29 import FailoverRouter, ProviderRegistry
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from workflow_host71 import WorkflowHost

WS = "home"
LOCAL = "miki-local"
OWNER = "cmeow"
PASSPHRASE = "correct-horse-battery"
NOW = datetime(2026, 12, 18, 3, 0, tzinfo=timezone.utc)
NOW_EPOCH = NOW.timestamp()
FAKE_ENV = "FAKE_MODEL_KEY_FOR_OFFLINE_TEST"
FAKE_TOKEN = "offline-test-placeholder-token"


class _FakeResponse:
    def __init__(self, status, body, headers=None):
        self.status = status
        self._body = body if isinstance(body, bytes) else body.encode("utf-8")
        self._headers = {k.lower(): v for k, v in (headers or {}).items()}

    def getheader(self, name, default=None):
        return self._headers.get(name.lower(), default)

    def read(self, amount=None):
        return self._body if amount is None else self._body[:amount]


class _FakeHTTPSConnection:
    instances = []
    response = None

    def __init__(self, host, port, timeout=None):
        self.host = host
        self.port = port
        self.timeout = timeout
        self.requests = []
        self.closed = False
        self.__class__.instances.append(self)

    def request(self, method, path, body=None, headers=None):
        self.requests.append({
            "method": method, "path": path, "body": body,
            "headers": dict(headers or {}),
        })

    def getresponse(self):
        return self.__class__.response

    def close(self):
        self.closed = True


class Step136Tests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="step136_"))
        team_db = self.root / (WS + ".db")
        team = TeamGovStore(team_db)
        team.register_bot(bot_id=LOCAL, name="本地未晞")
        team.register_engine(instance_id="local", name="Local", models=["m"])
        WorkflowHost({WS: team_db}, lambda ctx: ctx)
        self.logins = HostLogins({WS: team_db})
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        self.rooms = self.root / "rooms.db"
        store = ThreadRoomStore(self.rooms)
        store.register_member(WS, LOCAL, "本地未晞", "", False)
        self.agent = self.root / "agent.db"
        self.events = self.root / "events.db"
        self.usage_db = self.root / "usage.db"
        self.journal = self.root / "usage_journal.db"
        self.notes = self.root / "notes.db"

    def _host_kwargs(self):
        return dict(
            workspace=WS, owner_id=OWNER, owner_name="吸貓", bot_id=LOCAL,
            rooms_path=self.rooms, agent_path=self.agent, events_path=self.events,
            logins=self.logins, model_timeout=3.0, usage_path=self.usage_db,
            journal_path=self.journal, usage_clock=lambda: NOW_EPOCH,
            notifications_path=self.notes)

    def _call(self, runtime, method, path, token=None, body=None, timeout=8):
        headers = {}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        raw = None
        if body is not None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(raw))
        with closing(http.client.HTTPConnection(
                "127.0.0.1", runtime.host.port, timeout=timeout)) as conn:
            conn.request(method, path, raw, headers)
            with conn.getresponse() as resp:
                payload = resp.read()
                return resp.status, (json.loads(payload.decode("utf-8"))
                                     if payload else None)

    def _owner_login(self, runtime):
        runtime.set_owner_passphrase(OWNER, PASSPHRASE)
        status, out = self._call(
            runtime, "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": PASSPHRASE})
        self.assertEqual(status, 200, out)
        return out["token"]

    def _messages(self, runtime, token, thread_id):
        status, page = self._call(
            runtime, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=100" % thread_id, token)
        self.assertEqual(status, 200, page)
        return page["messages"]

    def _registry(self, base_url, model="remote-model", key_ref=""):
        registry = ProviderRegistry()
        registry.add("remote", base_url=base_url, model=model, key_ref=key_ref)
        return registry

    def test_policy_loopback_default_exact_https_allowlist_and_validation(self):
        default = ModelConnectionPolicy136()
        self.assertTrue(default.validate_configuration())
        self.assertEqual(default.summary(), {
            "allowRemote": False, "loopbackOnly": True,
            "allowedHttpsDestinations": [], "externalPlaintext": "blocked",
            "redirects": "blocked", "credentialsInUrl": "blocked"})
        for url in ("http://127.0.0.1:1234/v1", "http://localhost:8080/v1",
                    "http://[::1]:8080/v1", "https://127.0.0.1/v1"):
            endpoint = default.authorize_url(url)
            self.assertEqual(endpoint.scheme, "https" if url.startswith("https") else "http")
        for url, code in (
            ("http://api.example.com/v1", "INSECURE_REMOTE_ENDPOINT"),
            ("https://api.example.com/v1", "REMOTE_DESTINATION_NOT_ALLOWED"),
        ):
            with self.subTest(url=url), self.assertRaises(ModelEndpointDenied136) as err:
                default.authorize_url(url)
            self.assertEqual(err.exception.code, code)
            self.assertFalse(default.is_allowed(url))
        for bad in (
            "", None, 123, "ftp://api.example.com/v1",
            "https://user:pass@api.example.com/v1",
            "https://user@api.example.com/v1",
            "https://api.example.com/v1?api_key=secret12345",
            "https://api.example.com/v1?foo=bar",
            "https://api.example.com/v1#fragment",
            "https://*.example.com/v1", "https://api.example.com./v1",
            "https://api.example.com/v1/../x", "https://api.example.com\\evil/v1",
            "https://api.example.com:99999/v1",
            "https://api.example.com/v1\r\nX-Injected: 1",
            "https://api.example.com/v1?token=sk-abcdefghijklmnop",
        ):
            with self.subTest(bad=bad), self.assertRaises(ModelEndpointDenied136) as err:
                default.authorize_url(bad)
            self.assertEqual(err.exception.code, "INVALID_MODEL_ENDPOINT")

        no_list = ModelConnectionPolicy136(allow_remote=True)
        with self.assertRaisesRegex(ValueError, "REMOTE_HTTPS_DESTINATIONS_REQUIRED"):
            no_list.validate_configuration()
        with self.assertRaises(ModelEndpointDenied136) as err:
            no_list.authorize_url("https://api.example.com/v1")
        self.assertEqual(err.exception.code, "REMOTE_DESTINATION_NOT_ALLOWED")

        allowed = ModelConnectionPolicy136(
            allow_remote=True,
            allowed_remote_destinations=["https://api.example.com"])
        self.assertTrue(allowed.validate_configuration())
        self.assertEqual(allowed.allowed_destinations,
                         ("https://api.example.com",))
        self.assertEqual(allowed.summary()["allowedHttpsDestinations"],
                         ["https://api.example.com"])
        self.assertTrue(allowed.is_allowed("https://api.example.com/v1"))
        self.assertTrue(allowed.is_allowed("https://api.example.com:443/v1"))
        self.assertTrue(allowed.is_allowed("https://API.EXAMPLE.COM/v1"))
        for url, code in (
            ("https://api.example.com.evil.example/v1", "REMOTE_DESTINATION_NOT_ALLOWED"),
            ("https://sub.api.example.com/v1", "REMOTE_DESTINATION_NOT_ALLOWED"),
            ("https://api.example.com:8443/v1", "REMOTE_DESTINATION_NOT_ALLOWED"),
            ("http://api.example.com/v1", "INSECURE_REMOTE_ENDPOINT"),
        ):
            with self.subTest(url=url), self.assertRaises(ModelEndpointDenied136) as err:
                allowed.authorize_url(url)
            self.assertEqual(err.exception.code, code)
        prefixed = ModelConnectionPolicy136(
            allow_remote=True,
            allowed_remote_destinations=["https://api.example.com/v1"])
        self.assertTrue(prefixed.is_allowed("https://api.example.com/v1"))
        self.assertTrue(prefixed.is_allowed("https://api.example.com/v1/"))
        self.assertTrue(prefixed.is_allowed("https://api.example.com/v1/chat"))
        for url in ("https://api.example.com/v2", "https://api.example.com/v10",
                    "https://api.example.com.evil/v1"):
            with self.subTest(url=url), self.assertRaises(ModelEndpointDenied136):
                prefixed.authorize_url(url)
        for bad in (
            "http://api.example.com", "https://*.example.com",
            "https://user:pass@api.example.com",
            "https://api.example.com/v1?token=abc",
            "https://api.example.com/v1#x", "", 123,
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                ModelConnectionPolicy136(
                    allow_remote=True, allowed_remote_destinations=[bad])
        with self.assertRaises(ValueError):
            ModelConnectionPolicy136(allow_remote="yes")
        with self.assertRaises(ValueError):
            ModelConnectionPolicy136(
                allow_remote=True,
                allowed_remote_destinations=["https://api.example.com"] * 65)

        loopback_reg = self._registry("http://127.0.0.1:9/v1", "local-model")
        self.assertTrue(default.validate_registry(loopback_reg))
        remote_reg = self._registry("https://api.example.com/v1")
        with self.assertRaises(ModelEndpointDenied136) as err:
            default.validate_registry(remote_reg)
        self.assertEqual(err.exception.code, "REMOTE_DESTINATION_NOT_ALLOWED")
        self.assertTrue(allowed.validate_registry(remote_reg))
        wrong = ModelConnectionPolicy136(
            allow_remote=True,
            allowed_remote_destinations=["https://other.example.com"])
        with self.assertRaises(ModelEndpointDenied136) as err:
            wrong.validate_registry(remote_reg)
        self.assertEqual(err.exception.code, "REMOTE_DESTINATION_NOT_ALLOWED")

    def test_router_refuses_remote_without_allowlist_and_external_http_before_socket_or_key(self):
        http_remote = self._registry(
            "http://api.example.com/v1", key_ref="env:" + FAKE_ENV)
        https_remote = self._registry(
            "https://api.example.com/v1", key_ref="env:" + FAKE_ENV)
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop(FAKE_ENV, None)
            for registry, kwargs, code, allowed_expected in (
                (https_remote, {}, "REMOTE_DESTINATION_NOT_ALLOWED", ()),
                (https_remote, {"allow_remote": True},
                 "REMOTE_DESTINATION_NOT_ALLOWED", ()),
                (http_remote, {"allow_remote": True,
                                "allowed_remote_destinations": ["https://api.example.com"]},
                 "INSECURE_REMOTE_ENDPOINT", ("https://api.example.com",)),
                (http_remote, {},
                 "INSECURE_REMOTE_ENDPOINT", ()),
            ):
                registry.clear_cooldowns()
                router = FailoverRouter(registry, **kwargs)
                with patch("http.client.HTTPSConnection",
                           side_effect=AssertionError("external connection attempted")), \
                     patch("http.client.HTTPConnection",
                           side_effect=AssertionError("external connection attempted")):
                    with self.assertRaises(RuntimeError) as err:
                        router.complete_messages(
                            [{"role": "user", "content": "hello"}])
                self.assertIn(code, str(err.exception))
                self.assertNotIn("MISSING_ENV_KEY", str(err.exception))
                self.assertNotIn("api.example.com", str(err.exception))
                self.assertEqual(len(router.history), 0)
                self.assertEqual(router.connection_policy.allowed_destinations,
                                 allowed_expected)
            https_remote.clear_cooldowns()
            model = HostModel134.from_registry(
                https_remote, allow_remote=True, timeout=1.0)
            with patch("http.client.HTTPSConnection",
                       side_effect=AssertionError("external connection attempted")):
                with self.assertRaises(RuntimeError) as err:
                    model([{"role": "user", "content": "hello"}])
            self.assertIn("REMOTE_DESTINATION_NOT_ALLOWED", str(err.exception))

    def test_allowed_remote_https_simulated_transport_redirect_block_and_secret_safe(self):
        _FakeHTTPSConnection.instances = []
        _FakeHTTPSConnection.response = _FakeResponse(
            200,
            json.dumps({
                "id": "chatcmpl-fake", "model": "remote-model",
                "choices": [{"message": {"role": "assistant", "content": "安全回覆"}}],
                "usage": {"prompt_tokens": 8, "completion_tokens": 3,
                          "prompt_cache_hit_tokens": 0},
            }))
        registry = self._registry(
            "https://api.example.com/v1", key_ref="env:" + FAKE_ENV)
        router = FailoverRouter(
            registry, allow_remote=True,
            allowed_remote_destinations=["https://api.example.com"])
        with patch.dict(os.environ, {FAKE_ENV: FAKE_TOKEN}), \
             patch("http.client.HTTPSConnection", _FakeHTTPSConnection), \
             patch("http.client.HTTPConnection",
                   side_effect=AssertionError("plaintext connection attempted")):
            receipt = router.complete_messages(
                [{"role": "user", "content": "hello remote"}])
        self.assertEqual(receipt["provider_id"], "remote")
        self.assertEqual(receipt["reply"], "安全回覆")
        self.assertEqual(len(_FakeHTTPSConnection.instances), 1)
        conn = _FakeHTTPSConnection.instances[0]
        self.assertEqual((conn.host, conn.port, conn.timeout),
                         ("api.example.com", 443, 5.0))
        self.assertTrue(conn.closed)
        self.assertEqual(len(conn.requests), 1)
        request = conn.requests[0]
        self.assertEqual((request["method"], request["path"]),
                         ("POST", "/v1/chat/completions"))
        self.assertEqual(request["headers"]["Authorization"],
                         "Bearer " + FAKE_TOKEN)
        payload = json.loads(request["body"].decode("utf-8"))
        self.assertEqual(payload["model"], "remote-model")
        self.assertFalse(payload["stream"])
        self.assertNotIn(FAKE_TOKEN, json.dumps(receipt, ensure_ascii=False))
        self.assertEqual(registry.list_profiles()[0]["status"], "ready")

        # Redirect must not be followed and must not echo Location/body/token.
        _FakeHTTPSConnection.instances = []
        _FakeHTTPSConnection.response = _FakeResponse(
            302, "redirect body " + FAKE_TOKEN,
            {"Location": "https://evil.example/steal?key=" + FAKE_TOKEN})
        registry.clear_cooldowns()
        with patch.dict(os.environ, {FAKE_ENV: FAKE_TOKEN}), \
             patch("http.client.HTTPSConnection", _FakeHTTPSConnection):
            with self.assertRaises(RuntimeError) as err:
                router.complete_messages(
                    [{"role": "user", "content": "redirect"}])
        self.assertIn("REDIRECT_BLOCKED", str(err.exception))
        self.assertNotIn(FAKE_TOKEN, str(err.exception))
        self.assertNotIn("evil.example", str(err.exception))
        self.assertNotIn("redirect body", str(err.exception))
        self.assertEqual(len(_FakeHTTPSConnection.instances), 1)

        # Even a mocked transport returning a 3xx tuple is blocked by the router.
        registry.clear_cooldowns()
        with patch("providers29._call_chat_endpoint",
                   return_value=(302, "0", "Location: https://evil.example/" + FAKE_TOKEN,
                                 [FAKE_TOKEN])):
            with self.assertRaises(RuntimeError) as err:
                router.complete_messages([{"role": "user", "content": "302"}])
        self.assertIn("REDIRECT_BLOCKED", str(err.exception))
        self.assertNotIn(FAKE_TOKEN, str(err.exception))
        self.assertNotIn("evil.example", str(err.exception))

        # Real loopback server redirect is not followed either (one request only).
        requests = []

        class RedirectHandler(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                return

            def do_POST(self):
                requests.append(self.path)
                length = int(self.headers.get("Content-Length", "0"))
                self.rfile.read(length)
                body = b"redirect-body"
                self.send_response(302)
                self.send_header("Location", "https://evil.example/steal")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        server = ThreadingHTTPServer(("127.0.0.1", 0), RedirectHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            loop_registry = ProviderRegistry()
            loop_registry.add(
                "loop", base_url="http://127.0.0.1:%d/v1" % server.server_address[1],
                model="fake-model-high")
            loop_router = FailoverRouter(loop_registry)
            with self.assertRaises(RuntimeError) as err:
                loop_router.complete_messages(
                    [{"role": "user", "content": "loopback redirect"}])
            self.assertIn("REDIRECT_BLOCKED", str(err.exception))
            self.assertEqual(len(requests), 1)
        finally:
            server.shutdown()
            server.server_close()

    def test_startup_entry_default_loopback_and_remote_preflight_offline(self):
        def runner(model_str, messages):
            return {"reply": "本機安全回覆",
                    "usage": {"prompt_tokens": 8, "completion_tokens": 3,
                              "prompt_cache_hit_tokens": 0}}

        with LocalAgyLoopbackServer(runner=runner) as srv:
            registry = ProviderRegistry()
            registry.add("main", base_url=srv.base_url,
                         model="fake-model-high")
            summary = validate_model_security136(registry=registry)
            self.assertEqual(summary["allowRemote"], False)
            self.assertEqual(summary["allowedHttpsDestinations"], [])
            runtime = start_host136(
                registry=registry, **self._host_kwargs())
            self.addCleanup(runtime.stop)
            self.assertEqual(runtime.security_summary, summary)
            owner = self._owner_login(runtime)
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "本機", "message": "請回答"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(runtime.worker.wait_idle(5.0))
            self.assertEqual(
                [m["message"] for m in self._messages(runtime, owner, tid)],
                ["請回答", "本機安全回覆"])
            rows = runtime.usage_calls(member=LOCAL, thread=tid)
            self.assertEqual(len(rows), 1)
            self.assertEqual(
                (rows[0]["usageReported"], rows[0]["cacheReported"],
                 rows[0]["cachedInputTokens"]), (True, True, 0))
            runtime.stop()

        remote_registry = self._registry(
            "https://api.example.com/v1", key_ref="env:" + FAKE_ENV)
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop(FAKE_ENV, None)
            with patch("http.client.HTTPSConnection",
                       side_effect=AssertionError("external connection attempted")), \
                 patch("http.client.HTTPConnection",
                       side_effect=AssertionError("external connection attempted")):
                with self.assertRaisesRegex(
                        ValueError, "REMOTE_HTTPS_DESTINATIONS_REQUIRED"):
                    start_host136(
                        registry=remote_registry, allow_remote=True,
                        **self._host_kwargs())
                with self.assertRaises(ModelEndpointDenied136) as err:
                    prepare_host136(
                        registry=remote_registry, allow_remote=True,
                        allowed_remote_destinations=["https://other.example.com"],
                        **self._host_kwargs())
                self.assertEqual(err.exception.code, "REMOTE_DESTINATION_NOT_ALLOWED")
                with self.assertRaises(ModelEndpointDenied136) as err:
                    prepare_host136(
                        registry=remote_registry, **self._host_kwargs())
                self.assertEqual(err.exception.code, "REMOTE_DESTINATION_NOT_ALLOWED")
                with self.assertRaisesRegex(
                        ValueError, "REMOTE_HTTPS_DESTINATIONS_REQUIRED"):
                    assemble_thread_host135(
                        registry=remote_registry, allow_remote=True,
                        **self._host_kwargs())
                insecure_router = FailoverRouter(remote_registry, allow_remote=True)
                with self.assertRaisesRegex(
                        ValueError, "REMOTE_HTTPS_DESTINATIONS_REQUIRED"):
                    prepare_host136(
                        router=insecure_router, **self._host_kwargs())
                with self.assertRaises(ModelEndpointDenied136) as err:
                    prepare_host136(router=object(), **self._host_kwargs())
                self.assertEqual(err.exception.code, "INSECURE_MODEL_ROUTER")

    def test_allowlisted_remote_startup_simulated_flow_no_real_network(self):
        _FakeHTTPSConnection.instances = []
        _FakeHTTPSConnection.response = _FakeResponse(
            200,
            json.dumps({
                "id": "chatcmpl-fake", "model": "remote-model",
                "choices": [{"message": {"role": "assistant",
                                         "content": "遠端安全回覆"}}],
                "usage": {"prompt_tokens": 8, "completion_tokens": 3,
                          "prompt_cache_hit_tokens": 0},
            }))
        registry = self._registry(
            "https://api.example.com/v1", key_ref="env:" + FAKE_ENV)
        with patch.dict(os.environ, {FAKE_ENV: FAKE_TOKEN}), \
             patch("http.client.HTTPSConnection", _FakeHTTPSConnection):
            runtime = start_host136(
                registry=registry, allow_remote=True,
                allowed_remote_destinations=["https://api.example.com"],
                **self._host_kwargs())
            self.addCleanup(runtime.stop)
            summary = runtime.security_summary
            self.assertEqual(
                summary,
                {"allowRemote": True, "loopbackOnly": False,
                 "allowedHttpsDestinations": ["https://api.example.com"],
                 "externalPlaintext": "blocked", "redirects": "blocked",
                 "credentialsInUrl": "blocked"})
            self.assertNotIn(FAKE_TOKEN, json.dumps(summary))
            owner = self._owner_login(runtime)
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "遠端", "message": "請回答"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(runtime.worker.wait_idle(5.0))
            self.assertEqual(
                [m["message"] for m in self._messages(runtime, owner, tid)],
                ["請回答", "遠端安全回覆"])
            self.assertEqual(len(_FakeHTTPSConnection.instances), 1)
            conn = _FakeHTTPSConnection.instances[0]
            self.assertEqual((conn.host, conn.port),
                             ("api.example.com", 443))
            self.assertEqual(conn.requests[0]["path"], "/v1/chat/completions")
            self.assertEqual(conn.requests[0]["headers"]["Authorization"],
                             "Bearer " + FAKE_TOKEN)
            rows = runtime.usage_calls(member=LOCAL, thread=tid)
            self.assertEqual(len(rows), 1)
            self.assertEqual(
                (rows[0]["providerId"], rows[0]["model"],
                 rows[0]["usageReported"], rows[0]["cacheReported"],
                 rows[0]["cachedInputTokens"]),
                ("remote", "remote-model", True, True, 0))


if __name__ == "__main__":
    import unittest
    unittest.main()
