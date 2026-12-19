"""Step 147: read-only calendar tools in the standalone FishHub host.

All tests use a loopback-only fake calendar HTTP service and fake model; no
external network, real Google account, credential or user data is used.
"""
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from unittest import TestCase
from urllib.parse import parse_qs, unquote, urlsplit

from calendar_host147 import (
    CALENDAR_TOOLS,
    CalendarAccessDenied,
    CalendarHostMount147,
    CalendarRejected,
    LoopbackCalendarTransport147,
    normalize_calendar_config147,
)
from collab68 import CollabStore
from fishhub_standalone138 import (
    WorkDispatch139,
    build_registry,
    check_data_dir,
    initialize_data_dir,
    load_config,
    serve_data_dir,
    state_paths,
)
from host_assembly135 import assemble_thread_host135
from host_auth72 import HostLogins
from live_model74 import LocalAgyLoopbackServer
from schedules141 import ScheduleService141
from team_gov67 import TeamGovStore
from tool_context142 import bind_tool_context
from workflow_host71 import WorkflowHost

WS = "home"
OWNER = "cmeow"
PRIMARY = "miki-local"
SECOND = "worker-2"
SECOND_NAME = "第二小幫手"
PASSPHRASE = "correct-horse-battery-pass"
CAL_TOKEN = "fake-calendar-token-147-AbCdEf0123456789"
CRED_ENV = "FISHHUB147_CAL_TOKEN"
MODEL_ENV = "FISHHUB147_MODEL_KEY"
MODEL_KEY = "fake-model-key-147"
MASK = "［已遮罩］"


class FakeClock:
    def __init__(self, value):
        self.value = value

    def __call__(self):
        return self.value

    def set(self, value):
        self.value = value


class _QuietServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class FakeCalendarHTTP:
    """Loopback fake Google Calendar v3 HTTP service (GET only)."""

    def __init__(self, token):
        self.token = token
        self.endpoint = None
        self.requests = []
        self.lock = threading.Lock()
        self.mode = {"list": "normal", "events": "normal", "sleep": 1.2}

    def events_for(self, calendar_id):
        if calendar_id == "work":
            return [{
                "id": "w-1", "summary": "工作會議",
                "start": {"dateTime": "2026-12-21T02:00:00Z"},
                "end": {"dateTime": "2026-12-21T03:00:00Z"},
            }]
        return [
            {
                "id": "e-utc", "summary": "UTC 會議",
                "description": "備註含秘密：" + self.token,
                "location": "地點 " + self.token,
                "start": {"dateTime": "2026-12-20T01:00:00Z"},
                "end": {"dateTime": "2026-12-20T02:30:00Z"},
            },
            {
                "id": "e-ny", "summary": "紐約傍晚",
                "start": {"dateTime": "2026-12-20T20:00:00-05:00"},
                "end": {"dateTime": "2026-12-20T21:00:00-05:00"},
            },
            {
                "id": "e-day", "summary": "全天活動",
                "start": {"date": "2026-12-21"},
                "end": {"date": "2026-12-22"},
            },
        ]

    def handler_class(self):
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                return

            def _send(self, status, payload, headers=None):
                body = json.dumps(
                    payload, ensure_ascii=False).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type",
                                 "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                for key, value in (headers or {}).items():
                    self.send_header(key, value)
                self.end_headers()
                try:
                    self.wfile.write(body)
                except OSError:
                    pass

            def do_GET(self):
                parsed = urlsplit(self.path)
                path = parsed.path
                query = parse_qs(parsed.query, keep_blank_values=True)
                auth = self.headers.get("Authorization")
                with fixture.lock:
                    fixture.requests.append({
                        "method": "GET", "path": path, "query": query,
                        "auth": auth,
                    })
                    list_mode = fixture.mode["list"]
                    events_mode = fixture.mode["events"]
                    sleep = fixture.mode["sleep"]
                if not path.startswith("/calendar/v3/"):
                    self._send(404, {"error": "not found"})
                    return
                if auth != "Bearer " + fixture.token:
                    self._send(401, {"error": {
                        "message": "bad token " + fixture.token}})
                    return
                rel = path[len("/calendar/v3/"):]
                if rel == "users/me/calendarList":
                    if list_mode == "empty":
                        self._send(200, {"items": []})
                        return
                    if query.get("pageToken") == ["page-2"]:
                        self._send(200, {"items": [{
                            "id": "primary", "summary": "主要行事曆",
                            "timeZone": "Asia/Taipei",
                            "accessRole": "reader",
                        }]})
                        return
                    if not query.get("pageToken"):
                        self._send(200, {
                            "items": [
                                {"id": "hidden@example.test",
                                 "summary": "未授權行事曆",
                                 "timeZone": "UTC",
                                 "accessRole": "reader"},
                                {"id": "work", "summary": "工作行事曆",
                                 "timeZone": "Asia/Tokyo",
                                 "accessRole": "reader"},
                            ],
                            "nextPageToken": "page-2",
                        })
                        return
                    self._send(400, {"error": "bad page token"})
                    return
                if rel.startswith("calendars/") and rel.endswith("/events"):
                    encoded = rel[len("calendars/"):-len("/events")]
                    calendar_id = unquote(encoded)
                    if calendar_id not in ("primary", "work"):
                        self._send(404, {"error": {"message": "unknown"}})
                        return
                    if events_mode == "401":
                        self._send(401, {"error": {
                            "message": "unauthorized token " + fixture.token}})
                        return
                    if events_mode == "429":
                        self._send(429, {"error": {
                            "message": "rate limited token " + fixture.token}},
                            headers={"Retry-After": "7"})
                        return
                    if events_mode == "timeout":
                        time.sleep(sleep)
                        self._send(200, {"items": []})
                        return
                    if events_mode == "empty":
                        self._send(200, {"items": []})
                        return
                    self._send(200, {
                        "items": fixture.events_for(calendar_id)})
                    return
                self._send(404, {"error": "not found"})

            def do_POST(self):
                with fixture.lock:
                    fixture.requests.append({
                        "method": "POST", "path": self.path,
                        "query": {}, "auth": self.headers.get("Authorization"),
                    })
                self._send(405, {"error": "method not allowed"})

        return Handler

    @contextmanager
    def running(self):
        server = _QuietServer(("127.0.0.1", 0), self.handler_class())
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02},
            daemon=True, name="FakeCalendar147")
        thread.start()
        self.endpoint = "http://127.0.0.1:%d/calendar/v3" % (
            server.server_address[1])
        try:
            yield self
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)


class Step147Tests(TestCase):
    def setUp(self):
        self._old_env = {}
        for name, value in ((CRED_ENV, CAL_TOKEN), (MODEL_ENV, MODEL_KEY)):
            self._old_env[name] = os.environ.get(name)
            os.environ[name] = value
        self.model_calls = []
        self.tool_payloads = []
        self.lock = threading.Lock()

    def tearDown(self):
        for name, old in self._old_env.items():
            if old is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = old

    @staticmethod
    def _tool_call(tool, args):
        return {
            "reply": json.dumps(
                {"type": "tool_call", "tool": tool, "args": args},
                ensure_ascii=False),
            "model": "fake-model-high",
            "usage": {"prompt_tokens": 3, "completion_tokens": 1},
        }

    def _runner(self):
        def runner(model_str, messages):
            last = messages[-1]["content"]
            with self.lock:
                self.model_calls.append({"model": model_str, "last": last})
            if last.startswith("[TOOL_RESULT]"):
                try:
                    payload = json.loads(last[len("[TOOL_RESULT] "):])
                except Exception:
                    payload = {"ok": False, "error": "invalid tool result"}
                with self.lock:
                    self.tool_payloads.append(payload)
                if payload.get("ok") is not True:
                    reply = "工具拒絕：" + str(payload.get("error"))
                else:
                    try:
                        raw = json.loads(payload.get("preview") or "{}")
                    except Exception:
                        raw = {}
                    tool = payload.get("tool")
                    if tool == "calendar_list":
                        if raw.get("ok") is True:
                            reply = "行事曆清單：" + ",".join(
                                str(c.get("title"))
                                for c in raw.get("calendars", []))
                        else:
                            reply = "行事曆錯誤：" + str(raw.get("code"))
                    elif tool == "calendar_events":
                        if raw.get("ok") is True:
                            reply = "行事曆事件：" + "|".join(
                                "%s@%s~%s all_day=%s" % (
                                    e.get("title"), e.get("start"),
                                    e.get("end"), e.get("all_day"))
                                for e in raw.get("events", []))
                        else:
                            reply = "行事曆錯誤：" + str(raw.get("code"))
                            if raw.get("status") is not None:
                                reply += " status=%s" % raw.get("status")
                            if raw.get("retryAfter") is not None:
                                reply += " retryAfter=%s" % raw.get("retryAfter")
                    else:
                        reply = "工具完成"
                return {"reply": reply, "model": "fake-model-high",
                        "usage": {"prompt_tokens": 4, "completion_tokens": 2}}
            if "行事曆列表_147" in last:
                return self._tool_call("calendar_list", {})
            if "行事曆查詢_work_147" in last:
                return self._tool_call("calendar_events", {
                    "calendar_id": "work", "time_min": "2026-12-20",
                    "time_max": "2026-12-22", "max_results": 5})
            if "行事曆查詢_147" in last:
                return self._tool_call("calendar_events", {
                    "calendar_id": "primary", "time_min": "2026-12-20",
                    "time_max": "2026-12-22", "max_results": 5})
            if "行事曆越權帳號_147" in last:
                return self._tool_call("calendar_events", {
                    "calendar_id": "primary", "time_min": "2026-12-20",
                    "time_max": "2026-12-22", "account": "other@example.test"})
            if "行事曆越權憑證_147" in last:
                return self._tool_call("calendar_events", {
                    "calendar_id": "primary", "time_min": "2026-12-20",
                    "time_max": "2026-12-22", "credentialRef": "env:OTHER"})
            if "行事曆越權路徑_147" in last:
                return self._tool_call("calendar_events", {
                    "calendar_id": "primary", "time_min": "2026-12-20",
                    "time_max": "2026-12-22", "path": "C:\\outside147.txt"})
            if "行事曆越權端點_147" in last:
                return self._tool_call("calendar_list", {
                    "endpoint": "http://203.0.113.9/calendar/v3"})
            if "行事曆越權行事曆_147" in last:
                return self._tool_call("calendar_events", {
                    "calendar_id": "hidden@example.test",
                    "time_min": "2026-12-20", "time_max": "2026-12-22"})
            if "行事曆刪除_147" in last:
                return self._tool_call("calendar_delete", {
                    "calendar_id": "primary", "event_id": "e-utc"})
            if "行事曆新增_147" in last:
                return self._tool_call("calendar_create_event", {
                    "calendar_id": "primary", "title": "寫入"})
            if ("行事曆越權_房間_147" in last
                    or "行事曆越權_派工_147" in last
                    or "行事曆越權_排程_147" in last):
                return self._tool_call("calendar_list", {})
            return {"reply": "一般回覆。", "model": "fake-model-high",
                    "usage": {"prompt_tokens": 2, "completion_tokens": 1}}
        return runner

    def _calendar_config(self, fixture, *, timeout=0.5):
        return {
            "enabled": True,
            "endpoint": fixture.endpoint,
            "credentialRef": "env:" + CRED_ENV,
            "calendars": [
                {"id": "primary", "title": "主要"},
                {"id": "work", "title": "工作"},
            ],
            "timeoutSeconds": timeout,
            "maxResults": 10,
        }

    def _build(self, srv, root, *, calendar_config=None, clock=None):
        root.mkdir(parents=True, exist_ok=True)
        data_dir = root / "data"
        models = root / "models.json"
        if not models.exists():
            models.write_text(json.dumps([{
                "id": "main", "baseUrl": srv.base_url,
                "model": "fake-model-high", "priority": 1,
                "tier": "standard", "keyRef": "",
            }], ensure_ascii=False), encoding="utf-8")
        if clock is None:
            clock = FakeClock(datetime(2026, 12, 18, 6, 0,
                                       tzinfo=timezone.utc))
        if not (data_dir / "config.json").exists():
            initialize_data_dir(
                data_dir=data_dir, workspace=WS, owner_id=OWNER,
                owner_name="吸貓", bot_id=PRIMARY, bot_name="本地未晞",
                extra_bots=[{"id": SECOND, "name": SECOND_NAME}],
                models_path=models, passphrase=PASSPHRASE, port=0,
                calendar_config=calendar_config)
        directory, config = load_config(data_dir)
        paths = state_paths(directory)
        ws = config["workspace"]
        bot_ids = [e["id"] for e in config["bots"]]
        logins = HostLogins({ws: paths["team"]})
        registry, _policy = build_registry(config)
        mount = None
        if "calendar" in config:
            mount = CalendarHostMount147(
                workspace=ws, owner_id=config["owner"]["id"],
                bot_ids=bot_ids, store=paths["rooms"],
                dispatch_path=paths["dispatch"],
                config=config["calendar"])
        runtime = assemble_thread_host135(
            workspace=ws, owner_id=config["owner"]["id"],
            owner_name=config["owner"]["name"],
            bot_id=None if len(bot_ids) > 1 else config["bot"]["id"],
            bot_ids=bot_ids if len(bot_ids) > 1 else None,
            logins=logins, registry=registry, allow_remote=False,
            allowed_remote_destinations=[],
            rooms_path=paths["rooms"], agent_path=paths["agent"],
            events_path=paths["events"],
            notifications_path=paths["notifications"],
            usage_path=paths["usage"], journal_path=paths["journal"],
            allow_writes=True, owner_reads=True, mount_owner_approval=True,
            room_reply=True, calendar_mount=mount,
            usage_clock=clock, owner_approval_clock=clock,
            host_options={"port": 0, "poll_interval": 0.05})
        allowed = frozenset(bot_ids)

        def auth(context):
            if type(context) is not str or context not in allowed:
                raise PermissionError("workflow access denied")
            return (ws, context)

        workflow_host = WorkflowHost({ws: paths["team"]}, auth)
        team = TeamGovStore(paths["team"])
        collab = CollabStore(paths["collab"])
        dispatch = WorkDispatch139(
            workspace=ws, owner_id=config["owner"]["id"],
            target_bots={e["id"]: e["name"] for e in config["bots"]},
            team_store=team, collab_store=collab,
            workflow_host=workflow_host, store=runtime.store,
            worker=runtime.worker, gate=runtime.runner.store,
            dispatch_path=paths["dispatch"], log=runtime.log)
        runtime.attach_dispatch(dispatch)
        schedules = ScheduleService141(
            workspace=ws, owner_id=config["owner"]["id"], bot_ids=bot_ids,
            dispatch=dispatch, trigger_path=paths["triggers"],
            notifications_path=paths["notifications"], clock=clock)
        runtime.attach_schedule(schedules)
        runtime.start()
        dispatch.start()
        self.addCleanup(runtime.stop)
        self.addCleanup(dispatch.stop)
        self.addCleanup(schedules.stop)
        return {
            "root": root, "directory": directory, "config": config,
            "paths": paths, "runtime": runtime, "dispatch": dispatch,
            "schedules": schedules, "logins": logins, "clock": clock,
            "mount": mount,
        }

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

    def _login(self, runtime):
        status, out = self._call(
            runtime, "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": PASSPHRASE})
        self.assertEqual(status, 200, out)
        return out["token"]

    def _thread_messages(self, runtime, token, tid):
        status, out = self._call(
            runtime, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=200" % tid, token)
        self.assertEqual(status, 200, out)
        return out["messages"]

    def _wait_thread(self, runtime, token, tid, predicate, timeout=8):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = self._thread_messages(runtime, token, tid)
            if predicate(last):
                return last
            time.sleep(0.03)
        self.fail("thread condition not reached: %r" % (last,))

    def _last_tool(self):
        with self.lock:
            return self.tool_payloads[-1]

    @staticmethod
    def _scan_tree(directory, needle):
        data = needle.encode("utf-8")
        hits = []
        for path in Path(directory).rglob("*"):
            if path.is_file():
                try:
                    if data in path.read_bytes():
                        hits.append(path.name)
                except OSError:
                    pass
        return hits

    def test_default_off_and_config_validation(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step147_off_"))
            env = self._build(srv, root, calendar_config=None)
            self.assertNotIn("calendar", env["config"])
            self.assertIsNone(env["mount"])
            self.assertIsNone(env["runtime"].calendar_mount)
            catalog = env["runtime"].runner.catalog
            for name in CALENDAR_TOOLS:
                self.assertIsNone(catalog.get(name))
            checked = check_data_dir(env["directory"])
            self.assertFalse(checked["calendarEnabled"])
            self.assertEqual(checked["calendarTools"], [])
            self.assertNotIn(CRED_ENV, json.dumps(checked, ensure_ascii=False))
            initialize_out = initialize_data_dir(
                data_dir=root / "second", workspace=WS, owner_id=OWNER,
                owner_name="吸貓", bot_id=PRIMARY, bot_name="本地未晞",
                models_path=root / "models.json", passphrase=PASSPHRASE,
                port=0)
            self.assertFalse(initialize_out["calendarEnabled"])
            self.assertFalse(
                (root / "second" / "config.json").read_text(
                    encoding="utf-8").find("calendar") >= 0)

        self.assertIsNone(normalize_calendar_config147(None))
        self.assertIsNone(normalize_calendar_config147({"enabled": False}))
        good = {
            "enabled": True,
            "endpoint": "http://127.0.0.1:8123/calendar/v3/",
            "credentialRef": "env:FAKE_CAL_TOKEN",
            "calendars": [{"id": "primary", "title": "主要"}],
        }
        normalized = normalize_calendar_config147(good)
        self.assertEqual(normalized["endpoint"],
                         "http://127.0.0.1:8123/calendar/v3")
        self.assertEqual(normalized["credentialRef"], "env:FAKE_CAL_TOKEN")
        self.assertEqual(normalized["timeoutSeconds"], 10.0)
        self.assertEqual(normalized["maxResults"], 50)
        v6 = normalize_calendar_config147(dict(
            good, endpoint="http://[::1]:8123/calendar/v3"))
        self.assertEqual(v6["endpoint"], "http://[::1]:8123/calendar/v3")

        bad_configs = [
            [],
            {"enabled": "yes"},
            dict(good, extra=1),
            {k: v for k, v in good.items() if k != "endpoint"},
            {k: v for k, v in good.items() if k != "credentialRef"},
            {k: v for k, v in good.items() if k != "calendars"},
            dict(good, endpoint="https://www.googleapis.com/calendar/v3"),
            dict(good, endpoint="http://localhost:8123/calendar/v3"),
            dict(good, endpoint="http://user:pass@127.0.0.1:8123/calendar/v3"),
            dict(good, endpoint="http://127.0.0.1:8123/calendar/v3?x=1"),
            dict(good, endpoint="http://127.0.0.1:8123/calendar/v3#x"),
            dict(good, endpoint="ftp://127.0.0.1:8123/calendar/v3"),
            dict(good, endpoint="http://127.0.0.1:8123/../v3"),
            dict(good, credentialRef="FAKE_CAL_TOKEN"),
            dict(good, credentialRef="env:"),
            dict(good, credentialRef="env:1BAD"),
            dict(good, credentialRef="file:CAL"),
            dict(good, calendars=[]),
            dict(good, calendars=[{"id": "primary"}] * 21),
            dict(good, calendars=[{"id": "a"}, {"id": "a"}]),
            dict(good, calendars=[{"id": "../a"}]),
            dict(good, calendars=[{"id": "a", "title": "x\ny"}]),
            dict(good, calendars=[{"id": "a", "extra": 1}]),
            dict(good, timeoutSeconds=0),
            dict(good, timeoutSeconds=True),
            dict(good, timeoutSeconds=61),
            dict(good, maxResults=0),
            dict(good, maxResults=251),
            dict(good, maxResults=True),
        ]
        for bad in bad_configs:
            with self.assertRaises(ValueError, msg=repr(bad)):
                normalize_calendar_config147(bad)
        with self.assertRaises(ValueError):
            LoopbackCalendarTransport147(
                "https://www.googleapis.com/calendar/v3")

    def test_owner_private_read_modes_timezone_errors_and_timeout(self):
        fixture = FakeCalendarHTTP(CAL_TOKEN)
        with fixture.running() as cal, LocalAgyLoopbackServer(
                runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step147_read_"))
            env = self._build(
                srv, root, calendar_config=self._calendar_config(cal))
            runtime = env["runtime"]
            owner = self._login(runtime)
            config_text = (env["directory"] / "config.json").read_text(
                encoding="utf-8")
            self.assertIn("env:" + CRED_ENV, config_text)
            self.assertNotIn(CAL_TOKEN, config_text)
            checked = check_data_dir(env["directory"])
            self.assertTrue(checked["calendarEnabled"])
            self.assertTrue(checked["calendarReadOnly"])
            self.assertEqual(checked["calendarTools"],
                             ["calendar_list", "calendar_events"])
            self.assertNotIn(CAL_TOKEN, json.dumps(checked))
            self.assertNotIn(cal.endpoint, json.dumps(checked))
            self.assertNotIn(CRED_ENV, json.dumps(checked))
            self.assertIs(env["mount"], runtime.calendar_mount)
            catalog = runtime.runner.catalog
            for name in CALENDAR_TOOLS:
                spec = catalog.get(name)
                self.assertIsNotNone(spec)
                self.assertFalse(spec.requires_approval)

            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": PRIMARY, "title": "行事曆私聊",
                 "message": "行事曆列表_147"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            msgs = self._wait_thread(
                runtime, owner, tid, lambda items: len(items) >= 2)
            self.assertEqual(msgs[-1]["senderKind"], "bot")
            self.assertIn("行事曆清單：主要行事曆,工作行事曆", msgs[-1]["message"])
            list_payload = self._last_tool()
            self.assertTrue(list_payload["ok"])
            self.assertEqual(list_payload["tool"], "calendar_list")
            raw_list = json.loads(list_payload["preview"])
            self.assertEqual([c["id"] for c in raw_list["calendars"]],
                             ["primary", "work"])
            self.assertNotIn("hidden@example.test",
                             json.dumps(raw_list, ensure_ascii=False))
            list_requests = [r for r in cal.requests
                             if r["path"].endswith("/users/me/calendarList")]
            self.assertEqual(len(list_requests), 2)
            self.assertEqual(list_requests[0]["query"]["minAccessRole"],
                             ["reader"])
            self.assertTrue(all(r["auth"] == "Bearer " + CAL_TOKEN
                                for r in list_requests))

            # Normal events: UTC / America-New_York / all-day Taipei output.
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "行事曆查詢_147"})
            self.assertEqual(status, 200, posted)
            msgs = self._wait_thread(
                runtime, owner, tid, lambda items: len(items) >= 4)
            events_payload = self._last_tool()
            self.assertTrue(events_payload["ok"])
            self.assertEqual(events_payload["tool"], "calendar_events")
            raw = json.loads(events_payload["preview"])
            self.assertEqual(raw["calendarId"], "primary")
            self.assertEqual(raw["timeZone"], "Asia/Taipei")
            self.assertEqual([e["id"] for e in raw["events"]],
                             ["e-utc", "e-day", "e-ny"])
            by_id = {e["id"]: e for e in raw["events"]}
            self.assertEqual(by_id["e-utc"]["start"],
                             "2026-12-20T09:00:00+08:00")
            self.assertEqual(by_id["e-utc"]["end"],
                             "2026-12-20T10:30:00+08:00")
            self.assertFalse(by_id["e-utc"]["all_day"])
            self.assertEqual(by_id["e-utc"]["notes"], "備註含秘密：" + MASK)
            self.assertEqual(by_id["e-utc"]["location"], "地點 " + MASK)
            self.assertEqual(by_id["e-ny"]["start"],
                             "2026-12-21T09:00:00+08:00")
            self.assertEqual(by_id["e-ny"]["end"],
                             "2026-12-21T10:00:00+08:00")
            self.assertFalse(by_id["e-ny"]["all_day"])
            self.assertTrue(by_id["e-day"]["all_day"])
            self.assertEqual(by_id["e-day"]["start"],
                             "2026-12-21T00:00:00+08:00")
            self.assertEqual(by_id["e-day"]["end"],
                             "2026-12-22T00:00:00+08:00")
            self.assertIn("UTC 會議@2026-12-20T09:00:00+08:00", msgs[-1]["message"])
            self.assertIn("全天活動@2026-12-21T00:00:00+08:00", msgs[-1]["message"])
            self.assertIn("all_day=True", msgs[-1]["message"])
            event_requests = [r for r in cal.requests
                              if r["path"].endswith("/primary/events")]
            self.assertEqual(len(event_requests), 1)
            query = event_requests[0]["query"]
            self.assertEqual(query["singleEvents"], ["true"])
            self.assertEqual(query["timeZone"], ["Asia/Taipei"])
            self.assertEqual(query["timeMin"], ["2026-12-20T00:00:00+08:00"])
            self.assertEqual(query["timeMax"], ["2026-12-22T00:00:00+08:00"])
            self.assertEqual(query["maxResults"], ["5"])

            # Second allowlisted calendar id.
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "行事曆查詢_work_147"})
            self.assertEqual(status, 200, posted)
            self._wait_thread(runtime, owner, tid, lambda items: len(items) >= 6)
            raw_work = json.loads(self._last_tool()["preview"])
            self.assertEqual(raw_work["calendarId"], "work")
            self.assertEqual([e["id"] for e in raw_work["events"]], ["w-1"])
            self.assertEqual(raw_work["events"][0]["start"],
                             "2026-12-21T10:00:00+08:00")
            self.assertTrue(any(r["path"].endswith("/work/events")
                                for r in cal.requests))

            # Empty events and empty calendar list are ok=true empty arrays.
            cal.mode["events"] = "empty"
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "行事曆查詢_147"})
            self.assertEqual(status, 200, posted)
            msgs = self._wait_thread(
                runtime, owner, tid, lambda items: len(items) >= 8)
            raw_empty = json.loads(self._last_tool()["preview"])
            self.assertTrue(raw_empty["ok"])
            self.assertEqual(raw_empty["events"], [])
            self.assertEqual(msgs[-1]["message"], "行事曆事件：")
            cal.mode["list"] = "empty"
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "行事曆列表_147"})
            self.assertEqual(status, 200, posted)
            msgs = self._wait_thread(
                runtime, owner, tid, lambda items: len(items) >= 10)
            raw_list_empty = json.loads(self._last_tool()["preview"])
            self.assertTrue(raw_list_empty["ok"])
            self.assertEqual(raw_list_empty["calendars"], [])
            self.assertEqual(msgs[-1]["message"], "行事曆清單：")

            # 401 -> fixed unauthorized, body echo token never leaks.
            cal.mode["events"] = "401"
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "行事曆查詢_147"})
            self.assertEqual(status, 200, posted)
            msgs = self._wait_thread(
                runtime, owner, tid, lambda items: len(items) >= 12)
            err401 = json.loads(self._last_tool()["preview"])
            self.assertFalse(err401["ok"])
            self.assertEqual(err401["code"], "unauthorized")
            self.assertEqual(err401["status"], 401)
            self.assertEqual(msgs[-1]["message"],
                             "行事曆錯誤：unauthorized status=401")
            self.assertNotIn(CAL_TOKEN, msgs[-1]["message"])
            self.assertNotIn(CAL_TOKEN,
                             json.dumps(self._last_tool(), ensure_ascii=False))

            # 429 -> fixed rate_limited + Retry-After; no automatic retry.
            cal.mode["events"] = "429"
            before = len([r for r in cal.requests
                          if r["path"].endswith("/primary/events")])
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "行事曆查詢_147"})
            self.assertEqual(status, 200, posted)
            msgs = self._wait_thread(
                runtime, owner, tid, lambda items: len(items) >= 14)
            err429 = json.loads(self._last_tool()["preview"])
            self.assertFalse(err429["ok"])
            self.assertEqual(err429["code"], "rate_limited")
            self.assertEqual(err429["status"], 429)
            self.assertEqual(err429["retryAfter"], 7)
            self.assertIn("行事曆錯誤：rate_limited status=429 retryAfter=7",
                          msgs[-1]["message"])
            after = len([r for r in cal.requests
                         if r["path"].endswith("/primary/events")])
            self.assertEqual(after - before, 1)

            # Timeout -> fixed timeout code within the configured bound.
            cal.mode["events"] = "timeout"
            cal.mode["sleep"] = 1.2
            started = time.monotonic()
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "行事曆查詢_147"})
            self.assertEqual(status, 200, posted)
            msgs = self._wait_thread(
                runtime, owner, tid, lambda items: len(items) >= 16)
            elapsed = time.monotonic() - started
            err_timeout = json.loads(self._last_tool()["preview"])
            self.assertFalse(err_timeout["ok"])
            self.assertEqual(err_timeout["code"], "timeout")
            self.assertEqual(msgs[-1]["message"], "行事曆錯誤：timeout")
            self.assertLess(elapsed, 1.1)

            # Missing env credential: fixed token_unavailable, no HTTP call.
            saved_token = os.environ.pop(CRED_ENV)
            before_missing = len(cal.requests)
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "行事曆列表_147"})
            self.assertEqual(status, 200, posted)
            msgs = self._wait_thread(
                runtime, owner, tid, lambda items: len(items) >= 18)
            err_missing = json.loads(self._last_tool()["preview"])
            self.assertFalse(err_missing["ok"])
            self.assertEqual(err_missing["code"], "token_unavailable")
            self.assertEqual(msgs[-1]["message"],
                             "行事曆錯誤：token_unavailable")
            self.assertEqual(len(cal.requests), before_missing)
            os.environ[CRED_ENV] = saved_token

            self.assertNotIn(CAL_TOKEN, json.dumps(
                {"msgs": msgs, "tools": self.tool_payloads},
                ensure_ascii=False))
            self.assertTrue(all(r["method"] == "GET" for r in cal.requests))

    def test_policy_scope_write_denial_and_argument_boundaries(self):
        fixture = FakeCalendarHTTP(CAL_TOKEN)
        with fixture.running() as cal, LocalAgyLoopbackServer(
                runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step147_policy_"))
            env = self._build(
                srv, root, calendar_config=self._calendar_config(cal))
            runtime = env["runtime"]
            mount = env["mount"]
            owner = self._login(runtime)
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": PRIMARY, "title": "行事曆政策",
                 "message": "行事曆列表_147"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            msgs = self._wait_thread(
                runtime, owner, tid, lambda items: len(items) >= 2)
            trigger = msgs[0]["messageId"]
            baseline = len(cal.requests)
            expected_count = 2

            # Model-supplied account/credential/path/endpoint/unknown calendar.
            for command in ("行事曆越權帳號_147", "行事曆越權憑證_147",
                            "行事曆越權路徑_147", "行事曆越權端點_147",
                            "行事曆越權行事曆_147"):
                status, posted = self._call(
                    runtime, "POST", "/api/v1/threads/%s/messages" % tid,
                    owner, {"message": command})
                self.assertEqual(status, 200, posted)
                expected_count += 2
                self._wait_thread(
                    runtime, owner, tid,
                    lambda items, n=expected_count: len(items) >= n)
                payload = self._last_tool()
                self.assertFalse(payload["ok"], payload)
                self.assertIn("invalid calendar request", payload["error"])
                self.assertNotIn(str(root), json.dumps(payload,
                                                       ensure_ascii=False))
                self.assertNotIn(cal.endpoint, json.dumps(payload,
                                                          ensure_ascii=False))
                self.assertNotIn(CAL_TOKEN, json.dumps(payload,
                                                       ensure_ascii=False))
            self.assertEqual(len(cal.requests), baseline)

            # Write/delete tools do not exist.
            catalog = runtime.runner.catalog
            for forbidden in ("calendar_create", "calendar_create_event",
                              "calendar_update", "calendar_update_event",
                              "calendar_delete", "calendar_delete_event"):
                self.assertIsNone(catalog.get(forbidden))
            for command in ("行事曆刪除_147", "行事曆新增_147"):
                status, posted = self._call(
                    runtime, "POST", "/api/v1/threads/%s/messages" % tid,
                    owner, {"message": command})
                self.assertEqual(status, 200, posted)
                expected_count += 2
                self._wait_thread(
                    runtime, owner, tid,
                    lambda items, n=expected_count: len(items) >= n)
                payload = self._last_tool()
                self.assertFalse(payload["ok"])
                self.assertIn("unknown tool", payload["error"])
            self.assertEqual(len(cal.requests), baseline)

            # Room mention is refused before any HTTP call.
            rid = runtime.store.manage_room(
                workspace=WS, bot_id=PRIMARY, action="create",
                name="行事曆房", member_bot_ids=[PRIMARY, SECOND],
                is_chief=True)["roomId"]
            status, room_post = self._call(
                runtime, "POST", "/api/v1/rooms/%s/messages" % rid, owner,
                {"message": "行事曆越權_房間_147",
                 "mentionIds": [PRIMARY]})
            self.assertEqual(status, 200, room_post)
            deadline = time.monotonic() + 5
            last_room = None
            while time.monotonic() < deadline:
                status, page = self._call(
                    runtime, "GET",
                    "/api/v1/rooms/%s/messages?after=0&limit=50" % rid,
                    owner)
                last_room = page["messages"]
                if any(m.get("senderKind") == "bot" for m in last_room):
                    break
                time.sleep(0.03)
            self.assertIn("calendar access denied", last_room[-1]["message"])
            self.assertNotIn("行事曆清單", last_room[-1]["message"])
            self.assertTrue(self._last_tool()["ok"] is False)
            self.assertIn("calendar access denied",
                          self._last_tool()["error"])
            self.assertEqual(len(cal.requests), baseline)

            # Cross-bot dispatch work thread refused.
            status, disp = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "threadId": tid,
                 "title": "行事曆越權派工",
                 "message": "行事曆越權_派工_147",
                 "dedupKey": "calendar147-dispatch-block"})
            self.assertEqual(status, 200, disp)
            deadline = time.monotonic() + 8
            done = None
            while time.monotonic() < deadline:
                status, out = self._call(
                    runtime, "GET",
                    "/api/v1/dispatches/%s" % disp["dispatchId"], owner)
                if status == 200 and out.get("status") in ("completed", "failed"):
                    done = out
                    break
                time.sleep(0.03)
            self.assertIsNotNone(done)
            self.assertEqual(done["status"], "completed", done)
            self.assertIn("calendar access denied", done["reply"])
            self.assertEqual(len(cal.requests), baseline)

            # Same-bot scheduled task in owner private thread refused.
            status, sched = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                {"botId": PRIMARY, "threadId": tid,
                 "name": "行事曆越權排程",
                 "message": "行事曆越權_排程_147",
                 "schedule": {"type": "once",
                              "at": "2026-12-18T06:01:00Z"}})
            self.assertEqual(status, 200, sched)
            env["clock"].set(datetime(2026, 12, 18, 6, 1,
                                      tzinfo=timezone.utc))
            self.assertEqual(len(env["schedules"].tick()), 1)
            deadline = time.monotonic() + 8
            sched_row = None
            while time.monotonic() < deadline:
                status, listed = self._call(
                    runtime, "GET", "/api/v1/dispatches?status=all", owner)
                items = [d for d in listed["dispatches"]
                         if (d.get("dedupKey") or "").startswith("schedule141:")]
                if items and items[0].get("status") in ("completed", "failed"):
                    sched_row = items[0]
                    break
                time.sleep(0.03)
            self.assertIsNotNone(sched_row)
            self.assertIn("calendar access denied", sched_row["reply"])
            self.assertEqual(len(cal.requests), baseline)

            # Direct trusted-context policy checks.
            out = mount.list_tool({})
            self.assertEqual((out["ok"], out["code"], out["error"]),
                             (False, "access_denied",
                              "calendar access denied"))
            with bind_tool_context(
                    workspace=WS, bot_id=PRIMARY, thread_id=tid,
                    room_id=rid, channel_kind="room",
                    trigger_message_id=trigger):
                out = mount.list_tool({})
                self.assertEqual((out["ok"], out["code"]),
                                 (False, "access_denied"))
            sched_msgs = runtime.store.get_thread_messages(
                workspace=WS, bot_id=PRIMARY, thread_id=tid)
            dispatch_triggers = [m for m in sched_msgs
                                 if (m.get("deliveryId") or "").startswith(
                                     "dispatch139:")]
            self.assertTrue(dispatch_triggers)
            with bind_tool_context(
                    workspace=WS, bot_id=PRIMARY, thread_id=tid,
                    room_id=None, channel_kind="thread",
                    trigger_message_id=dispatch_triggers[0]["messageId"]):
                out = mount.list_tool({})
                self.assertEqual((out["ok"], out["code"]),
                                 (False, "access_denied"))
            bot_thread = runtime.store.start_thread(
                workspace=WS, bot_id=PRIMARY, title="bot owned",
                message="bot message", owner_kind="bot",
                opened_by=PRIMARY, opener_kind="bot")
            bot_tid = bot_thread["threadId"]
            bot_mid = bot_thread["initialMessage"]["messageId"]
            with bind_tool_context(
                    workspace=WS, bot_id=PRIMARY, thread_id=bot_tid,
                    room_id=None, channel_kind="thread",
                    trigger_message_id=bot_mid, turn_id="turn-x"):
                out = mount.list_tool({})
                self.assertEqual((out["ok"], out["code"]),
                                 (False, "access_denied"))
            out = mount.events_tool({"time_min": "2026-12-20"})
            self.assertEqual((out["ok"], out["code"], out["error"]),
                             (False, "invalid_arguments",
                              "invalid calendar request"))
            out = mount.events_tool({"calendar_id": "primary",
                                     "time_min": "2026-12-20",
                                     "time_max": "2026-12-22",
                                     "token": CAL_TOKEN})
            self.assertEqual((out["ok"], out["code"], out["error"]),
                             (False, "invalid_arguments",
                              "invalid calendar request"))
            self.assertEqual(len(cal.requests), baseline)
            self.assertTrue(all(r["method"] == "GET" for r in cal.requests))

            # Owner private thread still works after denied paths.
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "行事曆查詢_147"})
            self.assertEqual(status, 200, posted)
            self._wait_thread(
                runtime, owner, tid,
                lambda items: (items and items[-1].get("senderKind") == "bot"
                               and "行事曆事件：" in items[-1].get("message", "")))
            raw = json.loads(self._last_tool()["preview"])
            self.assertTrue(raw["ok"])
            self.assertEqual(len(raw["events"]), 3)
            self.assertTrue(all(r["method"] == "GET" for r in cal.requests))

    def test_restart_config_consistency_cli_and_secret_scan(self):
        fixture = FakeCalendarHTTP(CAL_TOKEN)
        with fixture.running() as cal, LocalAgyLoopbackServer(
                runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step147_restart_"))
            models = root / "models.json"
            models.write_text(json.dumps([{
                "id": "main", "baseUrl": srv.base_url,
                "model": "fake-model-high", "priority": 1,
                "tier": "standard", "keyRef": "env:" + MODEL_ENV,
            }], ensure_ascii=False), encoding="utf-8")
            cal_file = root / "calendar147.json"
            cal_file.write_text(json.dumps(
                self._calendar_config(cal), ensure_ascii=False),
                encoding="utf-8")
            data_dir = root / "data"
            cli_env = os.environ.copy()
            cli_env.update({
                "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8",
                CRED_ENV: CAL_TOKEN, MODEL_ENV: MODEL_KEY,
            })
            cli = [sys.executable, "-X", "utf8", "-B",
                   str(Path(__file__).resolve().parent / "fishhub138.py")]
            common = [
                "init", "--data-dir", str(data_dir),
                "--workspace", WS, "--owner-id", OWNER,
                "--owner-name", "吸貓", "--bot-id", PRIMARY,
                "--bot-name", "本地未晞", "--extra-bot",
                SECOND + "=" + SECOND_NAME,
                "--models", str(models),
                "--calendar-config", str(cal_file),
            ]
            proc = subprocess.run(
                cli + common, input=PASSPHRASE + "\n" + PASSPHRASE + "\n",
                capture_output=True, text=True, encoding="utf-8",
                errors="strict", cwd=str(Path(__file__).resolve().parent),
                env=cli_env, timeout=60)
            self.assertEqual(proc.returncode, 0, proc.stderr[:500])
            init_out = json.loads(proc.stdout.strip().splitlines()[-1])
            self.assertEqual(init_out["event"], "initialized")
            self.assertTrue(init_out["calendarEnabled"])
            self.assertNotIn(CAL_TOKEN, proc.stdout + proc.stderr)
            self.assertNotIn(cal.endpoint, proc.stdout + proc.stderr)
            self.assertEqual(self._scan_tree(data_dir, CAL_TOKEN), [])
            checked_proc = subprocess.run(
                cli + ["check", "--data-dir", str(data_dir)],
                capture_output=True, text=True, encoding="utf-8",
                errors="strict", cwd=str(Path(__file__).resolve().parent),
                env=cli_env, timeout=60)
            self.assertEqual(checked_proc.returncode, 0,
                             checked_proc.stderr[:500])
            checked = json.loads(
                checked_proc.stdout.strip().splitlines()[-1])
            self.assertTrue(checked["calendarEnabled"])
            self.assertTrue(checked["calendarReadOnly"])
            self.assertEqual(checked["calendarTools"],
                             ["calendar_list", "calendar_events"])
            for leaked in (CAL_TOKEN, cal.endpoint, CRED_ENV):
                self.assertNotIn(leaked, checked_proc.stdout)

            directory, config1 = load_config(data_dir)
            self.assertEqual(config1["calendar"]["credentialRef"],
                             "env:" + CRED_ENV)
            self.assertEqual(config1["calendar"]["endpoint"], cal.endpoint)
            self.assertEqual(config1["calendar"]["timeoutSeconds"], 0.5)
            self.assertEqual(config1["calendar"]["maxResults"], 10)
            config_bytes1 = (directory / "config.json").read_bytes()
            self.assertNotIn(CAL_TOKEN.encode("utf-8"), config_bytes1)

            def start_and_stop():
                stop_event = threading.Event()
                started = {}
                ready = threading.Event()

                def on_started(info):
                    started.update(info)
                    ready.set()

                holder = {}
                errors = []

                def target():
                    try:
                        holder["result"] = serve_data_dir(
                            directory, port_override=0,
                            stop_event=stop_event,
                            on_started=on_started)
                    except BaseException as exc:
                        errors.append(exc)
                        ready.set()

                thread = threading.Thread(target=target, daemon=True)
                thread.start()
                if not ready.wait(15):
                    raise RuntimeError("host did not start")
                return stop_event, thread, started, holder, errors

            # First run: owner private list + events work through real host.
            stop1, thread1, started1, holder1, errors1 = start_and_stop()
            self.assertEqual(errors1, [])
            self.assertTrue(started1["calendarEnabled"])
            self.assertNotIn(CAL_TOKEN, json.dumps(started1, ensure_ascii=False))
            self.assertNotIn(cal.endpoint,
                             json.dumps(started1, ensure_ascii=False))
            status, login = self._call(
                type("H", (), {"host": type("P", (), {
                    "port": started1["port"]})()})(),
                "POST", "/api/v1/owner/login",
                body={"personId": OWNER, "passphrase": PASSPHRASE})
            self.assertEqual(status, 200, login)
            owner = login["token"]
            fake_runtime = type("H", (), {"host": type("P", (), {
                "port": started1["port"]})()})()
            status, opened = self._call(
                fake_runtime, "POST", "/api/v1/threads", owner,
                {"botId": PRIMARY, "title": "行事曆重啟",
                 "message": "行事曆列表_147"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            msgs = self._wait_thread(
                fake_runtime, owner, tid, lambda items: len(items) >= 2)
            self.assertIn("行事曆清單：主要行事曆,工作行事曆", msgs[-1]["message"])
            status, posted = self._call(
                fake_runtime, "POST", "/api/v1/threads/%s/messages" % tid,
                owner, {"message": "行事曆查詢_147"})
            self.assertEqual(status, 200, posted)
            msgs = self._wait_thread(
                fake_runtime, owner, tid, lambda items: len(items) >= 4)
            self.assertIn("UTC 會議", msgs[-1]["message"])
            self.assertIn("全天活動", msgs[-1]["message"])
            self.assertNotIn(CAL_TOKEN, json.dumps(msgs, ensure_ascii=False))
            status, events = self._call(
                fake_runtime, "GET", "/api/v1/events?after=0&limit=500", owner)
            self.assertEqual(status, 200)
            blob = json.dumps({"msgs": msgs, "events": events,
                               "tools": self.tool_payloads},
                              ensure_ascii=False)
            self.assertNotIn(CAL_TOKEN, blob)
            self.assertNotIn(cal.endpoint, json.dumps(msgs, ensure_ascii=False))
            self.assertNotIn(str(directory), json.dumps(msgs, ensure_ascii=False))
            self.assertNotIn(cal.endpoint, json.dumps(events, ensure_ascii=False))
            stop1.set()
            thread1.join(timeout=15)
            self.assertFalse(thread1.is_alive(), "host1 did not stop")
            self.assertEqual(errors1, [])
            self.assertEqual((directory / "config.json").read_bytes(),
                             config_bytes1)
            self.assertEqual(self._scan_tree(data_dir, CAL_TOKEN), [])

            # Restart: config and tools stay identical; DB unchanged except new rows.
            _, config2 = load_config(data_dir)
            self.assertEqual(config2, config1)
            checked2 = check_data_dir(directory)
            self.assertTrue(checked2["calendarEnabled"])
            stop2, thread2, started2, holder2, errors2 = start_and_stop()
            self.assertEqual(errors2, [])
            self.assertTrue(started2["calendarEnabled"])
            fake_runtime2 = type("H", (), {"host": type("P", (), {
                "port": started2["port"]})()})()
            status, login2 = self._call(
                fake_runtime2, "POST", "/api/v1/owner/login",
                body={"personId": OWNER, "passphrase": PASSPHRASE})
            self.assertEqual(status, 200, login2)
            owner2 = login2["token"]
            status, posted = self._call(
                fake_runtime2, "POST", "/api/v1/threads/%s/messages" % tid,
                owner2, {"message": "行事曆查詢_work_147"})
            self.assertEqual(status, 200, posted)
            msgs2 = self._wait_thread(
                fake_runtime2, owner2, tid, lambda items: len(items) >= 6)
            self.assertIn("工作會議", msgs2[-1]["message"])
            self.assertNotIn(CAL_TOKEN, json.dumps(msgs2, ensure_ascii=False))
            stop2.set()
            thread2.join(timeout=15)
            self.assertFalse(thread2.is_alive(), "host2 did not stop")
            self.assertEqual(errors2, [])
            self.assertEqual((directory / "config.json").read_bytes(),
                             config_bytes1)
            _, config3 = load_config(data_dir)
            self.assertEqual(config3, config1)
            self.assertEqual(self._scan_tree(data_dir, CAL_TOKEN), [])
            self.assertTrue(all(r["method"] == "GET" for r in cal.requests))

            # Invalid trusted calendar config file is rejected by CLI init.
            bad_file = root / "bad_calendar147.json"
            bad = self._calendar_config(cal)
            bad["credentialRef"] = "not-env"
            bad_file.write_text(json.dumps(bad, ensure_ascii=False),
                                encoding="utf-8")
            bad_proc = subprocess.run(
                cli + [
                    "init", "--data-dir", str(root / "bad_data"),
                    "--workspace", WS, "--owner-id", OWNER,
                    "--owner-name", "吸貓", "--bot-id", PRIMARY,
                    "--bot-name", "本地未晞", "--models", str(models),
                    "--calendar-config", str(bad_file),
                ],
                input=PASSPHRASE + "\n" + PASSPHRASE + "\n",
                capture_output=True, text=True, encoding="utf-8",
                errors="strict", cwd=str(Path(__file__).resolve().parent),
                env=cli_env, timeout=60)
            self.assertNotEqual(bad_proc.returncode, 0)
            self.assertIn("INVALID_CONFIG", bad_proc.stderr)
            self.assertNotIn(CAL_TOKEN, bad_proc.stdout + bad_proc.stderr)
            self.assertFalse((root / "bad_data").exists())


if __name__ == "__main__":
    import unittest
    unittest.main()
