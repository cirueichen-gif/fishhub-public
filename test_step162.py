"""Step 162: writable single-calendar tools for FishHub.

All fixtures are local fake Google Calendar v3 endpoints on loopback; no
external network, real Google account, real credential or user data is used.
"""
from contextlib import closing, contextmanager
import copy
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import tempfile
import threading
from unittest import TestCase
from urllib.parse import parse_qs, unquote, urlsplit

from agent_loop77 import AgentToolCatalog77
from calendar_host147 import (
    CalendarHostMount147,
    LoopbackCalendarTransport147,
    normalize_calendar_config147,
)
from fishhub_standalone138 import (
    check_data_dir,
    initialize_data_dir,
    load_config,
    state_paths,
)
from google_calendar80 import (
    API,
    CalendarError,
    GoogleCalendar80,
)
from providers29 import redact_secrets
from threads65 import ThreadRoomStore
from tool_context142 import bind_tool_context

WS = "home"
OWNER = "cmeow"
BOT_A = "miki-local"
BOT_B = "worker-2"
PASSPHRASE = "correct-horse-battery-pass"
CAL_TOKEN = "fake-calendar-token-162-AbCdEf0123456789"
CRED_ENV = "FISHHUB162_CAL_TOKEN"
MASK = "［已遮罩］"


def _event(event_id, summary, *, marker=None, hour=10):
    row = {
        "id": event_id,
        "summary": summary,
        "description": "notes-" + event_id,
        "location": "room-" + event_id,
        "start": {"dateTime": "2026-12-25T%02d:00:00+08:00" % hour},
        "end": {"dateTime": "2026-12-25T%02d:00:00+08:00" % (hour + 1)},
    }
    if marker is not None:
        row["extendedProperties"] = {
            "private": {"fishhubCreatedBy": marker},
        }
    return row


class _QuietServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class FakeCalendar162:
    """Small loopback fake for the Google Calendar v3 event write API."""

    def __init__(self, token):
        self.token = token
        self.endpoint = None
        self.requests = []
        self.lock = threading.Lock()
        self.mode = {"fail_create": False}
        self.events = {
            "main": {
                "owner-1": _event("owner-1", "吸貓自己的行程"),
                "b-event": _event("b-event", "B 建的行程", marker=BOT_B, hour=12),
            },
        }
        self.counter = 0

    def stored(self, calendar_id="main"):
        with self.lock:
            return copy.deepcopy(self.events.get(calendar_id, {}))

    def handler_class(self):
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                return

            def _send(self, status, payload=None):
                body = (b"" if payload is None else json.dumps(
                    payload, ensure_ascii=False).encode("utf-8"))
                self.send_response(status)
                if payload is not None:
                    self.send_header("Content-Type",
                                     "application/json; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                if body:
                    try:
                        self.wfile.write(body)
                    except OSError:
                        pass
                self.close_connection = True

            def _body(self):
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length else b""
                return json.loads(raw.decode("utf-8")) if raw else None

            def _record(self, method, body=None):
                parsed = urlsplit(self.path)
                with fixture.lock:
                    fixture.requests.append({
                        "method": method,
                        "path": parsed.path,
                        "query": parse_qs(parsed.query, keep_blank_values=True),
                        "auth": self.headers.get("Authorization"),
                        "body": copy.deepcopy(body),
                    })
                return parsed.path

            def _authorized(self):
                return self.headers.get("Authorization") == (
                    "Bearer " + fixture.token)

            def _unauthorized(self):
                self._send(401, {"error": {
                    "message": "bad token " + fixture.token}})

            def _route(self, path):
                prefix = "/calendar/v3/"
                if not path.startswith(prefix):
                    return None
                rel = path[len(prefix):]
                if rel == "users/me/calendarList":
                    return ("list", None, None)
                if not rel.startswith("calendars/"):
                    return None
                rest = rel[len("calendars/"):].split("/")
                if len(rest) == 2 and rest[1] == "events":
                    return ("events", unquote(rest[0]), None)
                if len(rest) == 3 and rest[1] == "events":
                    return ("event", unquote(rest[0]), unquote(rest[2]))
                return None

            def do_GET(self):
                path = self._record("GET")
                if not self._authorized():
                    self._unauthorized()
                    return
                route = self._route(path)
                if route is None:
                    self._send(404, {"error": {"message": "not found"}})
                    return
                kind, calendar_id, event_id = route
                if kind == "list":
                    self._send(200, {"items": [{
                        "id": "main", "summary": "主要行事曆",
                        "timeZone": "Asia/Taipei", "accessRole": "writer",
                    }]})
                    return
                if calendar_id != "main":
                    self._send(404, {"error": {"message": "unknown calendar"}})
                    return
                with fixture.lock:
                    rows = copy.deepcopy(fixture.events.get(calendar_id, {}))
                if kind == "events":
                    parsed = urlsplit(self.path)
                    query = parse_qs(parsed.query)
                    if query.get("singleEvents") != ["true"]:
                        self._send(400, {"error": "bad query"})
                        return
                    self._send(200, {"items": list(rows.values())})
                    return
                row = rows.get(event_id)
                if row is None:
                    self._send(404, {"error": {"message": "event not found"}})
                    return
                self._send(200, row)

            def do_POST(self):
                body = self._body()
                path = self._record("POST", body)
                if not self._authorized():
                    self._unauthorized()
                    return
                route = self._route(path)
                if route is None or route[0] != "events" or route[1] != "main":
                    self._send(404, {"error": {"message": "unknown calendar"}})
                    return
                with fixture.lock:
                    if fixture.mode.get("fail_create"):
                        self._send(500, {"error": {
                            "message": "upstream echoed " + fixture.token}})
                        return
                    marker = None
                    try:
                        marker = body["extendedProperties"]["private"][
                            "fishhubCreatedBy"]
                    except Exception:
                        marker = None
                    if (type(body) is not dict or type(marker) is not str
                            or not marker or "start" not in body
                            or "end" not in body):
                        self._send(400, {"error": {"message": "bad event"}})
                        return
                    fixture.counter += 1
                    event_id = "evt-%d" % fixture.counter
                    row = copy.deepcopy(body)
                    row["id"] = event_id
                    fixture.events.setdefault("main", {})[event_id] = row
                    stored = copy.deepcopy(row)
                self._send(200, stored)

            def do_PATCH(self):
                body = self._body()
                path = self._record("PATCH", body)
                if not self._authorized():
                    self._unauthorized()
                    return
                route = self._route(path)
                if route is None or route[0] != "event" or route[1] != "main":
                    self._send(404, {"error": {"message": "not found"}})
                    return
                event_id = route[2]
                with fixture.lock:
                    row = fixture.events.get("main", {}).get(event_id)
                    if row is None:
                        self._send(404, {"error": {"message": "event not found"}})
                        return
                    if type(body) is not dict:
                        self._send(400, {"error": {"message": "bad patch"}})
                        return
                    row.update(body)
                    row["id"] = event_id
                    stored = copy.deepcopy(row)
                self._send(200, stored)

            def do_DELETE(self):
                path = self._record("DELETE")
                if not self._authorized():
                    self._unauthorized()
                    return
                route = self._route(path)
                if route is None or route[0] != "event" or route[1] != "main":
                    self._send(404, {"error": {"message": "not found"}})
                    return
                event_id = route[2]
                with fixture.lock:
                    row = fixture.events.get("main", {}).pop(event_id, None)
                if row is None:
                    self._send(404, {"error": {"message": "event not found"}})
                    return
                self._send(204)

            def do_PUT(self):
                self._record("PUT", self._body())
                self._send(405, {"error": "method not allowed"})

        return Handler

    @contextmanager
    def running(self):
        server = _QuietServer(("127.0.0.1", 0), self.handler_class())
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02},
            daemon=True, name="FakeCalendar162")
        thread.start()
        self.endpoint = "http://127.0.0.1:%d/calendar/v3" % (
            server.server_address[1])
        try:
            yield self
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)


class Step162Tests(TestCase):
    def setUp(self):
        self._old_token = os.environ.get(CRED_ENV)
        os.environ[CRED_ENV] = CAL_TOKEN
        self.root = Path(tempfile.mkdtemp(prefix="step162_"))

    def tearDown(self):
        if self._old_token is None:
            os.environ.pop(CRED_ENV, None)
        else:
            os.environ[CRED_ENV] = self._old_token

    def _calendar_config(self, fixture, calendars=None):
        return {
            "enabled": True,
            "endpoint": fixture.endpoint,
            "credentialRef": "env:" + CRED_ENV,
            "calendars": calendars or [{"id": "main", "title": "主要"}],
            "timeoutSeconds": 3,
            "maxResults": 10,
        }

    def _build(self, fixture, *, calendars=None, calendar_config="default"):
        if calendar_config == "default":
            calendar_config = self._calendar_config(fixture, calendars)
        data_dir = Path(tempfile.mkdtemp(prefix="step162_case_")) / "data"
        out = initialize_data_dir(
            data_dir=data_dir, workspace=WS, owner_id=OWNER,
            owner_name="吸貓", bot_id=BOT_A, bot_name="本地未晞",
            extra_bots=[{"id": BOT_B, "name": "第二小幫手"}],
            models_path=None, passphrase=PASSPHRASE, port=0,
            calendar_config=calendar_config)
        directory, config = load_config(data_dir)
        paths = state_paths(directory)
        store = ThreadRoomStore(paths["rooms"])
        threads = {}
        for bot in (BOT_A, BOT_B):
            row = store.start_thread(
                workspace=WS, bot_id=bot, title="行事曆162",
                message="行事曆測試觸發", owner_kind="person",
                opened_by=OWNER, opener_kind="person")
            threads[bot] = (row["threadId"],
                            row["initialMessage"]["messageId"])
        mount = None
        if "calendar" in config:
            mount = CalendarHostMount147(
                workspace=WS, owner_id=OWNER, bot_ids=[BOT_A, BOT_B],
                store=paths["rooms"], dispatch_path=paths["dispatch"],
                config=config["calendar"])
        catalog = AgentToolCatalog77()
        if mount is not None:
            mount.register_tools(catalog)
        return {
            "out": out, "directory": directory, "config": config,
            "paths": paths, "store": store, "threads": threads,
            "mount": mount, "catalog": catalog, "data_dir": data_dir,
        }

    def _ctx(self, env, bot=BOT_A, *, principal_owner=False):
        tid, mid = env["threads"][bot]
        return {
            "workspace": WS, "bot_id": bot, "thread_id": tid,
            "room_id": None, "channel_kind": "thread",
            "trigger_message_id": mid,
            "principal_owner": principal_owner, "turn_id": "turn-162",
        }

    @staticmethod
    def _requests(fixture, method=None, suffix=None):
        rows = fixture.requests
        if method is not None:
            rows = [row for row in rows if row["method"] == method]
        if suffix is not None:
            rows = [row for row in rows if row["path"].endswith(suffix)]
        return rows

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

    def test_single_calendar_config_status_tools_and_create_marker(self):
        fixture = FakeCalendar162(CAL_TOKEN)
        with fixture.running() as cal:
            env = self._build(cal)
            mount = env["mount"]
            self.assertIsNotNone(mount)
            self.assertTrue(mount.writable)
            self.assertFalse(env["out"]["calendarEnabled"] is False)
            checked = check_data_dir(env["directory"])
            self.assertTrue(checked["calendarEnabled"])
            self.assertFalse(checked["calendarReadOnly"])
            self.assertEqual(checked["calendarTools"], [
                "calendar_list", "calendar_events",
                "calendar_create_event", "calendar_update_event",
                "calendar_delete_event",
            ])
            config_bytes = (env["directory"] / "config.json").read_bytes()
            self.assertIn(("env:" + CRED_ENV).encode(), config_bytes)
            self.assertNotIn(CAL_TOKEN.encode(), config_bytes)
            for leaked in (CAL_TOKEN, cal.endpoint, CRED_ENV):
                self.assertNotIn(leaked, json.dumps(checked,
                                                    ensure_ascii=False))
            for name in ("calendar_create_event", "calendar_update_event",
                         "calendar_delete_event"):
                spec = env["catalog"].get(name)
                self.assertIsNotNone(spec, name)
                self.assertIs(spec.requires_approval, False)
                self.assertIs(spec.parameters.get("additionalProperties"),
                              False)
                self.assertEqual(spec.parameters.get("type"), "object")
            with bind_tool_context(**self._ctx(env, BOT_A)):
                out = mount.create_event_tool({
                    "calendar_id": "main",
                    "title": "團隊會議",
                    "notes": "帶筆電",
                    "location": "會議室",
                    "start": "2026-12-25T10:00:00+08:00",
                    "end": "2026-12-25T11:00:00+08:00",
                })
                self.assertTrue(out["ok"], out)
                self.assertEqual(out["calendarId"], "main")
                self.assertEqual(out["event"]["title"], "團隊會議")
                self.assertEqual(out["event"]["notes"], "帶筆電")
                self.assertEqual(out["event"]["start"],
                                 "2026-12-25T10:00:00+08:00")
                event_id = out["event"]["id"]
                self.assertTrue(event_id)
            stored = cal.stored()[event_id]
            self.assertEqual(
                stored["extendedProperties"]["private"]["fishhubCreatedBy"],
                BOT_A)
            posts = self._requests(cal, "POST",
                                   "/calendars/main/events")
            self.assertEqual(len(posts), 1)
            self.assertEqual(posts[0]["auth"], "Bearer " + CAL_TOKEN)
            self.assertEqual(
                posts[0]["body"]["extendedProperties"]["private"][
                    "fishhubCreatedBy"], BOT_A)
            with bind_tool_context(**self._ctx(env, BOT_A)):
                listed = mount.events_tool({
                    "calendar_id": "main", "time_min": "2026-12-25",
                    "time_max": "2026-12-26"})
            self.assertTrue(listed["ok"], listed)
            self.assertIn(event_id, [row["id"] for row in listed["events"]])
            self.assertEqual(self._scan_tree(env["directory"], CAL_TOKEN), [])

    def test_members_own_events_only_and_principal_owner_override(self):
        fixture = FakeCalendar162(CAL_TOKEN)
        with fixture.running() as cal:
            env = self._build(cal)
            mount = env["mount"]
            with bind_tool_context(**self._ctx(env, BOT_A)):
                created = mount.create_event_tool({
                    "title": "A 的行程",
                    "start": "2026-12-26",
                    "end": "2026-12-27",
                })
            self.assertTrue(created["ok"], created)
            event_id = created["event"]["id"]
            self.assertEqual(
                cal.stored()[event_id]["extendedProperties"][
                    "private"]["fishhubCreatedBy"], BOT_A)

            before = len(cal.requests)
            with bind_tool_context(**self._ctx(env, BOT_B)):
                denied_update = mount.update_event_tool({
                    "event_id": event_id, "title": "越權修改"})
                denied_delete = mount.delete_event_tool({
                    "event_id": event_id})
                denied_owner = mount.update_event_tool({
                    "event_id": "owner-1", "title": "越權改主人"})
            for result in (denied_update, denied_delete, denied_owner):
                self.assertFalse(result["ok"])
                self.assertEqual(result["code"], "not_owned")
                self.assertEqual(result["error"], "not_owned")
            new_requests = cal.requests[before:]
            self.assertTrue(new_requests)
            self.assertTrue(all(row["method"] == "GET"
                                for row in new_requests))
            self.assertEqual(cal.stored()[event_id]["summary"],
                             "A 的行程")

            with bind_tool_context(**self._ctx(env, BOT_A)):
                updated = mount.update_event_tool({
                    "event_id": event_id, "title": "A 改好的行程",
                    "start": "2026-12-26T09:00:00+08:00",
                    "end": "2026-12-26T10:00:00+08:00",
                })
            self.assertTrue(updated["ok"], updated)
            self.assertEqual(updated["event"]["title"], "A 改好的行程")
            stored = cal.stored()[event_id]
            self.assertEqual(stored["extendedProperties"]["private"][
                "fishhubCreatedBy"], BOT_A)
            tail = cal.requests[-2:]
            self.assertEqual([row["method"] for row in tail],
                             ["GET", "PATCH"])
            self.assertEqual(tail[0]["path"],
                             "/calendar/v3/calendars/main/events/" + event_id)

            # principal_owner is trusted context, not model input; it may
            # update/delete events without a marker or created by others.
            with bind_tool_context(**self._ctx(
                    env, BOT_A, principal_owner=True)):
                owner_updated = mount.update_event_tool({
                    "event_id": "owner-1", "title": "主人核准的修改"})
                self.assertTrue(owner_updated["ok"], owner_updated)
                self.assertEqual(cal.stored()["owner-1"]["summary"],
                                 "主人核准的修改")
                other_deleted = mount.delete_event_tool({
                    "event_id": "b-event"})
                self.assertTrue(other_deleted["ok"], other_deleted)
                self.assertNotIn("b-event", cal.stored())
                own_deleted = mount.delete_event_tool({
                    "event_id": event_id})
                self.assertTrue(own_deleted["ok"], own_deleted)
                self.assertEqual(own_deleted["deleted"], True)
                self.assertNotIn(event_id, cal.stored())
            deletes = self._requests(cal, "DELETE")
            self.assertEqual(len(deletes), 2)
            self.assertTrue(all(row["auth"] == "Bearer " + CAL_TOKEN
                                for row in deletes))

    def test_adapter_direct_write_dispatch_and_marker_enforcement(self):
        fixture = FakeCalendar162(CAL_TOKEN)
        with fixture.running() as cal:
            client = GoogleCalendar80(
                lambda: CAL_TOKEN,
                transport=LoopbackCalendarTransport147(cal.endpoint, timeout=3),
                timeout=3)
            created = client.run(
                "create_event", calendar_id="main",
                start="2026-12-28T10:00:00+08:00",
                end="2026-12-28T11:00:00+08:00",
                title="adapter 建立", created_by=BOT_A)
            self.assertTrue(created["ok"], created)
            event_id = created["event"]["id"]
            stored = cal.stored()[event_id]
            self.assertEqual(
                stored["extendedProperties"]["private"]["fishhubCreatedBy"],
                BOT_A)
            self.assertEqual(stored["summary"], "adapter 建立")
            self.assertEqual(client.update_event(
                "main", event_id, title="B 越權", actor=BOT_B)["code"],
                "not_owned")
            self.assertEqual(client.delete_event(
                "main", event_id, actor=BOT_B)["code"], "not_owned")
            updated = client.update_event(
                "main", event_id, title="adapter 更新", actor=BOT_A)
            self.assertTrue(updated["ok"], updated)
            self.assertEqual(updated["event"]["title"], "adapter 更新")
            missing_marker = client.update_event(
                "main", "owner-1", title="不可改", actor=BOT_A)
            self.assertEqual(missing_marker["code"], "not_owned")
            owner_ok = client.update_event(
                "main", "owner-1", title="主人可改", actor=BOT_A,
                principal_owner=True)
            self.assertTrue(owner_ok["ok"], owner_ok)
            self.assertEqual(client.create_event(
                "main", start="2026-12-28", end="2026-12-29",
                created_by=None)["code"], "bad_args")
            self.assertEqual(client.run("insert")["code"], "denied")
            deleted = client.delete_event("main", event_id, actor=BOT_A)
            self.assertTrue(deleted["ok"], deleted)
            self.assertEqual(deleted["deleted"], True)
            missing = client.delete_event("main", "owner-1", actor=BOT_A)
            self.assertEqual(missing["code"], "not_owned")

    def test_write_policy_arguments_redaction_and_transport_boundaries(self):
        fixture = FakeCalendar162(CAL_TOKEN)
        with fixture.running() as cal:
            # Legacy multi-calendar configs stay read-only (fail closed).
            multi_env = self._build(
                cal, calendars=[{"id": "main", "title": "主要"},
                                {"id": "work", "title": "工作"}])
            self.assertFalse(multi_env["mount"].writable)
            for name in ("calendar_create_event", "calendar_update_event",
                         "calendar_delete_event"):
                self.assertIsNone(multi_env["catalog"].get(name))
            multi_checked = check_data_dir(multi_env["directory"])
            self.assertTrue(multi_checked["calendarReadOnly"])
            self.assertEqual(multi_checked["calendarTools"], [
                "calendar_list", "calendar_events"])
            self.assertTrue(all(row["method"] == "GET"
                                for row in cal.requests))
            # Default-off config creates no mount and no tools.
            off_root = Path(tempfile.mkdtemp(prefix="step162_off_"))
            off = initialize_data_dir(
                data_dir=off_root / "data", workspace=WS, owner_id=OWNER,
                owner_name="吸貓", bot_id=BOT_A, bot_name="本地未晞",
                extra_bots=[{"id": BOT_B, "name": "第二小幫手"}],
                models_path=None, passphrase=PASSPHRASE, port=0)
            self.assertFalse(off["calendarEnabled"])
            off_checked = check_data_dir(off_root / "data")
            self.assertFalse(off_checked["calendarEnabled"])
            self.assertEqual(off_checked["calendarTools"], [])

            fixture2 = FakeCalendar162(CAL_TOKEN)
        with fixture2.running() as cal2:
            env = self._build(cal2)
            mount = env["mount"]
            baseline = len(cal2.requests)
            bad_cases = [
                (mount.create_event_tool, {
                    "title": "x", "start": "2026-12-25", "end": "2026-12-26",
                    "created_by": BOT_B}),
                (mount.create_event_tool, {
                    "title": "x", "start": "2026-12-25", "end": "2026-12-26",
                    "principal_owner": True}),
                (mount.create_event_tool, {
                    "title": "x", "start": "2026-12-25", "end": "2026-12-26",
                    "endpoint": cal2.endpoint}),
                (mount.create_event_tool, {
                    "title": "x", "start": "2026-12-25", "end": "2026-12-26",
                    "token": CAL_TOKEN}),
                (mount.create_event_tool, {
                    "title": "x", "start": "2026-12-25", "end": "2026-12-26",
                    "account": "other@example.test"}),
                (mount.create_event_tool, {
                    "calendar_id": "work", "title": "x",
                    "start": "2026-12-25", "end": "2026-12-26"}),
                (mount.update_event_tool, {"event_id": "owner-1"}),
                (mount.update_event_tool, {
                    "event_id": "owner-1", "start": "2026-12-25"}),
                (mount.delete_event_tool, {"event_id": "../x"}),
            ]
            with bind_tool_context(**self._ctx(env, BOT_A)):
                for handler, args in bad_cases:
                    out = handler(args)
                    self.assertFalse(out["ok"], (handler.__name__, args, out))
                    self.assertEqual(out["code"], "invalid_arguments")
                    self.assertNotIn(CAL_TOKEN, json.dumps(out,
                                                           ensure_ascii=False))
            self.assertEqual(len(cal2.requests), baseline)

            # Write tools are still owner-private-thread only.
            room_ctx = self._ctx(env, BOT_A)
            room_ctx["channel_kind"] = "room"
            room_ctx["room_id"] = "room-1"
            with bind_tool_context(**room_ctx):
                denied = mount.create_event_tool({
                    "title": "x", "start": "2026-12-25",
                    "end": "2026-12-26"})
            self.assertEqual((denied["ok"], denied["code"]),
                             (False, "access_denied"))
            self.assertEqual(len(cal2.requests), baseline)

            # Missing env credential fails closed with no HTTP call.
            os.environ.pop(CRED_ENV, None)
            with bind_tool_context(**self._ctx(env, BOT_A)):
                no_token = mount.create_event_tool({
                    "title": "x", "start": "2026-12-25",
                    "end": "2026-12-26"})
            self.assertEqual((no_token["ok"], no_token["code"]),
                             (False, "token_unavailable"))
            self.assertEqual(len(cal2.requests), baseline)
            os.environ[CRED_ENV] = CAL_TOKEN

            # Secret in echo/response/error is redacted in tool output.
            cal2.mode["fail_create"] = True
            with bind_tool_context(**self._ctx(env, BOT_A)):
                failed = mount.create_event_tool({
                    "title": "x " + CAL_TOKEN,
                    "start": "2026-12-25", "end": "2026-12-26"})
            self.assertFalse(failed["ok"])
            self.assertEqual(failed["code"], "upstream_error")
            self.assertEqual(failed["status"], 500)
            self.assertNotIn(CAL_TOKEN, json.dumps(failed,
                                                   ensure_ascii=False))
            cal2.mode["fail_create"] = False
            with bind_tool_context(**self._ctx(env, BOT_A)):
                echoed = mount.create_event_tool({
                    "title": "標題 " + CAL_TOKEN,
                    "start": "2026-12-25", "end": "2026-12-26"})
            self.assertTrue(echoed["ok"], echoed)
            self.assertIn(MASK, echoed["event"]["title"])
            self.assertNotIn(CAL_TOKEN, json.dumps(echoed,
                                                   ensure_ascii=False))

            # Loopback transport permits only the same endpoint and the
            # Calendar v3 path for GET/POST/PATCH/DELETE; PUT/escape denied.
            wire = LoopbackCalendarTransport147(cal2.endpoint, timeout=3)
            headers = {"Authorization": "Bearer " + CAL_TOKEN}
            before = len(cal2.requests)
            for verb in ("PUT", "CONNECT"):
                with self.assertRaises(CalendarError):
                    wire.request(verb, API + "/calendars/main/events",
                                 headers, {}, None)
            with self.assertRaises(CalendarError):
                wire.request("GET", API + "/calendars/main/events",
                             headers, {}, b"not allowed")
            with self.assertRaises(CalendarError):
                wire.request("POST", "http://127.0.0.1:1/other",
                             headers, {}, b"{}")
            with self.assertRaises(CalendarError):
                wire.request("POST", API + "/calendars/main/../events",
                             headers, {}, b"{}")
            self.assertEqual(len(cal2.requests), before)
            for bad_endpoint in ("https://www.googleapis.com/calendar/v3",
                                 "http://localhost:8123/calendar/v3",
                                 "http://127.0.0.1:8123/calendar/v3?x=1"):
                with self.assertRaises(ValueError):
                    LoopbackCalendarTransport147(bad_endpoint)
            # Adapter never writes outside the configured calendar path.
            self.assertEqual(cal2.stored().get("owner-1")["summary"],
                             "吸貓自己的行程")
            self.assertEqual(self._scan_tree(env["directory"], CAL_TOKEN), [])


if __name__ == "__main__":
    import unittest
    unittest.main()
