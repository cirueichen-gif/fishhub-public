"""Step 159: MOUNT_CONTRACT_V1.1 alignment for the four V1.0 mount modules.

Covers registration idempotence, name conflicts without partial registration,
read-only workspace, full JSON Schema with additionalProperties:false, close()
behaviour, approval flags (including file_receive=True and the documented 146
private-write exception), handler-precheck failure contracts, secret redaction,
output character limits with truncation markers, and compatibility aliases.
"""
from contextlib import closing
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
from unittest import TestCase
from unittest.mock import patch

from agent_loop77 import AgentToolCatalog77
from attachment_host144 import (
    AttachmentMount144,
    attachment_paths144,
    ensure_attachment_vault144,
)
from calendar_host147 import CalendarHostMount147
from memory_host142 import MemoryMount142
from memory_search66 import MemorySearchStore
from memory_write146 import (
    MemoryWriteMount146,
    ensure_memory_write_store146,
)
from threads65 import ThreadRoomStore
from tool_context142 import bind_tool_context

WS = "home"
OWNER = "cmeow"
PRIMARY = "miki-local"
SECOND = "worker-2"
CAL_ENV = "FISHHUB159_CAL_TOKEN"
CAL_TOKEN = "fake-calendar-token-159-AbCdEf0123456789"


class FakeCalendar159:
    """Minimal loopback Google Calendar v3 read-only fixture."""

    def __init__(self, token):
        self.token = token
        self.requests = []
        self._httpd = None
        self._thread = None
        self.port = None

    @property
    def endpoint(self):
        return "http://127.0.0.1:%d/calendar/v3" % self.port

    def start(self):
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                return

            def _send(self, status, payload):
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                self.wfile.write(body)
                self.wfile.flush()

            def do_GET(self):
                owner.requests.append({
                    "path": self.path,
                    "auth": self.headers.get("Authorization"),
                })
                if self.headers.get("Authorization") != "Bearer " + owner.token:
                    self._send(401, {"error": {"message": "unauthorized"}})
                    return
                path = self.path.split("?", 1)[0]
                if path.endswith("/users/me/calendarList"):
                    self._send(200, {"items": [{
                        "id": "primary", "summary": "主要行事曆",
                        "timeZone": "Asia/Taipei",
                    }]})
                    return
                if path.endswith("/calendars/primary/events"):
                    self._send(200, {
                        "timeZone": "Asia/Taipei",
                        "items": [{
                            "id": "evt-contract-159",
                            "summary": "sk-" + "C" * 24,
                            "description": "備註" + "長" * 300,
                            "location": "會議室",
                            "start": {"dateTime": "2026-12-20T10:00:00+08:00"},
                            "end": {"dateTime": "2026-12-20T11:00:00+08:00"},
                        }],
                    })
                    return
                self._send(404, {"error": {"message": "not found"}})

        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._httpd.daemon_threads = True
        self.port = self._httpd.server_address[1]
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            kwargs={"poll_interval": 0.02}, daemon=True)
        self._thread.start()
        return self

    def close(self):
        if self._httpd is not None:
            try:
                self._httpd.shutdown()
            finally:
                self._httpd.server_close()
            self._httpd = None

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False


class Step159ContractTests(TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="step159_"))
        self.rooms_path = self.root / "rooms.db"
        self.dispatch_path = self.root / "dispatch.db"
        self.store = ThreadRoomStore(self.rooms_path)
        opened = self.store.start_thread(
            workspace=WS, bot_id=PRIMARY, title="契約159",
            message="契約測試開場", opener_kind="person", opened_by=OWNER,
            owner_kind="person")
        self.tid = opened["threadId"]
        self.mid = opened["initialMessage"]["messageId"]
        with closing(sqlite3.connect(str(self.dispatch_path))) as db:
            db.execute(
                "CREATE TABLE work_dispatch139("
                "dispatch_id TEXT, target_bot_id TEXT, source_thread_id TEXT, "
                "dedup_key TEXT, workspace TEXT, thread_id TEXT)")
            db.commit()
        self.mem_path = self.root / "source_memory.db"
        source = MemorySearchStore(self.mem_path)
        source.memory_update(
            workspace=WS, bot_id=PRIMARY, action="append",
            text="CONTRACT159_SOURCE_MEMORY 契約搜尋內容")
        source.memory_update(
            workspace=WS, bot_id=PRIMARY, action="append",
            text="LONG159_LONG " + "長" * 400)
        self.att_root = self.root / "attachdata"
        self.att_root.mkdir()
        self.apaths = ensure_attachment_vault144(self.att_root)
        (self.apaths["inbox"] / "secret159.txt").write_text(
            "sk-" + "B" * 24 + " " + "附件" * 400, encoding="utf-8")
        self.mw_root = self.root / "mwdata"
        self.mw_root.mkdir()
        self.mw_paths = ensure_memory_write_store146(self.mw_root)

    def _ctx(self):
        return {
            "workspace": WS, "bot_id": PRIMARY, "thread_id": self.tid,
            "room_id": None, "channel_kind": "thread",
            "trigger_message_id": self.mid, "turn_id": "turn-159",
        }

    def _memory(self, max_chars=4000):
        return MemoryMount142(
            path=self.mem_path, workspace=WS, bot_ids=[PRIMARY, SECOND],
            rooms_path=self.rooms_path, dispatch_path=self.dispatch_path,
            max_chars=max_chars)

    def _attachment(self, max_chars=4000):
        return AttachmentMount144(
            workspace=WS, owner_id=OWNER, bot_ids=[PRIMARY, SECOND],
            vault_db=self.apaths["db"], vault_dir=self.apaths["vaultDir"],
            store=self.rooms_path, dispatch_path=self.dispatch_path,
            max_chars=max_chars)

    def _memory_write(self, max_chars=4000):
        return MemoryWriteMount146(
            path=self.mw_paths["memory"],
            proposals_path=self.mw_paths["proposals"],
            workspace=WS, owner_id=OWNER, bot_ids=[PRIMARY, SECOND],
            rooms_path=self.rooms_path, dispatch_path=self.dispatch_path,
            max_chars=max_chars)

    def _calendar(self, endpoint, max_chars=4000):
        return CalendarHostMount147(
            workspace=WS, owner_id=OWNER, bot_ids=[PRIMARY, SECOND],
            store=self.rooms_path, dispatch_path=self.dispatch_path,
            config={
                "enabled": True, "endpoint": endpoint,
                "credentialRef": "env:" + CAL_ENV,
                "calendars": [{"id": "primary", "title": "主要"}],
                "timeoutSeconds": 5, "maxResults": 10,
            }, max_chars=max_chars)

    def _assert_schema(self, spec):
        params = spec.parameters
        self.assertIs(type(params), dict)
        self.assertEqual(params.get("type"), "object")
        self.assertIs(type(params.get("properties")), dict)
        self.assertIs(params.get("additionalProperties"), False)
        self.assertIs(type(params.get("required")), list)
        for name in params["required"]:
            self.assertIn(name, params["properties"])

    def test_workspace_properties_are_read_only(self):
        with patch.dict(os.environ, {CAL_ENV: CAL_TOKEN}):
            with FakeCalendar159(CAL_TOKEN) as cal:
                mounts = [self._memory(), self._attachment(),
                          self._memory_write(), self._calendar(cal.endpoint)]
        for mount in mounts:
            self.assertEqual(mount.workspace, WS)
            with self.assertRaises(AttributeError):
                mount.workspace = "other"

    def test_registration_idempotent_full_schema_and_compatibility_names(self):
        with patch.dict(os.environ, {CAL_ENV: CAL_TOKEN}):
            with FakeCalendar159(CAL_TOKEN) as cal:
                mounts = [self._memory(), self._attachment(),
                          self._memory_write(), self._calendar(cal.endpoint)]
        catalog = AgentToolCatalog77()
        for mount in mounts:
            self.assertIs(mount.registered, False)
            self.assertIs(mount.register_tools(catalog), mount)
            self.assertIs(mount.registered, True)
        names = {tool["name"] for tool in catalog.list_tools()}
        expected = {
            "memory_search", "session_search", "file_receive", "file_list",
            "file_info", "file_send", "memory_update", "memory_log",
            "propose_team_memory", "calendar_list", "calendar_events",
        }
        self.assertTrue(expected <= names)
        count = len(catalog.list_tools())
        for mount in mounts:
            self.assertIs(mount.register_tools(catalog), mount)
        self.assertEqual(len(catalog.list_tools()), count)
        for name in expected:
            spec = catalog.get(name)
            self._assert_schema(spec)
            self.assertNotIn(name, ("find_tool", "use_tool",
                                    "tool_result_read",
                                    "create_options_card"))
        for name in ("file_receive", "file_send"):
            self.assertIs(catalog.get(name).requires_approval, True)
        for name in ("file_list", "file_info"):
            self.assertIs(catalog.get(name).requires_approval, False)
        for name in ("memory_search", "session_search", "memory_update",
                     "memory_log", "propose_team_memory", "calendar_list",
                     "calendar_events"):
            self.assertIs(catalog.get(name).requires_approval, False)
        for name in ("memory_search", "session_search", "file_receive",
                     "file_list", "file_info", "file_send"):
            params = catalog.get(name).parameters
            props = params["properties"]
            for forbidden in ("workspace", "botId", "bot_id", "path",
                              "source", "memoryPath", "proposalId", "scope"):
                self.assertNotIn(forbidden, props)

    def test_name_conflicts_reject_without_partial_registration(self):
        cases = [
            ("session_search", "memory_search", self._memory),
            ("file_info", "file_receive", self._attachment),
            ("memory_log", "memory_update", self._memory_write),
        ]
        for occupied, must_not_exist, factory in cases:
            mount = factory()
            catalog = AgentToolCatalog77()
            catalog.register(occupied, description="occupied",
                             parameters={"type": "object",
                                         "properties": {},
                                         "additionalProperties": False},
                             handler=lambda args: {"ok": True})
            with self.assertRaises(ValueError):
                mount.register_tools(catalog)
            self.assertIs(mount.registered, False)
            self.assertIsNone(catalog.get(must_not_exist))
            # The occupied tool was not overwritten either.
            self.assertEqual(catalog.get(occupied).description, "occupied")
        with patch.dict(os.environ, {CAL_ENV: CAL_TOKEN}):
            with FakeCalendar159(CAL_TOKEN) as cal:
                mount = self._calendar(cal.endpoint)
                catalog = AgentToolCatalog77()
                catalog.register(
                    "calendar_events", description="occupied",
                    parameters={"type": "object", "properties": {},
                                "additionalProperties": False},
                    handler=lambda args: {"ok": True})
                with self.assertRaises(ValueError):
                    mount.register_tools(catalog)
                self.assertIsNone(catalog.get("calendar_list"))
                self.assertIs(mount.registered, False)

    def test_file_receive_requires_approval_and_memory_146_exception(self):
        with patch.dict(os.environ, {CAL_ENV: CAL_TOKEN}):
            with FakeCalendar159(CAL_TOKEN) as cal:
                attachment = self._attachment()
                memory_write = self._memory_write()
                calendar = self._calendar(cal.endpoint)
        catalog = AgentToolCatalog77()
        attachment.register_tools(catalog)
        memory_write.register_tools(catalog)
        calendar.register_tools(catalog)
        self.assertIs(catalog.get("file_receive").requires_approval, True)
        self.assertIs(catalog.get("file_send").requires_approval, True)
        with self.assertRaises(PermissionError):
            catalog._builtin_use_tool(
                {"tool": "file_receive",
                 "args": {"name": "secret159.txt"}})
        self.assertEqual(attachment._vault.list_files(WS, PRIMARY), [])
        # 146 contract exception: private memory direct write; shared proposal
        # stays a review card, so tool specs remain non-approval-gated.
        self.assertIs(catalog.get("memory_update").requires_approval, False)
        self.assertIs(catalog.get("memory_log").requires_approval, False)
        self.assertIs(catalog.get("propose_team_memory").requires_approval,
                      False)

    def test_memory_mount_handlers_precheck_redaction_truncation_and_close(self):
        mount = self._memory(max_chars=120)
        catalog = AgentToolCatalog77()
        mount.register_tools(catalog)
        spec = catalog.get("memory_search")
        with bind_tool_context(**self._ctx()):
            ok = mount.search_tool({"query": "CONTRACT159_SOURCE_MEMORY"})
            self.assertIs(ok["ok"], True)
            self.assertTrue(any(
                "CONTRACT159_SOURCE_MEMORY" in item.get("text", "")
                for item in ok["results"]))
            long_out = mount.search_tool({"query": "LONG159_LONG"})
            self.assertIs(long_out["ok"], True)
            self.assertIs(long_out["truncated"], True)
            self.assertTrue(all(
                len(item["text"]) <= 120 for item in long_out["results"]))
            secret = "sk-" + "A" * 24
            red = mount.search_tool({"query": secret})
            dumped = json.dumps(red, ensure_ascii=False)
            self.assertNotIn(secret, dumped)
            self.assertIn("[REDACTED]", dumped)
            for bad in ({"query": "x", "workspace": "other"}, "not-a-dict",
                        {"query": "x" * 1000}, {"limit": 101}):
                out = mount.search_tool(bad)
                self.assertIs(out["ok"], False)
                self.assertEqual(out["code"], "invalid_arguments")
            with self.assertRaises(ValueError):
                spec.precheck({"query": "x", "workspace": "other"})
            denied = mount.search_tool({"query": "x"})
            self.assertIs(denied["ok"], True)
        with self.assertRaises(Exception):
            spec.precheck({"query": "x"})
        mount.close()
        mount.close()
        for name in ("memory_search", "session_search"):
            tool = catalog.get(name)
            out = tool.handler({"query": "x"})
            self.assertEqual((out["ok"], out["code"]), (False, "closed"))
            with self.assertRaises(Exception):
                tool.precheck({"query": "x"})

    def test_attachment_mount_handlers_approval_redaction_truncation_close(self):
        mount = self._attachment(max_chars=120)
        catalog = AgentToolCatalog77()
        mount.register_tools(catalog)
        with bind_tool_context(**self._ctx()):
            rec = mount.receive_tool({"name": "secret159.txt"})
            self.assertIs(rec["ok"], True)
            fid = rec["id"]
            info = mount.info_tool({"id": fid, "chars": 20000})
            self.assertIs(info["ok"], True)
            self.assertIs(info["truncated"], True)
            dumped = json.dumps(info, ensure_ascii=False)
            secret = "sk-" + "B" * 24
            self.assertNotIn(secret, dumped)
            self.assertIn("[REDACTED]", dumped)
            listed = mount.list_tool({})
            self.assertIs(listed["ok"], True)
            self.assertEqual([f["id"] for f in listed["files"]], [fid])
            for tool, bad in (
                    (mount.receive_tool, {"name": "x", "path": "C:\\x"}),
                    (mount.list_tool, {"path": "x"}),
                    (mount.info_tool, {"id": fid, "path": "x"}),
                    (mount.info_tool, {"id": "../x"}),
                    (mount.send_tool, {"id": fid, "path": "x"})):
                out = tool(bad)
                self.assertIs(out["ok"], False)
                self.assertEqual(out["code"], "invalid_arguments")
            missing = mount.info_tool({"id": "missing-id"})
            self.assertIs(missing["ok"], False)
            self.assertEqual(missing["code"], "attachment_unavailable")
        for name in ("file_receive", "file_list", "file_info", "file_send"):
            spec = catalog.get(name)
            with self.assertRaises(Exception):
                spec.precheck({} if name != "file_receive" else {"name": "x"})
        mount.close()
        mount.close()
        for name in ("file_receive", "file_list", "file_info", "file_send"):
            tool = catalog.get(name)
            args = {} if name == "file_list" else (
                {"name": "secret159.txt"} if name == "file_receive"
                else {"id": "missing-id"})
            out = tool.handler(args)
            self.assertEqual((out["ok"], out["code"]), (False, "closed"))
            with self.assertRaises(Exception):
                tool.precheck(args)

    def test_memory_write_mount_handlers_redaction_truncation_close(self):
        mount = self._memory_write(max_chars=120)
        catalog = AgentToolCatalog77()
        mount.register_tools(catalog)
        with bind_tool_context(**self._ctx()):
            upd = mount.write_memory_update({
                "action": "append",
                "text": "CONTRACT159_WRITE " + "字" * 300,
            })
            self.assertIs(upd["ok"], True)
            self.assertIs(upd["truncated"], True)
            self.assertLessEqual(len(upd.get("text", "")), 120)
            log = mount.write_memory_log({"text": "CONTRACT159_LOG 日誌"})
            self.assertIs(log["ok"], True)
            prop = mount.propose_team_memory({
                "kind": "decision", "name": "契約159提案",
                "detail": "CONTRACT159_DETAIL " + "共" * 300,
                "key": "contract159-proposal",
            })
            self.assertIs(prop["ok"], True)
            self.assertEqual(prop["status"], "pending")
            self.assertNotIn("CONTRACT159_DETAIL", json.dumps(prop))
            bad = mount.write_memory_update({
                "action": "append", "text": "x", "workspace": "other",
                "token": "sk-" + "D" * 24,
            })
            self.assertEqual((bad["ok"], bad["code"]),
                             (False, "invalid_arguments"))
            self.assertNotIn("sk-" + "D" * 24, json.dumps(bad))
            pref = mount.write_memory_update({
                "action": "prefer", "scope": "everywhere", "text": "x"})
            self.assertEqual((pref["ok"], pref["code"]),
                             (False, "access_denied"))
            self.assertIn("shared memory requires owner approval",
                          pref["error"])
            secret_log = mount.write_memory_log({
                "text": "token=sk-" + "E" * 24})
            self.assertEqual(secret_log["ok"], False)
            self.assertNotIn("sk-" + "E" * 24, json.dumps(secret_log))
            for tool, bad_args in (
                    (mount.write_memory_update, {"action": "append",
                                                 "text": "x", "path": "/x"}),
                    (mount.write_memory_log, {"text": "x", "extra": 1}),
                    (mount.propose_team_memory, {"kind": "decision",
                                                 "name": "x"}),
                    (mount.write_memory_log, "not-a-dict")):
                out = tool(bad_args)
                self.assertIs(out["ok"], False)
                self.assertEqual(out["code"], "invalid_arguments")
        mount.close()
        mount.close()
        for name in ("memory_update", "memory_log", "propose_team_memory"):
            spec = catalog.get(name)
            args = ({"action": "append", "text": "x"} if name == "memory_update"
                    else {"text": "x"} if name == "memory_log"
                    else {"kind": "decision", "name": "x", "detail": "y"})
            out = spec.handler(args)
            self.assertEqual((out["ok"], out["code"]), (False, "closed"))
            with self.assertRaises(Exception):
                spec.precheck(args)

    def test_calendar_mount_handlers_redaction_truncation_errors_close(self):
        with patch.dict(os.environ, {CAL_ENV: CAL_TOKEN}):
            with FakeCalendar159(CAL_TOKEN) as cal:
                mount = self._calendar(cal.endpoint, max_chars=120)
                catalog = AgentToolCatalog77()
                mount.register_tools(catalog)
                empty = mount.list_tool({})
                self.assertEqual((empty["ok"], empty["code"]),
                                 (False, "access_denied"))
                with bind_tool_context(**self._ctx()):
                    listed = mount.list_tool({})
                    self.assertIs(listed["ok"], True)
                    self.assertEqual(len(listed["calendars"]), 1)
                    events = mount.events_tool({
                        "calendar_id": "primary",
                        "time_min": "2026-12-20",
                        "time_max": "2026-12-21",
                    })
                    self.assertIs(events["ok"], True)
                    self.assertIs(events["truncated"], True)
                    secret = "sk-" + "C" * 24
                    dumped = json.dumps(events, ensure_ascii=False)
                    self.assertNotIn(secret, dumped)
                    self.assertIn("[REDACTED]", dumped)
                    bad = mount.events_tool({
                        "calendar_id": "primary",
                        "time_min": "2026-12-20",
                        "time_max": "2026-12-21",
                        "token": CAL_TOKEN,
                    })
                    self.assertEqual((bad["ok"], bad["code"]),
                                     (False, "invalid_arguments"))
                    self.assertNotIn(CAL_TOKEN, json.dumps(bad))
                    missing = mount.events_tool({"time_min": "2026-12-20"})
                    self.assertEqual((missing["ok"], missing["code"]),
                                     (False, "invalid_arguments"))
                    bad_list = mount.list_tool({"path": "x"})
                    self.assertEqual((bad_list["ok"], bad_list["code"]),
                                     (False, "invalid_arguments"))
                    # Invalid args are rejected by precheck before any call.
                    baseline = len(cal.requests)
                    with self.assertRaises(Exception):
                        catalog.get("calendar_events").precheck({
                            "time_min": "2026-12-20"})
                    self.assertEqual(len(cal.requests), baseline)
                mount.close()
                mount.close()
                for name in ("calendar_list", "calendar_events"):
                    spec = catalog.get(name)
                    args = ({} if name == "calendar_list" else {
                        "calendar_id": "primary",
                        "time_min": "2026-12-20",
                        "time_max": "2026-12-21"})
                    out = spec.handler(args)
                    self.assertEqual((out["ok"], out["code"]),
                                     (False, "closed"))
                    with self.assertRaises(Exception):
                        spec.precheck(args)
                self.assertTrue(cal.requests)

    def test_all_handlers_return_dicts_for_bad_shapes(self):
        with patch.dict(os.environ, {CAL_ENV: CAL_TOKEN}):
            with FakeCalendar159(CAL_TOKEN) as cal:
                mounts = [self._memory(), self._attachment(),
                          self._memory_write(), self._calendar(cal.endpoint)]
        calls = []
        for mount in mounts:
            for name in (
                    "search_tool", "receive_tool", "list_tool", "info_tool",
                    "send_tool", "write_memory_update", "write_memory_log",
                    "propose_team_memory", "events_tool"):
                method = getattr(mount, name, None)
                if callable(method):
                    calls.append((mount, method))
        for mount, method in calls:
            for bad in (None, [], "x", 1, {"unknown": True}):
                out = method(bad)
                self.assertIs(type(out), dict)
                self.assertIs(out.get("ok"), False)
                self.assertTrue(out.get("code"))
                self.assertNotIn(str(Path(tempfile.gettempdir())), json.dumps(
                    out, ensure_ascii=False))

    def test_precheck_closed_rejects_for_every_tool(self):
        with patch.dict(os.environ, {CAL_ENV: CAL_TOKEN}):
            with FakeCalendar159(CAL_TOKEN) as cal:
                mounts = [self._memory(), self._attachment(),
                          self._memory_write(), self._calendar(cal.endpoint)]
        args_by_tool = {
            "memory_search": {"query": "x"},
            "session_search": {"query": "x"},
            "file_receive": {"name": "secret159.txt"},
            "file_list": {},
            "file_info": {"id": "missing"},
            "file_send": {"id": "missing"},
            "memory_update": {"action": "append", "text": "x"},
            "memory_log": {"text": "x"},
            "propose_team_memory": {"kind": "decision", "name": "x",
                                    "detail": "y"},
            "calendar_list": {},
            "calendar_events": {"calendar_id": "primary",
                                "time_min": "2026-12-20",
                                "time_max": "2026-12-21"},
        }
        for mount in mounts:
            catalog = AgentToolCatalog77()
            mount.register_tools(catalog)
            mount.close()
            for tool in catalog.list_tools():
                if tool["name"] in args_by_tool and not tool["builtin"]:
                    spec = catalog.get(tool["name"])
                    with self.assertRaises(Exception):
                        spec.precheck(args_by_tool[tool["name"]])

    def test_contract_tests_do_not_touch_network_or_credentials_at_construction(self):
        # Constructing all four mounts must not resolve the calendar env token;
        # only an actual authorized calendar request may read it.
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop(CAL_ENV, None)
            with FakeCalendar159(CAL_TOKEN) as cal:
                calendar = self._calendar(cal.endpoint)
                memory = self._memory()
                attachment = self._attachment()
                memory_write = self._memory_write()
        self.assertEqual(memory.workspace, WS)
        self.assertEqual(attachment.workspace, WS)
        self.assertEqual(memory_write.workspace, WS)
        self.assertEqual(calendar.workspace, WS)
        self.assertEqual(cal.requests, [])


if __name__ == "__main__":
    import unittest
    unittest.main()
