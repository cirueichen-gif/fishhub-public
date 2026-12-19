"""Step 163: standalone host loads per-bot persona and read-only Nemo memory.

All resident folders, shared folders, personas and store data in this test are
synthetic files under a temporary directory. No real Mnemosyne directory,
private folder, network or credential is touched.
"""
from contextlib import closing
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import http.client
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
from unittest import TestCase

from agent_loop77 import AgentToolCatalog77
from fishhub_standalone138 import (
    check_data_dir,
    initialize_data_dir,
    load_config,
    state_paths,
    validate_config,
)
from live_model74 import LocalAgyLoopbackServer
from threads65 import ThreadRoomStore
from tool_context142 import bind_tool_context

try:
    from nemo_memory163 import (
        NemoMemoryMount163,
        PERSONA_MAX_BYTES,
        load_personas163,
        normalize_nemo_memory_config163,
    )
except Exception:
    NemoMemoryMount163 = None
    PERSONA_MAX_BYTES = 65536
    load_personas163 = None
    normalize_nemo_memory_config163 = None

WS = "home"
OWNER = "cmeow"
A = "bot-a"
B = "bot-b"
C = "bot-c"
PASSPHRASE = "correct-horse-battery-pass"
T0 = datetime(2026, 12, 18, 6, 0, tzinfo=timezone.utc)

PERSONA_A = "PERSONA_A_163：你是阿甲，技術部成員，說話簡潔。"
PERSONA_B = "PERSONA_B_163：你是阿乙，喜歡園藝。"

ALL_MARKERS = (
    "ALPHA_LONG_163", "ALPHA_SHORT_163", "ALPHA_DIARY_163",
    "ALPHA_PRIVATE_163", "ALPHA_PRIVATE_FILENAME_163",
    "BETA_LONG_163", "BETA_SHORT_163", "BETA_PRIVATE_163",
    "GAMMA_LONG_163", "SHARED_LONG_163", "SHARED_SHORT_163",
    "SHARED_DIARY_163", "SHARED_PRIVATE_163",
)


class FakeClock:
    def __init__(self, value):
        self.value = value

    def __call__(self):
        return self.value

    def set(self, value):
        self.value = value


class Step163Tests(TestCase):
    def setUp(self):
        self.model_calls = []
        self.tool_payloads = []
        self.tool_raw = []

    def _require163(self):
        self.assertIsNotNone(NemoMemoryMount163, "step163 nemo_memory163 missing")
        self.assertIsNotNone(load_personas163, "step163 load_personas163 missing")

    @staticmethod
    def _make_nemo_root(root, *, filler=False):
        """Create the synthetic Nemo layout: root/住戶/<name>/記憶 and shared."""
        nemo = root / "FakeMnemosyne"
        residents = nemo / "住戶"
        alpha = "ALPHA_LONG_163 " + (
            ("甲" * 900) + " ALPHA_TAIL_163" if filler
            else "：甲記得主人喜歡紅茶。")
        files = {
            residents / "甲" / "記憶" / "長期記憶.md": alpha,
            residents / "甲" / "記憶" / "短期記憶.md": "ALPHA_SHORT_163：短期筆記",
            residents / "甲" / "記憶" / "日記" / "2026-12-18.md":
                "ALPHA_DIARY_163：今天的日記",
            residents / "甲" / "記憶" / "私密" / "secret.md":
                "ALPHA_PRIVATE_163：不該被讀到",
            residents / "甲" / "記憶" / "私密筆記.md":
                "ALPHA_PRIVATE_FILENAME_163：檔名含私密也不該讀",
            residents / "乙" / "記憶" / "長期記憶.md":
                "BETA_LONG_163：乙記得主人喜歡咖啡。",
            residents / "乙" / "記憶" / "短期記憶.md":
                "BETA_SHORT_163：乙的短期筆記",
            residents / "乙" / "記憶" / "私密" / "secret.md":
                "BETA_PRIVATE_163：乙的私密",
            residents / "丙" / "記憶" / "長期記憶.md":
                "GAMMA_LONG_163：丙沒有被設定給任何 bot。",
            nemo / "共用" / "共用工作" / "記憶" / "長期記憶.md":
                "SHARED_LONG_163：全家共用長期記憶。",
            nemo / "共用" / "共用工作" / "記憶" / "短期記憶.md":
                "SHARED_SHORT_163：全家共用短期記憶。",
            nemo / "共用" / "共用工作" / "記憶" / "日記" / "2026-12-18.md":
                "SHARED_DIARY_163：全家共用日記。",
            nemo / "共用" / "共用工作" / "記憶" / "私密" / "secret.md":
                "SHARED_PRIVATE_163：共用區的私密也不該讀。",
        }
        for path, text in files.items():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text + "\n", encoding="utf-8")
        return nemo

    @staticmethod
    def _tree_hash(root):
        out = {}
        for path in sorted(Path(root).rglob("*")):
            if path.is_file():
                out[str(path.relative_to(root))] = hashlib.sha256(
                    path.read_bytes()).hexdigest()
        return out

    @staticmethod
    def _markers(text):
        return {marker for marker in ALL_MARKERS if marker in text}

    @staticmethod
    def _tool_call_reply(tool, args):
        return {
            "reply": json.dumps(
                {"type": "tool_call", "tool": tool, "args": args},
                ensure_ascii=False),
            "model": "fake-model-high",
            "usage": {"prompt_tokens": 3, "completion_tokens": 1},
        }

    def _runner(self):
        calls = self.model_calls
        payloads = self.tool_payloads
        raw_results = self.tool_raw

        def runner(model_str, messages):
            last = messages[-1]["content"] if messages else ""
            system = messages[0]["content"] if messages else ""
            calls.append({
                "model": model_str, "last": last, "system": system,
                "messages": [
                    {"role": m.get("role"), "content": m.get("content")}
                    for m in messages if type(m) is dict
                ],
            })
            if last.startswith("[TOOL_RESULT]"):
                try:
                    payload = json.loads(last[len("[TOOL_RESULT] "):])
                except Exception:
                    payload = {"ok": False, "error": "invalid tool result"}
                payloads.append(payload)
                if payload.get("ok") is True:
                    try:
                        raw = json.loads(payload.get("preview") or "")
                    except Exception:
                        raw = None
                    raw_results.append(raw)
                    parts = []
                    if type(raw) is dict and type(raw.get("results")) is list:
                        for item in raw["results"]:
                            parts.append("%s|%s|%s" % (
                                item.get("source"), item.get("date"),
                                item.get("text")))
                    reply = "工具結果：" + " ; ".join(parts)
                else:
                    reply = "工具失敗：" + str(payload.get("error"))
                return {"reply": reply, "model": "fake-model-high",
                        "usage": {"prompt_tokens": 4, "completion_tokens": 2}}
            if "TOOLQ:" in last:
                query = last.split("TOOLQ:", 1)[1].strip()
                if query.startswith("BADARGS"):
                    args = {
                        "query": "163", "path": "乙/記憶",
                        "folder": "乙", "bot_id": B, "scope": "all",
                    }
                elif query.startswith("FOLDER:"):
                    args = {"query": "163",
                            "folder": query[len("FOLDER:"):].strip()}
                else:
                    args = {"query": query}
                return self._tool_call_reply("memory_search", args)
            return {"reply": "一般回覆。", "model": "fake-model-high",
                    "usage": {"prompt_tokens": 2, "completion_tokens": 1}}
        return runner

    # ---- HTTP helpers for the in-process standalone server ----

    def _http(self, port, method, path, token=None, body=None, timeout=8):
        headers = {}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        raw = None
        if body is not None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(raw))
        with closing(http.client.HTTPConnection(
                "127.0.0.1", port, timeout=timeout)) as conn:
            conn.request(method, path, raw, headers)
            with conn.getresponse() as resp:
                payload = resp.read()
                return resp.status, (json.loads(payload.decode("utf-8"))
                                     if payload else None)

    def _login(self, port):
        status, out = self._http(
            port, "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": PASSPHRASE})
        self.assertEqual(status, 200, out)
        return out["token"]

    def _thread_messages(self, port, token, tid):
        status, page = self._http(
            port, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=200" % tid, token)
        self.assertEqual(status, 200, page)
        return page["messages"]

    def _wait_thread(self, port, token, tid, minimum, timeout=12):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = self._thread_messages(port, token, tid)
            if len(last) >= minimum:
                return last
            time.sleep(0.03)
        self.fail("thread messages condition not reached: %r" % (last,))

    def _open_thread(self, port, token, bot_id, title, message):
        status, opened = self._http(
            port, "POST", "/api/v1/threads", token,
            {"botId": bot_id, "title": title, "message": message})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        messages = self._wait_thread(port, token, tid, 2)
        return tid, messages

    def _send_thread(self, port, token, tid, message):
        before = len(self._thread_messages(port, token, tid))
        status, sent = self._http(
            port, "POST", "/api/v1/threads/%s/messages" % tid, token,
            {"message": message})
        self.assertEqual(status, 200, sent)
        messages = self._wait_thread(port, token, tid, before + 2)
        bot_msgs = [m for m in messages[before:]
                    if m.get("senderKind") == "bot"]
        self.assertTrue(bot_msgs, messages)
        return bot_msgs[-1]["message"]

    def _room_messages(self, port, token, rid):
        status, page = self._http(
            port, "GET",
            "/api/v1/rooms/%s/messages?after=0&limit=200" % rid, token)
        self.assertEqual(status, 200, page)
        return page["messages"]

    def _wait_room_bot(self, port, token, rid, bot_id, timeout=12):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = self._room_messages(port, token, rid)
            replies = [m for m in last
                       if m.get("senderKind") == "bot"
                       and m.get("senderId") == bot_id]
            if replies:
                return replies[-1]["message"]
            time.sleep(0.03)
        self.fail("room reply not reached: %r" % (last,))

    # ---- 1. persona config + loader ----

    def test_persona_config_validation_and_loader_limits(self):
        self._require163()
        root = Path(tempfile.mkdtemp(prefix="step163a_"))
        data = root / "data"
        initialize_data_dir(
            data_dir=data, workspace=WS, owner_id=OWNER,
            owner_name="吸貓", bot_id=A, bot_name="阿甲",
            extra_bots=[{"id": B, "name": "阿乙"}],
            models_path=None, passphrase=PASSPHRASE, port=0,
            bot_personas={A: "persona-a.txt"})
        persona_file = data / "persona-a.txt"
        persona_file.write_text(PERSONA_A, encoding="utf-8")
        directory, config = load_config(data)
        self.assertEqual(directory, data.resolve())
        bot_a = [entry for entry in config["bots"]
                 if entry["id"] == A][0]
        bot_b = [entry for entry in config["bots"]
                 if entry["id"] == B][0]
        self.assertEqual(bot_a["personaPath"], "persona-a.txt")
        self.assertNotIn("personaPath", bot_b)
        loaded = load_personas163(config, data)
        self.assertEqual(loaded, {A: PERSONA_A})
        # Startup must not modify the persona file.
        self.assertEqual(persona_file.read_text(encoding="utf-8"), PERSONA_A)
        # Updating another bot setting keeps the configured personaPath.
        from fishhub_standalone138 import set_bot_model_data
        set_bot_model_data(data, A, None)
        _dir2, config2 = load_config(data)
        self.assertEqual(
            [e.get("personaPath") for e in config2["bots"]],
            ["persona-a.txt", None])

        # Invalid personaPath in config is rejected by validation.
        for bad_value in ("", 123, None, "a\x00b", "x" * 2000):
            bad = deepcopy(config)
            for entry in bad["bots"]:
                if entry["id"] == A:
                    entry["personaPath"] = bad_value
            with self.assertRaises(ValueError):
                validate_config(bad)
        # Unknown bot fields stay rejected.
        bad = deepcopy(config)
        bad["bots"][0]["unexpected"] = True
        with self.assertRaises(ValueError):
            validate_config(bad)

        def _bad_load(path_value, *, data_dir=data):
            bad = deepcopy(config)
            for entry in bad["bots"]:
                if entry["id"] == A:
                    entry["personaPath"] = path_value
            return load_personas163(bad, data_dir)

        # Missing file, directory, non-UTF8 and oversized file all fail closed.
        with self.assertRaises(ValueError) as ctx:
            _bad_load("missing-163.txt")
        self.assertNotIn(str(data), str(ctx.exception))
        (data / "persona-dir").mkdir()
        with self.assertRaises(ValueError):
            _bad_load("persona-dir")
        (data / "persona-bad.txt").write_bytes(b"\xff\xfe\x80SECRET_163")
        with self.assertRaises(ValueError) as ctx:
            _bad_load("persona-bad.txt")
        self.assertNotIn("SECRET_163", str(ctx.exception))
        oversized = ("PERSONA_TOOBIG_163 " * 4000).encode("utf-8")
        self.assertGreater(len(oversized), PERSONA_MAX_BYTES)
        (data / "persona-big.txt").write_bytes(oversized)
        with self.assertRaises(ValueError) as ctx:
            _bad_load("persona-big.txt")
        self.assertNotIn("PERSONA_TOOBIG_163", str(ctx.exception))
        self.assertNotIn("persona-big", str(ctx.exception))
        outside = root / "outside.txt"
        outside.write_text("OUTSIDE_163", encoding="utf-8")
        with self.assertRaises(ValueError):
            _bad_load("../outside.txt")

    # ---- 2. Nemo mount isolation, cap, readonly, errors ----

    def test_nemo_mount_isolation_cap_readonly_and_errors(self):
        self._require163()
        root = Path(tempfile.mkdtemp(prefix="step163b_"))
        nemo = self._make_nemo_root(root, filler=True)
        data = root / "data"
        initialize_data_dir(
            data_dir=data, workspace=WS, owner_id=OWNER,
            owner_name="吸貓", bot_id=A, bot_name="阿甲",
            extra_bots=[{"id": B, "name": "阿乙"},
                        {"id": C, "name": "阿丙"}],
            models_path=None, passphrase=PASSPHRASE, port=0,
            nemo_memory={
                "root": str(nemo),
                "bots": {A: "甲", B: "乙"},
                "sharedFolder": "共用",
                "summaryChars": 250,
            })
        directory, config = load_config(data)
        paths = state_paths(directory)
        store = ThreadRoomStore(paths["rooms"])
        threads = {}
        for key, bot in (("a", A), ("b", B), ("c", C), ("sched", A)):
            out = store.start_thread(
                workspace=WS, bot_id=bot, title="串 " + key,
                message="初始訊息 " + key, opener_kind="person",
                opened_by=OWNER, owner_kind="person", now=T0)
            threads[key] = out["threadId"]
        room = store.manage_room(
            workspace=WS, bot_id=A, action="create",
            name="群組163", member_bot_ids=[A, B], is_chief=True)
        rid = room["roomId"]
        # Scheduled same-bot turn: thread has a dispatch139 delivery id and a
        # matching dispatch row with no source_thread_id.
        sched_msgs = store.get_thread_messages(
            workspace=WS, bot_id=A, thread_id=threads["sched"])
        sched_msg_id = sched_msgs[0]["messageId"]
        with closing(sqlite3.connect(paths["rooms"])) as db:
            db.execute(
                """UPDATE fish_thread_messages65 SET delivery_id=?
                   WHERE workspace=? AND thread_id=? AND message_id=?""",
                ("dispatch139:sched163", WS, threads["sched"], sched_msg_id))
            db.commit()
        with closing(sqlite3.connect(paths["dispatch"])) as db:
            db.execute(
                """INSERT INTO work_dispatch139(
                       dispatch_id, workspace, owner_id, target_bot_id,
                       title, message, dedup_key, request_hash,
                       assignment_id, thread_id, trigger_message_id,
                       workflow_name, status, created_at, updated_at,
                       source_thread_id)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("sched163", WS, OWNER, A, "排程", "排程訊息",
                 "schedule141:sched163", "hash", "", threads["sched"],
                 sched_msg_id, "schedule", "completed",
                 "2026-12-18T06:00:00Z", "2026-12-18T06:00:00Z", None))
            db.commit()

        mount = NemoMemoryMount163(
            config=config["nemoMemory"], data_dir=directory,
            workspace=WS, bot_ids=[A, B, C],
            rooms_path=paths["rooms"], dispatch_path=paths["dispatch"])
        self.addCleanup(mount.close)
        catalog = AgentToolCatalog77()
        mount.register_tools(catalog)
        specs = {spec["name"]: spec for spec in catalog.list_tools()}
        self.assertIn("memory_search", specs)
        self.assertIn("session_search", specs)
        for name in ("memory_search", "session_search"):
            spec = specs[name]
            self.assertFalse(spec["requiresApproval"])
            props = spec["parameters"]["properties"]
            self.assertEqual(set(props), {"query", "since", "until", "limit"})
            self.assertFalse(spec["parameters"]["additionalProperties"])
        self.assertNotIn(str(nemo), json.dumps(
            catalog.list_tools(), ensure_ascii=False))

        before_hash = self._tree_hash(nemo)

        def _call(bot, *, thread_id=None, room_id=None,
                  channel_kind="thread", trigger_message_id=None,
                  args=None):
            if args is None:
                args = {"query": "163", "limit": 100}
            with bind_tool_context(
                    workspace=WS, bot_id=bot, thread_id=thread_id,
                    room_id=room_id, channel_kind=channel_kind,
                    trigger_message_id=trigger_message_id):
                return mount.search_tool(args), mount.system_context()

        # A private: own + shared; never other residents or any 私密 path.
        result, summary = _call(
            A, thread_id=threads["a"], trigger_message_id=None)
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["policy"], "private")
        self.assertEqual(result["botId"], A)
        raw_json = json.dumps(result, ensure_ascii=False)
        found = self._markers(raw_json)
        for marker in ("ALPHA_LONG_163", "ALPHA_SHORT_163",
                       "ALPHA_DIARY_163", "SHARED_LONG_163",
                       "SHARED_SHORT_163", "SHARED_DIARY_163"):
            self.assertIn(marker, found)
        for marker in ("BETA_LONG_163", "BETA_SHORT_163", "GAMMA_LONG_163",
                       "ALPHA_PRIVATE_163", "ALPHA_PRIVATE_FILENAME_163",
                       "BETA_PRIVATE_163", "SHARED_PRIVATE_163"):
            self.assertNotIn(marker, found)
        self.assertNotIn(str(nemo), raw_json)
        self.assertNotIn("長期記憶.md", raw_json)
        self.assertNotIn("私密", raw_json)
        sources = {item["source"] for item in result["results"]}
        self.assertEqual(sources, {"nemo_self", "nemo_shared"})
        diary = [item for item in result["results"]
                 if "ALPHA_DIARY_163" in item["text"]][0]
        self.assertEqual(diary["date"], "2026-12-18")
        self.assertEqual(diary["visibility"], "self")
        self.assertIsInstance(summary, str)
        self.assertLessEqual(len(summary), 250)
        self.assertIn("ALPHA_LONG_163", summary)
        self.assertNotIn("ALPHA_TAIL_163", summary)
        for marker in ("BETA_LONG_163", "GAMMA_LONG_163",
                       "ALPHA_PRIVATE_163"):
            self.assertNotIn(marker, summary)

        # B private: sees BETA + shared only.
        result_b, summary_b = _call(
            B, thread_id=threads["b"], trigger_message_id=None)
        self.assertTrue(result_b["ok"], result_b)
        self.assertEqual(result_b["policy"], "private")
        found_b = self._markers(json.dumps(result_b, ensure_ascii=False))
        for marker in ("BETA_LONG_163", "BETA_SHORT_163",
                       "SHARED_LONG_163", "SHARED_SHORT_163",
                       "SHARED_DIARY_163"):
            self.assertIn(marker, found_b)
        for marker in ("ALPHA_LONG_163", "ALPHA_SHORT_163",
                       "ALPHA_DIARY_163", "GAMMA_LONG_163",
                       "BETA_PRIVATE_163", "ALPHA_PRIVATE_163",
                       "SHARED_PRIVATE_163"):
            self.assertNotIn(marker, found_b)
        self.assertIn("BETA_LONG_163", summary_b)
        self.assertNotIn("ALPHA_LONG_163", summary_b)
        self.assertNotIn("BETA_PRIVATE_163", summary_b)

        # C has no configured resident folder: fail closed to shared only.
        result_c, summary_c = _call(
            C, thread_id=threads["c"], trigger_message_id=None)
        self.assertTrue(result_c["ok"], result_c)
        self.assertEqual(result_c["policy"], "private")
        found_c = self._markers(json.dumps(result_c, ensure_ascii=False))
        self.assertEqual(
            found_c,
            {"SHARED_LONG_163", "SHARED_SHORT_163", "SHARED_DIARY_163"})
        self.assertIn("SHARED_LONG_163", summary_c)
        self.assertNotIn("ALPHA_LONG_163", summary_c)
        self.assertNotIn("BETA_LONG_163", summary_c)

        # Room/group: shared only, and shared 私密 is still excluded.
        result_room, summary_room = _call(
            A, thread_id=None, room_id=rid, channel_kind="room")
        self.assertTrue(result_room["ok"], result_room)
        self.assertEqual(result_room["policy"], "shared")
        found_room = self._markers(
            json.dumps(result_room, ensure_ascii=False))
        self.assertEqual(
            found_room,
            {"SHARED_LONG_163", "SHARED_SHORT_163", "SHARED_DIARY_163"})
        self.assertIn("SHARED_LONG_163", summary_room)
        for marker in ("ALPHA_LONG_163", "BETA_LONG_163", "GAMMA_LONG_163",
                       "ALPHA_PRIVATE_163", "SHARED_PRIVATE_163"):
            self.assertNotIn(marker, summary_room)

        # Scheduled turn in a private thread: shared only.
        result_sched, summary_sched = _call(
            A, thread_id=threads["sched"], channel_kind="thread",
            trigger_message_id=sched_msg_id)
        self.assertTrue(result_sched["ok"], result_sched)
        self.assertEqual(result_sched["policy"], "shared")
        found_sched = self._markers(
            json.dumps(result_sched, ensure_ascii=False))
        self.assertEqual(
            found_sched,
            {"SHARED_LONG_163", "SHARED_SHORT_163", "SHARED_DIARY_163"})
        self.assertIn("SHARED_LONG_163", summary_sched)
        self.assertNotIn("ALPHA_LONG_163", summary_sched)
        self.assertNotIn("BETA_LONG_163", summary_sched)

        # Model args cannot select another folder/path/identity/scope.
        for bad_args in (
                {"query": "163", "path": "乙/記憶"},
                {"query": "163", "folder": "乙"},
                {"query": "163", "bot_id": B},
                {"query": "163", "scope": "all"}):
            bad_result, bad_summary = _call(
                A, thread_id=threads["a"], args=bad_args)
            bad_json = json.dumps(bad_result, ensure_ascii=False)
            self.assertFalse(bad_result["ok"])
            self.assertEqual(bad_result["code"], "invalid_arguments")
            self.assertNotIn("ALPHA_LONG_163", bad_json)
            for marker in ALL_MARKERS:
                self.assertNotIn(marker, bad_json)
            self.assertNotIn(str(nemo), bad_json)

        # Wrong/unknown identity or room is denied with a generic error.
        for kwargs in (
                {"bot": "intruder", "thread_id": threads["a"],
                 "channel_kind": "thread"},
                {"bot": A, "thread_id": threads["a"],
                 "channel_kind": "thread", "workspace": "other"},
                {"bot": A, "room_id": "room-missing",
                 "channel_kind": "room"}):
            bot_id = kwargs.pop("bot")
            ws = kwargs.pop("workspace", WS)
            args = {"query": "163"}
            with bind_tool_context(
                    workspace=ws, bot_id=bot_id,
                    trigger_message_id=None, **kwargs):
                denied = mount.search_tool(args)
            denied_json = json.dumps(denied, ensure_ascii=False)
            self.assertFalse(denied["ok"])
            self.assertEqual(denied["code"], "access_denied")
            self.assertEqual(denied["error"], "memory access denied")
            for marker in ALL_MARKERS:
                self.assertNotIn(marker, denied_json)
            self.assertNotIn(str(nemo), denied_json)

        # Config normalization rejects traversal / 私密 / duplicate / unknown.
        bad_configs = [
            {"root": "x", "bots": {A: "乙/../甲"}},
            {"root": "x", "bots": {A: ".."}},
            {"root": "x", "bots": {A: "甲\\子"}},
            {"root": "x", "bots": {A: "私密"}},
            {"root": "x", "bots": {A: "甲", B: "甲"}},
            {"root": "x", "bots": {"unknown-bot": "甲"}},
            {"root": "x", "bots": {A: "甲"}, "sharedFolder": "私密"},
            {"root": "x", "bots": {A: "甲"}, "sharedFolder": "a/b"},
            {"root": "x", "bots": {A: "甲"}, "summaryChars": 99},
            {"root": "x", "bots": {A: "甲"}, "summaryChars": 32001},
            {"root": "x", "bots": {A: "甲"}, "summaryChars": True},
            {"root": "x", "bots": {A: "甲"}, "extra": 1},
        ]
        for bad_cfg in bad_configs:
            with self.assertRaises(ValueError):
                normalize_nemo_memory_config163(bad_cfg, bot_ids=[A, B, C])

        combined = deepcopy(config)
        combined["memorySource"] = {"path": str(root / "unused.sqlite")}
        with self.assertRaises(ValueError):
            validate_config(combined)
        combined = deepcopy(config)
        combined["memoryWrite"] = True
        with self.assertRaises(ValueError):
            validate_config(combined)

        missing_root = str(root / "missing-nemo-dir")
        bad_mount_cfg = dict(config["nemoMemory"])
        bad_mount_cfg["root"] = missing_root
        with self.assertRaises(ValueError) as ctx:
            NemoMemoryMount163(
                config=bad_mount_cfg, data_dir=directory,
                workspace=WS, bot_ids=[A, B, C],
                rooms_path=paths["rooms"], dispatch_path=paths["dispatch"])
        self.assertNotIn(missing_root, str(ctx.exception))

        # Read-only: nothing changed under the synthetic memory root.
        self.assertEqual(self._tree_hash(nemo), before_hash)

    # ---- 3. End-to-end: personas, summaries, tools, room, schedule ----

    def test_persona_and_nemo_end_to_end_thread_room_schedule(self):
        self._require163()
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step163c_"))
            nemo = self._make_nemo_root(root, filler=False)
            models = root / "models.json"
            models.write_text(json.dumps([{
                "id": "main", "baseUrl": srv.base_url,
                "model": "fake-model-high", "priority": 1,
                "tier": "standard", "keyRef": "",
            }], ensure_ascii=False), encoding="utf-8")
            persona_b = root / "persona-b.txt"
            persona_b.write_text(PERSONA_B, encoding="utf-8")
            data = root / "data"
            initialize_data_dir(
                data_dir=data, workspace=WS, owner_id=OWNER,
                owner_name="吸貓", bot_id=A, bot_name="阿甲",
                extra_bots=[{"id": B, "name": "阿乙"},
                            {"id": C, "name": "阿丙"}],
                models_path=models, passphrase=PASSPHRASE, port=0,
                bot_personas={A: "persona-a.txt", B: str(persona_b)},
                nemo_memory={
                    "root": str(nemo),
                    "bots": {A: "甲", B: "乙"},
                    "sharedFolder": "共用",
                    "summaryChars": 1200,
                })
            (data / "persona-a.txt").write_text(
                PERSONA_A, encoding="utf-8")
            checked = check_data_dir(data)
            self.assertTrue(checked["memorySearchEnabled"])
            self.assertNotIn(str(nemo), json.dumps(
                checked, ensure_ascii=False))
            paths = state_paths(data)

            clock = FakeClock(T0)
            stop_event = threading.Event()
            started = {}
            started_ev = threading.Event()
            errors = {}

            def _run_server():
                try:
                    from fishhub_standalone138 import serve_data_dir
                    serve_data_dir(
                        data, stop_event=stop_event, clock=clock,
                        on_started=lambda info: (
                            started.update(info), started_ev.set()))
                except BaseException as exc:  # noqa: BLE001
                    errors["exc"] = repr(exc)
                    started_ev.set()

            thread = threading.Thread(target=_run_server, daemon=True)
            thread.start()

            def _stop_server():
                stop_event.set()
                thread.join(15)

            self.addCleanup(_stop_server)
            self.assertTrue(started_ev.wait(20), errors)
            self.assertNotIn("exc", errors, errors)
            self.assertTrue(started.get("ok"), started)
            port = started["port"]
            owner = self._login(port)

            # ---- private thread A: persona + own/shared long-term summary ----
            start = len(self.model_calls)
            tid_a, _ = self._open_thread(
                port, owner, A, "甲私聊", "CHECK_PERSONA_A_163")
            calls = self.model_calls[start:]
            self.assertTrue(calls)
            system_a = calls[0]["system"]
            self.assertIn("你是 bot:" + A, system_a)
            self.assertIn(PERSONA_A, system_a)
            self.assertIn("ALPHA_LONG_163", system_a)
            self.assertIn("SHARED_LONG_163", system_a)
            self.assertLessEqual(len(system_a), 1200 + 700)
            for marker in ("PERSONA_B_163", "BETA_LONG_163",
                           "GAMMA_LONG_163", "ALPHA_PRIVATE_163",
                           "ALPHA_PRIVATE_FILENAME_163",
                           "SHARED_PRIVATE_163"):
                self.assertNotIn(marker, system_a)

            reply_a = self._send_thread(port, owner, tid_a, "TOOLQ:163")
            for marker in ("ALPHA_LONG_163", "ALPHA_SHORT_163",
                           "ALPHA_DIARY_163", "SHARED_LONG_163",
                           "SHARED_SHORT_163", "SHARED_DIARY_163"):
                self.assertIn(marker, reply_a)
            for marker in ("BETA_LONG_163", "BETA_SHORT_163",
                           "GAMMA_LONG_163", "ALPHA_PRIVATE_163",
                           "ALPHA_PRIVATE_FILENAME_163",
                           "BETA_PRIVATE_163", "SHARED_PRIVATE_163"):
                self.assertNotIn(marker, reply_a)
            raw_a = self.tool_raw[-1]
            self.assertEqual(raw_a["policy"], "private")
            self.assertEqual(raw_a["botId"], A)
            self.assertNotIn(str(nemo), json.dumps(
                raw_a, ensure_ascii=False))
            self.assertNotIn("私密", json.dumps(raw_a, ensure_ascii=False))

            # Model cannot change folder/identity/scope; error leaks nothing.
            reply_bad = self._send_thread(port, owner, tid_a, "TOOLQ:BADARGS")
            self.assertIn("工具失敗", reply_bad)
            self.assertIn("invalid search args", reply_bad)
            self.assertNotIn(str(nemo), reply_bad)
            for marker in ALL_MARKERS:
                self.assertNotIn(marker, reply_bad)
                self.assertNotIn(marker, json.dumps(
                    self.tool_payloads[-1], ensure_ascii=False))
            self.assertNotIn(str(nemo), json.dumps(
                self.tool_payloads[-1], ensure_ascii=False))

            # ---- private thread B: own persona/memory only ----
            start_b = len(self.model_calls)
            tid_b, _ = self._open_thread(
                port, owner, B, "乙私聊", "CHECK_PERSONA_B_163")
            system_b = self.model_calls[start_b]["system"]
            self.assertIn("你是 bot:" + B, system_b)
            self.assertIn(PERSONA_B, system_b)
            self.assertIn("BETA_LONG_163", system_b)
            self.assertIn("SHARED_LONG_163", system_b)
            for marker in ("PERSONA_A_163", "ALPHA_LONG_163",
                           "GAMMA_LONG_163", "ALPHA_PRIVATE_163",
                           "BETA_PRIVATE_163", "SHARED_PRIVATE_163"):
                self.assertNotIn(marker, system_b)
            reply_b = self._send_thread(port, owner, tid_b, "TOOLQ:163")
            for marker in ("BETA_LONG_163", "BETA_SHORT_163",
                           "SHARED_LONG_163", "SHARED_SHORT_163",
                           "SHARED_DIARY_163"):
                self.assertIn(marker, reply_b)
            for marker in ("ALPHA_LONG_163", "ALPHA_SHORT_163",
                           "ALPHA_DIARY_163", "GAMMA_LONG_163",
                           "BETA_PRIVATE_163", "ALPHA_PRIVATE_163",
                           "SHARED_PRIVATE_163"):
                self.assertNotIn(marker, reply_b)
            self.assertEqual(self.tool_raw[-1]["policy"], "private")
            self.assertEqual(self.tool_raw[-1]["botId"], B)

            # ---- bot C: no persona, no resident mapping -> shared only ----
            start_c = len(self.model_calls)
            _, _ = self._open_thread(
                port, owner, C, "丙私聊", "CHECK_PERSONA_C_163")
            system_c = self.model_calls[start_c]["system"]
            self.assertIn("你是 bot:" + C, system_c)
            self.assertIn("SHARED_LONG_163", system_c)
            for marker in ("PERSONA_A_163", "PERSONA_B_163",
                           "ALPHA_LONG_163", "BETA_LONG_163",
                           "GAMMA_LONG_163", "ALPHA_PRIVATE_163"):
                self.assertNotIn(marker, system_c)

            # ---- room/group: each bot's persona, shared memory only ----
            store = ThreadRoomStore(paths["rooms"])
            room = store.manage_room(
                workspace=WS, bot_id=A, action="create",
                name="群組163", member_bot_ids=[A, B], is_chief=True)
            rid = room["roomId"]
            room_start = len(self.model_calls)
            status, posted = self._http(
                port, "POST", "/api/v1/rooms/%s/messages" % rid, owner,
                {"message": "TOOLQ:163", "mentionIds": [A]})
            self.assertEqual(status, 200, posted)
            reply_room = self._wait_room_bot(port, owner, rid, A)
            for marker in ("SHARED_LONG_163", "SHARED_SHORT_163",
                           "SHARED_DIARY_163"):
                self.assertIn(marker, reply_room)
            for marker in ("ALPHA_LONG_163", "ALPHA_SHORT_163",
                           "ALPHA_DIARY_163", "BETA_LONG_163",
                           "BETA_SHORT_163", "GAMMA_LONG_163",
                           "ALPHA_PRIVATE_163", "BETA_PRIVATE_163",
                           "SHARED_PRIVATE_163"):
                self.assertNotIn(marker, reply_room)
            self.assertEqual(self.tool_raw[-1]["policy"], "shared")
            self.assertEqual(self.tool_raw[-1]["botId"], A)
            room_calls = self.model_calls[room_start:]
            self.assertTrue(room_calls)
            self.assertIn("你是 bot:" + A, room_calls[0]["system"])
            self.assertIn(PERSONA_A, room_calls[0]["system"])
            self.assertIn("SHARED_LONG_163", room_calls[0]["system"])
            for call in room_calls:
                for marker in ("ALPHA_LONG_163", "BETA_LONG_163",
                               "GAMMA_LONG_163", "PERSONA_B_163",
                               "ALPHA_PRIVATE_163", "SHARED_PRIVATE_163"):
                    self.assertNotIn(marker, call["system"])

            # ---- scheduled turn: shared only, still has own persona ----
            status, sched = self._http(
                port, "POST", "/api/v1/schedules", owner,
                {"botId": A, "threadId": tid_a, "name": "排程163",
                 "message": "TOOLQ:163",
                 "schedule": {"type": "once",
                              "at": "2026-12-18T06:01:00Z"}})
            self.assertEqual(status, 200, sched)
            sched_start = len(self.model_calls)
            clock.set(datetime(2026, 12, 18, 6, 1, tzinfo=timezone.utc))
            deadline = time.monotonic() + 12
            sched_done = None
            while time.monotonic() < deadline:
                status, listed = self._http(
                    port, "GET", "/api/v1/dispatches?status=all", owner)
                if status == 200:
                    for item in listed.get("dispatches", []):
                        if (item.get("dedupKey") or "").startswith(
                                "schedule141:"):
                            if item.get("status") == "completed":
                                sched_done = item
                                break
                            if item.get("status") in ("failed", "cancelled"):
                                self.fail("schedule failed: %r" % (item,))
                if sched_done is not None:
                    break
                time.sleep(0.05)
            self.assertIsNotNone(sched_done, "schedule did not complete")
            reply_sched = sched_done.get("reply") or ""
            for marker in ("SHARED_LONG_163", "SHARED_SHORT_163",
                           "SHARED_DIARY_163"):
                self.assertIn(marker, reply_sched)
            for marker in ("ALPHA_LONG_163", "ALPHA_SHORT_163",
                           "ALPHA_DIARY_163", "BETA_LONG_163",
                           "BETA_SHORT_163", "GAMMA_LONG_163",
                           "ALPHA_PRIVATE_163", "BETA_PRIVATE_163",
                           "SHARED_PRIVATE_163"):
                self.assertNotIn(marker, reply_sched)
            self.assertEqual(self.tool_raw[-1]["policy"], "shared")
            sched_calls = self.model_calls[sched_start:]
            self.assertTrue(sched_calls)
            sched_system = sched_calls[0]["system"]
            self.assertIn("你是 bot:" + A, sched_system)
            self.assertIn(PERSONA_A, sched_system)
            self.assertIn("SHARED_LONG_163", sched_system)
            for marker in ("ALPHA_LONG_163", "BETA_LONG_163",
                           "GAMMA_LONG_163", "PERSONA_B_163",
                           "ALPHA_PRIVATE_163", "SHARED_PRIVATE_163"):
                self.assertNotIn(marker, sched_system)
            sched_json = json.dumps(sched_done, ensure_ascii=False)
            self.assertNotIn(str(nemo), sched_json)

            # Model/HTTP callers cannot set personaPath or inject system prompt.
            status, out = self._http(
                port, "POST", "/api/v1/threads/%s/messages" % tid_a, owner,
                {"message": "x", "personaPath": "evil.txt"})
            self.assertEqual(status, 400)
            self.assertEqual(out.get("error"), "unexpected fields")
            status, out = self._http(
                port, "POST", "/api/v1/threads", owner,
                {"botId": A, "title": "x", "message": "x",
                 "systemPrompt": "EVIL_PROMPT_163"})
            self.assertEqual(status, 400)
            self.assertEqual(out.get("error"), "unexpected fields")
            # On-disk config still points to the original trusted path only.
            _directory, final_config = load_config(data)
            self.assertEqual(
                [e.get("personaPath") for e in final_config["bots"]],
                ["persona-a.txt", str(persona_b), None])

            _stop_server()
            self.assertFalse(thread.is_alive())
            self.assertNotIn("exc", errors, errors)
