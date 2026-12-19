"""Step 146: isolated memory write tools + owner-reviewed shared proposals.

All memory, proposal and conversation data is synthetic local SQLite under a
temporary directory. No real Mnemosyne data, external network or real
credential is touched.
"""
from contextlib import closing
from datetime import datetime, timezone
import http.client
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from unittest import TestCase

from collab68 import CollabStore
from fishhub_standalone138 import (
    WorkDispatch139,
    build_registry,
    check_data_dir,
    initialize_data_dir,
    load_config,
    state_paths,
)
from host_assembly135 import assemble_thread_host135
from host_auth72 import HostLogins
from identity125 import PERSON
from live_model74 import LocalAgyLoopbackServer
from memory_search66 import MemorySearchStore
from memory_write146 import (
    MemoryWriteMount146,
    memory_write_paths146,
    validate_memory_write_store146,
)
from schedules141 import ScheduleService141
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from workflow_host71 import WorkflowHost

ROOT = Path(__file__).resolve().parent
CLI = ROOT / "fishhub138.py"
WS = "home"
OWNER = "cmeow"
PRIMARY = "miki-local"
SECOND = "worker-2"
SECOND_NAME = "第二小幫手"
PASSPHRASE = "correct-horse-battery-pass"
T0 = datetime(2026, 12, 18, 3, 0, tzinfo=timezone.utc)


class FakeClock:
    def __init__(self, value):
        self.value = value

    def __call__(self):
        return self.value

    def set(self, value):
        self.value = value


class Step146Tests(TestCase):
    def setUp(self):
        self.model_calls = []
        self.tool_payloads = []
        self.tool_raw = []

    def _runner(self):
        calls = self.model_calls
        payloads = self.tool_payloads
        raw_results = self.tool_raw

        def tool_call_reply(tool, args):
            return {
                "reply": json.dumps(
                    {"type": "tool_call", "tool": tool, "args": args},
                    ensure_ascii=False),
                "model": "fake-model-high",
                "usage": {"prompt_tokens": 3, "completion_tokens": 1},
            }

        def runner(model_str, messages):
            last = messages[-1]["content"]
            calls.append({
                "model": model_str, "last": last,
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
                        raw = json.loads(payload.get("preview") or "null")
                    except Exception:
                        raw = payload.get("preview")
                    raw_results.append(raw)
                    if type(raw) is dict and type(raw.get("results")) is list:
                        parts = []
                        for item in raw["results"]:
                            parts.append("%s|%s|%s" % (
                                item.get("source"), item.get("date"),
                                item.get("text")))
                        reply = "工具結果：" + " ; ".join(parts)
                    else:
                        reply = "工具結果：" + json.dumps(
                            raw, ensure_ascii=False, sort_keys=True)
                else:
                    reply = "工具失敗：" + str(payload.get("error"))
                return {"reply": reply, "model": "fake-model-high",
                        "usage": {"prompt_tokens": 4, "completion_tokens": 2}}
            if "TOOLQ146:" in last:
                return tool_call_reply("memory_search", {
                    "query": last.split("TOOLQ146:", 1)[1].strip()})
            if "WRITE_PERSONAL_146" in last:
                return tool_call_reply("memory_update", {
                    "action": "append",
                    "text": "PRIVATE_WRITE_146：主要 bot 個人記憶"})
            if "WRITE_LOG_146" in last:
                return tool_call_reply("memory_log", {
                    "text": "DIARY_WRITE_146：主要 bot 日誌"})
            if "PROPOSE_TARGET_146" in last:
                return tool_call_reply("propose_team_memory", {
                    "kind": "decision", "name": "共用撤回目標146",
                    "detail": "FORGET_TARGET_146：之後要被撤回的共用內容",
                    "aliases": ["撤回目標146"], "key": "shared-146-forget"})
            if "PROPOSE_FORGET_TARGET_146" in last:
                return tool_call_reply("propose_team_memory", {
                    "action": "forget", "kind": "decision",
                    "name": "共用撤回目標146",
                    "detail": "撤回共用撤回目標146",
                    "key": "shared-146-forget"})
            if "PROPOSE_SHARED_146" in last:
                return tool_call_reply("propose_team_memory", {
                    "kind": "decision", "name": "共用提案146",
                    "detail": "SHARED_PENDING_146：待主人核准的共用內容",
                    "aliases": ["提案146"], "key": "shared-146-demo"})
            if "BADARGS_WRITE_146" in last:
                return tool_call_reply("memory_update", {
                    "action": "append", "text": "SHOULD_NOT_WRITE_146",
                    "workspace": "other", "botId": SECOND,
                    "path": "/not/allowed", "threadId": "thr_other"})
            if "PREF_WRITE_146" in last:
                return tool_call_reply("memory_update", {
                    "action": "prefer", "scope": "everywhere",
                    "text": "PREF_SHOULD_NOT_WRITE_146：不可直寫共用偏好"})
            if "FORGET_PERSONAL_146" in last:
                return tool_call_reply("memory_update", {
                    "action": "forget", "text": "PRIVATE_WRITE_146"})
            if "SECRET_WRITE_146" in last:
                return tool_call_reply("memory_update", {
                    "action": "append",
                    "text": "我的 token=ghp_1234567890abcdefghij"})
            if "CH_TRY_PRIVATE_UPDATE_146" in last:
                return tool_call_reply("memory_update", {
                    "action": "append",
                    "text": "SHOULD_NOT_WRITE_146_PRIVATE"})
            if "CH_TRY_PRIVATE_LOG_146" in last:
                return tool_call_reply("memory_log", {
                    "text": "SHOULD_NOT_WRITE_146_LOG"})
            if "CH_PROPOSE_146" in last:
                return tool_call_reply("propose_team_memory", {
                    "kind": "decision", "name": "跨 bot 派工共用提案146",
                    "detail": "CROSS_DISPATCH_146：派工提案內容",
                    "key": "cross-dispatch-146"})
            if "CH_PROPOSE_SCHED_146" in last:
                return tool_call_reply("propose_team_memory", {
                    "kind": "decision", "name": "排程共用提案146",
                    "detail": "CROSS_SCHED_146：排程提案內容",
                    "key": "cross-sched-146"})
            if "CH_PROPOSE_ROOM_146" in last:
                return tool_call_reply("propose_team_memory", {
                    "kind": "decision", "name": "房間共用提案146",
                    "detail": "CROSS_ROOM_146：房間提案內容",
                    "key": "cross-room-146"})
            return {"reply": "一般回覆。", "model": "fake-model-high",
                    "usage": {"prompt_tokens": 2, "completion_tokens": 1}}
        return runner

    # ---- helpers -------------------------------------------------------

    def _init_data(self, root, srv, *, memory_write=False,
                   memory_source=None):
        root.mkdir(parents=True, exist_ok=True)
        models = root / "models.json"
        models.write_text(json.dumps([{
            "id": "main", "baseUrl": srv.base_url, "model": "fake-model-high",
            "priority": 1, "tier": "standard", "keyRef": "",
        }], ensure_ascii=False), encoding="utf-8")
        data_dir = root / "data"
        initialize_data_dir(
            data_dir=data_dir, workspace=WS, owner_id=OWNER,
            owner_name="吸貓", bot_id=PRIMARY, bot_name="本地未晞",
            extra_bots=[{"id": SECOND, "name": SECOND_NAME}],
            models_path=models, passphrase=PASSPHRASE, port=0,
            memory_source=memory_source, memory_write=memory_write)
        return data_dir

    def _create_threads(self, paths):
        store = ThreadRoomStore(paths["rooms"])
        threads = {}
        for key, bot in (("a", PRIMARY), ("b", SECOND)):
            out = store.start_thread(
                workspace=WS, bot_id=bot, title="串 " + key,
                message="初始訊息 " + key, opener_kind="person",
                opened_by=OWNER, owner_kind="person", now=T0)
            threads[key] = out["threadId"]
        return threads

    def _build(self, srv, data_dir, *, clock=None, with_schedule=False,
               memory_write=True):
        directory, config = load_config(data_dir)
        paths = state_paths(directory)
        mw = memory_write_paths146(directory)
        ws = config["workspace"]
        bot_ids = [e["id"] for e in config["bots"]]
        logins = HostLogins({ws: paths["team"]})
        registry, policy = build_registry(config)
        write_kwargs = {}
        if memory_write:
            write_kwargs = {
                "memory_write": True,
                "memory_write_path": str(mw["memory"]),
                "memory_write_proposals_path": str(mw["proposals"]),
            }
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
            memory_dispatch_path=paths["dispatch"],
            memory_clock=clock,
            **write_kwargs,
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
        schedules = None
        if with_schedule:
            schedules = ScheduleService141(
                workspace=ws, owner_id=config["owner"]["id"],
                bot_ids=bot_ids, dispatch=dispatch,
                trigger_path=paths["triggers"],
                notifications_path=paths["notifications"], clock=clock)
            runtime.attach_schedule(schedules)
        runtime.start()
        dispatch.start()
        self.addCleanup(runtime.stop)
        self.addCleanup(dispatch.stop)
        if schedules is not None:
            self.addCleanup(schedules.stop)
        return {
            "root": directory.parent, "directory": directory,
            "config": config, "paths": paths, "runtime": runtime,
            "dispatch": dispatch, "schedules": schedules, "logins": logins,
            "mw": mw,
        }

    def _stop_env(self, env):
        if env.get("schedules") is not None:
            env["schedules"].stop()
        env["dispatch"].stop()
        env["runtime"].stop()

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

    def _messages(self, runtime, token, tid):
        status, page = self._call(
            runtime, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=200" % tid, token)
        self.assertEqual(status, 200, page)
        return page["messages"]

    def _send_and_wait(self, runtime, owner, tid, message, timeout=8):
        before = len(self._messages(runtime, owner, tid))
        status, sent = self._call(
            runtime, "POST",
            "/api/v1/threads/%s/messages" % tid, owner,
            {"message": message})
        self.assertEqual(status, 200, sent)
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            msgs = self._messages(runtime, owner, tid)
            last = msgs
            if len(msgs) >= before + 2:
                return msgs[-1]["message"], msgs
            time.sleep(0.03)
        self.fail("no reply: %r" % (last,))

    def _search(self, runtime, owner, tid, term):
        reply, _ = self._send_and_wait(
            runtime, owner, tid, "TOOLQ146:" + term)
        return reply, self.tool_raw[-1]

    def _wait_dispatch(self, runtime, token, did, statuses, timeout=10):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, out = self._call(
                runtime, "GET", "/api/v1/dispatches/%s" % did, token)
            if status == 200:
                last = out
                if out.get("status") in statuses:
                    return out
            time.sleep(0.04)
        self.fail("dispatch did not reach %r: %r" % (statuses, last))

    def _room_messages(self, runtime, owner, rid):
        status, page = self._call(
            runtime, "GET",
            "/api/v1/rooms/%s/messages?after=0&limit=200" % rid, owner)
        self.assertEqual(status, 200, page)
        return page["messages"]

    def _wait_room_bot_count(self, runtime, owner, rid, bot_id, count,
                             timeout=8):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            msgs = self._room_messages(runtime, owner, rid)
            last = msgs
            found = [m for m in msgs if m.get("senderKind") == "bot"
                     and m.get("senderId") == bot_id]
            if len(found) >= count:
                return found
            time.sleep(0.04)
        self.fail("room reply count did not reach %d: %r" % (count, last))

    @staticmethod
    def _text_of_calls(calls):
        parts = []
        for call in calls:
            for message in call.get("messages", []):
                content = message.get("content")
                if type(content) is str:
                    parts.append(content)
        return "\n".join(parts)

    def _memory_texts(self, data_dir, *, table="fish_mem_entries66",
                      column="text"):
        import sqlite3
        path = memory_write_paths146(data_dir)["memory"]
        with closing(sqlite3.connect(path)) as db:
            return [row[0] for row in db.execute(
                "SELECT %s FROM %s" % (column, table)).fetchall()]

    def _team_active(self, data_dir):
        import sqlite3
        path = memory_write_paths146(data_dir)["memory"]
        with closing(sqlite3.connect(path)) as db:
            return {row[0]: row[1] for row in db.execute(
                """SELECT entry_key, active FROM fish_team_mem66
                WHERE workspace=?""", (WS,)).fetchall()}

    # ---- tests ---------------------------------------------------------

    def test_default_off_config_validation_cli_and_tools(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step146off_"))
            # Default off: no config flag, no store files, no tools/routes.
            data_off = self._init_data(root / "off", srv)
            _, cfg_off = load_config(data_off)
            self.assertNotIn("memoryWrite", cfg_off)
            self.assertFalse(
                memory_write_paths146(data_off)["memory"].exists())
            checked = check_data_dir(data_off)
            self.assertFalse(checked["memorySearchEnabled"])
            self.assertFalse(checked["memoryWriteEnabled"])
            env = self._build(srv, data_off, memory_write=False)
            runtime = env["runtime"]
            self.assertIsNone(runtime.memory_mount)
            self.assertIsNone(runtime.memory_write)
            names = {t["name"] for t in runtime.runner.catalog.list_tools()}
            self.assertEqual(names, {
                "find_tool", "use_tool", "tool_result_read",
                "create_options_card"})
            owner = self._login(runtime)
            status, out = self._call(
                runtime, "GET", "/api/v1/memory-proposals", owner)
            self.assertIn(status, (403, 404), out)
            status, out = self._call(
                runtime, "POST",
                "/api/v1/memory-proposals/mp_" + "0" * 32 + "/decision",
                owner, {"decision": "approve"})
            self.assertIn(status, (403, 404, 405))
            self._stop_env(env)

            # Invalid flag/config combinations are rejected.
            with self.assertRaises(ValueError):
                initialize_data_dir(
                    data_dir=root / "bad_flag", workspace=WS,
                    owner_id=OWNER, owner_name="吸貓", bot_id=PRIMARY,
                    bot_name="本地未晞", models_path=root / "off" / "models.json",
                    passphrase=PASSPHRASE, port=0, memory_write="yes")
            source = root / "fixture_source.sqlite"
            MemorySearchStore(source).memory_update(
                workspace=WS, bot_id=PRIMARY, action="append",
                text="FIXTURE_146：唯讀來源")
            with self.assertRaises(ValueError):
                self._init_data(root / "both", srv, memory_write=True,
                                memory_source=str(source))
            tampered = root / "tampered"
            import shutil as _shutil
            _shutil.copytree(data_off, tampered)
            cfg_path = tampered / "config.json"
            bad = json.loads(cfg_path.read_text(encoding="utf-8"))
            bad["memoryWrite"] = False
            cfg_path.write_text(json.dumps(bad, ensure_ascii=False),
                                encoding="utf-8")
            with self.assertRaises(ValueError):
                check_data_dir(tampered)
            bad["memoryWrite"] = True
            cfg_path.write_text(json.dumps(bad, ensure_ascii=False),
                                encoding="utf-8")
            with self.assertRaises(ValueError):
                check_data_dir(tampered)

            # Enabled: isolated stores created, both search and write mounted.
            data_on = self._init_data(root / "on", srv, memory_write=True)
            cfg_path = data_on / "config.json"
            self.assertTrue(json.loads(cfg_path.read_text(
                encoding="utf-8")).get("memoryWrite"))
            mw = memory_write_paths146(data_on)
            self.assertTrue(mw["memory"].is_file())
            self.assertTrue(mw["proposals"].is_file())
            validate_memory_write_store146(data_on)
            checked_on = check_data_dir(data_on)
            self.assertTrue(checked_on["memorySearchEnabled"])
            self.assertTrue(checked_on["memoryWriteEnabled"])
            self.assertTrue(checked_on["memorySearchReadOnly"])
            self.assertNotIn(str(mw["memory"]), json.dumps(
                checked_on, ensure_ascii=False))
            env_on = self._build(srv, data_on)
            rt = env_on["runtime"]
            self.assertIsNotNone(rt.memory_mount)
            self.assertIsInstance(rt.memory_write, MemoryWriteMount146)
            specs = {t["name"]: t for t in rt.runner.catalog.list_tools()}
            self.assertTrue({"memory_search", "session_search", "memory_update",
                             "memory_log", "propose_team_memory"} <= set(specs))
            for name in ("memory_update", "memory_log", "propose_team_memory",
                         "memory_search", "session_search"):
                self.assertFalse(specs[name]["requiresApproval"])
            for name in ("memory_update", "memory_log", "propose_team_memory"):
                params = specs[name]["parameters"]
                for forbidden in ("workspace", "botId", "bot_id", "path",
                                  "memoryPath", "source", "proposalId"):
                    self.assertNotIn(forbidden, params)
            self.assertNotIn(str(mw["memory"]), json.dumps(
                rt.runner.catalog.list_tools(), ensure_ascii=False))
            self._stop_env(env_on)

            # CLI init --memory-write (offline) + check flags, no paths output.
            cli_root = root / "cli"
            env_vars = dict(__import__("os").environ)
            env_vars["PYTHONUTF8"] = "1"
            proc = subprocess.run(
                [sys.executable, "-B", str(CLI), "init",
                 "--data-dir", str(cli_root / "data"), "--workspace", WS,
                 "--owner-id", OWNER, "--owner-name", "吸貓",
                 "--bot-id", PRIMARY, "--bot-name", "本地未晞",
                 "--port", "0", "--memory-write"],
                input=(PASSPHRASE + "\n") * 2, text=True,
                encoding="utf-8", errors="replace",
                capture_output=True, cwd=str(ROOT), env=env_vars, timeout=30)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            init_out = json.loads(proc.stdout.strip().splitlines()[-1])
            self.assertTrue(init_out["memoryWriteEnabled"])
            self.assertTrue(init_out["memorySearchEnabled"])
            checked_cli = subprocess.run(
                [sys.executable, "-B", str(CLI), "check",
                 "--data-dir", str(cli_root / "data")],
                text=True, encoding="utf-8", errors="replace",
                capture_output=True, cwd=str(ROOT), env=env_vars, timeout=30)
            self.assertEqual(checked_cli.returncode, 0, checked_cli.stderr)
            cli_check = json.loads(
                checked_cli.stdout.strip().splitlines()[-1])
            self.assertTrue(cli_check["memoryWriteEnabled"])
            self.assertTrue(cli_check["memorySearchEnabled"])
            # check legitimately reports the data directory under cli_root
            # (JSON-escaped on Windows). Verify that field exactly, then reject
            # cli_root in every other field and any extra stdout line.
            self.assertEqual(
                Path(cli_check["dataDir"]).resolve(),
                (cli_root / "data").resolve())
            cli_rest = {k: v for k, v in cli_check.items() if k != "dataDir"}
            checked_text = "\n".join(
                checked_cli.stdout.strip().splitlines()[:-1]
                + [json.dumps(cli_rest, ensure_ascii=False)])
            for leaked_path in (
                    str(cli_root),
                    json.dumps(str(cli_root), ensure_ascii=False)[1:-1]):
                self.assertNotIn(leaked_path, checked_text)

    def test_private_write_proposal_review_isolation_restart_and_forget(self):
        clock = FakeClock(T0)
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step146a_"))
            data_dir = self._init_data(root, srv, memory_write=True)
            mw = memory_write_paths146(data_dir)
            # Seed one valid owner/shared about_me preference directly to prove
            # bot tools cannot overwrite/forget it.
            seed = MemorySearchStore(mw["memory"], clock=clock)
            seed.memory_update(
                workspace=WS, bot_id=PRIMARY, action="prefer",
                scope="everywhere",
                text="SHARED_PREF_PROTECTED_146：既有共用偏好")
            paths = state_paths(data_dir)
            threads = self._create_threads(paths)
            env = self._build(srv, data_dir, clock=clock)
            runtime = env["runtime"]
            owner = self._login(runtime)
            second_token = env["logins"].issue(WS, SECOND)
            primary_token = env["logins"].issue(WS, PRIMARY)
            self.assertTrue(second_token and primary_token)

            # Personal memory + diary write only to the caller's own private store.
            reply, _ = self._send_and_wait(
                runtime, owner, threads["a"], "WRITE_PERSONAL_146")
            self.assertIn("工具結果", reply)
            raw = self.tool_raw[-1]
            self.assertEqual(raw["botId"], PRIMARY)
            self.assertEqual(raw["action"], "append")
            self.assertEqual(raw["entry"]["botId"], PRIMARY)
            self.assertIn("PRIVATE_WRITE_146", raw["entry"]["text"])
            reply, raw = self._search(runtime, owner, threads["a"],
                                      "PRIVATE_WRITE_146")
            self.assertIn("PRIVATE_WRITE_146", reply)
            reply_b, raw_b = self._search(runtime, owner, threads["b"],
                                          "PRIVATE_WRITE_146")
            self.assertNotIn("PRIVATE_WRITE_146", reply_b)
            self.assertEqual(raw_b["results"], [])
            # Own shared-pref seed still visible.
            reply_b2, raw_b2 = self._search(
                runtime, owner, threads["b"], "SHARED_PREF_PROTECTED_146")
            self.assertIn("SHARED_PREF_PROTECTED_146", reply_b2)

            reply, _ = self._send_and_wait(
                runtime, owner, threads["a"], "WRITE_LOG_146")
            self.assertIn("工具結果", reply)
            self.assertIn("DIARY_WRITE_146",
                          self.tool_raw[-1]["text"])
            reply_log, raw_log = self._search(
                runtime, owner, threads["a"], "DIARY_WRITE_146")
            self.assertIn("memory_log|2026-12-18|", reply_log)
            self.assertIn("DIARY_WRITE_146", reply_log)
            reply_log_b, raw_log_b = self._search(
                runtime, owner, threads["b"], "DIARY_WRITE_146")
            self.assertNotIn("DIARY_WRITE_146", reply_log_b)
            self.assertEqual(raw_log_b["results"], [])

            # Model cannot pass workspace/bot/path/thread identity.
            reply_bad, _ = self._send_and_wait(
                runtime, owner, threads["a"], "BADARGS_WRITE_146")
            self.assertIn("工具失敗", reply_bad)
            self.assertIn("invalid memory_update args", reply_bad)
            self.assertFalse(any(
                "SHOULD_NOT_WRITE_146" in text
                for text in self._memory_texts(data_dir)))
            # Direct 'prefer' would write shared about_me -> denied.
            reply_pref, _ = self._send_and_wait(
                runtime, owner, threads["a"], "PREF_WRITE_146")
            self.assertIn("工具失敗", reply_pref)
            self.assertIn("shared memory requires owner approval", reply_pref)
            self.assertFalse(any(
                "PREF_SHOULD_NOT_WRITE_146" in text
                for text in self._memory_texts(data_dir)))
            # Secret-like text is rejected by existing memory secret checks.
            reply_secret, _ = self._send_and_wait(
                runtime, owner, threads["a"], "SECRET_WRITE_146")
            self.assertNotIn("ghp_1234567890abcdefghij", reply_secret)
            self.assertFalse(any(
                "ghp_1234567890abcdefghij" in text
                for text in self._memory_texts(data_dir)))

            # Shared proposal: pending only, not searchable, minimal receipt.
            reply_p, _ = self._send_and_wait(
                runtime, owner, threads["a"], "PROPOSE_SHARED_146")
            self.assertIn("工具結果", reply_p)
            self.assertNotIn("SHARED_PENDING_146", reply_p)
            receipt = self.tool_raw[-1]
            self.assertEqual(receipt["status"], "pending")
            self.assertEqual(receipt["action"], "save")
            self.assertEqual(receipt["kind"], "decision")
            self.assertFalse(receipt["deduped"])
            pid = receipt["proposalId"]
            self.assertRegex(pid, r"^mp_[0-9a-f]{32}$")
            reply_s, raw_s = self._search(
                runtime, owner, threads["a"], "SHARED_PENDING_146")
            self.assertNotIn("SHARED_PENDING_146", reply_s)
            self.assertEqual(raw_s["results"], [])
            # Card is owner-only, full detail only on the owner review surface.
            status, cards = self._call(
                runtime, "GET", "/api/v1/memory-proposals?status=pending",
                owner)
            self.assertEqual(status, 200, cards)
            self.assertEqual(cards["count"], 1)
            self.assertEqual(cards["pendingCount"], 1)
            card = cards["proposals"][0]
            self.assertEqual(card["proposalId"], pid)
            self.assertEqual(card["cardType"], "memory_proposal")
            self.assertEqual(card["proposerBotId"], PRIMARY)
            self.assertEqual(card["status"], "pending")
            self.assertEqual(card["detail"],
                             "SHARED_PENDING_146：待主人核准的共用內容")
            self.assertEqual(card["aliases"], ["提案146"])
            self.assertEqual(card["key"], "shared-146-demo")
            self.assertEqual(card["originMode"], "private")
            self.assertNotIn(str(data_dir), json.dumps(
                cards, ensure_ascii=False))
            status, one = self._call(
                runtime, "GET", "/api/v1/memory-proposals/" + pid, owner)
            self.assertEqual(status, 200, one)
            self.assertEqual(one["proposal"]["detail"], card["detail"])
            # Bot credentials and a different person cannot read or decide.
            for token, kind in ((second_token, "bot"), (primary_token, "bot")):
                status, denied = self._call(
                    runtime, "GET", "/api/v1/memory-proposals", token)
                self.assertEqual(status, 403, (kind, denied))
                self.assertNotIn("SHARED_PENDING_146", json.dumps(
                    denied, ensure_ascii=False))
                status, denied = self._call(
                    runtime, "GET", "/api/v1/memory-proposals/" + pid, token)
                self.assertEqual(status, 403, denied)
                self.assertNotIn("SHARED_PENDING_146", json.dumps(
                    denied, ensure_ascii=False))
                status, denied = self._call(
                    runtime, "POST",
                    "/api/v1/memory-proposals/%s/decision" % pid, token,
                    {"decision": "approve"})
                self.assertEqual(status, 403, denied)
                self.assertNotIn("SHARED_PENDING_146", json.dumps(
                    denied, ensure_ascii=False))
            with self.assertRaises(PermissionError):
                runtime.memory_write.list_proposals(
                    workspace="other", principal_kind=PERSON,
                    person_id=OWNER, is_owner=True)
            with self.assertRaises(PermissionError):
                runtime.memory_write.list_proposals(
                    workspace=WS, principal_kind=PERSON,
                    person_id="other-person", is_owner=True)
            with self.assertRaises(PermissionError):
                runtime.memory_write.list_proposals(
                    workspace=WS, principal_kind="bot",
                    person_id=PRIMARY, is_owner=False)
            # Unrelated bot search/model input never sees pending content.
            before_second = len(self.model_calls)
            reply_b_pending, raw_b_pending = self._search(
                runtime, owner, threads["b"], "SHARED_PENDING_146")
            self.assertEqual(raw_b_pending["results"], [])
            second_inputs = self._text_of_calls(
                self.model_calls[before_second:])
            self.assertNotIn("待主人核准的共用內容", second_inputs)
            self.assertNotIn(pid, second_inputs)

            # Resend pending proposal: same id, deduped, no duplicate card.
            reply_p2, _ = self._send_and_wait(
                runtime, owner, threads["a"], "PROPOSE_SHARED_146")
            receipt2 = self.tool_raw[-1]
            self.assertEqual(receipt2["proposalId"], pid)
            self.assertTrue(receipt2["deduped"])
            self.assertEqual(receipt2["status"], "pending")
            status, cards2 = self._call(
                runtime, "GET", "/api/v1/memory-proposals?status=all", owner)
            self.assertEqual(cards2["count"], 1)
            self.assertEqual(cards2["pendingCount"], 1)

            # Restart while pending: pending card persists; resend dedupes.
            self._stop_env(env)
            env2 = self._build(srv, data_dir, clock=clock)
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            status, cards3 = self._call(
                runtime2, "GET", "/api/v1/memory-proposals?status=pending",
                owner2)
            self.assertEqual(status, 200, cards3)
            self.assertEqual(cards3["count"], 1)
            self.assertEqual(cards3["pendingCount"], 1)
            self.assertEqual(cards3["proposals"][0]["proposalId"], pid)
            self.assertEqual(cards3["proposals"][0]["detail"], card["detail"])
            reply_p3, _ = self._send_and_wait(
                runtime2, owner2, threads["a"], "PROPOSE_SHARED_146")
            receipt3 = self.tool_raw[-1]
            self.assertEqual(receipt3["proposalId"], pid)
            self.assertTrue(receipt3["deduped"])
            status, cards4 = self._call(
                runtime2, "GET", "/api/v1/memory-proposals?status=all",
                owner2)
            self.assertEqual(cards4["count"], 1)
            # Before approval still not searchable.
            reply_s2, raw_s2 = self._search(
                runtime2, owner2, threads["a"], "SHARED_PENDING_146")
            self.assertEqual(raw_s2["results"], [])

            # Owner approves -> applied through MemorySearchStore, now searchable
            # by both bots, once, with source/date.
            status, decided = self._call(
                runtime2, "POST",
                "/api/v1/memory-proposals/%s/decision" % pid, owner2,
                {"decision": "approve", "note": "主人核准146"})
            self.assertEqual(status, 200, decided)
            self.assertTrue(decided["ok"])
            self.assertEqual(decided["proposal"]["status"], "approved")
            self.assertEqual(decided["proposal"]["decidedBy"], OWNER)
            self.assertEqual(decided["proposal"]["decisionNote"], "主人核准146")
            self.assertTrue(decided["proposal"]["appliedRevisionId"])
            self.assertEqual(
                self._team_active(data_dir).get("shared-146-demo"), 1)
            for tid in (threads["a"], threads["b"]):
                reply_after, raw_after = self._search(
                    runtime2, owner2, tid, "SHARED_PENDING_146")
                self.assertIn("SHARED_PENDING_146", reply_after)
                self.assertIn("team_memory|2026-12-18|", reply_after)
                self.assertTrue(any(
                    item.get("source") == "team_memory"
                    and "SHARED_PENDING_146" in item.get("text", "")
                    for item in raw_after["results"]))
            # Duplicate approve/reject conflicts; approved resend dedupes.
            for decision in ("approve", "reject"):
                status, conflict = self._call(
                    runtime2, "POST",
                    "/api/v1/memory-proposals/%s/decision" % pid, owner2,
                    {"decision": decision})
                self.assertEqual(status, 409, conflict)
            reply_approved_resend, _ = self._send_and_wait(
                runtime2, owner2, threads["a"], "PROPOSE_SHARED_146")
            receipt_resend = self.tool_raw[-1]
            self.assertEqual(receipt_resend["proposalId"], pid)
            self.assertTrue(receipt_resend["deduped"])
            self.assertEqual(receipt_resend["status"], "approved")
            status, cards5 = self._call(
                runtime2, "GET", "/api/v1/memory-proposals?status=all",
                owner2)
            self.assertEqual(cards5["count"], 1)

            # Restart after approval: card + search state persist.
            self._stop_env(env2)
            env3 = self._build(srv, data_dir, clock=clock)
            runtime3 = env3["runtime"]
            owner3 = self._login(runtime3)
            reply_persist, raw_persist = self._search(
                runtime3, owner3, threads["a"], "SHARED_PENDING_146")
            self.assertIn("SHARED_PENDING_146", reply_persist)
            status, cards6 = self._call(
                runtime3, "GET", "/api/v1/memory-proposals?status=approved",
                owner3)
            self.assertEqual(status, 200)
            self.assertEqual(cards6["count"], 1)
            self.assertEqual(cards6["proposals"][0]["proposalId"], pid)

            # Owner can withdraw an approved shared memory -> disappears from
            # search for both bots; proposal records withdrawal revision.
            status, withdrawn = self._call(
                runtime3, "POST",
                "/api/v1/memory-proposals/%s/decision" % pid, owner3,
                {"decision": "withdraw", "note": "主人撤回146"})
            self.assertEqual(status, 200, withdrawn)
            self.assertEqual(withdrawn["proposal"]["status"], "withdrawn")
            self.assertTrue(withdrawn["proposal"]["withdrawalRevisionId"])
            self.assertEqual(
                self._team_active(data_dir).get("shared-146-demo"), 0)
            for tid in (threads["a"], threads["b"]):
                reply_gone, raw_gone = self._search(
                    runtime3, owner3, tid, "SHARED_PENDING_146")
                self.assertNotIn("SHARED_PENDING_146", reply_gone)
                self.assertEqual(raw_gone["results"], [])
            status, conflict = self._call(
                runtime3, "POST",
                "/api/v1/memory-proposals/%s/decision" % pid, owner3,
                {"decision": "withdraw"})
            self.assertEqual(status, 409, conflict)

            # Re-propose after withdrawal -> new pending id; owner reject makes
            # no shared change; re-propose again -> owner can withdraw pending.
            self._send_and_wait(runtime3, owner3, threads["a"],
                                "PROPOSE_SHARED_146")
            pid_reject = self.tool_raw[-1]["proposalId"]
            self.assertNotEqual(pid_reject, pid)
            self.assertFalse(self.tool_raw[-1]["deduped"])
            status, rejected = self._call(
                runtime3, "POST",
                "/api/v1/memory-proposals/%s/decision" % pid_reject, owner3,
                {"decision": "reject", "note": "主人拒絕146"})
            self.assertEqual(status, 200, rejected)
            self.assertEqual(rejected["proposal"]["status"], "rejected")
            self.assertNotIn(
                "SHARED_PENDING_146",
                self._search(runtime3, owner3, threads["a"],
                             "SHARED_PENDING_146")[0])
            self._send_and_wait(runtime3, owner3, threads["a"],
                                "PROPOSE_SHARED_146")
            pid_withdraw = self.tool_raw[-1]["proposalId"]
            status, wd = self._call(
                runtime3, "POST",
                "/api/v1/memory-proposals/%s/decision" % pid_withdraw, owner3,
                {"decision": "withdraw"})
            self.assertEqual(status, 200, wd)
            self.assertEqual(wd["proposal"]["status"], "withdrawn")
            # Unknown/malformed proposal ids fail closed.
            status, missing = self._call(
                runtime3, "POST",
                "/api/v1/memory-proposals/mp_%s/decision" % ("f" * 32),
                owner3, {"decision": "approve"})
            self.assertEqual(status, 404, missing)
            status, malformed = self._call(
                runtime3, "GET", "/api/v1/memory-proposals/not-a-proposal",
                owner3)
            self.assertEqual(status, 400, malformed)
            status, badbody = self._call(
                runtime3, "POST",
                "/api/v1/memory-proposals/%s/decision" % pid, owner3,
                {"decision": "approve", "workspace": "other"})
            self.assertEqual(status, 400, badbody)

            # Approved save then bot forget proposal: still searchable until
            # owner approval, gone after approval.
            self._send_and_wait(runtime3, owner3, threads["a"],
                                "PROPOSE_TARGET_146")
            pid_target = self.tool_raw[-1]["proposalId"]
            status, ok_target = self._call(
                runtime3, "POST",
                "/api/v1/memory-proposals/%s/decision" % pid_target, owner3,
                {"decision": "approve"})
            self.assertEqual(status, 200, ok_target)
            self.assertIn("FORGET_TARGET_146", self._search(
                runtime3, owner3, threads["a"], "FORGET_TARGET_146")[0])
            self._send_and_wait(runtime3, owner3, threads["a"],
                                "PROPOSE_FORGET_TARGET_146")
            forget_receipt = self.tool_raw[-1]
            self.assertEqual(forget_receipt["action"], "forget")
            self.assertEqual(forget_receipt["status"], "pending")
            self.assertIn("FORGET_TARGET_146", self._search(
                runtime3, owner3, threads["a"], "FORGET_TARGET_146")[1]
                .get("results", [{}])[0].get("text", ""))
            status, forget_ok = self._call(
                runtime3, "POST",
                "/api/v1/memory-proposals/%s/decision"
                % forget_receipt["proposalId"], owner3,
                {"decision": "approve"})
            self.assertEqual(status, 200, forget_ok)
            self.assertEqual(forget_ok["proposal"]["status"], "approved")
            self.assertEqual(forget_ok["proposal"]["action"], "forget")
            for tid in (threads["a"], threads["b"]):
                reply_f, raw_f = self._search(
                    runtime3, owner3, tid, "FORGET_TARGET_146")
                self.assertNotIn("FORGET_TARGET_146", reply_f)
                self.assertEqual(raw_f["results"], [])

            # Personal forget never touches shared about_me preference; blocked
            # prefer also never wrote shared preference.
            reply_pf, _ = self._send_and_wait(
                runtime3, owner3, threads["a"], "FORGET_PERSONAL_146")
            self.assertIn("工具結果", reply_pf)
            self.assertEqual(self.tool_raw[-1]["removedAboutMeCount"], 0)
            self.assertNotIn("PRIVATE_WRITE_146", self._search(
                runtime3, owner3, threads["a"], "PRIVATE_WRITE_146")[0])
            pref_reply, raw_pref = self._search(
                runtime3, owner3, threads["b"], "SHARED_PREF_PROTECTED_146")
            self.assertIn("SHARED_PREF_PROTECTED_146", pref_reply)
            self.assertTrue(any(
                item.get("source") == "about_me"
                for item in raw_pref["results"]))
            self.assertNotIn("PREF_SHOULD_NOT_WRITE_146", self._search(
                runtime3, owner3, threads["b"], "PREF_SHOULD_NOT_WRITE_146")[0])

    def test_room_dispatch_schedule_only_propose_shared_no_leak(self):
        clock = FakeClock(T0)
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step146b_"))
            data_dir = self._init_data(root, srv, memory_write=True)
            paths = state_paths(data_dir)
            threads = self._create_threads(paths)
            env = self._build(srv, data_dir, clock=clock, with_schedule=True)
            runtime = env["runtime"]
            owner = self._login(runtime)
            second_token = env["logins"].issue(WS, SECOND)

            # Seed a private marker for PRIMARY in its private thread.
            self._send_and_wait(runtime, owner, threads["a"],
                                "WRITE_PERSONAL_146")
            self.assertIn("PRIVATE_WRITE_146", self._send_and_wait(
                runtime, owner, threads["a"], "TOOLQ146:PRIVATE_WRITE_146")[0])

            # 1) Cross-bot dispatch (SECOND) may not write private memory/log.
            status, d1 = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "threadId": threads["a"],
                 "title": "146 派工私寫", "message": "CH_TRY_PRIVATE_UPDATE_146",
                 "dedupKey": "146-dispatch-private-update"})
            self.assertEqual(status, 200, d1)
            done1 = self._wait_dispatch(runtime, owner, d1["dispatchId"],
                                        ("completed",))
            self.assertIn("工具失敗", done1["reply"])
            self.assertIn("memory write denied", done1["reply"])
            self.assertIn("PRIVATE_WRITE_146", self._search(
                runtime, owner, threads["a"], "PRIVATE_WRITE_146")[0])

            status, d2 = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "threadId": threads["a"],
                 "title": "146 派工日誌", "message": "CH_TRY_PRIVATE_LOG_146",
                 "dedupKey": "146-dispatch-private-log"})
            self.assertEqual(status, 200, d2)
            done2 = self._wait_dispatch(runtime, owner, d2["dispatchId"],
                                        ("completed",))
            self.assertIn("工具失敗", done2["reply"])
            self.assertIn("memory write denied", done2["reply"])
            self.assertFalse(any(
                "SHOULD_NOT_WRITE_146" in text
                for text in self._memory_texts(data_dir)))
            self.assertFalse(any(
                "SHOULD_NOT_WRITE_146" in text
                for text in self._memory_texts(
                    data_dir, table="fish_mem_logs66")))

            # 2) Cross-bot dispatch may propose shared; pending not visible to
            # SECOND search, minimal receipt does not echo detail.
            status, d3 = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "threadId": threads["a"],
                 "title": "146 派工共用提案", "message": "CH_PROPOSE_146",
                 "dedupKey": "146-dispatch-propose"})
            self.assertEqual(status, 200, d3)
            done3 = self._wait_dispatch(runtime, owner, d3["dispatchId"],
                                        ("completed",))
            self.assertIn("工具結果", done3["reply"])
            self.assertNotIn("CROSS_DISPATCH_146", done3["reply"])
            receipt3 = self.tool_raw[-1]
            self.assertEqual(receipt3["status"], "pending")
            self.assertNotIn("detail", receipt3)
            pid_dispatch = receipt3["proposalId"]
            status, cards = self._call(
                runtime, "GET", "/api/v1/memory-proposals?status=pending",
                owner)
            self.assertEqual(status, 200, cards)
            card = [c for c in cards["proposals"]
                    if c["proposalId"] == pid_dispatch][0]
            self.assertEqual(card["proposerBotId"], SECOND)
            self.assertEqual(card["originMode"], "shared")
            self.assertEqual(card["detail"], "CROSS_DISPATCH_146：派工提案內容")
            self.assertNotIn("CROSS_DISPATCH_146", done3["reply"])
            cross_before = len(self.model_calls)
            reply_pri, raw_pri = self._search(
                runtime, owner, threads["a"], "CROSS_DISPATCH_146")
            self.assertEqual(raw_pri["results"], [])
            pri_inputs = self._text_of_calls(
                self.model_calls[cross_before:])
            self.assertNotIn("派工提案內容", pri_inputs)
            self.assertNotIn("跨 bot 派工共用提案146", pri_inputs)
            reply_sec, raw_sec = self._search(
                runtime, owner, threads["b"], "CROSS_DISPATCH_146")
            self.assertEqual(raw_sec["results"], [])
            status, bot_cards = self._call(
                runtime, "GET", "/api/v1/memory-proposals", second_token)
            self.assertEqual(status, 403, bot_cards)
            self.assertNotIn("CROSS_DISPATCH_146", json.dumps(
                bot_cards, ensure_ascii=False))
            status, decided = self._call(
                runtime, "POST",
                "/api/v1/memory-proposals/%s/decision" % pid_dispatch, owner,
                {"decision": "approve"})
            self.assertEqual(status, 200, decided)
            reply_sec2, raw_sec2 = self._search(
                runtime, owner, threads["b"], "CROSS_DISPATCH_146")
            self.assertIn("CROSS_DISPATCH_146", reply_sec2)
            self.assertIn("team_memory|", reply_sec2)
            # Notifications (including dispatch results) do not carry card.
            status, notes = self._call(
                runtime, "GET", "/api/v1/notifications", owner)
            self.assertEqual(status, 200, notes)
            self.assertNotIn("CROSS_DISPATCH_146", json.dumps(
                notes, ensure_ascii=False))

            # 3) Schedule/work context: private write denied, proposal allowed.
            clock.set(datetime(2026, 12, 18, 6, 0, tzinfo=timezone.utc))
            status, sched_priv = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                {"botId": PRIMARY, "threadId": threads["a"],
                 "name": "146 排程私寫禁止",
                 "message": "CH_TRY_PRIVATE_UPDATE_146",
                 "schedule": {"type": "once",
                              "at": "2026-12-18T06:01:00Z"}})
            self.assertEqual(status, 200, sched_priv)
            clock.set(datetime(2026, 12, 18, 6, 1, tzinfo=timezone.utc))
            self.assertEqual(len(env["schedules"].tick()), 1)
            status, listed = self._call(
                runtime, "GET", "/api/v1/dispatches?status=all", owner)
            sched_items = [d for d in listed["dispatches"]
                           if (d.get("dedupKey") or "").startswith("schedule141:")]
            self.assertEqual(len(sched_items), 1)
            sched_done = self._wait_dispatch(
                runtime, owner, sched_items[0]["dispatchId"], ("completed",))
            self.assertIn("工具失敗", sched_done["reply"])
            self.assertIn("memory write denied", sched_done["reply"])
            self.assertFalse(any(
                "SHOULD_NOT_WRITE_146" in text
                for text in self._memory_texts(data_dir)))
            # Single-line log denial too.
            clock.set(datetime(2026, 12, 18, 6, 2, tzinfo=timezone.utc))
            status, sched_prop = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                {"botId": PRIMARY, "threadId": threads["a"],
                 "name": "146 排程共用提案",
                 "message": "CH_PROPOSE_SCHED_146",
                 "schedule": {"type": "once",
                              "at": "2026-12-18T06:03:00Z"}})
            self.assertEqual(status, 200, sched_prop)
            clock.set(datetime(2026, 12, 18, 6, 3, tzinfo=timezone.utc))
            self.assertEqual(len(env["schedules"].tick()), 1)
            status, listed2 = self._call(
                runtime, "GET", "/api/v1/dispatches?status=all", owner)
            sched_items2 = [d for d in listed2["dispatches"]
                            if (d.get("dedupKey") or "").startswith("schedule141:")]
            self.assertEqual(len(sched_items2), 2)
            newer = sorted(sched_items2,
                           key=lambda d: d.get("createdAt", ""))[-1]
            sched_done2 = self._wait_dispatch(
                runtime, owner, newer["dispatchId"], ("completed",))
            self.assertIn("工具結果", sched_done2["reply"])
            self.assertNotIn("CROSS_SCHED_146", sched_done2["reply"])
            receipt_s = self.tool_raw[-1]
            self.assertEqual(receipt_s["status"], "pending")
            pid_sched = receipt_s["proposalId"]
            status, cards_s = self._call(
                runtime, "GET", "/api/v1/memory-proposals?status=pending",
                owner)
            card_s = [c for c in cards_s["proposals"]
                      if c["proposalId"] == pid_sched][0]
            self.assertEqual(card_s["originMode"], "shared")
            self.assertEqual(card_s["proposerBotId"], PRIMARY)
            self.assertEqual(card_s["detail"], "CROSS_SCHED_146：排程提案內容")
            status, ok_s = self._call(
                runtime, "POST",
                "/api/v1/memory-proposals/%s/decision" % pid_sched, owner,
                {"decision": "approve"})
            self.assertEqual(status, 200, ok_s)
            reply_sch, raw_sch = self._search(
                runtime, owner, threads["a"], "CROSS_SCHED_146")
            self.assertIn("CROSS_SCHED_146", reply_sch)
            self.assertIn("team_memory|", reply_sch)

            # 4) Room context: private write/log denied, shared proposal allowed
            # with card owner-only and not echoed into room/notifications.
            rid = runtime.store.manage_room(
                workspace=WS, bot_id=PRIMARY, action="create",
                name="記憶寫入房146", member_bot_ids=[PRIMARY, SECOND],
                is_chief=True)["roomId"]
            self.assertTrue(rid)
            status, posted = self._call(
                runtime, "POST", "/api/v1/rooms/%s/messages" % rid, owner,
                {"message": "CH_TRY_PRIVATE_UPDATE_146",
                 "mentionIds": [PRIMARY]})
            self.assertEqual(status, 200, posted)
            found1 = self._wait_room_bot_count(
                runtime, owner, rid, PRIMARY, 1)
            self.assertIn("工具失敗", found1[-1]["message"])
            self.assertIn("memory write denied", found1[-1]["message"])
            status, posted2 = self._call(
                runtime, "POST", "/api/v1/rooms/%s/messages" % rid, owner,
                {"message": "CH_TRY_PRIVATE_LOG_146",
                 "mentionIds": [PRIMARY]})
            self.assertEqual(status, 200, posted2)
            found2 = self._wait_room_bot_count(
                runtime, owner, rid, PRIMARY, 2)
            self.assertIn("工具失敗", found2[-1]["message"])
            self.assertIn("memory write denied", found2[-1]["message"])
            self.assertFalse(any(
                "SHOULD_NOT_WRITE_146" in text
                for text in self._memory_texts(data_dir)))
            status, posted3 = self._call(
                runtime, "POST", "/api/v1/rooms/%s/messages" % rid, owner,
                {"message": "CH_PROPOSE_ROOM_146",
                 "mentionIds": [PRIMARY]})
            self.assertEqual(status, 200, posted3)
            found3 = self._wait_room_bot_count(
                runtime, owner, rid, PRIMARY, 3)
            room_reply = found3[-1]["message"]
            self.assertIn("工具結果", room_reply)
            self.assertNotIn("CROSS_ROOM_146", room_reply)
            receipt_room = self.tool_raw[-1]
            self.assertEqual(receipt_room["status"], "pending")
            pid_room = receipt_room["proposalId"]
            status, cards_r = self._call(
                runtime, "GET", "/api/v1/memory-proposals?status=pending",
                owner)
            card_r = [c for c in cards_r["proposals"]
                      if c["proposalId"] == pid_room][0]
            self.assertEqual(card_r["originMode"], "shared")
            self.assertEqual(card_r["proposerBotId"], PRIMARY)
            self.assertEqual(card_r["detail"], "CROSS_ROOM_146：房間提案內容")
            room_msgs_json = json.dumps(
                self._room_messages(runtime, owner, rid), ensure_ascii=False)
            self.assertNotIn("CROSS_ROOM_146", room_msgs_json)
            status, notes_r = self._call(
                runtime, "GET", "/api/v1/notifications", owner)
            self.assertNotIn("CROSS_ROOM_146", json.dumps(
                notes_r, ensure_ascii=False))
            status, ok_r = self._call(
                runtime, "POST",
                "/api/v1/memory-proposals/%s/decision" % pid_room, owner,
                {"decision": "approve"})
            self.assertEqual(status, 200, ok_r)
            reply_r, raw_r = self._search(
                runtime, owner, threads["b"], "CROSS_ROOM_146")
            self.assertIn("CROSS_ROOM_146", reply_r)
            self.assertIn("team_memory|", reply_r)


if __name__ == "__main__":
    import unittest
    unittest.main()
