"""Step 142: isolated read-only memory source, policy-enforced memory tools.

All memory data is synthetic local SQLite under a temp directory. No real
Mnemosyne data, external network, or real credentials are touched.
"""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import hashlib
import http.client
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from unittest import TestCase

from collab68 import CollabStore
from conversation_turn128 import run_conversation_turn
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
from live_model74 import LocalAgyLoopbackServer
from memory_host142 import (
    MemoryMount142,
    ReadOnlyMemoryStore142,
    validate_readonly_memory_source142,
)
from memory_search66 import MemorySearchStore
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


class Step142Tests(TestCase):
    def setUp(self):
        self.model_calls = []
        self.tool_payloads = []
        self.tool_raw = []

    # ---- fake model that actually invokes the memory tool ----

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
                    if type(raw) is dict and type(raw.get("results")) is list:
                        parts = []
                        for item in raw["results"]:
                            parts.append("%s|%s|%s" % (
                                item.get("source"), item.get("date"),
                                item.get("text")))
                        reply = "工具結果：" + " ; ".join(parts)
                    else:
                        reply = "工具回傳無法解析"
                else:
                    reply = "工具失敗：" + str(payload.get("error"))
                return {"reply": reply, "model": "fake-model-high",
                        "usage": {"prompt_tokens": 4, "completion_tokens": 2}}
            if "TOOLQ:" in last:
                query = last.split("TOOLQ:", 1)[1].strip()
                if query.startswith("BADARGS"):
                    args = {
                        "query": "142", "scope": "team",
                        "thread_id": "thr_other", "workspace": "other",
                        "path": "/not/allowed",
                    }
                    return tool_call_reply("memory_search", args)
                if query.startswith("ALIAS:"):
                    return tool_call_reply(
                        "session_search", {"query": query[len("ALIAS:"):]})
                return tool_call_reply("memory_search", {"query": query})
            if last.startswith("[APPROVED_TOOL_RESULT]"):
                all_text = "\n".join(
                    m.get("content", "") for m in messages
                    if type(m) is dict and type(m.get("content")) is str)
                if "SCHED_APPROVAL_142" in all_text:
                    return tool_call_reply("memory_search", {"query": "142"})
                if "PRIVATE_APPROVAL_142" in all_text:
                    return tool_call_reply(
                        "memory_search", {"query": "PRIMARY_PERSONAL_142"})
            if "PRIVATE_APPROVAL_142" in last or "SCHED_APPROVAL_142" in last:
                return tool_call_reply("create_options_card", {
                    "title": "142 審批後檢索",
                    "options": ["核准", "拒絕"],
                })
            return {"reply": "一般回覆。", "model": "fake-model-high",
                    "usage": {"prompt_tokens": 2, "completion_tokens": 1}}
        return runner

    # ---- isolated data/env helpers ----

    def _init_data(self, root, srv, *, memory_source=None):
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
            memory_source=memory_source)
        return data_dir

    def _create_threads(self, paths):
        store = ThreadRoomStore(paths["rooms"])
        threads = {}
        for key, bot in (("a", PRIMARY), ("a2", PRIMARY), ("b", SECOND)):
            out = store.start_thread(
                workspace=WS, bot_id=bot, title="串 " + key,
                message="初始訊息 " + key, opener_kind="person",
                opened_by=OWNER, owner_kind="person", now=T0)
            threads[key] = out["threadId"]
        return threads

    def _make_source(self, path, threads):
        store = MemorySearchStore(path, clock=FakeClock(T0))
        store.memory_update(
            workspace=WS, bot_id=PRIMARY, action="append",
            text="PRIMARY_PERSONAL_142：白龍自己的紅茶筆記")
        store.memory_update(
            workspace=WS, bot_id=SECOND, action="append",
            text="SECOND_PERSONAL_142：第二小幫手的祕密咖啡")
        store.memory_update(
            workspace=WS, bot_id=PRIMARY, action="prefer",
            scope="everywhere",
            text="SHARED_PREF_142：全家核准共用的烏龍茶偏好")
        store.propose_team_memory(
            workspace=WS, bot_id=PRIMARY, kind="decision",
            name="共用決策142",
            detail="SHARED_TEAM_142：全家通過每週五一起整理",
            aliases=["共用142"], key="shared-approved-142")
        store.propose_team_memory(
            workspace=WS, bot_id=PRIMARY, kind="decision",
            name="已移除共用", detail="TEAM_REMOVED_142：已移除不該出現",
            key="shared-removed-142")
        store.propose_team_memory(
            workspace=WS, bot_id=PRIMARY, action="forget", kind="decision",
            name="已移除共用", detail="已移除", key="shared-removed-142")
        store.record_conversation_message(
            workspace=WS, thread_id=threads["a"], owner_bot_id=PRIMARY,
            text="THREAD_A_SECRET_142：A 目前串的私聊內文",
            sender=OWNER, channel_kind="direct")
        store.record_conversation_message(
            workspace=WS, thread_id=threads["a2"], owner_bot_id=PRIMARY,
            text="THREAD_A2_SECRET_142：A 另一串不應跨串",
            sender=OWNER, channel_kind="direct")
        store.record_conversation_message(
            workspace=WS, thread_id=threads["b"], owner_bot_id=SECOND,
            text="THREAD_B_SECRET_142：B 的私聊內文",
            sender=OWNER, channel_kind="direct")
        store.record_conversation_message(
            workspace=WS, thread_id="room-thread-142", owner_bot_id=PRIMARY,
            text="ROOM_PUBLIC_142：房間公開內文",
            sender=PRIMARY, channel_kind="room",
            member_bot_ids=[PRIMARY, SECOND], is_public=True, title="公開房")
        store.record_conversation_message(
            workspace=WS, thread_id="room-thread-142b",
            owner_bot_id=PRIMARY,
            text="ROOM_PRIVATE_142：房間非公開內文",
            sender=PRIMARY, channel_kind="room",
            member_bot_ids=[PRIMARY], is_public=False, title="私房")
        return path

    def _hash(self, path):
        return hashlib.sha256(Path(path).read_bytes()).hexdigest()

    def _build(self, srv, data_dir, *, memory_source=None, clock=None,
               with_schedule=False):
        directory, config = load_config(data_dir)
        paths = state_paths(directory)
        ws = config["workspace"]
        bot_ids = [e["id"] for e in config["bots"]]
        logins = HostLogins({ws: paths["team"]})
        registry, policy = build_registry(config)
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
            memory_source=memory_source,
            memory_dispatch_path=paths["dispatch"],
            memory_clock=clock,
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
        }

    def _setup(self, srv, *, clock=None, memory_source=None, with_schedule=False):
        root = Path(tempfile.mkdtemp(prefix="step142_"))
        data_dir = self._init_data(root, srv, memory_source=memory_source)
        paths = state_paths(data_dir)
        threads = self._create_threads(paths)
        source = root / "fake_memory_source.sqlite"
        self._make_source(source, threads)
        env = self._build(
            srv, data_dir, memory_source=memory_source or str(source),
            clock=clock, with_schedule=with_schedule)
        env["threads"] = threads
        env["source"] = source
        return env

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
            runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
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

    def _wait_dispatch(self, runtime, token, did, statuses, timeout=10):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, out = self._call(
                runtime, "GET", "/api/v1/dispatches/%s" % did, token)
            if status == 200:
                last = out
                if out["status"] in statuses:
                    return out
            time.sleep(0.04)
        self.fail("dispatch did not reach %r: %r" % (statuses, last))

    def _wait_approval(self, runtime, token, timeout=8):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, out = self._call(
                runtime, "GET", "/api/v1/approvals?status=pending", token)
            if status == 200:
                last = out
                if out.get("approvals"):
                    return out["approvals"][0]
            time.sleep(0.03)
        self.fail("approval did not become pending: %r" % (last,))

    def _wait_thread_count(self, runtime, token, tid, count, timeout=8):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = self._messages(runtime, token, tid)
            if len(last) >= count:
                return last
            time.sleep(0.03)
        self.fail("thread did not reach %d messages: %r" % (count, last))

    @staticmethod
    def _messages_text(calls):
        parts = []
        for call in calls:
            for message in call.get("messages", []):
                content = message.get("content")
                if type(content) is str:
                    parts.append(content)
        return "\n".join(parts)

    # ---- tests ----

    def test_two_bot_private_tool_retrieval_isolation_and_restart(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._setup(srv)
            runtime = env["runtime"]
            source = env["source"]
            threads = env["threads"]
            before_hash = self._hash(source)
            self.assertIsNotNone(runtime.memory_mount)
            names = [t["name"] for t in runtime.runner.catalog.list_tools()]
            self.assertIn("memory_search", names)
            self.assertIn("session_search", names)
            for spec in runtime.runner.catalog.list_tools():
                if spec["name"] in ("memory_search", "session_search"):
                    self.assertFalse(spec["requiresApproval"])
                    self.assertNotIn("scope", spec["parameters"])
            self.assertNotIn(str(source), json.dumps(
                runtime.runner.catalog.list_tools(), ensure_ascii=False))
            owner = self._login(runtime)

            # PRIMARY private thread: self + current thread + approved shared.
            reply, _ = self._send_and_wait(
                runtime, owner, threads["a"], "TOOLQ:142")
            for marker in ("PRIMARY_PERSONAL_142", "SHARED_PREF_142",
                           "SHARED_TEAM_142", "THREAD_A_SECRET_142"):
                self.assertIn(marker, reply)
            for marker in ("SECOND_PERSONAL_142", "THREAD_A2_SECRET_142",
                           "THREAD_B_SECRET_142", "ROOM_PUBLIC_142",
                           "ROOM_PRIVATE_142", "TEAM_REMOVED_142"):
                self.assertNotIn(marker, reply)
            self.assertIn("memory|2026-12-18|", reply)
            self.assertIn("team_memory|2026-12-18|", reply)
            self.assertIn("about_me|2026-12-18|", reply)
            raw = self.tool_raw[-1]
            self.assertEqual(raw["policy"], "private")
            self.assertEqual(raw["botId"], PRIMARY)
            self.assertNotIn(str(source), json.dumps(raw, ensure_ascii=False))
            for item in raw["results"]:
                self.assertIn("source", item)
                self.assertEqual(item["date"], "2026-12-18")
            raw_sources = {item["source"] for item in raw["results"]}
            self.assertIn("conversation", raw_sources)

            # SECOND private thread: own + shared, never PRIMARY's.
            reply_b, _ = self._send_and_wait(
                runtime, owner, threads["b"], "TOOLQ:142")
            for marker in ("SECOND_PERSONAL_142", "SHARED_PREF_142",
                           "SHARED_TEAM_142", "THREAD_B_SECRET_142"):
                self.assertIn(marker, reply_b)
            for marker in ("PRIMARY_PERSONAL_142", "THREAD_A_SECRET_142",
                           "THREAD_A2_SECRET_142", "ROOM_PUBLIC_142"):
                self.assertNotIn(marker, reply_b)
            self.assertEqual(self.tool_raw[-1]["policy"], "private")
            self.assertEqual(self.tool_raw[-1]["botId"], SECOND)

            # Model cannot change identity/scope/thread/path or pass extras.
            reply_bad, msgs = self._send_and_wait(
                runtime, owner, threads["a"], "TOOLQ:BADARGS")
            self.assertIn("工具失敗", reply_bad)
            self.assertIn("invalid search args", reply_bad)
            for marker in ("PRIMARY_PERSONAL_142", "SECOND_PERSONAL_142",
                           "SHARED_TEAM_142", "THREAD_B_SECRET_142"):
                self.assertNotIn(marker, reply_bad)
            self.assertNotIn(str(source), reply_bad)
            payload = self.tool_payloads[-1]
            self.assertFalse(payload["ok"])
            self.assertNotIn(str(source), json.dumps(payload, ensure_ascii=False))

            # Alias session_search behaves identically.
            reply_alias, _ = self._send_and_wait(
                runtime, owner, threads["a"], "TOOLQ:ALIAS:SHARED_TEAM_142")
            self.assertIn("SHARED_TEAM_142", reply_alias)
            self.assertIn("team_memory|2026-12-18|", reply_alias)

            # HTTP cannot select source/workspace/scope or invoke a search route.
            status, out = self._call(
                runtime, "POST",
                "/api/v1/threads/%s/messages" % threads["a"], owner,
                {"message": "x", "workspace": "other", "memorySource": "x"})
            self.assertEqual(status, 400)
            self.assertEqual(out.get("error"), "unexpected fields")
            status, out = self._call(
                runtime, "GET", "/api/v1/memory/search?query=142", owner)
            self.assertIn(status, (403, 404))
            self.assertNotIn("PRIMARY_PERSONAL_142", json.dumps(out,
                             ensure_ascii=False))
            status, out = self._call(
                runtime, "POST", "/api/v1/memory/search", owner,
                {"query": "142", "botId": SECOND, "scope": "all"})
            self.assertIn(status, (403, 404, 405))
            self.assertNotIn("SECOND_PERSONAL_142", json.dumps(out,
                             ensure_ascii=False))

            # Restart: source re-opens read-only; previous data still works.
            env["dispatch"].stop()
            runtime.stop()
            env2 = self._build(srv, env["directory"],
                               memory_source=str(source))
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            reply2, _ = self._send_and_wait(
                runtime2, owner2, threads["a"], "TOOLQ:PRIMARY_PERSONAL_142")
            self.assertIn("PRIMARY_PERSONAL_142", reply2)
            self.assertNotIn("SECOND_PERSONAL_142", reply2)
            self.assertEqual(self._hash(source), before_hash)
            # Read-only store rejects all writes; file unchanged.
            ro = runtime2.memory_mount._store
            self.assertIsInstance(ro, ReadOnlyMemoryStore142)
            with self.assertRaises(PermissionError):
                ro.memory_update(workspace=WS, bot_id=PRIMARY,
                                 action="append", text="不可寫入")
            with self.assertRaises(PermissionError):
                ro.propose_team_memory(workspace=WS, bot_id=PRIMARY,
                                       kind="decision", name="x", detail="y")
            self.assertEqual(self._hash(source), before_hash)

    def test_cross_bot_dispatch_schedule_and_room_only_shared_no_leak(self):
        clock = FakeClock(T0)
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._setup(srv, clock=clock, with_schedule=True)
            runtime = env["runtime"]
            owner = self._login(runtime)
            threads = env["threads"]
            source = env["source"]
            before_hash = self._hash(source)

            # Seed the private thread with a private memory tool retrieval.
            reply_private, _ = self._send_and_wait(
                runtime, owner, threads["a"], "TOOLQ:142")
            self.assertIn("PRIMARY_PERSONAL_142", reply_private)

            # Cross-bot dispatch: isolated work thread (SECOND) sees shared only.
            dispatch_start = len(self.model_calls)
            status, created = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "threadId": threads["a"],
                 "title": "記憶工具跨 bot", "message": "TOOLQ:142",
                 "dedupKey": "mem-dispatch-142"})
            self.assertEqual(status, 200, created)
            done = self._wait_dispatch(
                runtime, owner, created["dispatchId"], ("completed",))
            reply = done["reply"]
            for marker in ("SHARED_PREF_142", "SHARED_TEAM_142"):
                self.assertIn(marker, reply)
            for marker in ("PRIMARY_PERSONAL_142", "SECOND_PERSONAL_142",
                           "THREAD_A_SECRET_142", "THREAD_B_SECRET_142",
                           "ROOM_PUBLIC_142", "TEAM_REMOVED_142"):
                self.assertNotIn(marker, reply)
            self.assertIn("team_memory|2026-12-18|", reply)
            raw = self.tool_raw[-1]
            self.assertEqual(raw["policy"], "shared")
            self.assertEqual(raw["botId"], SECOND)
            self.assertEqual(
                {item["source"] for item in raw["results"]},
                {"team_memory", "about_me"})
            self.assertEqual(done["sourceDeliveryStatus"], "delivered")
            dispatch_inputs = self._messages_text(
                self.model_calls[dispatch_start:])
            self.assertNotIn("PRIMARY_PERSONAL_142", dispatch_inputs)
            self.assertNotIn("THREAD_A_SECRET_142", dispatch_inputs)

            # Schedule same-bot turn in PRIMARY private thread: schedule policy
            # is shared-only and must not expose PRIMARY self/current-thread data.
            clock.set(datetime(2026, 12, 18, 6, 0, tzinfo=timezone.utc))
            status, sched = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                {"botId": PRIMARY, "threadId": threads["a"],
                 "name": "排程記憶工具", "message": "TOOLQ:142",
                 "schedule": {"type": "once",
                              "at": "2026-12-18T06:01:00Z"}})
            self.assertEqual(status, 200, sched)
            sched_start = len(self.model_calls)
            clock.set(datetime(2026, 12, 18, 6, 1, tzinfo=timezone.utc))
            self.assertEqual(len(env["schedules"].tick()), 1)
            status, listed = self._call(
                runtime, "GET", "/api/v1/dispatches?status=all", owner)
            sched_items = [d for d in listed["dispatches"]
                           if (d.get("dedupKey") or "").startswith("schedule141:")]
            self.assertEqual(len(sched_items), 1)
            sched_done = self._wait_dispatch(
                runtime, owner, sched_items[0]["dispatchId"], ("completed",))
            env["schedules"].tick()
            reply_sched = sched_done["reply"]
            self.assertIn("SHARED_TEAM_142", reply_sched)
            self.assertIn("SHARED_PREF_142", reply_sched)
            for marker in ("PRIMARY_PERSONAL_142", "THREAD_A_SECRET_142",
                           "SECOND_PERSONAL_142", "ROOM_PUBLIC_142"):
                self.assertNotIn(marker, reply_sched)
            self.assertEqual(self.tool_raw[-1]["policy"], "shared")
            sched_inputs = self._messages_text(self.model_calls[sched_start:])
            self.assertNotIn("PRIMARY_PERSONAL_142", sched_inputs)
            self.assertNotIn("THREAD_A_SECRET_142", sched_inputs)
            status, notes = self._call(
                runtime, "GET", "/api/v1/notifications", owner)
            self.assertEqual(status, 200)
            result_notes = [n for n in notes["notifications"]
                            if n["kind"] == "result" and
                            n["payload"].get("dispatchId") == sched_done["dispatchId"]]
            self.assertEqual(len(result_notes), 1)
            self.assertIn("SHARED_TEAM_142", result_notes[0]["body"])
            for marker in ("PRIMARY_PERSONAL_142", "THREAD_A_SECRET_142",
                           "SECOND_PERSONAL_142", "ROOM_PUBLIC_142",
                           "ROOM_PRIVATE_142"):
                self.assertNotIn(marker, result_notes[0]["body"])
                self.assertNotIn(marker, json.dumps(notes, ensure_ascii=False))

            # Same-bot manual dispatch in the private thread is also shared-only
            # and starts from an isolated model context.
            same_start = len(self.model_calls)
            status, same = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": PRIMARY, "threadId": threads["a"],
                 "title": "同 bot 派工記憶", "message": "TOOLQ:142",
                 "dedupKey": "mem-same-bot-dispatch-142"})
            self.assertEqual(status, 200, same)
            same_done = self._wait_dispatch(
                runtime, owner, same["dispatchId"], ("completed",))
            self.assertIn("SHARED_TEAM_142", same_done["reply"])
            for marker in ("PRIMARY_PERSONAL_142", "THREAD_A_SECRET_142",
                           "SECOND_PERSONAL_142"):
                self.assertNotIn(marker, same_done["reply"])
            self.assertEqual(self.tool_raw[-1]["policy"], "shared")
            same_inputs = self._messages_text(self.model_calls[same_start:])
            self.assertNotIn("PRIMARY_PERSONAL_142", same_inputs)
            self.assertNotIn("THREAD_A_SECRET_142", same_inputs)

            # Room context: shared only (room personal/private never returned).
            room = runtime.store.manage_room(
                workspace=WS, bot_id=PRIMARY, action="create",
                name="記憶測試房", member_bot_ids=[PRIMARY, SECOND],
                is_chief=True)
            rid = room.get("roomId")
            self.assertTrue(rid)
            runtime.store.post_to_room(
                workspace=WS, bot_id=OWNER, room_id=rid, message="TOOLQ:142",
                sender_kind="person", sender_is_owner=True)
            room_result = run_conversation_turn(
                runtime.runner, runtime.store, workspace=WS, bot_id=PRIMARY,
                model_fn=runtime.model, room_id=rid, owner_id=OWNER,
                owner_name="吸貓")
            self.assertEqual(room_result["status"], "completed")
            reply_room = room_result["reply"]
            self.assertIn("SHARED_TEAM_142", reply_room)
            self.assertIn("SHARED_PREF_142", reply_room)
            for marker in ("PRIMARY_PERSONAL_142", "SECOND_PERSONAL_142",
                           "THREAD_A_SECRET_142", "ROOM_PUBLIC_142",
                           "ROOM_PRIVATE_142"):
                self.assertNotIn(marker, reply_room)
            self.assertEqual(self.tool_raw[-1]["policy"], "shared")

            # Tool error path and notifications must not leak content/path.
            reply_err, _ = self._send_and_wait(
                runtime, owner, threads["a"], "TOOLQ:BADARGS")
            self.assertIn("工具失敗", reply_err)
            for marker in ("PRIMARY_PERSONAL_142", "SECOND_PERSONAL_142",
                           "SHARED_TEAM_142", "ROOM_PUBLIC_142"):
                self.assertNotIn(marker, reply_err)
            self.assertNotIn(str(source), reply_err)
            self.assertNotIn(str(source), json.dumps(
                self.tool_payloads[-1], ensure_ascii=False))
            self.assertEqual(self._hash(source), before_hash)

    def test_approval_resume_memory_retrieval_private_and_schedule_isolated(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            # 1) Private chat approval resume: memory retrieval works afterward.
            env = self._setup(srv)
            runtime = env["runtime"]
            owner = self._login(runtime)
            thread_a = env["threads"]["a"]
            status, _ = self._call(
                runtime, "POST",
                "/api/v1/threads/%s/messages" % thread_a, owner,
                {"message": "PRIVATE_APPROVAL_142"})
            self.assertEqual(status, 200)
            approval = self._wait_approval(runtime, owner)
            aid = approval["approvalId"]
            self.assertEqual(approval["threadId"], thread_a)
            status, decided = self._call(
                runtime, "POST", "/api/v1/approvals/%s/decision" % aid,
                owner, {"decision": "approved", "selectedOption": "核准"})
            self.assertEqual(status, 200, decided)
            self.assertEqual(decided["result"]["status"], "completed")
            self.assertIn("PRIMARY_PERSONAL_142",
                          decided["result"]["reply"])
            self.assertEqual(self.tool_raw[-1]["policy"], "private")
            self.assertNotIn("SECOND_PERSONAL_142",
                             decided["result"]["reply"])
            status, usage_ap = self._call(
                runtime, "GET", "/api/v1/threads/%s/usage" % thread_a, owner)
            self.assertEqual(status, 200)
            self.assertGreaterEqual(len(usage_ap["usage"]["calls"]), 1)

            # 2) Same-bot scheduled approval in a private thread: private
            # history never enters the schedule model input before or after
            # approval, including restart while paused; memory stays shared.
            clock = FakeClock(datetime(2026, 12, 18, 6, 0, tzinfo=timezone.utc))
            env2 = self._setup(
                srv, clock=clock, with_schedule=True)
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            thread_s = env2["threads"]["a"]
            source = env2["source"]
            private_reply, _ = self._send_and_wait(
                runtime2, owner2, thread_s, "TOOLQ:142")
            self.assertIn("PRIMARY_PERSONAL_142", private_reply)
            status, sched = self._call(
                runtime2, "POST", "/api/v1/schedules", owner2,
                {"botId": PRIMARY, "threadId": thread_s,
                 "name": "審批後記憶排程",
                 "message": "SCHED_APPROVAL_142",
                 "schedule": {"type": "once",
                              "at": "2026-12-18T06:01:00Z"}})
            self.assertEqual(status, 200, sched)
            schedule_calls_start = len(self.model_calls)
            clock.set(datetime(2026, 12, 18, 6, 1, tzinfo=timezone.utc))
            self.assertEqual(len(env2["schedules"].tick()), 1)
            approval2 = self._wait_approval(runtime2, owner2)
            aid2 = approval2["approvalId"]
            self.assertEqual(approval2["threadId"], thread_s)
            env2["schedules"].tick()
            status, listed = self._call(
                runtime2, "GET", "/api/v1/dispatches?status=all", owner2)
            sched_items = [d for d in listed["dispatches"]
                           if (d.get("dedupKey") or "").startswith("schedule141:")]
            self.assertEqual(len(sched_items), 1)
            did_s = sched_items[0]["dispatchId"]
            paused = self._wait_dispatch(
                runtime2, owner2, did_s, ("paused",))
            self.assertEqual(paused["dispatch"]["approvalId"], aid2)
            # Restart while paused in the same private thread.
            env2["dispatch"].stop()
            runtime2.stop()
            env3 = self._build(
                srv, env2["directory"], memory_source=str(source),
                clock=clock, with_schedule=True)
            runtime3 = env3["runtime"]
            owner3 = self._login(runtime3)
            env3["schedules"].tick()
            status, pending3 = self._call(
                runtime3, "GET", "/api/v1/approvals?status=pending", owner3)
            self.assertEqual(status, 200)
            self.assertEqual(len(pending3["approvals"]), 1)
            self.assertEqual(pending3["approvals"][0]["approvalId"], aid2)
            status, decided2 = self._call(
                runtime3, "POST", "/api/v1/approvals/%s/decision" % aid2,
                owner3, {"decision": "approved", "selectedOption": "核准"})
            self.assertEqual(status, 200, decided2)
            self.assertEqual(decided2["result"]["status"], "completed")
            self.assertIn("SHARED_TEAM_142", decided2["result"]["reply"])
            self.assertIn("SHARED_PREF_142", decided2["result"]["reply"])
            for marker in ("PRIMARY_PERSONAL_142", "THREAD_A_SECRET_142",
                           "SECOND_PERSONAL_142"):
                self.assertNotIn(marker, decided2["result"]["reply"])
            done_s = self._wait_dispatch(
                runtime3, owner3, did_s, ("completed",))
            self.assertIn("SHARED_TEAM_142", done_s["reply"])
            self.assertNotIn("PRIMARY_PERSONAL_142", done_s["reply"])
            env3["schedules"].tick()
            sched_inputs = self._messages_text(
                self.model_calls[schedule_calls_start:])
            for marker in ("PRIMARY_PERSONAL_142", "THREAD_A_SECRET_142"):
                self.assertNotIn(marker, sched_inputs)
            self.assertEqual(self.tool_raw[-1]["policy"], "shared")
            status, notes3 = self._call(
                runtime3, "GET", "/api/v1/notifications", owner3)
            self.assertEqual(status, 200)
            for marker in ("PRIMARY_PERSONAL_142", "THREAD_A_SECRET_142",
                           "SECOND_PERSONAL_142"):
                self.assertNotIn(marker, json.dumps(notes3, ensure_ascii=False))
            # Private follow-up after the restricted schedule remains normal:
            # model history is restored and private memory retrieval works.
            calls_before_followup = len(self.model_calls)
            followup, _ = self._send_and_wait(
                runtime3, owner3, thread_s, "TOOLQ:PRIMARY_PERSONAL_142")
            self.assertIn("PRIMARY_PERSONAL_142", followup)
            self.assertEqual(self.tool_raw[-1]["policy"], "private")
            followup_first = self.model_calls[calls_before_followup]
            self.assertGreater(len(followup_first["messages"]), 2)
            self.assertTrue(any(
                "初始訊息 a" in str(m.get("content"))
                for m in followup_first["messages"]),
                "private history was not restored after restricted schedule")
            # Restart readback: no re-fire / re-run / duplicate.
            calls_final = len(self.model_calls)
            env3["dispatch"].stop()
            runtime3.stop()
            env4 = self._build(
                srv, env3["directory"], memory_source=str(source),
                clock=clock, with_schedule=True)
            runtime4 = env4["runtime"]
            owner4 = self._login(runtime4)
            env4["schedules"].tick()
            self.assertEqual(len(self.model_calls), calls_final)
            status, once_after = self._call(
                runtime4, "GET", "/api/v1/schedules/%s"
                % sched["scheduleId"], owner4)
            self.assertEqual(status, 200)
            self.assertFalse(once_after["enabled"])
            self.assertIsNone(once_after["nextRunAt"])
            status, readback = self._call(
                runtime4, "GET", "/api/v1/dispatches/%s" % did_s, owner4)
            self.assertEqual(status, 200)
            self.assertEqual(readback["status"], "completed")

    def test_optional_mount_config_cli_readonly_validation_and_unmounted(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step142cfg_"))
            # Build a source fixture with dummy conversation thread ids.
            source = root / "source.sqlite"
            before = self._make_source(source, {
                "a": "thread-a-static", "a2": "thread-a2-static",
                "b": "thread-b-static"})
            source_hash = self._hash(source)
            # Default off: config has no memorySource and catalog has no tool.
            data_off = self._init_data(root / "off", srv)
            _, cfg_off = load_config(data_off)
            self.assertNotIn("memorySource", cfg_off)
            checked_off = check_data_dir(data_off)
            self.assertFalse(checked_off["memorySearchEnabled"])
            # Invalid/missing source is rejected before creating data dir.
            for bad in (root / "missing.sqlite", root, "file:source.sqlite",
                        ":memory:", "http://example.invalid/source"):
                with self.assertRaises(ValueError):
                    self._init_data(root / ("bad_" + str(time.monotonic_ns())),
                                    srv, memory_source=str(bad))
            bad_db = root / "bad_schema.sqlite"
            import sqlite3
            with closing(sqlite3.connect(bad_db)) as db:
                db.execute("CREATE TABLE unrelated(x)")
                db.commit()
            with self.assertRaises(ValueError):
                self._init_data(root / "bad_schema_dir", srv,
                                memory_source=bad_db)

            # Config mount via CLI init --memory-source; read-only validated.
            cli_data = root / "cli_mount"
            models = root / "models.json"
            models.write_text(json.dumps([{
                "id": "main", "baseUrl": srv.base_url,
                "model": "fake-model-high", "priority": 1,
                "tier": "standard", "keyRef": "",
            }], ensure_ascii=False), encoding="utf-8")
            env = dict(__import__("os").environ)
            env["PYTHONUTF8"] = "1"
            proc = subprocess.run(
                [sys.executable, "-B", str(CLI), "init",
                 "--data-dir", str(cli_data), "--workspace", WS,
                 "--owner-id", OWNER, "--owner-name", "吸貓",
                 "--bot-id", PRIMARY, "--bot-name", "本地未晞",
                 "--extra-bot", SECOND + "=" + SECOND_NAME,
                 "--models", str(models), "--port", "0",
                 "--memory-source", str(source)],
                input=(PASSPHRASE + "\n") * 2, text=True,
                encoding="utf-8", errors="replace",
                capture_output=True, cwd=str(ROOT), env=env, timeout=30)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            out = json.loads(proc.stdout.strip().splitlines()[-1])
            self.assertTrue(out["memorySearchEnabled"])
            checked = check_data_dir(cli_data)
            self.assertTrue(checked["memorySearchEnabled"])
            self.assertTrue(checked["memorySearchReadOnly"])
            self.assertNotIn(str(source), json.dumps(checked, ensure_ascii=False))
            self.assertEqual(self._hash(source), source_hash)
            _, cfg = load_config(cli_data)
            self.assertEqual(cfg["memorySource"]["path"], str(source.resolve()))

            # Build host with source override (default no config source) and
            # verify unmounted env has no memory tools and tool calls fail safely.
            root_off = Path(tempfile.mkdtemp(prefix="step142unmounted_"))
            data_dir_off = self._init_data(root_off, srv)
            env_off = self._build(srv, data_dir_off)
            runtime_off = env_off["runtime"]
            names = [t["name"] for t in runtime_off.runner.catalog.list_tools()]
            self.assertEqual(
                set(names),
                {"find_tool", "use_tool", "tool_result_read",
                 "create_options_card"})
            self.assertIsNone(runtime_off.memory_mount)
            owner_off = self._login(runtime_off)
            threads_off = self._create_threads(state_paths(data_dir_off))
            reply, _ = self._send_and_wait(
                runtime_off, owner_off, threads_off["a"], "TOOLQ:142")
            self.assertIn("工具失敗", reply)
            self.assertIn("unknown tool", reply)
            for marker in ("PRIMARY_PERSONAL_142", "SHARED_TEAM_142"):
                self.assertNotIn(marker, reply)
            self.assertEqual(self._hash(source), source_hash)

            # Tampered config pointing to missing source fails closed.
            cfg_path = cli_data / "config.json"
            tampered = json.loads(cfg_path.read_text(encoding="utf-8"))
            tampered["memorySource"]["path"] = str(root / "gone.sqlite")
            cfg_path.write_text(json.dumps(tampered), encoding="utf-8")
            with self.assertRaises(ValueError):
                check_data_dir(cli_data)


if __name__ == "__main__":
    import unittest
    unittest.main()
