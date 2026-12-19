"""Step 143: standalone host room replies (explicit owner mentions only)."""
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import http.client
import json
from pathlib import Path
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
from live_model74 import LocalAgyLoopbackServer
from memory_search66 import MemorySearchStore
from schedules141 import ScheduleService141
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from usage_ledger63 import UsageLedger
from owner_approval137 import OwnerApproval137
from workflow_host71 import WorkflowHost

WS = "home"
OWNER = "cmeow"
PRIMARY = "miki-local"
SECOND = "worker-2"
SECOND_NAME = "第二小幫手"
PASSPHRASE = "correct-horse-battery-pass"


class FakeClock:
    def __init__(self, value):
        self.value = value

    def __call__(self):
        return self.value


class Step143Tests(TestCase):
    def setUp(self):
        self.model_calls = []
        self.tool_payloads = []
        self.tool_raw = []

    @staticmethod
    def _long_reply(bot):
        prefix = "LONG143|%s|繁體中文長回覆\n\t```code-143```\n" % bot
        suffix = "\nEND143|%s" % bot
        fill_len = 32000 - len(prefix) - len(suffix)
        fill = ("ABCDEFGHIJ0123456789" * (fill_len // 20 + 1))[:fill_len]
        return prefix + fill + suffix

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
                    parts = []
                    if type(raw) is dict:
                        for item in raw.get("results", []):
                            parts.append("%s|%s|%s" % (
                                item.get("source"), item.get("date"),
                                item.get("text")))
                    reply = "工具結果：" + " ; ".join(parts)
                else:
                    reply = "工具失敗：" + str(payload.get("error"))
                return {"reply": reply, "model": "fake-model-high",
                        "usage": {"prompt_tokens": 4, "completion_tokens": 2}}
            if last.startswith("[HUMAN_DECISION]"):
                return {"reply": "已拒絕，未執行。", "model": "fake-model-high",
                        "usage": {"prompt_tokens": 2, "completion_tokens": 1}}
            if last.startswith("[APPROVED_TOOL_RESULT]"):
                all_text = "\n".join(
                    m.get("content", "") for m in messages
                    if type(m) is dict and type(m.get("content")) is str)
                if "ROOM_APPROVAL_143" in all_text:
                    return tool_call_reply(
                        "memory_search", {"query": "SHARED_TEAM_143"})
            if "LONG_REPLY_143" in last:
                bot = (SECOND if ("你是 bot:" + SECOND) in system
                       else PRIMARY)
                return {"reply": self._long_reply(bot),
                        "model": "fake-model-high",
                        "usage": {"prompt_tokens": 5, "completion_tokens": 3}}
            if "ROOM_APPROVAL_143" in last or "ROOM_DENY_143" in last:
                return tool_call_reply("create_options_card", {
                    "title": "房間審批",
                    "options": ["核准", "拒絕"],
                })
            if "TOOLQ:" in last:
                query = last.split("TOOLQ:", 1)[1].strip()
                return tool_call_reply("memory_search", {"query": query})
            return {"reply": "一般回覆。", "model": "fake-model-high",
                    "usage": {"prompt_tokens": 2, "completion_tokens": 1}}
        return runner

    def _make_source(self, root):
        path = root / "fake_memory_source143.sqlite"
        store = MemorySearchStore(
            path, clock=FakeClock(datetime(2026, 12, 18, 3, 0,
                                          tzinfo=timezone.utc)))
        store.memory_update(
            workspace=WS, bot_id=PRIMARY, action="append",
            text="PRIMARY_PERSONAL_143：主要 bot 私密筆記")
        store.memory_update(
            workspace=WS, bot_id=SECOND, action="append",
            text="SECOND_PERSONAL_143：第二 bot 私密筆記")
        store.memory_update(
            workspace=WS, bot_id=PRIMARY, action="prefer",
            scope="everywhere", text="SHARED_PREF_143：全家共用偏好")
        store.propose_team_memory(
            workspace=WS, bot_id=PRIMARY, kind="decision",
            name="共用決策143",
            detail="SHARED_TEAM_143：核准共用的房間可讀資料",
            key="shared-approved-143")
        return path

    def _build(self, srv, root, *, memory_source=None):
        root.mkdir(parents=True, exist_ok=True)
        data_dir = root / "data"
        models = root / "models.json"
        if not models.exists():
            models.write_text(json.dumps([{
                "id": "main", "baseUrl": srv.base_url,
                "model": "fake-model-high", "priority": 1,
                "tier": "standard", "keyRef": "",
            }], ensure_ascii=False), encoding="utf-8")
        if memory_source is None:
            source = root / "fake_memory_source143.sqlite"
            if not source.exists():
                source = self._make_source(root)
        else:
            source = memory_source
        if not (data_dir / "config.json").exists():
            initialize_data_dir(
                data_dir=data_dir, workspace=WS, owner_id=OWNER,
                owner_name="吸貓", bot_id=PRIMARY, bot_name="本地未晞",
                extra_bots=[{"id": SECOND, "name": SECOND_NAME}],
                models_path=models, passphrase=PASSPHRASE, port=0,
                memory_source=str(source))
        directory, config = load_config(data_dir)
        paths = state_paths(directory)
        ws = config["workspace"]
        bot_ids = [e["id"] for e in config["bots"]]
        logins = HostLogins({ws: paths["team"]})
        registry, _policy = build_registry(config)
        source_path = config.get("memorySource", {}).get("path", str(source))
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
            memory_source=source_path,
            memory_dispatch_path=paths["dispatch"],
            room_reply=True,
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
            notifications_path=paths["notifications"])
        runtime.attach_schedule(schedules)
        runtime.start()
        dispatch.start()
        self.addCleanup(runtime.stop)
        self.addCleanup(dispatch.stop)
        self.addCleanup(schedules.stop)
        return {
            "root": root, "directory": directory, "config": config,
            "paths": paths, "runtime": runtime, "dispatch": dispatch,
            "schedules": schedules, "logins": logins, "source": source_path,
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

    def _room_messages(self, runtime, token, rid):
        status, out = self._call(
            runtime, "GET",
            "/api/v1/rooms/%s/messages?after=0&limit=200" % rid, token)
        self.assertEqual(status, 200, out)
        return out["messages"]

    def _wait_room(self, runtime, token, rid, predicate, timeout=8):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = self._room_messages(runtime, token, rid)
            if predicate(last):
                return last
            time.sleep(0.03)
        self.fail("room messages condition not reached: %r" % (last,))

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
        self.fail("approval not pending: %r" % (last,))

    def _notifications(self, runtime, token):
        status, out = self._call(
            runtime, "GET", "/api/v1/notifications?limit=500", token)
        self.assertEqual(status, 200, out)
        return out["notifications"]

    @staticmethod
    def _text_of_calls(calls):
        parts = []
        for call in calls:
            for m in call.get("messages", []):
                if type(m.get("content")) is str:
                    parts.append(m["content"])
        return "\n".join(parts)

    def _create_room(self, runtime, members):
        return runtime.store.manage_room(
            workspace=WS, bot_id=PRIMARY, action="create",
            name="房間143", member_bot_ids=members, is_chief=True)["roomId"]

    def test_owner_mention_room_reply_memory_room_context_and_anti_bot_loop(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step143a_"))
            env = self._build(srv, root)
            runtime = env["runtime"]
            owner = self._login(runtime)
            rid = self._create_room(runtime, [PRIMARY, SECOND])
            # Seed private thread history with a private marker and a private
            # memory retrieval so room input can be checked for isolation.
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": PRIMARY, "title": "私人串",
                 "message": "PRIVATE_THREAD_MARKER_143"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                status, page = self._call(
                    runtime, "GET",
                    "/api/v1/threads/%s/messages?after=0&limit=50" % tid,
                    owner)
                if status == 200 and len(page["messages"]) >= 2:
                    break
                time.sleep(0.03)
            status, sent = self._call(
                runtime, "POST", "/api/v1/rooms/%s/messages" % rid, owner,
                {"message": "ROOM_PRIOR_MARKER_143"})
            self.assertEqual(status, 200, sent)
            self.assertEqual(len(runtime.room_worker.list_jobs()), 0)
            status, mention_no_bot = self._call(
                runtime, "POST", "/api/v1/rooms/%s/messages" % rid, owner,
                {"message": "@第二小幫手 只有文字不算點名"})
            self.assertEqual(status, 200, mention_no_bot)
            self.assertEqual(len(runtime.room_worker.list_jobs()), 0)

            room_start = len(self.model_calls)
            status, mentioned = self._call(
                runtime, "POST", "/api/v1/rooms/%s/messages" % rid, owner,
                {"message": "TOOLQ:143", "mentionIds": [PRIMARY]})
            self.assertEqual(status, 200, mentioned)
            msgs = self._wait_room(
                runtime, owner, rid,
                lambda items: any(m.get("senderKind") == "bot"
                                  and m.get("senderId") == PRIMARY
                                  for m in items))
            self.assertTrue(runtime.room_worker.wait_idle(5.0))
            replies = [m for m in msgs if m.get("senderKind") == "bot"]
            self.assertEqual(len(replies), 1)
            self.assertEqual(replies[0]["senderId"], PRIMARY)
            reply = replies[0]["message"]
            self.assertIn("SHARED_TEAM_143", reply)
            self.assertIn("SHARED_PREF_143", reply)
            self.assertIn("team_memory|2026-12-18|", reply)
            for marker in ("PRIMARY_PERSONAL_143", "SECOND_PERSONAL_143",
                           "PRIVATE_THREAD_MARKER_143"):
                self.assertNotIn(marker, reply)
            self.assertEqual(self.tool_raw[-1]["policy"], "shared")
            room_inputs = self._text_of_calls(self.model_calls[room_start:])
            self.assertIn("ROOM_PRIOR_MARKER_143", room_inputs)
            self.assertNotIn("PRIVATE_THREAD_MARKER_143", room_inputs)
            self.assertNotIn("PRIMARY_PERSONAL_143", room_inputs)
            self.assertNotIn("SECOND_PERSONAL_143", room_inputs)
            jobs = runtime.room_worker.list_jobs()
            self.assertEqual(len(jobs), 1)
            self.assertEqual(jobs[0]["botId"], PRIMARY)
            self.assertEqual(jobs[0]["roomId"], rid)
            self.assertEqual(jobs[0]["status"], "done")
            self.assertEqual(jobs[0]["deliveryStatus"], "delivered")
            notes = self._notifications(runtime, owner)
            room_notes = [n for n in notes if n["kind"] == "room_reply_result"]
            self.assertEqual(len(room_notes), 1)
            self.assertEqual(room_notes[0]["payload"]["roomId"], rid)
            self.assertNotIn("PRIMARY_PERSONAL_143",
                             json.dumps(notes, ensure_ascii=False))
            self.assertNotIn("PRIVATE_THREAD_MARKER_143",
                             json.dumps(notes, ensure_ascii=False))

            # Bot-authored room message mentioning another bot must not trigger.
            bot_token = env["logins"].issue(WS, PRIMARY)
            status, bot_post = self._call(
                runtime, "POST", "/api/v1/rooms/%s/messages" % rid, bot_token,
                {"message": "BOT_MENTION_MARKER_143", "mentionIds": [SECOND]})
            self.assertEqual(status, 200, bot_post)
            time.sleep(0.2)
            self.assertEqual(len(runtime.room_worker.list_jobs()), 1)
            msgs_after_bot = self._room_messages(runtime, owner, rid)
            self.assertFalse(any(
                m.get("senderKind") == "bot" and m.get("senderId") == SECOND
                for m in msgs_after_bot))

            # Owner explicit mention of joined SECOND triggers only SECOND.
            status, second_post = self._call(
                runtime, "POST", "/api/v1/rooms/%s/messages" % rid, owner,
                {"message": "SECOND_MENTION_143", "mentionIds": [SECOND]})
            self.assertEqual(status, 200, second_post)
            msgs2 = self._wait_room(
                runtime, owner, rid,
                lambda items: any(m.get("senderKind") == "bot"
                                  and m.get("senderId") == SECOND
                                  for m in items))
            self.assertEqual(
                len([m for m in msgs2 if m.get("senderKind") == "bot"
                     and m.get("senderId") == SECOND]), 1)
            self.assertEqual(len(runtime.room_worker.list_jobs()), 2)

            # Mentioning a bot not joined to the room is rejected and creates
            # no message/job.
            rid2 = self._create_room(runtime, [PRIMARY])
            before_msgs = len(self._room_messages(runtime, owner, rid2))
            status, denied = self._call(
                runtime, "POST", "/api/v1/rooms/%s/messages" % rid2, owner,
                {"message": "MENTION_NONMEMBER_143", "mentionIds": [SECOND]})
            self.assertIn(status, (400, 403))
            self.assertEqual(len(self._room_messages(runtime, owner, rid2)),
                             before_msgs)
            self.assertEqual(len(runtime.room_worker.list_jobs()), 2)
            self.assertTrue(check_data_dir(env["directory"])["roomReplies"])

    def test_room_approval_notifications_restart_dedup_and_deny(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step143b_"))
            env = self._build(srv, root)
            runtime = env["runtime"]
            owner = self._login(runtime)
            rid = self._create_room(runtime, [PRIMARY, SECOND])
            source = env["source"]
            import hashlib as _hashlib
            source_hash = _hashlib.sha256(Path(source).read_bytes()).hexdigest()
            # Seed same bot private thread usage; room approval usage must not
            # include it.
            status, private_open = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": PRIMARY, "title": "私人用量串",
                 "message": "PRIVATE_USAGE_143"})
            self.assertEqual(status, 200, private_open)
            private_tid = private_open["threadId"]
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                status, page = self._call(
                    runtime, "GET",
                    "/api/v1/threads/%s/messages?after=0&limit=50"
                    % private_tid, owner)
                if status == 200 and len(page["messages"]) >= 2:
                    break
                time.sleep(0.03)
            private_usage = runtime.usage_calls(
                member=PRIMARY, thread=private_tid)
            self.assertEqual(len(private_usage), 1)
            calls_start = len(self.model_calls)
            status, posted = self._call(
                runtime, "POST", "/api/v1/rooms/%s/messages" % rid, owner,
                {"message": "ROOM_APPROVAL_143", "mentionIds": [PRIMARY]})
            self.assertEqual(status, 200, posted)
            approval = self._wait_approval(runtime, owner)
            aid = approval["approvalId"]
            self.assertEqual(approval.get("roomId"), rid)
            self.assertEqual(approval.get("channelKind"), "room")
            self.assertIsNone(approval.get("threadId"))
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                jobs = runtime.room_worker.list_jobs()
                if jobs and jobs[0]["status"] == "paused":
                    break
                time.sleep(0.03)
            self.assertEqual(jobs[0]["status"], "paused")
            notes = self._notifications(runtime, owner)
            pending_notes = [n for n in notes
                             if n["kind"] == "room_approval_pending"]
            self.assertEqual(len(pending_notes), 1)
            self.assertEqual(pending_notes[0]["payload"]["approvalId"], aid)
            self.assertEqual(pending_notes[0]["payload"]["roomId"], rid)
            self.assertEqual(len(self._room_messages(runtime, owner, rid)), 1)
            status, pending_result = self._call(
                runtime, "GET", "/api/v1/approvals/%s/result" % aid, owner)
            self.assertEqual(status, 200, pending_result)
            usage_pending = pending_result["usage"]
            self.assertIsNotNone(usage_pending)
            self.assertEqual(usage_pending["roomId"], rid)
            self.assertEqual(usage_pending["member"], PRIMARY)
            self.assertEqual(usage_pending["channelKind"], "room")
            self.assertIsNone(usage_pending["threadId"])
            self.assertEqual(len(usage_pending["calls"]), 1)
            self.assertEqual(
                usage_pending["calls"][0]["roomId"], rid)
            self.assertEqual(
                usage_pending["calls"][0]["workspace"], WS)
            self.assertEqual(
                usage_pending["calls"][0]["member"], PRIMARY)
            self.assertEqual(
                usage_pending["calls"][0]["turnId"],
                pending_result["turnId"])
            self.assertEqual(
                usage_pending["calls"][0]["inputTokens"], 3)
            self.assertEqual(
                usage_pending["calls"][0]["outputTokens"], 1)
            self.assertEqual(
                (usage_pending["totals"]["turns"],
                 usage_pending["totals"]["input"],
                 usage_pending["totals"]["output"]),
                (1, 3, 1))

            # Stop/restart while waiting for approval.
            env["dispatch"].stop()
            env["schedules"].stop()
            runtime.stop()
            env2 = self._build(srv, root)
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            self.assertEqual(len(runtime2.room_worker.list_jobs()), 1)
            self.assertEqual(runtime2.room_worker.list_jobs()[0]["status"],
                             "paused")
            status, pending = self._call(
                runtime2, "GET", "/api/v1/approvals?status=pending", owner2)
            self.assertEqual(status, 200)
            self.assertEqual(len(pending["approvals"]), 1)
            self.assertEqual(pending["approvals"][0]["roomId"], rid)
            status, decided = self._call(
                runtime2, "POST", "/api/v1/approvals/%s/decision" % aid,
                owner2, {"decision": "approved", "selectedOption": "核准"})
            self.assertEqual(status, 200, decided)
            self.assertEqual(decided["result"]["status"], "completed")
            self.assertIn("SHARED_TEAM_143", decided["result"]["reply"])
            self.assertNotIn("PRIMARY_PERSONAL_143",
                             decided["result"]["reply"])
            usage_approved = decided["usage"]
            self.assertIsNotNone(usage_approved)
            self.assertEqual(usage_approved["roomId"], rid)
            self.assertEqual(usage_approved["channelKind"], "room")
            self.assertIsNone(usage_approved["threadId"])
            self.assertEqual(len(usage_approved["calls"]), 3)
            self.assertEqual(
                [c["callIndex"] for c in usage_approved["calls"]],
                [1, 2, 3])
            self.assertEqual(
                {c["turnId"] for c in usage_approved["calls"]},
                {decided["turnId"]})
            self.assertTrue(all(
                c["workspace"] == WS and c["roomId"] == rid
                and c["member"] == PRIMARY and c["thread"] is None
                for c in usage_approved["calls"]))
            self.assertEqual(
                [(c["inputTokens"], c["outputTokens"])
                 for c in usage_approved["calls"]],
                [(3, 1), (3, 1), (4, 2)])
            self.assertEqual(
                (usage_approved["totals"]["turns"],
                 usage_approved["totals"]["input"],
                 usage_approved["totals"]["output"]),
                (3, 10, 4))
            self.assertEqual(
                (usage_approved["currentContext"]["promptTokens"],
                 usage_approved["currentContext"]["outputTokens"]),
                (4, 2))
            # Same bot private thread is untouched and disjoint.
            self.assertEqual(
                len(runtime.usage_calls(
                    member=PRIMARY, thread=private_tid)), 1)
            self.assertEqual(
                len(runtime.usage_calls(
                    member=PRIMARY, room=rid)), 3)
            self.assertEqual(
                runtime.usage_calls(member=PRIMARY, room=rid, turn_id="x"), [])
            room_msgs = self._wait_room(
                runtime2, owner2, rid,
                lambda items: any(m.get("senderKind") == "bot"
                                  and m.get("senderId") == PRIMARY
                                  for m in items))
            bot_msgs = [m for m in room_msgs if m.get("senderKind") == "bot"]
            self.assertEqual(len(bot_msgs), 1)
            self.assertIn("SHARED_TEAM_143", bot_msgs[0]["message"])
            self.assertNotIn("PRIMARY_PERSONAL_143", bot_msgs[0]["message"])
            self.assertEqual(self.tool_raw[-1]["policy"], "shared")
            approval_inputs = self._text_of_calls(
                self.model_calls[calls_start:])
            self.assertNotIn("PRIMARY_PERSONAL_143", approval_inputs)
            self.assertNotIn("SECOND_PERSONAL_143", approval_inputs)
            jobs2 = runtime2.room_worker.list_jobs()
            self.assertEqual(len(jobs2), 1)
            self.assertEqual(jobs2[0]["status"], "done")
            self.assertEqual(jobs2[0]["deliveryStatus"], "delivered")
            self.assertEqual(jobs2[0]["replyMessageId"], bot_msgs[0]["messageId"])
            notes2 = self._notifications(runtime2, owner2)
            result_notes = [n for n in notes2 if n["kind"] == "room_reply_result"]
            self.assertEqual(len(result_notes), 1)
            self.assertEqual(result_notes[0]["payload"]["approvalId"], aid)
            self.assertEqual(result_notes[0]["payload"]["roomId"], rid)
            self.assertIn("SHARED_TEAM_143", result_notes[0]["body"])
            self.assertNotIn("PRIMARY_PERSONAL_143",
                             json.dumps(notes2, ensure_ascii=False))
            # Resend the same approval: no new model call, reply or usage.
            model_count_after = len(self.model_calls)
            status, resend = self._call(
                runtime2, "POST", "/api/v1/approvals/%s/decision" % aid,
                owner2, {"decision": "approved", "selectedOption": "核准"})
            self.assertEqual(status, 200, resend)
            self.assertTrue(resend["decisionIdempotent"])
            self.assertTrue(resend["idempotent"])
            self.assertFalse(resend["resumed"])
            self.assertEqual(len(self.model_calls), model_count_after)
            self.assertEqual(len(resend["usage"]["calls"]), 3)
            self.assertEqual(resend["usage"]["totals"]["input"], 10)
            self.assertEqual(
                len([m for m in self._room_messages(runtime2, owner2, rid)
                     if m.get("senderKind") == "bot"]), 1)
            status, appr_result = self._call(
                runtime2, "GET", "/api/v1/approvals/%s/result" % aid, owner2)
            self.assertEqual(status, 200)
            self.assertEqual(appr_result["approval"]["status"], "approved")
            self.assertEqual(appr_result["result"]["reply"],
                             decided["result"]["reply"])
            self.assertEqual(appr_result.get("roomId"), rid)
            self.assertEqual(appr_result["usage"]["roomId"], rid)
            self.assertEqual(len(appr_result["usage"]["calls"]), 3)
            self.assertTrue(all(
                c["roomId"] == rid and c["member"] == PRIMARY
                for c in appr_result["usage"]["calls"]))

            # Restart readback: no duplicate room reply / model call / note.
            calls_after = len(self.model_calls)
            env2["dispatch"].stop()
            env2["schedules"].stop()
            runtime2.stop()
            env3 = self._build(srv, root)
            runtime3 = env3["runtime"]
            owner3 = self._login(runtime3)
            time.sleep(0.2)
            self.assertEqual(len(self.model_calls), calls_after)
            msgs3 = self._room_messages(runtime3, owner3, rid)
            self.assertEqual(
                len([m for m in msgs3 if m.get("senderKind") == "bot"]), 1)
            self.assertEqual(len(runtime3.room_worker.list_jobs()), 1)
            self.assertEqual(len([
                n for n in self._notifications(runtime3, owner3)
                if n["kind"] == "room_reply_result"]), 1)
            status, restart_view = self._call(
                runtime3, "GET", "/api/v1/approvals/%s/result" % aid, owner3)
            self.assertEqual(status, 200)
            self.assertEqual(len(restart_view["usage"]["calls"]), 3)
            self.assertEqual(restart_view["usage"]["totals"]["input"], 10)
            self.assertEqual(restart_view["usage"]["roomId"], rid)

            # Denied room approval: no tool execution, denial reply in room,
            # notification and result are recorded; restart stays deduped.
            status, deny_post = self._call(
                runtime3, "POST", "/api/v1/rooms/%s/messages" % rid, owner3,
                {"message": "ROOM_DENY_143", "mentionIds": [PRIMARY]})
            self.assertEqual(status, 200, deny_post)
            deadline = time.monotonic() + 5
            approval2 = None
            while time.monotonic() < deadline:
                status, pending = self._call(
                    runtime3, "GET", "/api/v1/approvals?status=pending", owner3)
                if status == 200 and pending.get("approvals"):
                    approval2 = pending["approvals"][0]
                    break
                time.sleep(0.03)
            self.assertIsNotNone(approval2)
            aid2 = approval2["approvalId"]
            status, denied = self._call(
                runtime3, "POST", "/api/v1/approvals/%s/decision" % aid2,
                owner3, {"decision": "denied"})
            self.assertEqual(status, 200, denied)
            self.assertEqual(denied["result"]["status"], "denied")
            self.assertEqual(denied["result"]["reply"], "已拒絕，未執行。")
            usage_denied = denied["usage"]
            self.assertIsNotNone(usage_denied)
            self.assertEqual(usage_denied["roomId"], rid)
            self.assertEqual(usage_denied["member"], PRIMARY)
            denied_calls = [c for c in usage_denied["calls"]
                            if c["turnId"] == denied["turnId"]]
            self.assertEqual(len(denied_calls), 2)
            self.assertEqual(
                [(c["inputTokens"], c["outputTokens"])
                 for c in denied_calls],
                [(3, 1), (2, 1)])
            self.assertTrue(all(
                c["roomId"] == rid and c["member"] == PRIMARY
                and c["workspace"] == WS for c in denied_calls))
            # Earlier approved turn still present once; room aggregate is 5.
            approved_calls = [c for c in usage_denied["calls"]
                              if c["turnId"] == decided["turnId"]]
            self.assertEqual(len(approved_calls), 3)
            self.assertEqual(len(usage_denied["calls"]), 5)
            self.assertEqual(
                (usage_denied["totals"]["turns"],
                 usage_denied["totals"]["input"],
                 usage_denied["totals"]["output"]),
                (5, 15, 6))
            msgs4 = self._wait_room(
                runtime3, owner3, rid,
                lambda items: sum(1 for m in items
                                  if m.get("senderKind") == "bot") >= 2)
            denial_replies = [m for m in msgs4
                              if m.get("senderKind") == "bot"
                              and m["message"] == "已拒絕，未執行。"]
            self.assertEqual(len(denial_replies), 1)
            jobs4 = runtime3.room_worker.list_jobs()
            self.assertEqual(len(jobs4), 2)
            self.assertEqual(jobs4[1]["status"], "done")
            self.assertEqual(jobs4[1]["modelStatus"], "denied")
            notes4 = self._notifications(runtime3, owner3)
            deny_results = [n for n in notes4 if n["kind"] == "room_reply_result"
                            and n["payload"].get("approvalId") == aid2]
            self.assertEqual(len(deny_results), 1)
            self.assertIn("已拒絕，未執行。", deny_results[0]["body"])
            self.assertEqual(deny_results[0]["payload"]["status"], "denied")
            self.assertEqual(
                _hashlib.sha256(Path(source).read_bytes()).hexdigest(),
                source_hash)

    def test_pending_room_job_restart_recovers_once_without_duplicate(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step143c_"))
            env = self._build(srv, root)
            runtime = env["runtime"]
            owner = self._login(runtime)
            rid = self._create_room(runtime, [PRIMARY, SECOND])
            # Stop only the room worker, then post an owner mention so the job
            # stays durably pending across a full host restart.
            self.assertTrue(runtime.room_worker.stop())
            status, posted = self._call(
                runtime, "POST", "/api/v1/rooms/%s/messages" % rid, owner,
                {"message": "PENDING_RESTART_143", "mentionIds": [PRIMARY]})
            self.assertEqual(status, 200, posted)
            jobs = runtime.room_worker.list_jobs()
            self.assertEqual(len(jobs), 1)
            self.assertEqual(jobs[0]["status"], "pending")
            self.assertEqual(len(self._room_messages(runtime, owner, rid)), 1)
            env["dispatch"].stop()
            env["schedules"].stop()
            runtime.stop()
            env2 = self._build(srv, root)
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            msgs = self._wait_room(
                runtime2, owner2, rid,
                lambda items: any(m.get("senderKind") == "bot"
                                  and m.get("senderId") == PRIMARY
                                  for m in items))
            self.assertTrue(runtime2.room_worker.wait_idle(5.0))
            bot_msgs = [m for m in msgs if m.get("senderKind") == "bot"]
            self.assertEqual(len(bot_msgs), 1)
            self.assertEqual(bot_msgs[0]["senderId"], PRIMARY)
            jobs2 = runtime2.room_worker.list_jobs()
            self.assertEqual(len(jobs2), 1)
            self.assertEqual(jobs2[0]["status"], "done")
            self.assertEqual(jobs2[0]["deliveryStatus"], "delivered")
            calls = len(self.model_calls)
            env2["dispatch"].stop()
            env2["schedules"].stop()
            runtime2.stop()
            env3 = self._build(srv, root)
            runtime3 = env3["runtime"]
            owner3 = self._login(runtime3)
            time.sleep(0.25)
            self.assertEqual(len(self.model_calls), calls)
            msgs3 = self._room_messages(runtime3, owner3, rid)
            self.assertEqual(
                len([m for m in msgs3 if m.get("senderKind") == "bot"]), 1)

    def test_double_mention_long_replies_32000_room_only_and_restart(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step143d_"))
            env = self._build(srv, root)
            runtime = env["runtime"]
            owner = self._login(runtime)
            rid = self._create_room(runtime, [PRIMARY, SECOND])
            status, posted = self._call(
                runtime, "POST", "/api/v1/rooms/%s/messages" % rid, owner,
                {"message": "LONG_REPLY_143", "mentionIds": [PRIMARY, SECOND]})
            self.assertEqual(status, 200, posted)
            msgs = self._wait_room(
                runtime, owner, rid,
                lambda items: len([m for m in items
                                   if m.get("senderKind") == "bot"]) >= 2)
            self.assertTrue(runtime.room_worker.wait_idle(8.0))
            bots = [m for m in msgs if m.get("senderKind") == "bot"]
            self.assertEqual(len(bots), 2)
            self.assertEqual({m["senderId"] for m in bots}, {PRIMARY, SECOND})
            for item in bots:
                text = item["message"]
                self.assertEqual(len(text), 32000)
                self.assertTrue(text.startswith("LONG143|%s|" % item["senderId"]))
                self.assertTrue(text.endswith("\nEND143|%s" % item["senderId"]))
                self.assertIn("繁體中文長回覆", text)
                self.assertIn("\t```code-143```", text)
                self.assertEqual(item.get("mentionIds", []), [])
            jobs = runtime.room_worker.list_jobs()
            self.assertEqual(len(jobs), 2)
            self.assertTrue(all(j["status"] == "done"
                                and j["deliveryStatus"] == "delivered"
                                for j in jobs))
            notes = [n for n in self._notifications(runtime, owner)
                     if n["kind"] == "room_reply_result"]
            self.assertEqual(len(notes), 2)
            self.assertEqual(sorted(len(n["body"]) for n in notes),
                             [32000, 32000])
            calls = len(self.model_calls)
            env["dispatch"].stop()
            env["schedules"].stop()
            runtime.stop()
            env2 = self._build(srv, root)
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            time.sleep(0.2)
            self.assertEqual(len(self.model_calls), calls)
            msgs2 = self._room_messages(runtime2, owner2, rid)
            bots2 = [m for m in msgs2 if m.get("senderKind") == "bot"]
            self.assertEqual(len(bots2), 2)
            self.assertEqual(sorted(len(m["message"]) for m in bots2),
                             [32000, 32000])
            self.assertEqual(len(runtime2.room_worker.list_jobs()), 2)

    def test_room_usage_ledger_unknown_zero_isolation_and_unmounted(self):
        from pathlib import Path as _Path
        import tempfile as _tempfile
        now = datetime(2026, 12, 18, 6, 0, tzinfo=timezone.utc)
        path = _Path(_tempfile.mkdtemp(prefix="step143ledger_")) / "usage.db"
        ledger = UsageLedger(path)
        rid = "room_usage_a"
        other_rid = "room_usage_b"
        private_tid = "thr_private_usage"
        self.assertTrue(ledger.record(
            workspace=WS, member=PRIMARY, room=rid, event_id="zero-room",
            occurred_at=now.replace(second=10), input_tokens=0,
            output_tokens=0, cached_input=0, provider_id="p", model="m",
            turn_id="turn-1", call_index=1))
        self.assertTrue(ledger.record(
            workspace=WS, member=PRIMARY, room=rid, event_id="unknown-room",
            occurred_at=now.replace(second=20), input_tokens=None,
            output_tokens=None, cached_input=None, provider_id="p",
            model="m", turn_id="turn-1", call_index=2,
            usage_reported=False, cache_reported=False))
        self.assertTrue(ledger.record(
            workspace=WS, member=PRIMARY, room=other_rid, event_id="other-room",
            occurred_at=now.replace(second=30), input_tokens=9,
            output_tokens=3, cached_input=0, provider_id="p", model="m",
            turn_id="turn-other", call_index=1))
        self.assertTrue(ledger.record(
            workspace=WS, member=SECOND, room=rid, event_id="other-bot",
            occurred_at=now.replace(second=30), input_tokens=7,
            output_tokens=2, cached_input=0, provider_id="p", model="m",
            turn_id="turn-other-bot", call_index=1))
        self.assertTrue(ledger.record(
            workspace=WS, member=PRIMARY, thread=private_tid,
            event_id="private-thread", occurred_at=now.replace(second=40),
            input_tokens=5, output_tokens=1, cached_input=0,
            provider_id="p", model="m", turn_id="turn-private",
            call_index=1))
        self.assertFalse(ledger.record(
            workspace=WS, member=PRIMARY, room=rid, event_id="zero-room",
            occurred_at=now.replace(second=10), input_tokens=0,
            output_tokens=0, cached_input=0, provider_id="p", model="m",
            turn_id="turn-1", call_index=1))
        calls = ledger.list_calls(
            workspace=WS, member=PRIMARY, room=rid)
        self.assertEqual(len(calls), 2)
        self.assertTrue(all(c["roomId"] == rid and c["workspace"] == WS
                            and c["member"] == PRIMARY and c["thread"] is None
                            for c in calls))
        self.assertEqual(calls[0]["eventId"], "zero-room")
        self.assertTrue(calls[0]["usageReported"])
        self.assertEqual((calls[0]["inputTokens"], calls[0]["outputTokens"],
                          calls[0]["cachedInputTokens"]), (0, 0, 0))
        self.assertEqual(calls[1]["eventId"], "unknown-room")
        self.assertFalse(calls[1]["usageReported"])
        self.assertIsNone(calls[1]["inputTokens"])
        self.assertIsNone(calls[1]["outputTokens"])
        self.assertIsNone(calls[1]["cachedInputTokens"])
        read = ledger.bind_room_reader(
            workspace=WS, member=PRIMARY, room=rid,
            clock=lambda: now.replace(second=50))
        snap = read(scope="bot", period="today", thread="this")
        self.assertEqual(snap["roomId"], rid)
        totals = snap["totals"]
        self.assertEqual(
            (totals["turns"], totals["reportedTurns"],
             totals["unreportedTurns"], totals["input"], totals["output"],
             totals["cachedInput"]), (2, 1, 1, 0, 0, 0))
        self.assertFalse(totals["cachedInputComplete"])
        self.assertFalse(snap["currentContext"]["usageReported"])
        self.assertIsNone(snap["currentContext"]["promptTokens"])
        self.assertIsNone(snap["currentContext"]["outputTokens"])
        self.assertIsNone(snap["currentContext"]["cachedPromptTokens"])
        # Reported zeroes stay known zeroes in currentContext.
        self.assertTrue(ledger.record(
            workspace=WS, member=PRIMARY, room="room_zero",
            event_id="zero-only", occurred_at=now.replace(second=45),
            input_tokens=0, output_tokens=0, cached_input=0,
            provider_id="p", model="m", turn_id="turn-zero", call_index=1))
        zero_snap = ledger.bind_room_reader(
            workspace=WS, member=PRIMARY, room="room_zero",
            clock=lambda: now.replace(second=50))(
                scope="bot", period="today", thread="this")
        self.assertEqual(
            (zero_snap["currentContext"]["promptTokens"],
             zero_snap["currentContext"]["cachedPromptTokens"],
             zero_snap["currentContext"]["outputTokens"]),
            (0, 0, 0))
        self.assertEqual(
            len(ledger.list_calls(
                workspace=WS, member=PRIMARY, thread=private_tid)), 1)
        self.assertEqual(
            len(ledger.list_calls(
                workspace=WS, member=PRIMARY, room=other_rid)), 1)
        self.assertEqual(
            len(ledger.list_calls(
                workspace=WS, member=SECOND, room=rid)), 1)
        # Unmounted ledger compatibility: usage stays None.
        gate = type("G", (), {
            "list_approvals": lambda self, *a, **k: [],
            "get_approval": lambda self, *a, **k: None,
            "decide": lambda self, *a, **k: {},
            "get_turn": lambda self, *a, **k: None})()

        class _Worker:
            workspace = WS
            resume_turn = lambda self, *a, **k: {}
            list_jobs = lambda self, *a, **k: []
            fail_paused_turn = lambda self, *a, **k: False

        class _Store:
            _connect = staticmethod(lambda: None)

        mounted = OwnerApproval137(
            workspace=WS, gate=gate, worker=_Worker(), store=_Store(),
            owner_id=OWNER, ledger=None)
        self.assertIsNone(mounted._usage_view(None, PRIMARY, room_id=rid))
        self.assertIsNone(mounted._usage_view(private_tid, PRIMARY))

if __name__ == "__main__":
    import unittest
    unittest.main()
