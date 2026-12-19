"""Step 139: owner work dispatch to a second configured bot using existing
team, collaboration and workflow modules, durable thread reply and restart."""
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import http.client
import json
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
import time
from unittest import TestCase

from collab68 import CollabStore
from collab_dispatch68 import coordinate_bots
from fishhub_standalone138 import (
    Dispatch139Store,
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
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from workflow_host71 import WorkflowHost

WS = "home"
OWNER = "cmeow"
PRIMARY = "miki-local"
SECOND = "worker-2"
SECOND_NAME = "第二小幫手"
PASSPHRASE = "correct-horse-battery-pass"


class Step139Tests(TestCase):
    def _runner(self):
        calls = self.model_calls

        def runner(model_str, messages):
            last = messages[-1]["content"]
            system = messages[0]["content"] if messages else ""
            calls.append({"last": last, "system": system})
            if "[APPROVED_TOOL_RESULT]" in last:
                return {"reply": "審批後完成：第二小幫手已處理。",
                        "model": "fake-worker2-final",
                        "usage": {"prompt_tokens": 16, "completion_tokens": 6,
                                  "prompt_cache_hit_tokens": 1}}
            if "[HUMAN_DECISION]" in last:
                return {"reply": "已拒絕，未處理。", "model": "fake-worker2-denied",
                        "usage": {"prompt_tokens": 10, "completion_tokens": 3}}
            if "需要審批" in last:
                return {
                    "reply": json.dumps({
                        "type": "tool_call", "tool": "create_options_card",
                        "args": {"title": "第二小幫手審批",
                                 "options": ["核准", "拒絕"],
                                 "detail": "派工測試"},
                    }, ensure_ascii=False),
                    "model": "fake-worker2-tool",
                    "usage": {"prompt_tokens": 12, "completion_tokens": 3,
                              "prompt_cache_hit_tokens": 0},
                }
            if "[指派給 第二小幫手]" in last:
                return {"reply": "第二小幫手回報：已完成。",
                        "model": "fake-worker2",
                        "usage": {"prompt_tokens": 14, "completion_tokens": 5,
                                  "prompt_cache_hit_tokens": 0}}
            if "直接問" in last:
                return {"reply": "第二小幫手直接回覆。",
                        "model": "fake-worker2-direct",
                        "usage": {"prompt_tokens": 7, "completion_tokens": 2}}
            return {"reply": "主要 bot 回覆。", "model": "fake-primary",
                    "usage": {"prompt_tokens": 5, "completion_tokens": 1}}
        return runner

    def _build_runtime(self, srv, data_dir, config, *, attach_dispatch=True):
        from eventstream92 import EventLog92  # noqa: F401 (keeps imports explicit)
        from agent_loop77 import ApprovalGateStore77  # noqa: F401
        directory, config = load_config(data_dir)
        paths = state_paths(directory)
        ws = config["workspace"]
        bot_ids = [entry["id"] for entry in config["bots"]]
        multi = len(bot_ids) > 1
        logins = HostLogins({ws: paths["team"]})
        registry, policy = build_registry(config)
        runtime = assemble_thread_host135(
            workspace=ws,
            owner_id=config["owner"]["id"],
            owner_name=config["owner"]["name"],
            bot_id=None if multi else config["bot"]["id"],
            bot_ids=bot_ids if multi else None,
            logins=logins,
            registry=registry,
            allow_remote=False,
            allowed_remote_destinations=[],
            rooms_path=paths["rooms"],
            agent_path=paths["agent"],
            events_path=paths["events"],
            notifications_path=paths["notifications"],
            usage_path=paths["usage"],
            journal_path=paths["journal"],
            allow_writes=True,
            owner_reads=True,
            mount_owner_approval=True,
            host_options={"port": 0, "poll_interval": 0.05},
        )
        allowed = frozenset(bot_ids)

        def auth(context):
            if type(context) is not str or context not in allowed:
                raise PermissionError("workflow access denied")
            return (ws, context)

        workflow_host = WorkflowHost({ws: paths["team"]}, auth)
        team = TeamGovStore(paths["team"])
        collab = CollabStore(paths["collab"])
        dispatch = None
        if attach_dispatch:
            dispatch = WorkDispatch139(
                workspace=ws, owner_id=config["owner"]["id"],
                target_bots={e["id"]: e["name"] for e in config["bots"]},
                team_store=team, collab_store=collab,
                workflow_host=workflow_host, store=runtime.store,
                worker=runtime.worker, gate=runtime.runner.store,
                dispatch_path=paths["dispatch"], log=runtime.log)
            runtime.attach_dispatch(dispatch)
        runtime.start()
        if dispatch is not None:
            dispatch.start()
            self.addCleanup(dispatch.stop)
        self.addCleanup(runtime.stop)
        return {
            "root": directory.parent, "directory": directory, "config": config,
            "paths": paths, "runtime": runtime, "dispatch": dispatch,
            "team": team, "collab": collab, "logins": logins,
            "workflow_host": workflow_host, "policy": policy,
        }

    def _make_env(self, srv, *, data_dir=None, extra_bots=None, attach_dispatch=True):
        if extra_bots is None:
            extra_bots = [{"id": SECOND, "name": SECOND_NAME}]
        root = data_dir.parent if data_dir is not None else Path(
            mkdtemp(prefix="step139_"))
        models = root / ("models_" + str(time.monotonic_ns()) + ".json")
        models.write_text(json.dumps([{
            "id": "main", "baseUrl": srv.base_url, "model": "fake-model-high",
            "priority": 1, "tier": "standard", "keyRef": "",
        }], ensure_ascii=False), encoding="utf-8")
        if data_dir is None:
            data_dir = root / "data"
            initialize_data_dir(
                data_dir=data_dir, workspace=WS,
                owner_id=OWNER, owner_name="吸貓",
                bot_id=PRIMARY, bot_name="本地未晞",
                extra_bots=extra_bots, models_path=models,
                passphrase=PASSPHRASE, port=0)
        env = self._build_runtime(srv, data_dir, None, attach_dispatch=attach_dispatch)
        env["models"] = models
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

    def _login(self, runtime, person=OWNER, passphrase=PASSPHRASE):
        status, out = self._call(
            runtime, "POST", "/api/v1/owner/login",
            body={"personId": person, "passphrase": passphrase})
        self.assertEqual(status, 200, out)
        return out["token"]

    def _wait_dispatch(self, runtime, token, did, timeout=10):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, out = self._call(
                runtime, "GET", "/api/v1/dispatches/%s" % did, token)
            if status == 200:
                last = out
                if out["status"] in ("completed", "failed"):
                    return out
            time.sleep(0.05)
        self.fail("dispatch did not finish: %r" % (last,))

    def _wait_paused_dispatch(self, runtime, token, did, timeout=10):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, out = self._call(
                runtime, "GET", "/api/v1/dispatches/%s" % did, token)
            if status == 200:
                last = out
                if out["status"] == "paused":
                    return out
            time.sleep(0.05)
        self.fail("dispatch did not pause: %r" % (last,))

    def test_owner_dispatch_second_bot_result_original_thread_and_reuse(self):
        self.model_calls = []
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv)
            runtime = env["runtime"]
            ws = WS
            owner = self._login(runtime)
            status, checked = self._call(runtime, "GET", "/api/v1/state", owner)
            # state remains unavailable by design; dispatch/check are the contract.
            self.assertEqual(status, 501)
            status, created = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "title": "派工測試",
                 "message": "請回報工作狀態", "dedupKey": "test-dispatch-1"})
            self.assertEqual(status, 200, created)
            self.assertFalse(created["deduped"])
            did = created["dispatchId"]
            tid = created["threadId"]
            self.assertEqual(created["targetBotId"], SECOND)
            out = self._wait_dispatch(runtime, owner, did)
            self.assertEqual(out["status"], "completed")
            view = out["dispatch"]
            self.assertEqual(view["reply"], "第二小幫手回報：已完成。")
            self.assertEqual(view["targetBotId"], SECOND)
            self.assertEqual(view["targetBotName"], SECOND_NAME)
            self.assertEqual(view["assignmentStatus"], "completed")
            self.assertEqual(view["job"]["status"], "done")
            self.assertEqual(view["job"]["deliveryStatus"], "delivered")
            self.assertTrue(view["workflowPrompt"].startswith("[指派給 第二小幫手] "))
            self.assertIn("請回報工作狀態", view["workflowPrompt"])
            self.assertEqual(view["assignmentId"], created["assignmentId"])
            self.assertEqual(len(self.model_calls), 1)

            status, messages = self._call(
                runtime, "GET",
                "/api/v1/threads/%s/messages?after=0&limit=100" % tid, owner)
            self.assertEqual(status, 200, messages)
            self.assertEqual([m["message"] for m in messages["messages"]], [
                view["workflowPrompt"], "第二小幫手回報：已完成。"])
            status, usage = self._call(
                runtime, "GET", "/api/v1/threads/%s/usage" % tid, owner)
            self.assertEqual(status, 200, usage)
            self.assertEqual(usage["member"], SECOND)
            self.assertEqual(len(usage["usage"]["calls"]), 1)
            self.assertEqual(
                (usage["usage"]["totals"]["input"],
                 usage["usage"]["totals"]["output"],
                 usage["usage"]["totals"]["cachedInput"],
                 usage["usage"]["totals"]["cacheReportedTurns"]),
                (14, 5, 0, 1))

            # Reuses TeamGov, CollabStore/outbox and WorkflowHost persistence.
            self.assertEqual(env["team"].get_bot(SECOND)["name"], SECOND_NAME)
            self.assertEqual(env["team"].get_bot(PRIMARY)["name"], "本地未晞")
            assignments = env["collab"].list_assignments(
                viewer_bot=SECOND)["assignments"]
            self.assertEqual(len(assignments), 1)
            self.assertEqual(assignments[0]["assignmentId"], created["assignmentId"])
            self.assertEqual(assignments[0]["status"], "completed")
            self.assertEqual(assignments[0]["summary"], "第二小幫手回報：已完成。")
            self.assertEqual(assignments[0]["targetBotId"], SECOND)
            outbox = env["collab"].outbox_events()
            self.assertIn("assignment.queued", [e["type"] for e in outbox])
            self.assertIn("assignment.finished", [e["type"] for e in outbox])
            with closing(sqlite3.connect(str(env["paths"]["team"]))) as db:
                row = db.execute(
                    "SELECT version, steps FROM workflow69_versions "
                    "WHERE owner=? AND name=?",
                    (SECOND, view["workflowName"])).fetchone()
            self.assertIsNotNone(row)
            self.assertEqual(row[0], view["workflowVersion"])
            self.assertIn("list_bots", row[1])

            # Resend: same body/dedupKey returns same dispatch, no rerun/duplicate.
            status, resent = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "title": "派工測試",
                 "message": "請回報工作狀態", "dedupKey": "test-dispatch-1"})
            self.assertEqual(status, 200, resent)
            self.assertTrue(resent["deduped"])
            self.assertEqual(resent["dispatchId"], did)
            self.assertEqual(resent["threadId"], tid)
            self.assertEqual(len(self.model_calls), 1)
            status, messages2 = self._call(
                runtime, "GET",
                "/api/v1/threads/%s/messages?after=0&limit=100" % tid, owner)
            self.assertEqual(len(messages2["messages"]), 2)
            status, usage2 = self._call(
                runtime, "GET", "/api/v1/threads/%s/usage" % tid, owner)
            self.assertEqual(len(usage2["usage"]["calls"]), 1)
            status, conflict = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "title": "派工測試",
                 "message": "不同內容", "dedupKey": "test-dispatch-1"})
            self.assertEqual((status, conflict["error"]),
                             (409, "dispatch dedup key conflict"))
            status, listed = self._call(
                runtime, "GET", "/api/v1/dispatches?status=completed", owner)
            self.assertEqual(status, 200, listed)
            self.assertEqual(listed["count"], 1)
            self.assertEqual(listed["dispatches"][0]["dispatchId"], did)
            status, missing = self._call(
                runtime, "GET", "/api/v1/dispatches/dsp_missing", owner)
            self.assertEqual(status, 404)
            self.assertEqual(missing["error"], "dispatch not found")

            # Owner may also talk to the configured second bot via an ordinary thread.
            status, direct = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": SECOND, "title": "直接對話", "message": "直接問第二個 bot"})
            self.assertEqual(status, 200, direct)
            tid2 = direct["threadId"]
            deadline = time.monotonic() + 5
            direct_messages = []
            while time.monotonic() < deadline:
                status, page = self._call(
                    runtime, "GET",
                    "/api/v1/threads/%s/messages?after=0&limit=100" % tid2, owner)
                direct_messages = page["messages"]
                if len(direct_messages) >= 2:
                    break
                time.sleep(0.05)
            self.assertEqual([m["message"] for m in direct_messages],
                             ["直接問第二個 bot", "第二小幫手直接回覆。"])
            self.assertEqual(runtime.worker.errors, [])

    def test_dispatch_permissions_validation_and_isolation(self):
        self.model_calls = []
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv)
            runtime = env["runtime"]
            logins = env["logins"]
            logins.register_person(WS, "guest", "訪客")
            logins.register_person(WS, "visitor", "路人")
            guest = logins.issue_person(WS, "guest")
            visitor = logins.issue_person(WS, "visitor")
            bot1 = logins.issue(WS, PRIMARY)
            bot2 = logins.issue(WS, SECOND)
            owner = self._login(runtime)
            for token, expected in ((None, 401), (guest, 403), (visitor, 403),
                                    (bot1, 403), (bot2, 403)):
                status, _ = self._call(runtime, "GET", "/api/v1/dispatches", token)
                self.assertEqual(status, expected)
                status, _ = self._call(
                    runtime, "GET", "/api/v1/dispatches/dsp_missing", token)
                self.assertEqual(status, expected)
                status, _ = self._call(
                    runtime, "POST", "/api/v1/dispatches", token,
                    {"botId": SECOND, "message": "不應被接受"})
                self.assertEqual(status, expected)
            status, listed = self._call(
                runtime, "GET", "/api/v1/dispatches", owner)
            self.assertEqual(status, 200)
            self.assertEqual(listed["count"], 0)
            for body, expected_error in (
                    ({"botId": SECOND, "message": "x", "ownerId": "evil"},
                     "unexpected fields"),
                    ({"botId": SECOND, "message": "x", "workspace": "other"},
                     "unexpected fields"),
                    ({"botId": SECOND}, "invalid dispatch"),
                    ({"botId": "not-configured", "message": "x"},
                     "target bot not configured"),
                    ({"botId": OWNER, "message": "x"},
                     "target bot not configured"),
                    ({"botId": SECOND, "message": "api_key=abcd1234"},
                     "credential rejected")):
                status, out = self._call(
                    runtime, "POST", "/api/v1/dispatches", owner, body)
                self.assertEqual(status, 400, (body, out))
                self.assertEqual(out["error"], expected_error, (body, out))
            status, _ = self._call(
                runtime, "GET", "/api/v1/dispatches?status=weird", owner)
            self.assertEqual(status, 400)
            status, _ = self._call(
                runtime, "POST", "/api/v1/dispatches?extra=1", owner,
                {"botId": SECOND, "message": "x"})
            self.assertEqual(status, 400)
            status, listed2 = self._call(
                runtime, "GET", "/api/v1/dispatches", owner)
            self.assertEqual(listed2["count"], 0)
            self.assertEqual(self.model_calls, [])
            # Unmounted dispatch routes preserve the old person/bot status codes.
            env2 = self._make_env(srv, extra_bots=[{"id": SECOND, "name": SECOND_NAME}],
                                  attach_dispatch=False)
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            bot3 = env2["logins"].issue(WS, PRIMARY)
            for method, path, token, body, expected in (
                    ("GET", "/api/v1/dispatches", owner2, None, 403),
                    ("GET", "/api/v1/dispatches", bot3, None, 404),
                    ("POST", "/api/v1/dispatches", owner2,
                     {"botId": SECOND, "message": "x"}, 403),
                    ("POST", "/api/v1/dispatches", bot3,
                     {"botId": SECOND, "message": "x"}, 405)):
                status, _ = self._call(runtime2, method, path, token, body)
                self.assertEqual(status, expected, (method, path))

    def test_dispatch_pause_approval_restart_resumes_once(self):
        self.model_calls = []
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv)
            runtime = env["runtime"]
            dispatch = env["dispatch"]
            owner = self._login(runtime)
            status, created = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "title": "需審批派工",
                 "message": "需要審批的工作", "dedupKey": "approval-dispatch-1"})
            self.assertEqual(status, 200, created)
            did = created["dispatchId"]
            tid = created["threadId"]
            paused = self._wait_paused_dispatch(runtime, owner, did)
            aid = paused["dispatch"]["approvalId"]
            self.assertTrue(aid)
            self.assertEqual(paused["dispatch"]["assignmentStatus"], "queued")
            self.assertEqual(paused["dispatch"]["job"]["status"], "paused")
            self.assertEqual(len(self.model_calls), 1)
            status, page = self._call(
                runtime, "GET", "/api/v1/approvals?status=pending", owner)
            self.assertEqual(status, 200)
            self.assertEqual(page["count"], 1)
            self.assertEqual(page["approvals"][0]["approvalId"], aid)
            self.assertEqual(page["approvals"][0]["jobStatus"], "paused")
            self.assertEqual(
                [m["message"] for m in self._call(
                    runtime, "GET",
                    "/api/v1/threads/%s/messages?after=0&limit=100" % tid,
                    owner)[1]["messages"]],
                [paused["dispatch"]["workflowPrompt"]])

            # Stop and reopen the same data directory before deciding.
            dispatch.stop()
            runtime.stop()
            env2 = self._build_runtime(srv, env["directory"], env["config"])
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            status, reopened = self._call(
                runtime2, "GET", "/api/v1/dispatches/%s" % did, owner2)
            self.assertEqual(status, 200, reopened)
            self.assertEqual(reopened["status"], "paused")
            self.assertEqual(reopened["dispatch"]["approvalId"], aid)
            status, decided = self._call(
                runtime2, "POST", "/api/v1/approvals/%s/decision" % aid, owner2,
                {"decision": "approved", "selectedOption": "核准",
                 "note": "重啟後核准"})
            self.assertEqual(status, 200, decided)
            self.assertEqual(decided["result"]["status"], "completed")
            self.assertEqual(decided["result"]["reply"],
                             "審批後完成：第二小幫手已處理。")
            self.assertEqual(len(self.model_calls), 2)
            done = self._wait_dispatch(runtime2, owner2, did)
            self.assertEqual(done["status"], "completed")
            self.assertEqual(done["dispatch"]["approvalId"], None)
            self.assertEqual(done["dispatch"]["assignmentStatus"], "completed")
            status, messages = self._call(
                runtime2, "GET",
                "/api/v1/threads/%s/messages?after=0&limit=100" % tid, owner2)
            self.assertEqual([m["message"] for m in messages["messages"]], [
                paused["dispatch"]["workflowPrompt"],
                "審批後完成：第二小幫手已處理。"])
            status, usage = self._call(
                runtime2, "GET", "/api/v1/threads/%s/usage" % tid, owner2)
            self.assertEqual(usage["member"], SECOND)
            self.assertEqual(len(usage["usage"]["calls"]), 2)
            status, again = self._call(
                runtime2, "POST", "/api/v1/dispatches", owner2,
                {"botId": SECOND, "title": "需審批派工",
                 "message": "需要審批的工作", "dedupKey": "approval-dispatch-1"})
            self.assertEqual(status, 200)
            self.assertTrue(again["deduped"])
            self.assertEqual(again["dispatchId"], did)
            self.assertEqual(len(self.model_calls), 2)

    def test_dispatch_creation_recovery_from_creating_row(self):
        self.model_calls = []
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv)
            # Stop the first host, leave a durable "creating" row (as if the
            # process died after inserting the intent but before thread creation).
            env["dispatch"].stop()
            env["runtime"].stop()
            directory = env["directory"]
            paths = state_paths(directory)
            did = "dsp_recoverytest01"
            message = "恢復後回報"
            title = "恢復派工"
            request_hash = hashlib.sha256(json.dumps({
                "targetBotId": SECOND, "title": title, "message": message,
                "directThreadId": None, "sourceThreadId": None,
            }, sort_keys=True, ensure_ascii=False,
                separators=(",", ":")).encode("utf-8")).hexdigest()
            now = datetime.now(timezone.utc).isoformat(timespec="microseconds")
            store = Dispatch139Store(paths["dispatch"])
            store.insert({
                "dispatch_id": did, "workspace": WS, "owner_id": OWNER,
                "target_bot_id": SECOND, "title": title, "message": message,
                "dedup_key": "recovery-1", "request_hash": request_hash,
                "assignment_id": "", "thread_id": None,
                "trigger_message_id": None,
                "workflow_name": "dispatch139:" + did,
                "workflow_version": None, "workflow_prompt": None,
                "status": "creating", "reply": None,
                "reply_message_id": None, "failure_reason": None,
                "approval_id": None, "created_at": now, "updated_at": now,
                "completed_at": None,
            })
            env2 = self._build_runtime(srv, directory, env["config"])
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            out = self._wait_dispatch(runtime2, owner2, did)
            self.assertEqual(out["status"], "completed")
            view = out["dispatch"]
            self.assertEqual(view["reply"], "第二小幫手回報：已完成。")
            self.assertEqual(view["assignmentStatus"], "completed")
            self.assertTrue(view["threadId"])
            self.assertEqual(len(self.model_calls), 1)
            status, messages = self._call(
                runtime2, "GET",
                "/api/v1/threads/%s/messages?after=0&limit=100" % view["threadId"],
                owner2)
            self.assertEqual(len(messages["messages"]), 2)
            # Recovering again is idempotent (no duplicate thread/model call).
            env2["dispatch"].recover()
            self.assertEqual(len(self.model_calls), 1)
            self.assertEqual(len(env2["collab"].list_assignments(
                viewer_bot=SECOND)["assignments"]), 1)

    def test_dispatch_into_existing_owner_thread_returns_to_that_thread(self):
        self.model_calls = []
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv)
            runtime = env["runtime"]
            owner = self._login(runtime)
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": SECOND, "title": "既有對話串",
                 "message": "直接問：先建立對話串"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            deadline = time.monotonic() + 5
            messages = []
            while time.monotonic() < deadline:
                status, page = self._call(
                    runtime, "GET",
                    "/api/v1/threads/%s/messages?after=0&limit=100" % tid,
                    owner)
                messages = page["messages"]
                if len(messages) >= 2:
                    break
                time.sleep(0.05)
            self.assertEqual([m["message"] for m in messages],
                             ["直接問：先建立對話串", "第二小幫手直接回覆。"])
            status, created = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "threadId": tid, "title": "原串派工",
                 "message": "請回報工作狀態", "dedupKey": "existing-thread-1"})
            self.assertEqual(status, 200, created)
            self.assertEqual(created["threadId"], tid)
            did = created["dispatchId"]
            out = self._wait_dispatch(runtime, owner, did)
            self.assertEqual(out["status"], "completed")
            self.assertEqual(out["threadId"], tid)
            self.assertEqual(out["dispatch"]["reply"],
                             "第二小幫手回報：已完成。")
            status, page = self._call(
                runtime, "GET",
                "/api/v1/threads/%s/messages?after=0&limit=100" % tid, owner)
            self.assertEqual(len(page["messages"]), 4)
            self.assertEqual(page["messages"][-2]["message"],
                             out["dispatch"]["workflowPrompt"])
            self.assertEqual(page["messages"][-1]["message"],
                             "第二小幫手回報：已完成。")
            # Wrong-owner/wrong-bot/closed thread is rejected without leaking.
            status, bad = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "threadId": "thr_missing",
                 "message": "x"})
            self.assertEqual((status, bad["error"]),
                             (400, "dispatch thread unavailable"))


if __name__ == "__main__":
    import unittest
    unittest.main()
