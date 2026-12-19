"""Step 139a: cross-bot dispatch from a source thread via an isolated work
thread and trusted host-attributed result delivery back to the source once."""
from contextlib import closing
import http.client
import json
from pathlib import Path
import sqlite3
import tempfile
import time
from unittest import TestCase

from collab68 import CollabStore
from fishhub_standalone138 import (
    WorkDispatch139,
    build_registry,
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
PRIVATE_A = "PRIVATE-A-SECRET-只留在A串的私聊歷史"


class Step139aTests(TestCase):
    def setUp(self):
        self.model_calls = []
        self.worker_reply_override = None
        self.worker_final_override = None

    def _runner(self):
        calls = self.model_calls

        def runner(model_str, messages):
            last = messages[-1]["content"]
            system = messages[0]["content"] if messages else ""
            all_text = "\n".join(m.get("content", "") for m in messages)
            calls.append({"last": last, "system": system, "all": all_text})
            if "[APPROVED_TOOL_RESULT]" in last:
                reply = (self.worker_final_override
                         or "審批後完成：第二小幫手已處理。")
                return {"reply": reply,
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
                                 "detail": "跨 bot 派工測試"},
                    }, ensure_ascii=False),
                    "model": "fake-worker2-tool",
                    "usage": {"prompt_tokens": 12, "completion_tokens": 3,
                              "prompt_cache_hit_tokens": 0},
                }
            if "[指派給 第二小幫手]" in last:
                reply = (self.worker_reply_override
                         or "第二小幫手回報：已完成。")
                return {"reply": reply,
                        "model": "fake-worker2",
                        "usage": {"prompt_tokens": 14, "completion_tokens": 5,
                                  "prompt_cache_hit_tokens": 0}}
            if "PRIVATE-A-SECRET" in last or "主要私聊" in last:
                return {"reply": "主要 bot 私聊回覆。",
                        "model": "fake-primary",
                        "usage": {"prompt_tokens": 5, "completion_tokens": 1}}
            return {"reply": "主要 bot 一般回覆。", "model": "fake-primary",
                    "usage": {"prompt_tokens": 6, "completion_tokens": 2}}
        return runner

    def _build_runtime(self, srv, data_dir):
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
        runtime.start()
        dispatch.start()
        self.addCleanup(dispatch.stop)
        self.addCleanup(runtime.stop)
        return {
            "root": directory.parent, "directory": directory, "config": config,
            "paths": paths, "runtime": runtime, "dispatch": dispatch,
            "team": team, "collab": collab, "logins": logins,
        }

    def _make_env(self, srv, data_dir=None):
        root = data_dir.parent if data_dir is not None else Path(
            tempfile.mkdtemp(prefix="step139a_"))
        if data_dir is None:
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
                models_path=models, passphrase=PASSPHRASE, port=0)
        return self._build_runtime(srv, data_dir)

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
                data = resp.read()
                return resp.status, (json.loads(data.decode("utf-8"))
                                     if data else None)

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

    def _open_primary(self, runtime, owner, message=None):
        msg = message or (PRIVATE_A + " 主要私聊起點")
        status, opened = self._call(
            runtime, "POST", "/api/v1/threads", owner,
            {"botId": PRIMARY, "title": "A 私聊", "message": msg})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            messages = self._messages(runtime, owner, tid)
            if len(messages) >= 2:
                return tid, messages
            time.sleep(0.03)
        self.fail("primary thread did not receive first reply")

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
        self.fail("dispatch status %r not reached: %r" % (statuses, last))

    def _usage(self, runtime, token, tid):
        status, out = self._call(
            runtime, "GET", "/api/v1/threads/%s/usage" % tid, token)
        self.assertEqual(status, 200, out)
        return out

    def test_cross_bot_isolated_work_thread_and_single_source_result(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv)
            runtime = env["runtime"]
            owner = self._login(runtime)
            tid_a, messages_a = self._open_primary(runtime, owner)
            self.assertEqual([m["message"] for m in messages_a],
                             [PRIVATE_A + " 主要私聊起點", "主要 bot 私聊回覆。"])
            self.assertEqual(len(self.model_calls), 1)
            usage_a_before = self._usage(runtime, owner, tid_a)
            self.assertEqual(usage_a_before["member"], PRIMARY)
            self.assertEqual(len(usage_a_before["usage"]["calls"]), 1)

            body = {"botId": SECOND, "threadId": tid_a,
                    "title": "跨 bot 派工",
                    "message": "只執行這段跨 bot 任務",
                    "dedupKey": "cross-bot-1"}
            status, created = self._call(
                runtime, "POST", "/api/v1/dispatches", owner, body)
            self.assertEqual(status, 200, created)
            self.assertTrue(created["isolated"])
            self.assertEqual(created["sourceThreadId"], tid_a)
            tid_w = created["threadId"]
            self.assertEqual(created["workThreadId"], tid_w)
            self.assertNotEqual(tid_w, tid_a)
            did = created["dispatchId"]
            out = self._wait_dispatch(runtime, owner, did, ("completed",))
            view = out["dispatch"]
            self.assertEqual(view["status"], "completed")
            self.assertEqual(view["sourceThreadId"], tid_a)
            self.assertEqual(view["workThreadId"], tid_w)
            self.assertEqual(view["sourceDeliveryStatus"], "delivered")
            self.assertIsNone(view["sourceFailureReason"])
            self.assertTrue(view["sourceReplyMessageId"])
            self.assertEqual(view["reply"], "第二小幫手回報：已完成。")
            self.assertEqual(view["assignmentStatus"], "completed")

            # B's isolated work thread contains only the specified task + reply.
            work_messages = self._messages(runtime, owner, tid_w)
            self.assertEqual([m["message"] for m in work_messages], [
                view["workflowPrompt"], "第二小幫手回報：已完成。"])
            self.assertNotIn("PRIVATE-A-SECRET", "\n".join(
                m["message"] for m in work_messages))
            # B model saw only system + its task, never A's private history.
            self.assertEqual(len(self.model_calls), 2)
            b_call = self.model_calls[1]
            self.assertIn("你是 bot:worker-2", b_call["system"])
            self.assertNotIn("PRIVATE-A-SECRET", b_call["all"])
            self.assertNotIn("主要私聊", b_call["all"])
            # B credential cannot read A (delegated read denied).
            bot2 = env["logins"].issue(WS, SECOND)
            status, _ = self._call(
                runtime, "GET",
                "/api/v1/threads/%s/messages?after=0&limit=50" % tid_a, bot2)
            self.assertIn(status, (403, 404))
            with self.assertRaises(PermissionError):
                runtime.store.get_thread_messages(
                    workspace=WS, bot_id=SECOND, thread_id=tid_a)

            # A gets exactly one host-bridged result with real origin + dispatch id.
            after_a = self._messages(runtime, owner, tid_a)
            self.assertEqual(len(after_a), 3)
            bridge = after_a[2]
            self.assertEqual(bridge["senderKind"], "bot")
            self.assertEqual(bridge["senderId"], SECOND)
            self.assertNotIn(bridge["senderId"], (OWNER, PRIMARY))
            self.assertIn("dispatchId: " + did, bridge["message"])
            self.assertIn("sourceThreadId: " + tid_a, bridge["message"])
            self.assertIn("workThreadId: " + tid_w, bridge["message"])
            self.assertIn("fromBot: " + SECOND, bridge["message"])
            self.assertIn("status: completed", bridge["message"])
            self.assertIn("第二小幫手回報：已完成。", bridge["message"])
            # No self-trigger / extra reply queue job or model call.
            self.assertTrue(runtime.worker.wait_idle(3.0))
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual(len(self._messages(runtime, owner, tid_a)), 3)
            self.assertEqual(len(runtime.worker.list_jobs()), 2)
            self.assertEqual(runtime.worker.errors, [])

            # Usage attribution stays on each bot/thread, no double count.
            usage_w = self._usage(runtime, owner, tid_w)
            self.assertEqual(usage_w["member"], SECOND)
            self.assertEqual(len(usage_w["usage"]["calls"]), 1)
            self.assertEqual(
                usage_w["usage"]["calls"][0]["model"], "fake-worker2")
            self.assertEqual(
                (usage_w["usage"]["totals"]["input"],
                 usage_w["usage"]["totals"]["output"]), (14, 5))
            usage_a_after = self._usage(runtime, owner, tid_a)
            self.assertEqual(usage_a_after["member"], PRIMARY)
            self.assertEqual(len(usage_a_after["usage"]["calls"]), 1)
            self.assertEqual(
                (usage_a_after["usage"]["totals"]["input"],
                 usage_a_after["usage"]["totals"]["output"]), (5, 1))
            # Collab assignment complete and outbox finished.
            assignments = env["collab"].list_assignments(
                viewer_bot=SECOND)["assignments"]
            self.assertEqual(len(assignments), 1)
            self.assertEqual(assignments[0]["status"], "completed")
            self.assertIn("assignment.finished", [
                e["type"] for e in env["collab"].outbox_events()])

            # Resend is idempotent: no new model/message/bridge/usage.
            status, resent = self._call(
                runtime, "POST", "/api/v1/dispatches", owner, body)
            self.assertEqual(status, 200, resent)
            self.assertTrue(resent["deduped"])
            self.assertEqual(resent["dispatchId"], did)
            self.assertEqual(resent["sourceThreadId"], tid_a)
            self.assertEqual(resent["workThreadId"], tid_w)
            self.assertEqual(resent["sourceDeliveryStatus"], "delivered")
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual(len(self._messages(runtime, owner, tid_a)), 3)
            self.assertEqual(len(self._messages(runtime, owner, tid_w)), 2)
            self.assertEqual(len(self._usage(
                runtime, owner, tid_w)["usage"]["calls"]), 1)
            status, conflict = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                dict(body, message="不同跨 bot 內容"))
            self.assertEqual((status, conflict["error"]),
                             (409, "dispatch dedup key conflict"))

            # Explicit sourceThreadId also works and creates another isolated thread.
            status, explicit = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "sourceThreadId": tid_a,
                 "title": "明確來源串派工", "message": "明確來源串任務",
                 "dedupKey": "cross-explicit-1"})
            self.assertEqual(status, 200, explicit)
            self.assertTrue(explicit["isolated"])
            self.assertEqual(explicit["sourceThreadId"], tid_a)
            self.assertNotEqual(explicit["workThreadId"], tid_w)
            explicit_done = self._wait_dispatch(
                runtime, owner, explicit["dispatchId"], ("completed",))
            self.assertEqual(explicit_done["sourceDeliveryStatus"], "delivered")
            self.assertEqual(len(self._messages(runtime, owner, tid_a)), 4)
            self.assertEqual(len(self.model_calls), 3)

    def test_cross_bot_approval_approve_restart_and_deny(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv)
            runtime = env["runtime"]
            owner = self._login(runtime)
            tid_a, _ = self._open_primary(runtime, owner)
            status, created = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "threadId": tid_a,
                 "title": "跨 bot 審批", "message": "需要審批的跨 bot 任務",
                 "dedupKey": "cross-approval-1"})
            self.assertEqual(status, 200, created)
            did = created["dispatchId"]
            tid_w = created["threadId"]
            paused = self._wait_dispatch(runtime, owner, did, ("paused",))
            aid = paused["dispatch"]["approvalId"]
            self.assertTrue(aid)
            self.assertEqual(paused["sourceThreadId"], tid_a)
            self.assertEqual(paused["workThreadId"], tid_w)
            self.assertEqual(len(self.model_calls), 2)  # primary 1 + worker tool 1
            self.assertEqual(len(self._messages(runtime, owner, tid_a)), 2)
            self.assertEqual(len(self._messages(runtime, owner, tid_w)), 1)
            env["dispatch"].stop()
            runtime.stop()
            env2 = self._make_env(srv, data_dir=env["directory"])
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            status, reopened = self._call(
                runtime2, "GET", "/api/v1/dispatches/%s" % did, owner2)
            self.assertEqual(status, 200, reopened)
            self.assertEqual(reopened["status"], "paused")
            self.assertEqual(reopened["sourceThreadId"], tid_a)
            self.assertEqual(reopened["dispatch"]["approvalId"], aid)
            status, decided = self._call(
                runtime2, "POST", "/api/v1/approvals/%s/decision" % aid,
                owner2, {"decision": "approved", "selectedOption": "核准"})
            self.assertEqual(status, 200, decided)
            self.assertEqual(decided["result"]["reply"],
                             "審批後完成：第二小幫手已處理。")
            done = self._wait_dispatch(runtime2, owner2, did, ("completed",))
            self.assertEqual(done["sourceDeliveryStatus"], "delivered")
            self.assertEqual(len(self.model_calls), 3)
            self.assertTrue(all("PRIVATE-A-SECRET" not in c["all"]
                                for c in self.model_calls[1:]))
            a_messages = self._messages(runtime2, owner2, tid_a)
            self.assertEqual(len(a_messages), 3)
            self.assertIn("status: completed", a_messages[2]["message"])
            self.assertIn("審批後完成：第二小幫手已處理。",
                          a_messages[2]["message"])
            usage_w = self._usage(runtime2, owner2, tid_w)
            self.assertEqual(len(usage_w["usage"]["calls"]), 2)
            self.assertEqual(
                (usage_w["usage"]["totals"]["input"],
                 usage_w["usage"]["totals"]["output"]), (28, 9))
            self.assertEqual(len(self.model_calls), 3)
            # Second restart readback: bridge once, no rerun.
            env2["dispatch"].stop()
            runtime2.stop()
            env3 = self._make_env(srv, data_dir=env["directory"])
            runtime3 = env3["runtime"]
            owner3 = self._login(runtime3)
            status, readback = self._call(
                runtime3, "GET", "/api/v1/dispatches/%s" % did, owner3)
            self.assertEqual(status, 200)
            self.assertEqual(readback["status"], "completed")
            self.assertEqual(readback["sourceDeliveryStatus"], "delivered")
            self.assertEqual(len(self._messages(runtime3, owner3, tid_a)), 3)
            self.assertEqual(len(self.model_calls), 3)
            status, resent = self._call(
                runtime3, "POST", "/api/v1/dispatches", owner3,
                {"botId": SECOND, "threadId": tid_a,
                 "title": "跨 bot 審批", "message": "需要審批的跨 bot 任務",
                 "dedupKey": "cross-approval-1"})
            self.assertEqual(status, 200)
            self.assertTrue(resent["deduped"])
            self.assertEqual(len(self._messages(runtime3, owner3, tid_a)), 3)
            self.assertEqual(len(self.model_calls), 3)

        # Deny variant on a fresh dataset.
        self.model_calls = []
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv)
            runtime = env["runtime"]
            owner = self._login(runtime)
            tid_a, _ = self._open_primary(runtime, owner)
            status, created = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "threadId": tid_a,
                 "title": "跨 bot 拒絕", "message": "需要審批的跨 bot 任務",
                 "dedupKey": "cross-denial-1"})
            self.assertEqual(status, 200, created)
            did = created["dispatchId"]
            paused = self._wait_dispatch(runtime, owner, did, ("paused",))
            aid = paused["dispatch"]["approvalId"]
            status, denied = self._call(
                runtime, "POST", "/api/v1/approvals/%s/decision" % aid,
                owner, {"decision": "denied", "note": "不要做"})
            self.assertEqual(status, 200, denied)
            self.assertEqual(denied["result"]["status"], "denied")
            done = self._wait_dispatch(runtime, owner, did, ("completed",))
            self.assertEqual(done["sourceDeliveryStatus"], "delivered")
            self.assertEqual(done["dispatch"]["reply"], "已拒絕，未處理。")
            a_messages = self._messages(runtime, owner, tid_a)
            self.assertEqual(len(a_messages), 3)
            self.assertIn("status: denied", a_messages[2]["message"])
            self.assertIn("已拒絕，未處理。", a_messages[2]["message"])
            self.assertEqual(len(self.model_calls), 3)
            self.assertEqual(len(runtime.worker.list_jobs()), 2)

    def test_cross_bot_source_closed_and_delivery_retry_no_rerun(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv)
            runtime = env["runtime"]
            owner = self._login(runtime)
            tid_a, _ = self._open_primary(runtime, owner)
            status, created = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "threadId": tid_a,
                 "title": "來源關閉", "message": "需要審批的跨 bot 任務",
                 "dedupKey": "cross-source-closed-1"})
            self.assertEqual(status, 200, created)
            did = created["dispatchId"]
            tid_w = created["threadId"]
            paused = self._wait_dispatch(runtime, owner, did, ("paused",))
            aid = paused["dispatch"]["approvalId"]
            runtime.store.set_thread_status(WS, tid_a, "closed")
            status, approved = self._call(
                runtime, "POST", "/api/v1/approvals/%s/decision" % aid,
                owner, {"decision": "approved", "selectedOption": "核准"})
            self.assertEqual(status, 200, approved)
            failed = self._wait_dispatch(runtime, owner, did, ("failed",))
            self.assertEqual(failed["sourceDeliveryStatus"], "failed")
            self.assertEqual(failed["sourceFailureReason"], "source_closed")
            self.assertEqual(failed["failureReason"], "source_closed")
            self.assertEqual(failed["dispatch"]["reply"],
                             "審批後完成：第二小幫手已處理。")
            self.assertEqual(len(self.model_calls), 3)
            self.assertEqual(len(self._messages(runtime, owner, tid_w)), 2)
            self.assertEqual(len(self._messages(runtime, owner, tid_a)), 2)
            status, resent = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "threadId": tid_a,
                 "title": "來源關閉", "message": "需要審批的跨 bot 任務",
                 "dedupKey": "cross-source-closed-1"})
            self.assertEqual(status, 200)
            self.assertTrue(resent["deduped"])
            self.assertEqual(resent["status"], "failed")
            self.assertEqual(resent["sourceFailureReason"], "source_closed")
            self.assertEqual(len(self.model_calls), 3)
            self.assertEqual(len(self._messages(runtime, owner, tid_w)), 2)

        # Delivery failure (store error) is observable and resend retries only
        # the bridge, without rerunning the worker model or duplicating usage.
        self.model_calls = []
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv)
            runtime = env["runtime"]
            owner = self._login(runtime)
            tid_a, _ = self._open_primary(runtime, owner)
            original_bridge = runtime.store.post_host_bridge_message
            attempts = {"n": 0}

            def failing_bridge(**kwargs):
                attempts["n"] += 1
                raise OSError("simulated bridge store failure")
            runtime.store.post_host_bridge_message = failing_bridge
            body = {"botId": SECOND, "threadId": tid_a,
                    "title": "送達失敗", "message": "跨 bot 送達失敗任務",
                    "dedupKey": "cross-delivery-1"}
            status, created = self._call(
                runtime, "POST", "/api/v1/dispatches", owner, body)
            self.assertEqual(status, 200, created)
            did = created["dispatchId"]
            tid_w = created["threadId"]
            failed = self._wait_dispatch(runtime, owner, did, ("failed",))
            self.assertEqual(failed["sourceDeliveryStatus"], "failed")
            self.assertEqual(failed["sourceFailureReason"],
                             "source_delivery_failed")
            self.assertEqual(failed["failureReason"], "source_delivery_failed")
            self.assertEqual(failed["dispatch"]["reply"],
                             "第二小幫手回報：已完成。")
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual(len(self._messages(runtime, owner, tid_a)), 2)
            self.assertEqual(len(self._messages(runtime, owner, tid_w)), 2)
            self.assertTrue(runtime.worker.wait_idle(2.0))
            self.assertEqual(attempts["n"], 1)
            self.assertEqual(len(self.model_calls), 2)
            runtime.store.post_host_bridge_message = original_bridge
            status, retried = self._call(
                runtime, "POST", "/api/v1/dispatches", owner, body)
            self.assertEqual(status, 200, retried)
            self.assertTrue(retried["deduped"])
            self.assertEqual(retried["status"], "completed")
            self.assertEqual(retried["sourceDeliveryStatus"], "delivered")
            a_messages = self._messages(runtime, owner, tid_a)
            self.assertEqual(len(a_messages), 3)
            self.assertEqual(a_messages[2]["senderId"], SECOND)
            self.assertIn("第二小幫手回報：已完成。", a_messages[2]["message"])
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual(len(self._usage(
                runtime, owner, tid_w)["usage"]["calls"]), 1)
            self.assertEqual(len(self._usage(
                runtime, owner, tid_a)["usage"]["calls"]), 1)
            status, resent = self._call(
                runtime, "POST", "/api/v1/dispatches", owner, body)
            self.assertEqual(status, 200)
            self.assertTrue(resent["deduped"])
            self.assertEqual(len(self._messages(runtime, owner, tid_a)), 3)
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual(len(runtime.worker.list_jobs()), 2)

    @staticmethod
    def _body(length):
        prefix = "長回覆正文：中文與換行\n\t"
        tail = "TAIL"
        fill = "甲乙丙丁\n" * ((length // 5) + 2)
        middle = fill[:length - len(prefix) - len(tail)]
        body = prefix + middle + tail
        assert len(body) == length and body.endswith(tail)
        return body

    def test_cross_bot_long_reply_boundaries_preserve_full_body_and_metadata(self):
        for length in (28000, 28001, 32000):
            with self.subTest(length=length):
                self.model_calls = []
                self.worker_reply_override = self._body(length)
                with LocalAgyLoopbackServer(runner=self._runner()) as srv:
                    env = self._make_env(srv)
                    runtime = env["runtime"]
                    owner = self._login(runtime)
                    tid_a, _ = self._open_primary(runtime, owner)
                    # General user message limit remains 32000 (not relaxed).
                    status, _ = self._call(
                        runtime, "POST",
                        "/api/v1/threads/%s/messages" % tid_a, owner,
                        {"message": "x" * 32001})
                    self.assertIn(status, (400, 413))
                    body = self.worker_reply_override
                    status, created = self._call(
                        runtime, "POST", "/api/v1/dispatches", owner,
                        {"botId": SECOND, "threadId": tid_a,
                         "title": "長回覆", "message": "請回覆長正文",
                         "dedupKey": "long-%d" % length})
                    self.assertEqual(status, 200, created)
                    did = created["dispatchId"]
                    tid_w = created["threadId"]
                    done = self._wait_dispatch(runtime, owner, did,
                                               ("completed",))
                    self.assertEqual(done["dispatch"]["reply"], body)
                    self.assertEqual(len(done["dispatch"]["reply"]), length)
                    self.assertEqual(done["sourceDeliveryStatus"], "delivered")
                    work = self._messages(runtime, owner, tid_w)
                    self.assertEqual(work[1]["message"], body)
                    a_messages = self._messages(runtime, owner, tid_a)
                    self.assertEqual(len(a_messages), 3)
                    bridge = a_messages[2]
                    self.assertEqual(bridge["message"], body)
                    self.assertEqual(len(bridge["message"]), length)
                    self.assertTrue(bridge["message"].endswith("TAIL"))
                    self.assertIn("中文與換行\n\t", bridge["message"])
                    meta = bridge["bridge"]
                    self.assertEqual(meta["dispatchId"], did)
                    self.assertEqual(meta["sourceThreadId"], tid_a)
                    self.assertEqual(meta["workThreadId"], tid_w)
                    self.assertEqual(meta["fromBot"], SECOND)
                    self.assertEqual(meta["deliveredBy"], "host")
                    self.assertEqual(meta["status"], "completed")
                    self.assertEqual(bridge["dispatchId"], did)
                    self.assertEqual(bridge["sourceThreadId"], tid_a)
                    self.assertEqual(bridge["workThreadId"], tid_w)
                    self.assertEqual(bridge["fromBot"], SECOND)
                    self.assertEqual(bridge["deliveredBy"], "host")
                    self.assertEqual(bridge["bridgeStatus"], "completed")
                    self.assertEqual(len(self.model_calls), 2)
                    self.assertEqual(len(self._usage(
                        runtime, owner, tid_w)["usage"]["calls"]), 1)
                    self.assertEqual(len(self._usage(
                        runtime, owner, tid_a)["usage"]["calls"]), 1)
                    # Resend: no duplicate bridge / model / usage.
                    status, resent = self._call(
                        runtime, "POST", "/api/v1/dispatches", owner,
                        {"botId": SECOND, "threadId": tid_a,
                         "title": "長回覆", "message": "請回覆長正文",
                         "dedupKey": "long-%d" % length})
                    self.assertEqual(status, 200)
                    self.assertTrue(resent["deduped"])
                    self.assertEqual(len(self._messages(
                        runtime, owner, tid_a)), 3)
                    self.assertEqual(len(self.model_calls), 2)
                    if length == 32000:
                        env["dispatch"].stop()
                        runtime.stop()
                        env2 = self._make_env(srv, data_dir=env["directory"])
                        runtime2 = env2["runtime"]
                        owner2 = self._login(runtime2)
                        status, readback = self._call(
                            runtime2, "GET",
                            "/api/v1/dispatches/%s" % did, owner2)
                        self.assertEqual(status, 200)
                        self.assertEqual(readback["status"], "completed")
                        self.assertEqual(readback["sourceDeliveryStatus"],
                                         "delivered")
                        reopened_a = self._messages(runtime2, owner2, tid_a)
                        self.assertEqual(len(reopened_a), 3)
                        self.assertEqual(reopened_a[2]["message"], body)
                        self.assertEqual(
                            reopened_a[2]["bridge"]["dispatchId"], did)
                        self.assertEqual(len(self.model_calls), 2)
                        self.assertEqual(len(runtime2.worker.list_jobs()), 2)

    def test_cross_bot_long_approval_restart_preserves_body_no_double_usage(self):
        body = self._body(32000)
        self.worker_final_override = body
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv)
            runtime = env["runtime"]
            owner = self._login(runtime)
            tid_a, _ = self._open_primary(runtime, owner)
            body_req = {"botId": SECOND, "threadId": tid_a,
                        "title": "長審批", "message": "需要審批",
                        "dedupKey": "long-approval-1"}
            status, created = self._call(
                runtime, "POST", "/api/v1/dispatches", owner, body_req)
            self.assertEqual(status, 200, created)
            did = created["dispatchId"]
            tid_w = created["threadId"]
            paused = self._wait_dispatch(runtime, owner, did, ("paused",))
            aid = paused["dispatch"]["approvalId"]
            self.assertEqual(len(self.model_calls), 2)
            env["dispatch"].stop()
            runtime.stop()
            env2 = self._make_env(srv, data_dir=env["directory"])
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            status, decided = self._call(
                runtime2, "POST", "/api/v1/approvals/%s/decision" % aid,
                owner2, {"decision": "approved", "selectedOption": "核准"})
            self.assertEqual(status, 200, decided)
            self.assertEqual(decided["result"]["reply"], body)
            done = self._wait_dispatch(runtime2, owner2, did, ("completed",))
            self.assertEqual(done["sourceDeliveryStatus"], "delivered")
            self.assertEqual(done["dispatch"]["reply"], body)
            self.assertEqual(len(self.model_calls), 3)
            a_messages = self._messages(runtime2, owner2, tid_a)
            self.assertEqual(len(a_messages), 3)
            self.assertEqual(a_messages[2]["message"], body)
            meta = a_messages[2]["bridge"]
            self.assertEqual(meta["status"], "completed")
            self.assertEqual(meta["dispatchId"], did)
            self.assertEqual(meta["sourceThreadId"], tid_a)
            self.assertEqual(meta["workThreadId"], tid_w)
            usage_w = self._usage(runtime2, owner2, tid_w)
            self.assertEqual(len(usage_w["usage"]["calls"]), 2)
            self.assertEqual(
                (usage_w["usage"]["totals"]["input"],
                 usage_w["usage"]["totals"]["output"]), (28, 9))
            self.assertEqual(len(self._usage(
                runtime2, owner2, tid_a)["usage"]["calls"]), 1)
            self.assertTrue(runtime2.worker.wait_idle(2.0))
            self.assertEqual(len(runtime2.worker.list_jobs()), 2)
            status, resent = self._call(
                runtime2, "POST", "/api/v1/dispatches", owner2, body_req)
            self.assertEqual(status, 200)
            self.assertTrue(resent["deduped"])
            self.assertEqual(len(self._messages(runtime2, owner2, tid_a)), 3)
            self.assertEqual(len(self.model_calls), 3)
            env2["dispatch"].stop()
            runtime2.stop()
            env3 = self._make_env(srv, data_dir=env["directory"])
            runtime3 = env3["runtime"]
            owner3 = self._login(runtime3)
            status, readback = self._call(
                runtime3, "GET", "/api/v1/dispatches/%s" % did, owner3)
            self.assertEqual(status, 200)
            self.assertEqual(readback["status"], "completed")
            reopened = self._messages(runtime3, owner3, tid_a)
            self.assertEqual(len(reopened), 3)
            self.assertEqual(reopened[2]["message"], body)
            self.assertEqual(len(self.model_calls), 3)

    def test_bridge_readback_verification_gates_delivery_and_retry(self):
        body = self._body(32000)
        self.worker_reply_override = body
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv)
            runtime = env["runtime"]
            owner = self._login(runtime)
            tid_a, _ = self._open_primary(runtime, owner)
            original_read = runtime.store.get_thread_message_by_delivery

            def truncated_read(**kwargs):
                stored = original_read(**kwargs)
                if type(stored) is dict and type(stored.get("message")) is str:
                    stored = dict(stored)
                    stored["message"] = stored["message"][:28000]
                return stored
            runtime.store.get_thread_message_by_delivery = truncated_read
            body_req = {"botId": SECOND, "threadId": tid_a,
                        "title": "驗證失敗", "message": "請回覆長正文",
                        "dedupKey": "verify-1"}
            status, created = self._call(
                runtime, "POST", "/api/v1/dispatches", owner, body_req)
            self.assertEqual(status, 200, created)
            did = created["dispatchId"]
            failed = self._wait_dispatch(runtime, owner, did, ("failed",))
            self.assertEqual(failed["sourceDeliveryStatus"], "failed")
            self.assertEqual(failed["sourceFailureReason"],
                             "source_delivery_verification_failed")
            self.assertEqual(failed["failureReason"],
                             "source_delivery_verification_failed")
            self.assertEqual(failed["dispatch"]["reply"], body)
            self.assertEqual(len(self.model_calls), 2)
            status, retried_failed = self._call(
                runtime, "POST", "/api/v1/dispatches", owner, body_req)
            self.assertEqual(status, 200)
            self.assertTrue(retried_failed["deduped"])
            self.assertEqual(retried_failed["status"], "failed")
            self.assertEqual(len(self.model_calls), 2)
            runtime.store.get_thread_message_by_delivery = original_read
            status, retried = self._call(
                runtime, "POST", "/api/v1/dispatches", owner, body_req)
            self.assertEqual(status, 200)
            self.assertTrue(retried["deduped"])
            self.assertEqual(retried["status"], "completed")
            self.assertEqual(retried["sourceDeliveryStatus"], "delivered")
            a_messages = self._messages(runtime, owner, tid_a)
            self.assertEqual(len(a_messages), 3)
            self.assertEqual(a_messages[2]["message"], body)
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual(len(self._usage(
                runtime, owner, tid_a)["usage"]["calls"]), 1)


if __name__ == "__main__":
    import unittest
    unittest.main()
