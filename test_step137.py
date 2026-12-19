"""Step 137: headless owner approval workflow over existing login HTTP."""
from contextlib import closing
from datetime import datetime, timezone
import http.client
import json
from pathlib import Path
from tempfile import mkdtemp
from unittest import TestCase
from unittest.mock import patch

from agent_loop77 import (AgentToolCatalog77, AgentTurnRunner77,
                          ApprovalGateStore77)
from eventstream92 import EventLog92
from host_assembly135 import assemble_thread_host135
from host_auth72 import HostLogins
from live_model74 import LocalAgyLoopbackServer
from providers29 import ProviderRegistry
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from workflow_host71 import WorkflowHost

WS = "home"
LOCAL = "miki-local"
OWNER = "cmeow"
GUEST = "guest"
VISITOR = "visitor"
PASSPHRASE = "correct-horse-battery"
NOW = datetime(2026, 12, 18, 3, 0, tzinfo=timezone.utc)
NOW_EPOCH = NOW.timestamp()


class Step137Tests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="step137_"))
        team_db = self.root / (WS + ".db")
        team = TeamGovStore(team_db)
        team.register_bot(bot_id=LOCAL, name="本地未晞")
        team.register_engine(instance_id="local", name="Local", models=["m"])
        WorkflowHost({WS: team_db}, lambda ctx: ctx)
        self.logins = HostLogins({WS: team_db})
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        self.logins.register_person(WS, GUEST, "訪客")
        self.logins.register_person(WS, VISITOR, "路人")
        self.rooms = self.root / "rooms.db"
        self.store = ThreadRoomStore(self.rooms)
        self.store.register_member(WS, LOCAL, "本地未晞", "", False)
        self.agent = self.root / "agent.db"
        self.events = self.root / "events.db"
        self.usage_db = self.root / "usage.db"
        self.journal = self.root / "usage_journal.db"
        self.notes = self.root / "notes.db"
        clock = lambda: NOW
        self.gate = ApprovalGateStore77(self.agent, clock=clock)
        self.catalog = AgentToolCatalog77()
        self.tool_calls = []
        self.catalog.register(
            "send_mail", description="gated", requires_approval=True,
            handler=lambda args: self.tool_calls.append(args) or "sent")
        self.log = EventLog92(self.events)
        self.runner = AgentTurnRunner77(
            self.gate, self.catalog, clock=clock, events=self.log)
        self.model_calls = []
        self.guest_token = self.logins.issue_person(WS, GUEST)
        self.visitor_token = self.logins.issue_person(WS, VISITOR)
        self.bot_token = self.logins.issue(WS, LOCAL)

    def _model_runner(self, variant="approve"):
        def runner(model_str, messages):
            self.model_calls.append([dict(m) for m in messages])
            last = messages[-1]["content"]
            if "[APPROVED_TOOL_RESULT]" in last:
                if variant == "fail_after_approval":
                    return {"status": 500, "error": "simulated model outage"}
                return {"reply": "寄好了", "model": "fake-final",
                        "usage": {"prompt_tokens": 12, "completion_tokens": 4,
                                  "prompt_cache_hit_tokens": 2}}
            if "[HUMAN_DECISION]" in last:
                return {"reply": "已取消，不會寄出", "model": "fake-denied",
                        "usage": {"prompt_tokens": 10, "completion_tokens": 3}}
            if "寄信" in last:
                return {
                    "reply": json.dumps(
                        {"type": "tool_call", "tool": "send_mail",
                         "args": {"to": "owner@example.test"}},
                        ensure_ascii=False),
                    "model": "fake-tool",
                    "usage": {"prompt_tokens": 8, "completion_tokens": 2},
                }
            return {"reply": "普通回覆", "model": "fake-plain",
                    "usage": {"prompt_tokens": 5, "completion_tokens": 1}}
        return runner

    def _runtime(self, srv, **overrides):
        registry = ProviderRegistry()
        registry.add("main", base_url=srv.base_url, model="fake-model-high")
        kwargs = dict(
            workspace=WS, owner_id=OWNER, owner_name="吸貓", bot_id=LOCAL,
            rooms_path=self.rooms, agent_path=self.agent, events_path=self.events,
            logins=self.logins, registry=registry, model_timeout=3.0,
            usage_path=self.usage_db, journal_path=self.journal,
            usage_clock=lambda: NOW_EPOCH, notifications_path=self.notes,
            catalog=self.catalog, gate=self.gate, runner=self.runner,
            store=self.store, log=self.log, mount_owner_approval=True)
        kwargs.update(overrides)
        runtime = assemble_thread_host135(**kwargs)
        runtime.set_owner_passphrase(OWNER, PASSPHRASE)
        runtime.start()
        self.addCleanup(runtime.stop)
        return runtime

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

    def _open_paused(self, runtime, owner, message="請幫我寄信"):
        status, opened = self._call(
            runtime, "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "審批", "message": message})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(runtime.worker.wait_idle(5.0))
        status, page = self._call(
            runtime, "GET", "/api/v1/approvals?status=pending", owner)
        self.assertEqual(status, 200, page)
        self.assertEqual(page["count"], 1, page)
        item = page["approvals"][0]
        return tid, item["approvalId"], item["turnId"], item

    def test_cross_identity_rejection_on_all_owner_approval_routes(self):
        with LocalAgyLoopbackServer(runner=self._model_runner()) as srv:
            runtime = self._runtime(srv)
            owner = self._owner_login(runtime)
            tid, aid, turn_id, item = self._open_paused(runtime, owner)
            self.assertEqual(
                (item["status"], item["tool"], item["threadId"],
                 item["turnId"], item["jobStatus"], item["turnStatus"]),
                ("pending", "send_mail", tid, turn_id, "paused",
                 "awaiting_approval"))
            self.assertEqual(self.tool_calls, [])
            self.assertEqual(len(self.model_calls), 1)
            checks = (
                ("GET", "/api/v1/approvals", None),
                ("GET", "/api/v1/approvals/%s" % aid, None),
                ("GET", "/api/v1/approvals/%s/result" % aid, None),
                ("GET", "/api/v1/threads/%s/usage" % tid, None),
                ("POST", "/api/v1/approvals/%s/decision" % aid,
                 {"decision": "approved"}),
            )
            for method, path, body in checks:
                status, _out = self._call(runtime, method, path, None, body)
                self.assertEqual(status, 401, (method, path))
                for label, token in (
                        ("guest", self.guest_token),
                        ("visitor", self.visitor_token),
                        ("bot", self.bot_token)):
                    status, out = self._call(runtime, method, path, token, body)
                    self.assertEqual(status, 403, (label, method, path, out))
            status, page = self._call(
                runtime, "GET", "/api/v1/approvals?status=pending", owner)
            self.assertEqual(status, 200)
            self.assertEqual(page["count"], 1)
            self.assertEqual(page["approvals"][0]["status"], "pending")
            self.assertEqual(self.tool_calls, [])
            self.assertEqual(len(self.model_calls), 1)
            self.assertEqual([m["message"] for m in self._messages(runtime, owner, tid)],
                             ["請幫我寄信"])
            self.assertEqual([j["status"] for j in runtime.worker.list_jobs()],
                             ["paused"])

    def test_owner_approve_resume_result_usage_and_resend_no_rerun(self):
        with LocalAgyLoopbackServer(runner=self._model_runner()) as srv:
            runtime = self._runtime(srv)
            owner = self._owner_login(runtime)
            tid, aid, turn_id, _item = self._open_paused(runtime, owner)
            # Pending result and same-thread usage are visible before decision.
            status, pending_result = self._call(
                runtime, "GET", "/api/v1/approvals/%s/result" % aid, owner)
            self.assertEqual(status, 200, pending_result)
            self.assertEqual(pending_result["result"]["status"],
                             "awaiting_approval")
            self.assertIsNone(pending_result["result"]["reply"])
            self.assertEqual(len(pending_result["usage"]["calls"]), 1)
            status, pending_usage = self._call(
                runtime, "GET", "/api/v1/threads/%s/usage" % tid, owner)
            self.assertEqual(status, 200, pending_usage)
            self.assertEqual(pending_usage["usage"]["calls"][0]["model"],
                             "fake-tool")

            status, decided = self._call(
                runtime, "POST", "/api/v1/approvals/%s/decision" % aid, owner,
                {"decision": "approved", "note": "可以寄"})
            self.assertEqual(status, 200, decided)
            self.assertTrue(decided["ok"])
            self.assertEqual(
                (decided["decision"], decided["decisionIdempotent"],
                 decided["resumed"], decided["resumeError"]),
                ("approved", False, True, None))
            self.assertEqual(
                (decided["threadId"], decided["turnId"], decided["botId"]),
                (tid, turn_id, LOCAL))
            result = decided["result"]
            self.assertEqual(
                (result["status"], result["approvalStatus"], result["turnStatus"],
                 result["jobStatus"], result["modelStatus"],
                 result["deliveryStatus"], result["eventStatus"],
                 result["failureReason"], result["reply"],
                 result["toolExecuted"], result["tool"],
                 result["steps"]),
                ("completed", "approved", "completed", "done", "completed",
                 "delivered", "sent", None, "寄好了", True, "send_mail",
                 2))
            self.assertEqual(
                (result["toolOutput"]["ok"], result["toolOutput"]["tool"],
                 result["toolOutput"]["preview"]),
                (True, "send_mail", "sent"))
            self.assertEqual(
                (decided["approval"]["status"], decided["approval"]["decisionBy"],
                 decided["approval"]["note"]),
                ("approved", OWNER, "可以寄"))
            self.assertEqual(
                (decided["job"]["status"], decided["job"]["modelStatus"],
                 decided["job"]["deliveryStatus"], decided["job"]["eventStatus"]),
                ("done", "completed", "delivered", "sent"))
            self.assertEqual(self.tool_calls, [{"to": "owner@example.test"}])
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual(
                [m["message"] for m in self._messages(runtime, owner, tid)],
                ["請幫我寄信", "寄好了"])
            usage = decided["usage"]
            self.assertEqual(len(usage["calls"]), 2)
            self.assertEqual(
                [(c["model"], c["inputTokens"], c["outputTokens"],
                  c["cachedInputTokens"], c["cacheReported"]) for c in usage["calls"]],
                [("fake-tool", 8, 2, None, False),
                 ("fake-final", 12, 4, 2, True)])
            self.assertEqual(
                (usage["currentContext"]["promptTokens"],
                 usage["currentContext"]["cachedPromptTokens"],
                 usage["currentContext"]["outputTokens"]),
                (12, 2, 4))
            self.assertEqual(
                (usage["totals"]["turns"], usage["totals"]["input"],
                 usage["totals"]["output"], usage["totals"]["cachedInput"],
                 usage["totals"]["cacheReportedTurns"],
                 usage["totals"]["cacheUnreportedTurns"],
                 usage["totals"]["cachedInputComplete"], usage["totals"]["costUsd"]),
                (2, 20, 6, 2, 1, 1, False, 0.0))

            status, got_result = self._call(
                runtime, "GET", "/api/v1/approvals/%s/result" % aid, owner)
            self.assertEqual(status, 200, got_result)
            self.assertEqual(got_result["result"]["reply"], "寄好了")
            self.assertEqual(got_result["result"]["toolExecuted"], True)
            self.assertEqual(got_result["job"]["status"], "done")
            self.assertEqual(len(got_result["usage"]["calls"]), 2)
            self.assertEqual(got_result["usage"]["currentContext"]["promptTokens"], 12)
            status, got_usage = self._call(
                runtime, "GET", "/api/v1/threads/%s/usage" % tid, owner)
            self.assertEqual(status, 200, got_usage)
            self.assertEqual(len(got_usage["usage"]["calls"]), 2)
            self.assertEqual(got_usage["usage"]["totals"]["input"], 20)
            status, got_detail = self._call(
                runtime, "GET", "/api/v1/approvals/%s" % aid, owner)
            self.assertEqual(status, 200, got_detail)
            self.assertEqual(got_detail["approval"]["status"], "approved")

            # Resend same decision: no tool/model/reply/usage rerun.
            status, resend = self._call(
                runtime, "POST", "/api/v1/approvals/%s/decision" % aid, owner,
                {"decision": "approved"})
            self.assertEqual(status, 200, resend)
            self.assertTrue(resend["decisionIdempotent"])
            self.assertTrue(resend["idempotent"])
            self.assertFalse(resend["resumed"])
            self.assertEqual(resend["result"]["reply"], "寄好了")
            self.assertEqual(resend["job"]["status"], "done")
            self.assertEqual(len(self.tool_calls), 1)
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual(len(self._messages(runtime, owner, tid)), 2)
            self.assertEqual(
                len(runtime.usage_calls(member=LOCAL, thread=tid)), 2)

            # Conflicting decision is 409; malformed decisions are 400.
            status, conflict = self._call(
                runtime, "POST", "/api/v1/approvals/%s/decision" % aid, owner,
                {"decision": "denied"})
            self.assertEqual((status, conflict["error"]),
                             (409, "approval already decided"))
            self.assertEqual(len(self.tool_calls), 1)
            self.assertEqual(len(self.model_calls), 2)
            for body, expected in (
                ({"decision": "approved", "actor": "evil"},
                 "unexpected fields"),
                ({}, "invalid decision"),
                ({"decision": "maybe"}, "invalid decision"),
            ):
                status, out = self._call(
                    runtime, "POST", "/api/v1/approvals/%s/decision" % aid,
                    owner, body)
                self.assertEqual((status, out["error"]), (400, expected))
            self.assertEqual(len(self.tool_calls), 1)

    def test_owner_deny_skips_tool_and_delivers_denial_result(self):
        with LocalAgyLoopbackServer(runner=self._model_runner()) as srv:
            runtime = self._runtime(srv)
            owner = self._owner_login(runtime)
            tid, aid, turn_id, _item = self._open_paused(runtime, owner)
            status, denied = self._call(
                runtime, "POST", "/api/v1/approvals/%s/decision" % aid, owner,
                {"decision": "denied", "note": "不要寄"})
            self.assertEqual(status, 200, denied)
            self.assertEqual(
                (denied["decision"], denied["resumed"],
                 denied["decisionIdempotent"]),
                ("denied", True, False))
            result = denied["result"]
            self.assertEqual(
                (result["status"], result["approvalStatus"], result["turnStatus"],
                 result["jobStatus"], result["modelStatus"],
                 result["deliveryStatus"], result["eventStatus"],
                 result["failureReason"], result["reply"],
                 result["toolExecuted"], result["toolOutput"]),
                ("denied", "denied", "denied", "done", "denied",
                 "delivered", "sent", None, "已取消，不會寄出", False, None))
            self.assertEqual(denied["approval"]["note"], "不要寄")
            self.assertEqual(self.tool_calls, [])
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual(
                [m["message"] for m in self._messages(runtime, owner, tid)],
                ["請幫我寄信", "已取消，不會寄出"])
            usage = denied["usage"]
            self.assertEqual(len(usage["calls"]), 2)
            self.assertTrue(all(c["usageReported"] for c in usage["calls"]))
            self.assertTrue(all(not c["cacheReported"] for c in usage["calls"]))
            self.assertEqual(
                (usage["totals"]["input"], usage["totals"]["output"],
                 usage["totals"]["cachedInputComplete"]),
                (18, 5, False))
            self.assertEqual(
                (usage["currentContext"]["promptTokens"],
                 usage["currentContext"]["cachedPromptTokens"],
                 usage["currentContext"]["outputTokens"]),
                (10, None, 3))
            status, resend = self._call(
                runtime, "POST", "/api/v1/approvals/%s/decision" % aid, owner,
                {"decision": "denied"})
            self.assertEqual(status, 200, resend)
            self.assertTrue(resend["decisionIdempotent"])
            self.assertFalse(resend["resumed"])
            self.assertEqual(self.tool_calls, [])
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual(len(self._messages(runtime, owner, tid)), 2)
            status, conflict = self._call(
                runtime, "POST", "/api/v1/approvals/%s/decision" % aid, owner,
                {"decision": "approved"})
            self.assertEqual((status, conflict["error"]),
                             (409, "approval already decided"))
            self.assertEqual(self.tool_calls, [])
            self.assertEqual(len(self.model_calls), 2)

    def test_restart_then_resume_original_thread_and_usage(self):
        with LocalAgyLoopbackServer(runner=self._model_runner()) as srv:
            runtime = self._runtime(srv)
            owner = self._owner_login(runtime)
            tid, aid, turn_id, _item = self._open_paused(runtime, owner)
            runtime.stop()
            self.assertEqual(self.tool_calls, [])
            self.assertEqual(len(self.model_calls), 1)
            self.assertEqual([j["status"] for j in runtime.worker.list_jobs()],
                             ["paused"])

            runtime2 = self._runtime(srv)
            owner2 = self._owner_login(runtime2)
            status, page = self._call(
                runtime2, "GET", "/api/v1/approvals?status=pending", owner2)
            self.assertEqual(status, 200, page)
            self.assertEqual(page["count"], 1)
            self.assertEqual(page["approvals"][0]["approvalId"], aid)
            self.assertEqual(page["approvals"][0]["threadId"], tid)
            self.assertEqual([j["status"] for j in runtime2.worker.list_jobs()],
                             ["paused"])
            self.assertEqual(
                [m["message"] for m in self._messages(runtime2, owner2, tid)],
                ["請幫我寄信"])
            status, decided = self._call(
                runtime2, "POST", "/api/v1/approvals/%s/decision" % aid, owner2,
                {"decision": "approved"})
            self.assertEqual(status, 200, decided)
            self.assertEqual(decided["result"]["status"], "completed")
            self.assertEqual(decided["result"]["reply"], "寄好了")
            self.assertEqual(decided["turnId"], turn_id)
            self.assertEqual(len(self.tool_calls), 1)
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual(
                [m["message"] for m in self._messages(runtime2, owner2, tid)],
                ["請幫我寄信", "寄好了"])
            status, usage = self._call(
                runtime2, "GET", "/api/v1/threads/%s/usage" % tid, owner2)
            self.assertEqual(status, 200, usage)
            self.assertEqual(len(usage["usage"]["calls"]), 2)
            self.assertEqual(
                [c["inputTokens"] for c in usage["usage"]["calls"]], [8, 12])
            self.assertEqual(usage["usage"]["currentContext"]["promptTokens"], 12)
            status, resend = self._call(
                runtime2, "POST", "/api/v1/approvals/%s/decision" % aid, owner2,
                {"decision": "approved"})
            self.assertEqual(status, 200, resend)
            self.assertTrue(resend["decisionIdempotent"])
            self.assertFalse(resend["resumed"])
            self.assertEqual(len(self.tool_calls), 1)
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual(len(self._messages(runtime2, owner2, tid)), 2)
            self.assertEqual(
                len(runtime2.usage_calls(member=LOCAL, thread=tid)), 2)

    def test_resume_failure_closes_job_and_resend_does_not_rerun(self):
        with LocalAgyLoopbackServer(
                runner=self._model_runner("fail_after_approval")) as srv:
            runtime = self._runtime(srv)
            owner = self._owner_login(runtime)
            tid, aid, turn_id, _item = self._open_paused(runtime, owner)
            status, decided = self._call(
                runtime, "POST", "/api/v1/approvals/%s/decision" % aid, owner,
                {"decision": "approved"})
            self.assertEqual(status, 200, decided)
            self.assertTrue(decided["ok"])
            self.assertFalse(decided["resumed"])
            self.assertEqual(decided["resumeError"], "model_failed")
            result = decided["result"]
            self.assertEqual(
                (result["status"], result["approvalStatus"], result["turnStatus"],
                 result["jobStatus"], result["modelStatus"],
                 result["deliveryStatus"], result["eventStatus"],
                 result["failureReason"], result["reply"],
                 result["toolExecuted"]),
                ("failed", "approved", "failed", "failed", "failed",
                 "not_attempted", "not_attempted", "model_failed", None,
                 True))
            self.assertEqual(
                (result["toolOutput"]["ok"], result["toolOutput"]["tool"],
                 result["toolOutput"]["preview"]),
                (True, "send_mail", "sent"))
            self.assertEqual(
                (decided["job"]["status"], decided["job"]["failureReason"]),
                ("failed", "model_failed"))
            self.assertEqual(decided["approval"]["status"], "approved")
            self.assertEqual(len(self.tool_calls), 1)
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual([m["message"] for m in self._messages(runtime, owner, tid)],
                             ["請幫我寄信"])
            status, got = self._call(
                runtime, "GET", "/api/v1/approvals/%s/result" % aid, owner)
            self.assertEqual(status, 200, got)
            self.assertEqual(got["result"]["status"], "failed")
            self.assertEqual(got["result"]["failureReason"], "model_failed")
            self.assertEqual(got["job"]["status"], "failed")
            self.assertEqual(got["result"]["toolExecuted"], True)

            # Resend same decision: terminal failed closure, no rerun or duplicate.
            status, resend = self._call(
                runtime, "POST", "/api/v1/approvals/%s/decision" % aid, owner,
                {"decision": "approved"})
            self.assertEqual(status, 200, resend)
            self.assertTrue(resend["decisionIdempotent"])
            self.assertFalse(resend["resumed"])
            self.assertEqual(resend["result"]["status"], "failed")
            self.assertEqual(resend["job"]["status"], "failed")
            self.assertEqual(len(self.tool_calls), 1)
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual(len(self._messages(runtime, owner, tid)), 1)
            status, usage = self._call(
                runtime, "GET", "/api/v1/threads/%s/usage" % tid, owner)
            self.assertEqual(status, 200, usage)
            self.assertEqual(len(usage["usage"]["calls"]), 1)

    def test_delivery_failure_is_audited_and_resend_retries_without_rerun(self):
        with LocalAgyLoopbackServer(runner=self._model_runner()) as srv:
            runtime = self._runtime(srv)
            owner = self._owner_login(runtime)
            tid, aid, turn_id, _item = self._open_paused(runtime, owner)
            with patch("thread_reply133.post_thread_message",
                       side_effect=OSError("simulated store failure")):
                status, decided = self._call(
                    runtime, "POST", "/api/v1/approvals/%s/decision" % aid,
                    owner, {"decision": "approved"})
                self.assertEqual(status, 200, decided)
                self.assertTrue(decided["resumed"])
                self.assertIsNone(decided["resumeError"])
                result = decided["result"]
                self.assertEqual(
                    (result["status"], result["turnStatus"], result["jobStatus"],
                     result["modelStatus"], result["deliveryStatus"],
                     result["eventStatus"], result["failureReason"],
                     result["reply"], result["toolExecuted"]),
                    ("failed", "completed", "failed", "completed", "failed",
                     "not_attempted", "store_failed", "寄好了", True))
                self.assertEqual(
                    (decided["job"]["status"], decided["job"]["failureReason"]),
                    ("failed", "store_failed"))
                self.assertEqual(len(self.tool_calls), 1)
                self.assertEqual(len(self.model_calls), 2)
                self.assertEqual(
                    [m["message"] for m in self._messages(runtime, owner, tid)],
                    ["請幫我寄信"])
                self.assertEqual(
                    len(runtime.usage_calls(member=LOCAL, thread=tid)), 2)
                status, got = self._call(
                    runtime, "GET", "/api/v1/approvals/%s/result" % aid, owner)
                self.assertEqual(status, 200, got)
                self.assertEqual(got["result"]["status"], "failed")
                self.assertEqual(got["result"]["failureReason"], "store_failed")

            # After store recovery, resend decision retries delivery only.
            status, retried = self._call(
                runtime, "POST", "/api/v1/approvals/%s/decision" % aid, owner,
                {"decision": "approved"})
            self.assertEqual(status, 200, retried)
            self.assertTrue(retried["decisionIdempotent"])
            self.assertTrue(retried["resumed"])
            self.assertTrue(retried["idempotent"])
            self.assertEqual(retried["result"]["status"], "completed")
            self.assertEqual(retried["result"]["reply"], "寄好了")
            self.assertEqual(retried["job"]["status"], "done")
            self.assertEqual(retried["job"]["deliveryStatus"], "delivered")
            self.assertEqual(len(self.tool_calls), 1)
            self.assertEqual(len(self.model_calls), 2)
            self.assertEqual(
                [m["message"] for m in self._messages(runtime, owner, tid)],
                ["請幫我寄信", "寄好了"])
            self.assertEqual(
                len(runtime.usage_calls(member=LOCAL, thread=tid)), 2)

    def test_unmounted_module_preserves_old_http_behavior(self):
        with LocalAgyLoopbackServer(runner=self._model_runner()) as srv:
            runtime = self._runtime(
                srv, mount_owner_approval=False,
                usage_path=None, journal_path=None)
            self.assertIsNone(runtime.owner_approval)
            self.assertIsNone(runtime.host._events._owner_approval)
            owner = self._owner_login(runtime)
            bot = self.logins.issue(WS, LOCAL)
            for method, path, token, body, expected in (
                ("GET", "/api/v1/approvals", owner, None, 403),
                ("GET", "/api/v1/approvals", self.guest_token, None, 403),
                ("GET", "/api/v1/approvals/apr-missing", owner, None, 403),
                ("GET", "/api/v1/approvals", bot, None, 404),
                ("POST", "/api/v1/approvals/apr-missing/decision", owner,
                 {"decision": "approved"}, 403),
                ("POST", "/api/v1/approvals/apr-missing/decision", bot,
                 {"decision": "approved"}, 405),
                ("GET", "/api/v1/threads/thr_missing/usage", owner, None, 403),
            ):
                status, out = self._call(runtime, method, path, token, body)
                self.assertEqual(status, expected, (method, path, out))
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "舊功能", "message": "請回答"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(runtime.worker.wait_idle(5.0))
            self.assertEqual(
                [m["message"] for m in self._messages(runtime, owner, tid)],
                ["請回答", "普通回覆"])
            self.assertEqual(runtime.worker.errors, [])
            self.assertEqual([j["status"] for j in runtime.worker.list_jobs()],
                             ["done"])


if __name__ == "__main__":
    import unittest
    unittest.main()
