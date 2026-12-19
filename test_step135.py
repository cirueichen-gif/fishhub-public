"""Step 135: per-call host usage accounting for thread replies and model wiring."""
from contextlib import closing
from datetime import datetime, timezone
import http.client
import json
from pathlib import Path
from tempfile import mkdtemp
from unittest import TestCase
from unittest.mock import patch

from agent_loop77 import AgentToolCatalog77, AgentTurnRunner77, ApprovalGateStore77
from eventstream92 import EventLog92
from host_auth72 import HostLogins
from host_assembly135 import assemble_thread_host135
from host_model134 import HostModel134
from live_model74 import LocalAgyLoopbackServer
from providers29 import ProviderRegistry
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from usage_context127 import current_context
from usage_ledger63 import UsageLedger
from workflow_host71 import WorkflowHost

WS = "home"
CLOUD = "miki-cloud"
LOCAL = "miki-local"
OWNER = "cmeow"
GUEST = "guest"
PASSPHRASE = "correct-horse-battery"
NOW = datetime(2026, 12, 18, 3, 0, tzinfo=timezone.utc)
NOW_EPOCH = NOW.timestamp()


class Step135Tests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="step135_"))
        team_db = self.root / (WS + ".db")
        team = TeamGovStore(team_db)
        team.register_bot(bot_id=CLOUD, name="雲端未晞")
        team.register_bot(bot_id=LOCAL, name="本地未晞")
        team.register_engine(instance_id="local", name="Local", models=["m"])
        WorkflowHost({WS: team_db}, lambda ctx: ctx)
        self.logins = HostLogins({WS: team_db})
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        self.logins.register_person(WS, GUEST, "訪客")
        self.rooms = self.root / "rooms.db"
        store = ThreadRoomStore(self.rooms)
        store.register_member(WS, CLOUD, "雲端未晞", "", True)
        store.register_member(WS, LOCAL, "本地未晞", "", False)
        self.agent = self.root / "agent.db"
        self.events = self.root / "events.db"
        self.usage_db = self.root / "usage.db"
        self.journal = self.root / "usage_journal.db"
        self.notes = self.root / "notes.db"

    def _runtime(self, registry, **overrides):
        kwargs = dict(
            workspace=WS, owner_id=OWNER, owner_name="吸貓", bot_id=LOCAL,
            rooms_path=self.rooms, agent_path=self.agent, events_path=self.events,
            logins=self.logins, registry=registry, model_timeout=3.0,
            usage_path=self.usage_db, journal_path=self.journal,
            usage_clock=lambda: NOW_EPOCH, notifications_path=self.notes)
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

    def _events(self, runtime, token):
        status, page = self._call(
            runtime, "GET", "/api/v1/events?after=0&limit=500", token)
        self.assertEqual(status, 200, page)
        return page["events"]

    def _registry(self, srv):
        registry = ProviderRegistry()
        registry.add("main", base_url=srv.base_url,
                     model="fake-model-high", priority=1)
        return registry

    def _reader(self, ledger, member, thread, visible=None):
        visible = [thread] if visible is None else visible
        return ledger.bind_reader(
            workspace=WS, member=member, current_thread=thread,
            visible_threads=lambda: list(visible), clock=lambda: NOW)(
                scope="bot", period="today", thread="this")

    def test_assembly_full_flow_failover_provider_model_duration_context_no_content(self):
        calls = []
        marker = "私密內容MARKER135"
        reply = "這是回覆 " + marker

        def runner(model_str, messages):
            calls.append(model_str)
            if model_str == "bad-model-high":
                return {"status": 500, "error": "simulated upstream"}
            return {"reply": reply, "model": "reported-good-v1",
                    "usage": {"input_tokens": 120, "output_tokens": 30,
                              "cache_read_input_tokens": 20}}

        with LocalAgyLoopbackServer(runner=runner) as srv:
            registry = ProviderRegistry()
            registry.add("bad", base_url=srv.base_url,
                         model="bad-model-high", priority=1)
            registry.add("good", base_url=srv.base_url,
                         model="good-model-high", priority=2)
            runtime = self._runtime(
                registry, order=["bad", "good"], quota=lambda key: True)
            owner = self._owner_login(runtime)
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "用量", "message": "請回答 " + marker})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(runtime.worker.wait_idle(5.0))
            self.assertEqual(calls, ["bad-model-high", "good-model-high"])
            self.assertEqual(
                [m["message"] for m in self._messages(runtime, owner, tid)],
                ["請回答 " + marker, reply])
            self.assertEqual(registry.list_profiles()[0]["status"], "cooldown")
            self.assertEqual(registry.list_profiles()[1]["status"], "ready")
            self.assertEqual(runtime.model.last_receipt["provider_id"], "good")
            self.assertEqual(runtime.model.last_receipt["usage"]["input_tokens"], 120)
            self.assertIsInstance(runtime.model.last_duration_ms, int)

            usage = runtime.usage_calls(member=LOCAL, thread=tid)
            self.assertEqual(len(usage), 1)
            item = usage[0]
            self.assertEqual(
                (item["workspace"], item["member"], item["thread"],
                 item["providerId"], item["model"], item["usageReported"],
                 item["inputTokens"], item["outputTokens"],
                 item["cachedInputTokens"], item["barTokens"],
                 item["costUsd"], item["notBilledUsd"]),
                (WS, LOCAL, tid, "good", "reported-good-v1", True,
                 120, 30, 20, 130, None, None))
            self.assertIsInstance(item["durationMs"], int)
            self.assertGreaterEqual(item["durationMs"], 0)
            self.assertIsNotNone(item["turnId"])
            self.assertEqual(item["callIndex"], 1)
            ctx = runtime.usage_context(member=LOCAL, thread=tid)
            self.assertEqual(
                (ctx["promptTokens"], ctx["cachedPromptTokens"],
                 ctx["outputTokens"]),
                (120, 20, 30))
            self.assertEqual(set(ctx), {"occurredAt", "promptTokens",
                                        "cachedPromptTokens", "outputTokens"})
            snap = self._reader(runtime.ledger, LOCAL, tid)
            totals = snap["totals"]
            self.assertEqual(
                (totals["turns"], totals["reportedTurns"],
                 totals["unreportedTurns"], totals["input"], totals["output"],
                 totals["cachedInput"], totals["barTokens"],
                 totals["unpricedTurns"], totals["costUsd"]),
                (1, 1, 0, 120, 30, 20, 130, 1, 0.0))
            events = self._events(runtime, owner)
            self.assertEqual([e["kind"] for e in events],
                             ["message", "reasoning", "completed", "message"])
            self.assertTrue(all(e["data"]["threadId"] == tid for e in events))
            dump = json.dumps(events, ensure_ascii=False)
            self.assertNotIn(marker, dump)
            self.assertNotIn(reply, dump)
            status, forged = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "偽造", "usage": {"input_tokens": 999},
                 "member": "evil", "providerId": "evil"})
            self.assertEqual((status, forged.get("error")),
                             (400, "unexpected fields"))
            self.assertEqual(len(calls), 2)
            self.assertEqual(
                len(runtime.usage_calls(member=LOCAL, thread=tid)), 1)
            for path in (self.usage_db, self.journal):
                with closing(__import__("sqlite3").connect(path)) as db:
                    tables = [row[0] for row in db.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'")]
                    values = []
                    for table in tables:
                        for row in db.execute("SELECT * FROM " + table):
                            values.append(repr(row))
                text = "\n".join(values)
                self.assertNotIn(marker, text)
                self.assertNotIn("請回答", text)
                self.assertNotIn("這是回覆", text)

    def test_approval_resume_attributes_multiple_calls_to_same_turn_member_thread(self):
        calls = []

        def runner(model_str, messages):
            calls.append([dict(m) for m in messages])
            if len(calls) == 1:
                return {
                    "reply": json.dumps(
                        {"type": "tool_call", "tool": "send_mail",
                         "args": {"to": "owner@example.test"}},
                        ensure_ascii=False),
                    "model": "reported-call-1",
                    "usage": {"input_tokens": 10, "output_tokens": 2,
                              "cache_read_input_tokens": 0},
                }
            return {
                "reply": "寄好了", "model": "reported-call-2",
                "usage": {"input_tokens": 200, "output_tokens": 40,
                          "cache_read_input_tokens": 50},
            }

        with LocalAgyLoopbackServer(runner=runner) as srv:
            registry = self._registry(srv)
            clock = lambda: NOW
            gate = ApprovalGateStore77(self.agent, clock=clock)
            catalog = AgentToolCatalog77()
            tool_calls = []
            catalog.register(
                "send_mail", description="gated", requires_approval=True,
                handler=lambda args: tool_calls.append(args) or "sent")
            log = EventLog92(self.events)
            store = ThreadRoomStore(self.rooms)
            turn_runner = AgentTurnRunner77(
                gate, catalog, clock=clock, events=log)
            runtime = self._runtime(
                registry, store=store, gate=gate, runner=turn_runner, log=log,
                catalog=catalog)
            owner = self._owner_login(runtime)
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "審批", "message": "請幫我寄信"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(runtime.worker.wait_idle(5.0))
            events = self._events(runtime, owner)
            self.assertEqual([e["kind"] for e in events],
                             ["message", "reasoning", "awaiting_input"])
            awaiting = events[-1]["data"]
            turn_id, approval_id = awaiting["turnId"], awaiting["approvalId"]
            first = runtime.usage_calls(
                member=LOCAL, thread=tid, turn_id=turn_id)
            self.assertEqual(len(first), 1)
            self.assertEqual(
                (first[0]["providerId"], first[0]["model"],
                 first[0]["inputTokens"], first[0]["outputTokens"],
                 first[0]["cachedInputTokens"], first[0]["barTokens"],
                 first[0]["callIndex"], first[0]["turnId"]),
                ("main", "reported-call-1", 10, 2, 0, 12, 1, turn_id))
            self.assertEqual(tool_calls, [])
            gate.decide(WS, approval_id, caller_bot=OWNER, is_person=True,
                        decision="approved")
            done = runtime.worker.resume_turn(turn_id)
            self.assertEqual(done["status"], "completed")
            self.assertEqual(len(tool_calls), 1)
            self.assertEqual(len(calls), 2)
            self.assertEqual([m["message"] for m in self._messages(runtime, owner, tid)],
                             ["請幫我寄信", "寄好了"])
            usage = runtime.usage_calls(
                member=LOCAL, thread=tid, turn_id=turn_id)
            self.assertEqual([u["callIndex"] for u in usage], [1, 2])
            self.assertEqual([u["turnId"] for u in usage], [turn_id, turn_id])
            self.assertEqual([u["model"] for u in usage],
                             ["reported-call-1", "reported-call-2"])
            second = usage[1]
            self.assertEqual(
                (second["providerId"], second["inputTokens"],
                 second["outputTokens"], second["cachedInputTokens"],
                 second["barTokens"], second["usageReported"],
                 second["costUsd"]),
                ("main", 200, 40, 50, 190, True, None))
            totals = self._reader(runtime.ledger, LOCAL, tid)["totals"]
            self.assertEqual(
                (totals["turns"], totals["input"], totals["output"],
                 totals["cachedInput"], totals["barTokens"]),
                (2, 210, 42, 50, 202))
            ctx = runtime.usage_context(member=LOCAL, thread=tid)
            self.assertEqual(
                (ctx["promptTokens"], ctx["cachedPromptTokens"],
                 ctx["outputTokens"]),
                (200, 50, 40))
            completed = [e for e in self._events(runtime, owner)
                         if e["kind"] == "completed"]
            self.assertEqual(len(completed), 1)
            self.assertEqual(completed[0]["data"]["status"], "completed")
            # Idempotent resume does not run the model or add another usage event.
            again = runtime.worker.resume_turn(turn_id)
            self.assertTrue(again.get("idempotent"))
            self.assertEqual(len(calls), 2)
            self.assertEqual(len(tool_calls), 1)
            self.assertEqual(
                len(runtime.usage_calls(member=LOCAL, thread=tid, turn_id=turn_id)), 2)
            self.assertEqual(
                self._reader(runtime.ledger, LOCAL, tid)["totals"]["turns"], 2)
            self.assertEqual(runtime.usage_failures(), [])

    def test_unreported_usage_is_unknown_not_zero_and_explicit_zero_is_reported(self):
        state = {"n": 0}

        def runner(model_str, messages):
            state["n"] += 1
            if state["n"] == 1:
                return {"reply": "無用量回覆"}
            if state["n"] == 2:
                return {"reply": "部分用量", "usage": {"input_tokens": 7}}
            return {"reply": "零用量",
                    "usage": {"input_tokens": 0, "output_tokens": 0,
                              "cache_read_input_tokens": 0}}

        with LocalAgyLoopbackServer(runner=runner) as srv:
            runtime = self._runtime(self._registry(srv))
            owner = self._owner_login(runtime)
            tids = []
            for index, text in enumerate(("無用量", "部分用量", "零用量")):
                status, opened = self._call(
                    runtime, "POST", "/api/v1/threads", owner,
                    {"botId": LOCAL, "title": text, "message": text})
                self.assertEqual(status, 200, opened)
                tids.append(opened["threadId"])
                self.assertTrue(runtime.worker.wait_idle(5.0))
            missing = runtime.usage_calls(member=LOCAL, thread=tids[0])[0]
            self.assertEqual(
                (missing["usageReported"], missing["inputTokens"],
                 missing["outputTokens"], missing["cachedInputTokens"],
                 missing["barTokens"], missing["costUsd"], missing["providerId"],
                 missing["model"]),
                (False, None, None, None, None, None, "main", "fake-model-high"))
            self.assertIsInstance(missing["durationMs"], int)
            partial = runtime.usage_calls(member=LOCAL, thread=tids[1])[0]
            self.assertEqual(
                (partial["usageReported"], partial["inputTokens"],
                 partial["outputTokens"], partial["cachedInputTokens"]),
                (False, None, None, None))
            zeros = runtime.usage_calls(member=LOCAL, thread=tids[2])[0]
            self.assertEqual(
                (zeros["usageReported"], zeros["inputTokens"],
                 zeros["outputTokens"], zeros["cachedInputTokens"],
                 zeros["barTokens"]),
                (True, 0, 0, 0, 0))
            zero_ctx = runtime.usage_context(member=LOCAL, thread=tids[2])
            self.assertEqual(
                (zero_ctx["promptTokens"], zero_ctx["cachedPromptTokens"],
                 zero_ctx["outputTokens"]),
                (0, 0, 0))
            for tid in tids[:2]:
                ctx = runtime.usage_context(member=LOCAL, thread=tid)
                self.assertEqual(
                    (ctx["promptTokens"], ctx["cachedPromptTokens"],
                     ctx["outputTokens"], ctx["usageReported"]),
                    (None, None, None, False))
            read = runtime.ledger.bind_reader(
                workspace=WS, member=LOCAL, current_thread=tids[0],
                visible_threads=lambda: list(tids), clock=lambda: NOW)
            totals = read(scope="bot", period="today")["totals"]
            self.assertEqual(
                (totals["turns"], totals["reportedTurns"],
                 totals["unreportedTurns"], totals["input"], totals["output"],
                 totals["cachedInput"], totals["barTokens"],
                 totals["unpricedTurns"], totals["costUsd"]),
                (3, 1, 2, 0, 0, 0, 0, 3, 0.0))
            self.assertEqual(runtime.usage_failures(), [])

    def test_restart_resend_does_not_double_count_usage(self):
        calls = []

        def runner(model_str, messages):
            calls.append(model_str)
            return {"reply": "回覆", "usage": {
                "input_tokens": 100, "output_tokens": 20,
                "cache_read_input_tokens": 5}}

        with LocalAgyLoopbackServer(runner=runner) as srv:
            registry = self._registry(srv)
            runtime = self._runtime(registry)
            owner = self._owner_login(runtime)
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "重啟", "message": "第一問"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(runtime.worker.wait_idle(5.0))
            status, second = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "第二問", "deliveryId": "u1"})
            self.assertEqual(status, 200, second)
            self.assertTrue(runtime.worker.wait_idle(5.0))
            self.assertEqual(len(calls), 2)
            self.assertEqual(len(runtime.usage_calls(member=LOCAL, thread=tid)), 2)
            status, retry = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "第二問", "deliveryId": "u1"})
            self.assertEqual(status, 200, retry)
            self.assertTrue(retry["deduped"])
            self.assertTrue(runtime.worker.wait_idle(5.0))
            self.assertEqual(len(calls), 2)
            self.assertEqual(len(runtime.usage_calls(member=LOCAL, thread=tid)), 2)
            runtime.stop()

            runtime2 = self._runtime(registry)
            owner = self._owner_login(runtime2)
            status, third = self._call(
                runtime2, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "第三問", "deliveryId": "u2"})
            self.assertEqual(status, 200, third)
            self.assertTrue(runtime2.worker.wait_idle(5.0))
            self.assertEqual(len(calls), 3)
            self.assertEqual(len(runtime2.usage_calls(member=LOCAL, thread=tid)), 3)
            status, retry2 = self._call(
                runtime2, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "第二問", "deliveryId": "u1"})
            self.assertEqual(status, 200, retry2)
            self.assertTrue(retry2["deduped"])
            self.assertTrue(runtime2.worker.wait_idle(5.0))
            self.assertEqual(len(calls), 3)
            self.assertEqual(len(runtime2.usage_calls(member=LOCAL, thread=tid)), 3)
            self.assertEqual(runtime2.recover_usage(),
                             {"recovered": 0, "failed": 0})
            totals = self._reader(runtime2.ledger, LOCAL, tid)["totals"]
            self.assertEqual(
                (totals["turns"], totals["input"], totals["output"],
                 totals["cachedInput"]),
                (3, 300, 60, 15))
            self.assertEqual(
                len([m for m in self._messages(runtime2, owner, tid)
                     if m["senderKind"] == "bot"]), 3)

    def test_cross_thread_and_member_usage_isolation(self):
        calls = []

        def runner(model_str, messages):
            calls.append(model_str)
            if len(calls) == 1:
                return {"reply": "A 回覆", "model": "reported-A",
                        "usage": {"input_tokens": 101, "output_tokens": 11,
                                  "cache_read_input_tokens": 1}}
            return {"reply": "B 回覆", "model": "reported-B",
                    "usage": {"input_tokens": 202, "output_tokens": 22,
                              "cache_read_input_tokens": 2}}

        with LocalAgyLoopbackServer(runner=runner) as srv:
            runtime = self._runtime(self._registry(srv), bot_id=None)
            owner = self._owner_login(runtime)
            status, opened_a = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "A", "message": "A 問題"})
            self.assertEqual(status, 200, opened_a)
            tid_a = opened_a["threadId"]
            self.assertTrue(runtime.worker.wait_idle(5.0))
            status, opened_b = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": CLOUD, "title": "B", "message": "B 問題"})
            self.assertEqual(status, 200, opened_b)
            tid_b = opened_b["threadId"]
            self.assertTrue(runtime.worker.wait_idle(5.0))
            a_calls = runtime.usage_calls(member=LOCAL, thread=tid_a)
            b_calls = runtime.usage_calls(member=CLOUD, thread=tid_b)
            self.assertEqual(len(a_calls), 1)
            self.assertEqual(len(b_calls), 1)
            self.assertEqual(
                (a_calls[0]["providerId"], a_calls[0]["model"],
                 a_calls[0]["inputTokens"], a_calls[0]["outputTokens"],
                 a_calls[0]["cachedInputTokens"]),
                ("main", "reported-A", 101, 11, 1))
            self.assertEqual(
                (b_calls[0]["providerId"], b_calls[0]["model"],
                 b_calls[0]["inputTokens"], b_calls[0]["outputTokens"],
                 b_calls[0]["cachedInputTokens"]),
                ("main", "reported-B", 202, 22, 2))
            self.assertEqual(runtime.usage_calls(member=LOCAL, thread=tid_b), [])
            self.assertEqual(runtime.usage_calls(member=CLOUD, thread=tid_a), [])
            self.assertEqual(len(runtime.usage_calls(member=LOCAL)), 1)
            self.assertEqual(len(runtime.usage_calls(member=CLOUD)), 1)
            totals_a = self._reader(
                runtime.ledger, LOCAL, tid_a, visible=[tid_a, tid_b])["totals"]
            totals_b = self._reader(
                runtime.ledger, CLOUD, tid_b, visible=[tid_a, tid_b])["totals"]
            self.assertEqual((totals_a["turns"], totals_a["input"]), (1, 101))
            self.assertEqual((totals_b["turns"], totals_b["input"]), (1, 202))
            self.assertEqual(runtime.usage_context(member=LOCAL, thread=tid_a)
                             ["promptTokens"], 101)
            self.assertEqual(runtime.usage_context(member=CLOUD, thread=tid_b)
                             ["promptTokens"], 202)
            self.assertEqual(
                [m["message"] for m in self._messages(runtime, owner, tid_a)],
                ["A 問題", "A 回覆"])
            self.assertEqual(
                [m["message"] for m in self._messages(runtime, owner, tid_b)],
                ["B 問題", "B 回覆"])

    def test_ledger_write_failure_is_auditable_and_never_reruns_model(self):
        calls = []

        def runner(model_str, messages):
            calls.append(model_str)
            return {"reply": "已送達", "usage": {
                "input_tokens": 50, "output_tokens": 10,
                "cache_read_input_tokens": 5}}

        with LocalAgyLoopbackServer(runner=runner) as srv:
            registry = self._registry(srv)
            runtime = self._runtime(registry)
            owner = self._owner_login(runtime)
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "寫入失敗", "message": "第一問"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(runtime.worker.wait_idle(5.0))
            self.assertEqual(len(calls), 1)
            self.assertEqual(len(runtime.usage_calls(member=LOCAL, thread=tid)), 1)

            with patch.object(runtime.ledger, "record",
                              side_effect=OSError("private failure detail")):
                status, second = self._call(
                    runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                    {"message": "第二問", "deliveryId": "usage-fail"})
                self.assertEqual(status, 200, second)
                self.assertTrue(runtime.worker.wait_idle(5.0))
                self.assertEqual(len(calls), 2)
                rows = self._messages(runtime, owner, tid)
                self.assertEqual([m["message"] for m in rows],
                                 ["第一問", "已送達", "第二問", "已送達"])
                self.assertEqual(
                    [j["status"] for j in runtime.worker.list_jobs()],
                    ["done", "done"])
                self.assertEqual(
                    len(runtime.usage_calls(member=LOCAL, thread=tid)), 1)
                failures = runtime.usage_failures()
                self.assertEqual(len(failures), 1)
                self.assertEqual(failures[0]["failure"], "ledger_write_failed")
                self.assertEqual(failures[0]["state"], "failed")
                self.assertEqual(failures[0]["providerId"], "main")
                self.assertEqual(failures[0]["inputTokens"], 50)
                self.assertNotIn("private failure detail",
                                 json.dumps(failures, ensure_ascii=False))
                # Resend while failing: deduped, no model rerun, no new usage event.
                status, retry = self._call(
                    runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                    {"message": "第二問", "deliveryId": "usage-fail"})
                self.assertEqual(status, 200, retry)
                self.assertTrue(retry["deduped"])
                self.assertTrue(runtime.worker.wait_idle(5.0))
                self.assertEqual(len(calls), 2)
                self.assertEqual(len(self._messages(runtime, owner, tid)), 4)
                self.assertEqual(
                    len(runtime.usage_calls(member=LOCAL, thread=tid)), 1)
                self.assertEqual(len(runtime.usage_failures()), 1)
            with closing(__import__("sqlite3").connect(self.journal)) as db:
                dump = repr(db.execute(
                    "SELECT * FROM call_usage135 ORDER BY rowid").fetchall())
            self.assertNotIn("private failure detail", dump)
            runtime.stop()

            # New runtime recovers the staged/failed usage intent without model rerun.
            runtime2 = self._runtime(registry)
            self.assertEqual(runtime2.usage_failures(), [])
            self.assertEqual(len(calls), 2)
            self.assertEqual(
                len(runtime2.usage_calls(member=LOCAL, thread=tid)), 2)
            self.assertEqual(
                len([m for m in self._messages(
                    runtime2, self._owner_login(runtime2), tid)
                     if m["senderKind"] == "bot"]), 2)
            totals = self._reader(runtime2.ledger, LOCAL, tid)["totals"]
            self.assertEqual(
                (totals["turns"], totals["input"], totals["output"],
                 totals["cachedInput"]),
                (2, 100, 20, 10))
            self.assertEqual(runtime2.recover_usage(),
                             {"recovered": 0, "failed": 0})

    def test_unmounted_ledger_keeps_old_reply_functionality(self):
        def runner(model_str, messages):
            return {"reply": "舊功能正常", "usage": {
                "input_tokens": 9, "output_tokens": 3}}

        with LocalAgyLoopbackServer(runner=runner) as srv:
            runtime = self._runtime(
                self._registry(srv), usage_path=None, journal_path=None)
            self.assertIsNone(runtime.usage)
            self.assertIsNone(runtime.ledger)
            owner = self._owner_login(runtime)
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "未掛帳本", "message": "請回答"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(runtime.worker.wait_idle(5.0))
            self.assertEqual(
                [m["message"] for m in self._messages(runtime, owner, tid)],
                ["請回答", "舊功能正常"])
            self.assertEqual(runtime.usage_calls(member=LOCAL, thread=tid), [])
            self.assertEqual(runtime.usage_failures(), [])
            self.assertEqual(runtime.usage_events(), [])
            self.assertIsNone(runtime.usage_context(member=LOCAL, thread=tid))
            self.assertFalse(self.usage_db.exists())
            self.assertEqual(runtime.worker.errors, [])
            events = self._events(runtime, owner)
            self.assertEqual([e["kind"] for e in events],
                             ["message", "reasoning", "completed", "message"])
            self.assertEqual(runtime.model.last_receipt["usage"]["input_tokens"], 9)

    def test_host_model_retains_receipt_and_isolates_observer_errors(self):
        class Router:
            def __init__(self):
                self.calls = []

            def complete_messages(self, messages, timeout=5.0):
                self.calls.append((messages, timeout))
                return {"reply": "ok", "provider_id": "p1", "model": "m1",
                        "usage": {"input_tokens": 5, "output_tokens": 2},
                        "attempts": ["secret-ish private detail"]}

        seen = []
        router = Router()
        model = HostModel134(
            router, timeout=2.0,
            on_call=lambda receipt, duration, context: seen.append(
                (receipt, duration, context)))
        context = {"turnId": "turn-x", "workspace": WS, "botId": LOCAL,
                   "threadId": "thr-x", "step": 1, "callIndex": 1,
                   "callToken": "abc"}
        self.assertEqual(model([{"role": "user", "content": "hi"}],
                               call_context=context), "ok")
        self.assertEqual(len(seen), 1)
        receipt, duration, passed = seen[0]
        self.assertEqual(receipt["reply"], "ok")
        self.assertEqual(receipt["provider_id"], "p1")
        self.assertEqual(receipt["model"], "m1")
        self.assertEqual(receipt["usage"],
                         {"input_tokens": 5, "output_tokens": 2})
        self.assertIsInstance(duration, int)
        self.assertGreaterEqual(duration, 0)
        self.assertIs(passed, context)
        self.assertIs(model.last_receipt, receipt)
        self.assertEqual(model.last_duration_ms, duration)
        broken = HostModel134(
            router, on_call=lambda *args: (_ for _ in ()).throw(
                RuntimeError("observer failed")))
        self.assertEqual(broken([{"role": "user", "content": "hi"}]), "ok")
        self.assertEqual(broken.observer_errors, ["usage_observer_failed"])
        with self.assertRaises(ValueError):
            HostModel134(router, on_call="bad")

    def test_usage_ledger_metadata_unreported_validation_and_idempotency(self):
        path = self.root / "meta.db"
        ledger = UsageLedger(path)
        base = dict(workspace=WS, member=LOCAL, thread="thr_meta",
                    event_id="e1", occurred_at=NOW)
        self.assertTrue(ledger.record(
            **base, input_tokens=10, output_tokens=2, cached_input=3,
            provider_id="p1", model="m1", duration_ms=12,
            turn_id="turn-1", call_index=1))
        self.assertFalse(ledger.record(
            **base, input_tokens=10, output_tokens=2, cached_input=3,
            provider_id="p1", model="m1", duration_ms=12,
            turn_id="turn-1", call_index=1))
        with self.assertRaises(ValueError):
            ledger.record(
                **base, input_tokens=10, output_tokens=2, cached_input=3,
                provider_id="p1", model="m1", duration_ms=13,
                turn_id="turn-1", call_index=1)
        self.assertTrue(ledger.record(
            workspace=WS, member=LOCAL, thread="thr_meta", event_id="e2",
            occurred_at=NOW, input_tokens=None, output_tokens=None,
            cached_input=None, usage_reported=False, provider_id="p2",
            model="m2", duration_ms=0, turn_id="turn-2", call_index=1))
        calls = ledger.list_calls(workspace=WS, member=LOCAL, thread="thr_meta")
        self.assertEqual([c["eventId"] for c in calls], ["e1", "e2"])
        self.assertEqual(
            (calls[0]["providerId"], calls[0]["model"], calls[0]["durationMs"],
             calls[0]["turnId"], calls[0]["callIndex"],
             calls[0]["usageReported"], calls[0]["inputTokens"],
             calls[0]["outputTokens"], calls[0]["cachedInputTokens"],
             calls[0]["barTokens"]),
            ("p1", "m1", 12, "turn-1", 1, True, 10, 2, 3, 9))
        self.assertEqual(
            (calls[1]["usageReported"], calls[1]["inputTokens"],
             calls[1]["outputTokens"], calls[1]["cachedInputTokens"],
             calls[1]["barTokens"], calls[1]["costUsd"]),
            (False, None, None, None, None, None))
        ctx = current_context(path, WS, LOCAL, "thr_meta")
        self.assertEqual(
            (ctx["promptTokens"], ctx["cachedPromptTokens"],
             ctx["outputTokens"], ctx["usageReported"]),
            (None, None, None, False))
        reader = ledger.bind_reader(
            workspace=WS, member=LOCAL, current_thread="thr_meta",
            visible_threads=lambda: ["thr_meta"], clock=lambda: NOW)
        totals = reader(scope="bot", period="today", thread="this")["totals"]
        self.assertEqual(
            (totals["turns"], totals["reportedTurns"],
             totals["unreportedTurns"], totals["input"], totals["output"],
             totals["cachedInput"], totals["barTokens"],
             totals["unpricedTurns"], totals["costUsd"]),
            (2, 1, 1, 10, 2, 3, 9, 2, 0.0))
        for bad in (
            dict(provider_id="Bearer abcdefghijklmnop"),
            dict(model="password=topSecretPassword99"),
            dict(turn_id="bad\nid"),
            dict(duration_ms=-1),
            dict(call_index=0),
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                ledger.record(
                    workspace=WS, member=LOCAL, thread="thr_bad",
                    event_id="bad-" + next(iter(bad)), occurred_at=NOW,
                    input_tokens=1, output_tokens=1, cached_input=0,
                    **bad)
        for bad in (
            dict(input_tokens=0, output_tokens=0, cached_input=0,
                 usage_reported=False),
            dict(input_tokens=None, output_tokens=None, cached_input=None,
                 cost_usd=0, usage_reported=False),
            dict(input_tokens=1, output_tokens=1, usage_reported="yes"),
        ):
            with self.subTest(unreported=bad), self.assertRaises(ValueError):
                ledger.record(
                    workspace=WS, member=LOCAL, thread="thr_bad",
                    event_id="bad-unreported", occurred_at=NOW, **bad)


if __name__ == "__main__":
    import unittest
    unittest.main()
