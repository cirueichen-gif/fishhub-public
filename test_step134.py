"""Step 134: long replies (501/8000), readback/context, and host model wiring."""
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
from daemon_host75 import NotificationStore75
from eventstream92 import EventLog92
from host_auth72 import HostLogins
from host_model134 import HostModel134, MAX_MODEL_MESSAGE_CHARS
from live_model74 import LocalAgyLoopbackServer
from providers29 import FailoverRouter, ProviderRegistry
from session_daemon112 import SessionDaemon112
from team_gov67 import TeamGovStore
import thread_reply133
from thread_reply133 import ThreadReply133
from threads65 import ThreadRoomStore
from workflow_host71 import WorkflowHost

WS = "home"
CLOUD = "miki-cloud"
LOCAL = "miki-local"
OWNER = "cmeow"
GUEST = "guest"
PASSPHRASE = "correct-horse-battery"


def _last_text(messages):
    return messages[-1]["content"].split("\n", 1)[-1]


def _long_text(n):
    """A valid reply with Chinese, newlines, tabs and a fenced code block."""
    prefix = "```python\n# 中文註解與縮排\n\tdef 問候(名字):\n\t\treturn '你好，' + 名字\n# "
    suffix = "\n```"
    fill = "保留中文換行與程式碼縮排 " * ((n // 13) + 2)
    text = (prefix + fill)[:n - len(suffix)] + suffix
    assert len(text) == n
    return text


class Step134Tests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="step134_"))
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
        self.store = ThreadRoomStore(self.rooms)
        self.store.register_member(WS, CLOUD, "雲端未晞", "", True)
        self.store.register_member(WS, LOCAL, "本地未晞", "", False)
        clock = lambda: datetime(2026, 12, 18, 3, 0, tzinfo=timezone.utc)
        self.gate = ApprovalGateStore77(self.root / "agent.db", clock=clock)
        self.catalog = AgentToolCatalog77()
        self.tool_calls = []
        self.catalog.register(
            "send_mail", description="gated", requires_approval=True,
            handler=lambda args: self.tool_calls.append(args) or "sent")
        self.log = EventLog92(self.root / "events.db")
        self.runner = AgentTurnRunner77(
            self.gate, self.catalog, clock=clock, events=self.log)
        self.host = None

    def _serve(self, model_fn):
        self.worker = ThreadReply133(
            workspace=WS, store=self.store, runner=self.runner,
            model_fn=model_fn, owner_id=OWNER, events=self.log,
            bot_id=LOCAL, owner_name="吸貓")
        self.host = SessionDaemon112(
            workspace=WS, logins=self.logins, log=self.log,
            notification_store=NotificationStore75(self.root / "notes.db"),
            state_provider=lambda: {"available": True},
            rooms_path=self.rooms, allow_writes=True, thread_reply=self.worker)
        self.host.set_owner_passphrase(OWNER, PASSPHRASE)
        self.host.start()
        self.addCleanup(self.host.stop)
        return self.worker

    def _call(self, method, path, token=None, body=None, timeout=8):
        headers = {}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        raw = None
        if body is not None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(raw))
        with closing(http.client.HTTPConnection(
                "127.0.0.1", self.host.port, timeout=timeout)) as conn:
            conn.request(method, path, raw, headers)
            with conn.getresponse() as resp:
                payload = resp.read()
                return resp.status, (json.loads(payload.decode("utf-8"))
                                     if payload else None)

    def _owner_login(self):
        status, out = self._call(
            "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": PASSPHRASE})
        self.assertEqual(status, 200, out)
        return out["token"]

    def _events(self, token):
        status, page = self._call(
            "GET", "/api/v1/events?after=0&limit=500", token)
        self.assertEqual(status, 200, page)
        return page["events"]

    def _page(self, token, thread_id, after=0, limit=100):
        status, page = self._call(
            "GET", "/api/v1/threads/%s/messages?after=%d&limit=%d"
            % (thread_id, after, limit), token)
        self.assertEqual(status, 200, page)
        return page

    def _sse(self, token, count):
        conn = http.client.HTTPConnection(
            "127.0.0.1", self.host.port, timeout=8)
        conn.request("GET", "/api/v1/events/stream?after=0",
                     headers={"Authorization": "Bearer " + token})
        resp = conn.getresponse()
        self.assertEqual(resp.status, 200)
        events, block = [], {}
        try:
            while len(events) < count:
                line = resp.fp.readline()
                if not line:
                    break
                line = line.decode("utf-8").rstrip("\r\n")
                if line == "":
                    if "data" in block:
                        payload = json.loads(block["data"])
                        events.append({
                            "id": block.get("id"),
                            "event": block.get("event"),
                            "data": payload["data"],
                        })
                    block = {}
                elif line.startswith(":"):
                    continue
                else:
                    name, _, value = line.partition(": ")
                    block[name] = value
        finally:
            resp.close()
            conn.close()
        return events

    def test_long_replies_501_and_8000_preserved_paginated_notified_context_and_deduped(self):
        long_501 = _long_text(501)
        long_8000 = _long_text(8000)
        self.assertIn("中文", long_501)
        self.assertIn("\n", long_501)
        self.assertIn("\t", long_501)
        self.assertIn("```python", long_8000)
        calls = []

        def model(messages):
            calls.append(messages)
            text = _last_text(messages)
            if "501" in text:
                return long_501
            if "8000" in text:
                return long_8000
            return "收到"

        worker = self._serve(model)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "長回覆", "message": "請回501字"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(worker.wait_idle(5.0))
        status, follow = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "請回8000字", "deliveryId": "long-8000"})
        self.assertEqual(status, 200, follow)
        self.assertFalse(follow["deduped"])
        self.assertTrue(worker.wait_idle(5.0))

        page = self._page(owner, tid, after=0, limit=50)
        self.assertEqual([m["message"] for m in page["messages"]],
                         ["請回501字", long_501, "請回8000字", long_8000])
        self.assertEqual(len(page["messages"][1]["message"]), 501)
        self.assertEqual(len(page["messages"][3]["message"]), 8000)
        stored = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=tid)
        self.assertEqual([m["message"] for m in stored],
                         ["請回501字", long_501, "請回8000字", long_8000])

        # Paginated readback across one-message pages returns full messages.
        collected, cursor = [], 0
        for _ in range(10):
            part = self._page(owner, tid, after=cursor, limit=1)
            collected.extend(m["message"] for m in part["messages"])
            if not part["hasMore"]:
                break
            cursor = part["nextCursor"]
        self.assertEqual(collected, ["請回501字", long_501, "請回8000字", long_8000])

        events = self._events(owner)
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "completed", "message",
                          "message", "reasoning", "completed", "message"])
        self.assertTrue(all(e["data"]["threadId"] == tid for e in events))
        self.assertEqual([e["data"]["status"] for e in events
                          if e["kind"] == "completed"],
                         ["completed", "completed"])
        for event in events:
            if event["kind"] == "message":
                self.assertNotIn("message", event["data"])
                self.assertLess(len(json.dumps(event["data"], ensure_ascii=False)), 500)
        dumped = json.dumps(events, ensure_ascii=False)
        self.assertNotIn(long_501, dumped)
        self.assertNotIn(long_8000, dumped)
        bot_event_ids = [e["data"]["messageId"] for e in events
                         if e["kind"] == "message"
                         and e["data"].get("senderKind") == "bot"]
        self.assertEqual(bot_event_ids, [page["messages"][1]["messageId"],
                                         page["messages"][3]["messageId"]])
        sse = self._sse(owner, 8)
        self.assertEqual([e["event"] for e in sse],
                         [e["kind"] for e in events])
        self.assertTrue(all(e["data"]["threadId"] == tid for e in sse))
        self.assertEqual([e["data"]["messageId"] for e in sse
                          if e["event"] == "message"
                          and e["data"].get("senderKind") == "bot"],
                         bot_event_ids)
        self.assertNotIn(long_8000, json.dumps(sse, ensure_ascii=False))

        # A resend with the same deliveryId does not create another message/model run.
        before_calls = len(calls)
        before_messages = len(self._page(owner, tid)["messages"])
        before_events = len(events)
        status, retry = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "請回8000字", "deliveryId": "long-8000"})
        self.assertEqual(status, 200, retry)
        self.assertTrue(retry["deduped"])
        self.assertEqual(retry["messageId"], follow["messageId"])
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual(len(calls), before_calls)
        self.assertEqual(len(self._page(owner, tid)["messages"]), before_messages)
        self.assertEqual(len(self._events(owner)), before_events)

        # The next model turn receives the complete long reply as context.
        status, third = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "再確認上下文", "deliveryId": "ctx-1"})
        self.assertEqual(status, 200, third)
        self.assertTrue(worker.wait_idle(5.0))
        context = calls[-1]
        self.assertEqual(context[-1]["role"], "user")
        assistant_contents = [m["content"] for m in context
                              if m["role"] == "assistant"]
        self.assertIn(long_501, assistant_contents)
        self.assertIn(long_8000, assistant_contents)
        self.assertEqual(len(self._page(owner, tid)["messages"]), 6)

        # Guest permissions are unchanged (read and write both forbidden).
        guest = self.logins.issue_person(WS, GUEST)
        status, out = self._call(
            "GET", "/api/v1/threads/%s/messages?after=0&limit=50" % tid, guest)
        self.assertEqual((status, out.get("error")), (403, "forbidden"))
        status, out = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, guest,
            {"message": "訪客插話"})
        self.assertEqual(status, 403)
        self.assertEqual(len(self._page(owner, tid)["messages"]), 6)

    def test_reply_upper_limit_32000_accepted_and_32001_rejected(self):
        self.assertEqual(thread_reply133.MAX_REPLY_CHARS, 32000)
        at_limit = _long_text(32000)
        over_limit = _long_text(32001)

        def model(messages):
            return at_limit if "上限" in _last_text(messages) else over_limit

        worker = self._serve(model)
        owner = self._owner_login()
        status, ok_thread = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "上限", "message": "上限請求"})
        self.assertEqual(status, 200, ok_thread)
        tid_ok = ok_thread["threadId"]
        self.assertTrue(worker.wait_idle(5.0))
        rows = self._page(owner, tid_ok)["messages"]
        self.assertEqual([m["message"] for m in rows], ["上限請求", at_limit])
        job = worker.list_jobs()[0]
        self.assertEqual((job["status"], job["deliveryStatus"], job["eventStatus"]),
                         ("done", "delivered", "sent"))
        status, bad_thread = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "超過", "message": "超過請求"})
        self.assertEqual(status, 200, bad_thread)
        tid_bad = bad_thread["threadId"]
        self.assertTrue(worker.wait_idle(5.0))
        rows = self._page(owner, tid_bad)["messages"]
        self.assertEqual([m["message"] for m in rows], ["超過請求"])
        bad_job = [j for j in worker.list_jobs() if j["threadId"] == tid_bad][0]
        self.assertEqual(
            (bad_job["status"], bad_job["modelStatus"], bad_job["deliveryStatus"],
             bad_job["failureReason"]),
            ("failed", "completed", "failed", "reply_too_long"))

    def test_host_model_loopback_http_full_flow_and_context(self):
        long_reply = _long_text(8000)
        requests = []

        def fake_runner(model_str, messages):
            requests.append({"model": model_str,
                             "messages": [dict(m) for m in messages]})
            return {"reply": long_reply,
                    "usage": {"input_tokens": 10, "output_tokens": 20}}

        with LocalAgyLoopbackServer(runner=fake_runner) as srv:
            self.assertTrue(srv.base_url.startswith("http://127.0.0.1:"))
            registry = ProviderRegistry()
            registry.add("local-main", base_url=srv.base_url,
                         model="fake-model-high", priority=1)
            router = FailoverRouter(registry, allow_remote=False)
            host_model = HostModel134(router, timeout=3.0)
            worker = self._serve(host_model)
            owner = self._owner_login()
            status, opened = self._call(
                "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "模型接線",
                 "message": "請透過本機假 HTTP 模型回覆"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(worker.wait_idle(5.0))
            self.assertEqual(len(requests), 1)
            request = requests[0]
            self.assertEqual(request["model"], "fake-model-high")
            self.assertEqual(request["messages"][0]["role"], "system")
            self.assertIn("你是 bot:%s" % LOCAL, request["messages"][0]["content"])
            self.assertEqual(request["messages"][-1]["role"], "user")
            self.assertIn("請透過本機假 HTTP 模型回覆",
                          request["messages"][-1]["content"])
            rows = self._page(owner, tid)["messages"]
            self.assertEqual([m["message"] for m in rows],
                             ["請透過本機假 HTTP 模型回覆", long_reply])
            self.assertEqual(len(rows[1]["message"]), 8000)
            events = self._events(owner)
            self.assertEqual([e["kind"] for e in events],
                             ["message", "reasoning", "completed", "message"])
            self.assertTrue(all(e["data"]["threadId"] == tid for e in events))
            self.assertNotIn(long_reply, json.dumps(events, ensure_ascii=False))
            self.assertEqual(registry.list_profiles()[0]["status"], "ready")

            status, second = self._call(
                "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "後續問題", "deliveryId": "ctx-http-2"})
            self.assertEqual(status, 200, second)
            self.assertTrue(worker.wait_idle(5.0))
            self.assertEqual(len(requests), 2)
            assistant = [m["content"] for m in requests[1]["messages"]
                         if m["role"] == "assistant"]
            self.assertEqual(assistant, [long_reply])
            rows = self._page(owner, tid)["messages"]
            self.assertEqual(len(rows), 4)
            self.assertEqual(rows[3]["message"], long_reply)
            status, retry = self._call(
                "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "後續問題", "deliveryId": "ctx-http-2"})
            self.assertEqual(status, 200, retry)
            self.assertTrue(retry["deduped"])
            self.assertTrue(worker.wait_idle(5.0))
            self.assertEqual(len(requests), 2)
            self.assertEqual(worker.errors, [])

    def test_host_model_http_approval_resume_delivers_long_reply(self):
        long_reply = _long_text(8000)
        requests = []

        def fake_runner(model_str, messages):
            requests.append({"model": model_str,
                             "messages": [dict(m) for m in messages]})
            last = messages[-1]["content"]
            if "寄信" in last:
                return {"reply": json.dumps(
                    {"type": "tool_call", "tool": "send_mail",
                     "args": {"to": "owner@example.test"}},
                    ensure_ascii=False)}
            return {"reply": long_reply}

        with LocalAgyLoopbackServer(runner=fake_runner) as srv:
            registry = ProviderRegistry()
            registry.add("local-main", base_url=srv.base_url,
                         model="fake-model-high", priority=1)
            host_model = HostModel134.from_registry(
                registry, timeout=3.0, allow_remote=False)
            worker = self._serve(host_model)
            owner = self._owner_login()
            status, opened = self._call(
                "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "審批後續", "message": "請幫我寄信"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(worker.wait_idle(5.0))
            events = self._events(owner)
            self.assertEqual([e["kind"] for e in events],
                             ["message", "reasoning", "awaiting_input"])
            self.assertEqual(self._page(owner, tid)["messages"][0]["message"], "請幫我寄信")
            awaiting = events[-1]["data"]
            self.assertEqual(awaiting["threadId"], tid)
            self.gate.decide(WS, awaiting["approvalId"], caller_bot=OWNER,
                             is_person=True, decision="approved")
            done = worker.resume_turn(awaiting["turnId"])
            self.assertEqual(done["status"], "completed")
            self.assertEqual(len(self.tool_calls), 1)
            self.assertEqual(len(requests), 2)
            rows = self._page(owner, tid)["messages"]
            self.assertEqual([m["message"] for m in rows], ["請幫我寄信", long_reply])
            self.assertEqual(len(rows[1]["message"]), 8000)
            events = self._events(owner)
            self.assertEqual([e["kind"] for e in events],
                             ["message", "reasoning", "awaiting_input", "tool_call",
                              "reasoning", "completed", "message"])
            self.assertTrue(all(e["data"]["threadId"] == tid for e in events))
            job = worker.list_jobs()[0]
            self.assertEqual((job["status"], job["modelStatus"],
                              job["deliveryStatus"], job["eventStatus"]),
                             ("done", "completed", "delivered", "sent"))
            self.assertEqual(worker.errors, [])

            # The next HTTP model call receives the full resumed reply context.
            status, follow = self._call(
                "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "審批後續問題", "deliveryId": "after-resume"})
            self.assertEqual(status, 200, follow)
            self.assertTrue(worker.wait_idle(5.0))
            self.assertEqual(len(requests), 3)
            assistant = [m["content"] for m in requests[2]["messages"]
                         if m["role"] == "assistant"]
            self.assertIn(long_reply, assistant)

    def test_host_model_http_failover_and_total_failure_isolation(self):
        calls = []
        state = {"bad": "malformed", "good": "ok"}

        def fake_runner(model_str, messages):
            calls.append(model_str)
            if model_str == "bad-model-high":
                if state["bad"] == "malformed":
                    return {"status": 200, "choices": "broken"}
                return {"status": 500, "error": "simulated upstream failure"}
            if state["good"] == "fail":
                return {"status": 500, "error": "simulated upstream failure"}
            return {"reply": "備援成功回覆"}

        with LocalAgyLoopbackServer(runner=fake_runner) as srv:
            registry = ProviderRegistry()
            registry.add("bad", base_url=srv.base_url,
                         model="bad-model-high", priority=1)
            registry.add("good", base_url=srv.base_url,
                         model="good-model-high", priority=2)
            router = FailoverRouter(
                registry, allow_remote=False, default_cooldown=30.0)
            host_model = HostModel134(router, timeout=3.0)
            worker = self._serve(host_model)
            owner = self._owner_login()
            status, opened = self._call(
                "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "備援", "message": "請回答"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(worker.wait_idle(5.0))
            self.assertEqual(calls, ["bad-model-high", "good-model-high"])
            self.assertEqual(
                [m["message"] for m in self._page(owner, tid)["messages"]],
                ["請回答", "備援成功回覆"])
            self.assertEqual(registry.list_profiles()[0]["status"], "cooldown")
            self.assertEqual(registry.list_profiles()[1]["status"], "ready")
            self.assertEqual(router.history[-1]["provider_id"], "good")
            self.assertEqual(router.history[-1]["failovers"], 1)
            events = self._events(owner)
            self.assertEqual([e["kind"] for e in events],
                             ["message", "reasoning", "completed", "message"])
            self.assertNotIn("broken", json.dumps(events, ensure_ascii=False))
            self.assertNotIn("simulated", json.dumps(events, ensure_ascii=False))

            # All providers fail: job is failed/model_failed, no reply, no error leak.
            state["bad"] = "500"
            state["good"] = "fail"
            registry.clear_cooldowns()
            calls.clear()
            status, failed = self._call(
                "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "這次全失敗", "deliveryId": "all-fail"})
            self.assertEqual(status, 200, failed)
            self.assertTrue(worker.wait_idle(5.0))
            self.assertEqual(calls, ["bad-model-high", "good-model-high"])
            rows = self._page(owner, tid)["messages"]
            self.assertEqual([m["message"] for m in rows],
                             ["請回答", "備援成功回覆", "這次全失敗"])
            job = [j for j in worker.list_jobs()
                   if j["messageId"] == failed["messageId"]][0]
            self.assertEqual(
                (job["status"], job["modelStatus"], job["deliveryStatus"],
                 job["failureReason"]),
                ("failed", "failed", "not_attempted", "model_failed"))
            events = self._events(owner)
            completed = [e for e in events if e["kind"] == "completed"]
            self.assertEqual([e["data"]["status"] for e in completed],
                             ["completed", "failed"])
            self.assertTrue(all(e["data"]["threadId"] == tid for e in events))
            self.assertNotIn("simulated", json.dumps(events, ensure_ascii=False))
            self.assertEqual(worker.errors, ["turn failed"])
            self.assertEqual(
                [p["status"] for p in registry.list_profiles()],
                ["cooldown", "cooldown"])

            # Recovery on a later message is isolated from the failed job.
            state["good"] = "ok"
            registry.clear_cooldowns()
            calls.clear()
            status, recovered = self._call(
                "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "恢復後問題", "deliveryId": "recover"})
            self.assertEqual(status, 200, recovered)
            self.assertTrue(worker.wait_idle(5.0))
            self.assertEqual(calls, ["bad-model-high", "good-model-high"])
            rows = self._page(owner, tid)["messages"]
            self.assertEqual([m["message"] for m in rows],
                             ["請回答", "備援成功回覆", "這次全失敗",
                              "恢復後問題", "備援成功回覆"])
            self.assertEqual(
                [j["status"] for j in worker.list_jobs()],
                ["done", "failed", "done"])

            # Default allow_remote=False refuses non-loopback before any socket.
            remote_reg = ProviderRegistry()
            remote_reg.add("remote", base_url="http://example.org:9/v1",
                           model="remote-model")
            remote_model = HostModel134(
                FailoverRouter(remote_reg, allow_remote=False), timeout=1.0)
            with patch("http.client.HTTPConnection",
                       side_effect=AssertionError("external connection attempted")):
                with self.assertRaises(RuntimeError):
                    remote_model([{"role": "user", "content": "hi"}])

    def test_host_model_validation(self):
        registry = ProviderRegistry()
        registry.add("p", base_url="http://127.0.0.1:1/v1", model="m")
        router = FailoverRouter(registry)
        with self.assertRaises(ValueError):
            HostModel134(object())
        with self.assertRaises(ValueError):
            HostModel134(router, timeout=0)
        with self.assertRaises(ValueError):
            HostModel134(router, timeout=True)
        model = HostModel134(router)
        for bad in (
            [],
            [{"role": "tool", "content": "x"}],
            [{"role": "user", "content": "   "}],
            [{"role": "user", "content": "x" * (MAX_MODEL_MESSAGE_CHARS + 1)}],
            [{"role": "system", "content": "s"}],
        ):
            with self.subTest(bad=bad[:1]), self.assertRaises(ValueError):
                model(bad)
        self.assertEqual(MAX_MODEL_MESSAGE_CHARS, 32000)


if __name__ == "__main__":
    import unittest
    unittest.main()
