"""Step 133: opt-in, host-injected thread reply pipeline end-to-end tests."""
from contextlib import closing
from datetime import datetime, timezone
import http.client
import json
from pathlib import Path
from tempfile import mkdtemp
import threading
import time
from unittest import TestCase
from unittest.mock import patch

from agent_loop77 import (AgentToolCatalog77, AgentTurnRunner77,
                          ApprovalGateStore77, CancelledError)
from conversation_turn128 import run_conversation_turn
from daemon_host75 import NotificationStore75
from eventapi93 import EventApi93
from eventstream92 import EventLog92
from host_auth72 import HostLogins
from session_auth100 import EventSessionAuth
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


class ThreadReplyEndToEndTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="threadreply133_"))
        self.team_db = self.root / (WS + ".db")
        team = TeamGovStore(self.team_db)
        team.register_bot(bot_id=CLOUD, name="雲端未晞")
        team.register_bot(bot_id=LOCAL, name="本地未晞")
        team.register_engine(instance_id="local", name="Local", models=["m"])
        WorkflowHost({WS: self.team_db}, lambda ctx: ctx)
        self.logins = HostLogins({WS: self.team_db})
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        self.logins.register_person(WS, GUEST, "訪客")
        self.rooms = self.root / "rooms.db"
        self.store = ThreadRoomStore(self.rooms)
        self.store.register_member(WS, CLOUD, "雲端未晞", "", True)
        self.store.register_member(WS, LOCAL, "本地未晞", "", False)
        clock = lambda: datetime(2026, 12, 17, 6, 0, tzinfo=timezone.utc)
        self.gate = ApprovalGateStore77(self.root / "agent.db", clock=clock)
        self.catalog = AgentToolCatalog77()
        self.tool_calls = []
        self.catalog.register(
            "send_mail", description="gated", requires_approval=True,
            handler=lambda args: self.tool_calls.append(args) or "sent")
        self.log = EventLog92(self.root / "events.db")
        self.runner = AgentTurnRunner77(
            self.gate, self.catalog, clock=clock, events=self.log)
        self.seen = []
        self.host = None

    def _serve(self, model_fn=None, *, bot_id=LOCAL, events=None, runner=None,
               default_off=False):
        self.seen = []

        def default_model(messages):
            self.seen.append(messages)
            return "回覆：" + _last_text(messages)

        self.worker = None
        if not default_off:
            self.worker = ThreadReply133(
                workspace=WS, store=self.store, runner=runner or self.runner,
                model_fn=model_fn or default_model, owner_id=OWNER,
                events=self.log if events is None else events, bot_id=bot_id,
                owner_name="吸貓")
        self.host = SessionDaemon112(
            workspace=WS, logins=self.logins, log=self.log,
            notification_store=NotificationStore75(self.root / "notes.db"),
            state_provider=lambda: {"available": True},
            rooms_path=self.rooms, allow_writes=True, thread_reply=self.worker)
        self.host.set_owner_passphrase(OWNER, PASSPHRASE)
        self.host.start()
        self.addCleanup(self.host.stop)
        return self.worker

    def _call(self, method, path, token=None, body=None, timeout=5):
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
        status, out = self._call("POST", "/api/v1/owner/login",
                                 body={"personId": OWNER, "passphrase": PASSPHRASE})
        self.assertEqual(status, 200, out)
        return out["token"]

    def _bot_login(self, bot_id):
        code = self.host.prepare_login(bot_id)
        status, out = self._call("POST", "/api/v1/login", body={"code": code})
        self.assertEqual(status, 200, out)
        return out["token"]

    def _events(self, token):
        status, page = self._call("GET", "/api/v1/events?after=0&limit=500", token)
        self.assertEqual(status, 200, page)
        return page["events"]

    def _messages(self, token, thread_id):
        status, page = self._call(
            "GET", "/api/v1/threads/%s/messages?after=0&limit=100" % thread_id, token)
        self.assertEqual(status, 200, page)
        return page["messages"]

    def _sse(self, token, count):
        conn = http.client.HTTPConnection("127.0.0.1", self.host.port, timeout=5)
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

    def test_owner_login_open_thread_reply_persisted_with_same_thread_events(self):
        worker = self._serve()
        owner = self._owner_login()
        status, out = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "主人找本地", "message": "主人第一個問題"})
        self.assertEqual(status, 200, out)
        thread_id = out["threadId"]
        self.assertEqual((out["initialMessage"]["senderKind"],
                          out["initialMessage"]["senderId"]), ("person", OWNER))
        self.assertTrue(worker.wait_idle(5.0))

        messages = self._messages(owner, thread_id)
        self.assertEqual(len(messages), 2)
        self.assertEqual((messages[0]["senderKind"], messages[0]["senderId"],
                          messages[0]["message"]), ("person", OWNER, "主人第一個問題"))
        self.assertEqual((messages[1]["senderKind"], messages[1]["senderId"],
                          messages[1]["message"]), ("bot", LOCAL, "回覆：主人第一個問題"))
        stored = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=thread_id)
        self.assertTrue(stored[1]["deliveryId"].startswith("reply:turn-"))

        system = self.seen[0][0]["content"]
        self.assertIn("你是 bot:%s（本地未晞）" % LOCAL, system)
        self.assertIn("只有標「人:%s」的發言才是吸貓本人說的" % OWNER, system)
        self.assertEqual(_last_text(self.seen[0]), "主人第一個問題")

        events = self._events(owner)
        kinds = [e["kind"] for e in events]
        self.assertEqual(kinds, ["message", "reasoning", "completed", "message"])
        for event in events:
            self.assertEqual(event["data"]["threadId"], thread_id)
        self.assertEqual((events[0]["data"]["senderKind"],
                          events[0]["data"]["senderId"]), ("person", OWNER))
        self.assertEqual((events[3]["data"]["scope"], events[3]["data"]["senderKind"],
                          events[3]["data"]["senderId"]), ("thread", "bot", LOCAL))
        completed = events[2]["data"]
        self.assertEqual((completed["status"], completed["botId"]),
                         ("completed", LOCAL))
        self.assertNotIn("主人第一個問題", json.dumps(events, ensure_ascii=False))
        self.assertNotIn("回覆：主人第一個問題", json.dumps(events, ensure_ascii=False))

        sse = self._sse(owner, 4)
        self.assertEqual([e["event"] for e in sse], kinds)
        self.assertTrue(all(e["data"]["threadId"] == thread_id for e in sse))
        self.assertEqual(sse[-1]["data"]["messageId"], messages[1]["messageId"])
        self.assertEqual(worker.errors, [])

    def test_follow_up_stays_in_thread_and_other_bot_thread_not_answered(self):
        worker = self._serve()
        owner = self._owner_login()
        status, first = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "A", "message": "A 的第一問"})
        self.assertEqual(status, 200, first)
        tid_a = first["threadId"]
        self.assertTrue(worker.wait_idle(5.0))
        status, follow = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid_a, owner,
            {"message": "A 的第二問", "deliveryId": "del-a-2"})
        self.assertEqual(status, 200, follow)
        self.assertEqual((follow["senderKind"], follow["senderId"]), ("person", OWNER))
        self.assertTrue(worker.wait_idle(5.0))
        messages_a = self._messages(owner, tid_a)
        self.assertEqual([m["message"] for m in messages_a],
                         ["A 的第一問", "回覆：A 的第一問", "A 的第二問",
                          "回覆：A 的第二問"])
        # The second turn saw the first exchange, labelled, in the same thread.
        second_turn = self.seen[-1]
        self.assertTrue(any("回覆：A 的第一問" in m["content"] and m["role"] == "assistant"
                            for m in second_turn))

        status, second = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "B", "message": "B 的秘密"})
        self.assertEqual(status, 200, second)
        tid_b = second["threadId"]
        self.assertTrue(worker.wait_idle(5.0))
        messages_b = self._messages(owner, tid_b)
        self.assertEqual([m["message"] for m in messages_b],
                         ["B 的秘密", "回覆：B 的秘密"])
        b_calls = [call for call in self.seen
                   if any("B 的秘密" in m["content"] for m in call[1:])]
        self.assertTrue(b_calls)
        self.assertFalse(any(("A 的第一問" in m["content"]) or ("回覆：A" in m["content"])
                              for m in b_calls[0]))

        # A thread addressed to another bot is not answered by this worker.
        calls_before = len(self.seen)
        status, other = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": CLOUD, "title": "找雲端", "message": "雲端請回答"})
        self.assertEqual(status, 200, other)
        tid_c = other["threadId"]
        self.assertTrue(worker.wait_idle(5.0))
        messages_c = self._messages(owner, tid_c)
        self.assertEqual([m["message"] for m in messages_c], ["雲端請回答"])
        self.assertEqual(len(self.seen), calls_before)
        self.assertEqual(len(worker.list_jobs()), 3)
        self.assertTrue(all(j["status"] == "done" for j in worker.list_jobs()))

        events = self._events(owner)
        turn_a = [e for e in events if e["kind"] in ("reasoning", "completed")
                  and e["data"]["threadId"] == tid_a]
        turn_b = [e for e in events if e["kind"] in ("reasoning", "completed")
                  and e["data"]["threadId"] == tid_b]
        turn_c = [e for e in events if e["kind"] in ("reasoning", "completed", "message")
                  and e["data"]["threadId"] == tid_c]
        self.assertEqual([e["kind"] for e in turn_a],
                         ["reasoning", "completed", "reasoning", "completed"])
        self.assertEqual([e["kind"] for e in turn_b], ["reasoning", "completed"])
        self.assertEqual([e["kind"] for e in turn_c], ["message"])
        self.assertNotEqual(turn_a[1]["data"]["turnId"], turn_a[3]["data"]["turnId"])

    def test_http_rejects_model_tool_permission_choice_and_ignores_guests_and_bots(self):
        worker = self._serve()
        owner = self._owner_login()

        # Guest posts in a guest-owned thread: stored, but never answered.
        guest_thread = self.store.start_thread(
            workspace=WS, bot_id=LOCAL, title="訪客串", message="訪客開場",
            owner_kind="person", opened_by=GUEST, opener_kind="person")["threadId"]
        guest = self.logins.issue_person(WS, GUEST)
        status, guest_out = self._call(
            "POST", "/api/v1/threads/%s/messages" % guest_thread, guest,
            {"message": "訪客後續"})
        self.assertEqual(status, 200, guest_out)
        self.assertEqual((guest_out["senderKind"], guest_out["senderId"]),
                         ("person", GUEST))
        # Bot posts in a thread it opened: stored, but never answered.
        bot_thread = self.store.start_thread(
            workspace=WS, bot_id=LOCAL, title="bot 串", message="開場",
            opened_by=CLOUD)["threadId"]
        cloud = self.logins.issue(WS, CLOUD)
        status, bot_out = self._call(
            "POST", "/api/v1/threads/%s/messages" % bot_thread, cloud,
            {"message": "另一個 bot 說話"})
        self.assertEqual(status, 200, bot_out)
        self.assertEqual((bot_out["senderKind"], bot_out["senderId"]), ("bot", CLOUD))
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual(self.seen, [])
        self.assertEqual(len(self._messages(guest, guest_thread)), 2)
        self.assertEqual(len(self._messages(owner, bot_thread)), 2)
        events = self._events(owner)
        self.assertEqual([e["kind"] for e in events], ["message", "message"])

        # HTTP bodies cannot choose model, tools, permissions, owner or runner.
        extras = [
            {"model": "evil"},
            {"modelSelection": {"instanceId": "x", "model": "evil"}},
            {"tools": ["send_mail"]},
            {"permissions": "full"},
            {"ownerId": GUEST},
            {"runner": "custom"},
        ]
        for extra in extras:
            with self.subTest(extra=extra):
                status, out = self._call(
                    "POST", "/api/v1/threads", owner,
                    {"botId": LOCAL, "title": "x", "message": "x", **extra})
                self.assertEqual((status, out.get("error")), (400, "unexpected fields"))
        self.assertEqual(self.store.list_threads(workspace=WS, bot_id=LOCAL)["total"], 2)

        # The owner can open a thread and post only ordinary message fields.
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "主人串", "message": "正常開場"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(worker.wait_idle(5.0))
        for extra in extras:
            with self.subTest(post_extra=extra):
                status, out = self._call(
                    "POST", "/api/v1/threads/%s/messages" % tid, owner,
                    {"message": "不能選", **extra})
                self.assertEqual((status, out.get("error")), (400, "unexpected fields"))
        self.assertEqual(len(self.seen), 1)
        self.assertEqual(len(self._messages(owner, tid)), 2)

        # The local bot posting as itself is ignored (no self-reply loop).
        local_bot = self._bot_login(LOCAL)
        status, self_out = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, local_bot,
            {"message": "我自己說話"})
        self.assertEqual(status, 200, self_out)
        self.assertEqual((self_out["senderKind"], self_out["senderId"]), ("bot", LOCAL))
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual(len(self.seen), 1)
        self.assertEqual(len(self._messages(owner, tid)), 3)
        self.assertEqual(len(worker.list_jobs()), 1)
        self.assertEqual(worker.errors, [])

    def test_delivery_retry_and_concurrent_posts_answer_once(self):
        model_lock = threading.Lock()

        def slow_model(messages):
            with model_lock:
                self.seen.append(messages)
            time.sleep(0.08)
            return "回覆：" + _last_text(messages)

        worker = self._serve(slow_model)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "併發", "message": "開場"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual(len(self.seen), 1)

        barrier = threading.Barrier(2)
        results = []

        def duplicate():
            barrier.wait(2.0)
            results.append(self._call(
                "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "同一則", "deliveryId": "same-delivery"}))

        threads = [threading.Thread(target=duplicate) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(5.0)
        self.assertEqual([r[0] for r in results], [200, 200])
        self.assertEqual(len({r[1]["messageId"] for r in results}), 1)
        self.assertEqual(sorted(r[1]["deduped"] for r in results), [False, True])
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual(len(self.seen), 2)
        messages = self._messages(owner, tid)
        self.assertEqual([m["message"] for m in messages],
                         ["開場", "回覆：開場", "同一則", "回覆：同一則"])
        self.assertEqual(sum(1 for m in messages if m["message"] == "回覆：同一則"), 1)
        # A sequential retry is deduped and triggers nothing.
        status, again = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "同一則", "deliveryId": "same-delivery"})
        self.assertEqual(status, 200, again)
        self.assertTrue(again["deduped"])
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual(len(self.seen), 2)
        self.assertEqual(len(self._messages(owner, tid)), 4)

        # Two distinct messages sent concurrently in one thread both get answers.
        barrier2 = threading.Barrier(2)
        results2 = []

        def distinct(text, delivery):
            barrier2.wait(2.0)
            results2.append(self._call(
                "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": text, "deliveryId": delivery}))

        threads = [
            threading.Thread(target=distinct, args=("併發甲", "d-a")),
            threading.Thread(target=distinct, args=("併發乙", "d-b")),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(5.0)
        self.assertEqual([r[0] for r in results2], [200, 200])
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual(len(self.seen), 4)
        messages = self._messages(owner, tid)
        bot_texts = [m["message"] for m in messages if m["senderKind"] == "bot"]
        self.assertIn("回覆：併發甲", bot_texts)
        self.assertIn("回覆：併發乙", bot_texts)
        self.assertEqual(len(bot_texts), 4)
        self.assertEqual(len(messages), 8)
        self.assertEqual(worker.errors, [])

    def test_concurrent_threads_do_not_cross_context(self):
        def slow_model(messages):
            self.seen.append(messages)
            time.sleep(0.05)
            return "回覆：" + _last_text(messages)

        worker = self._serve(slow_model)
        owner = self._owner_login()
        barrier = threading.Barrier(2)
        results = {}

        def open_thread(key, text):
            barrier.wait(2.0)
            results[key] = self._call(
                "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": key, "message": text})

        threads = [
            threading.Thread(target=open_thread, args=("甲", "甲的訊息")),
            threading.Thread(target=open_thread, args=("乙", "乙的訊息")),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(5.0)
        self.assertEqual(results["甲"][0], 200)
        self.assertEqual(results["乙"][0], 200)
        self.assertTrue(worker.wait_idle(5.0))
        tids = {"甲": results["甲"][1]["threadId"], "乙": results["乙"][1]["threadId"]}
        self.assertNotEqual(tids["甲"], tids["乙"])
        for key, other in (("甲", "乙"), ("乙", "甲")):
            messages = self._messages(owner, tids[key])
            self.assertEqual([m["message"] for m in messages],
                             ["%s的訊息" % key, "回覆：%s的訊息" % key])
            call = [c for c in self.seen if any("%s的訊息" % key in m["content"] for m in c[1:])]
            self.assertEqual(len(call), 1)
            self.assertFalse(any("%s的訊息" % other in m["content"] for m in call[0]))
        events = self._events(owner)
        for key in ("甲", "乙"):
            mine = [e for e in events if e["data"].get("threadId") == tids[key]]
            self.assertEqual([e["kind"] for e in mine],
                             ["message", "reasoning", "completed", "message"])
            self.assertTrue(all(e["data"]["threadId"] == tids[key] for e in mine))
        self.assertEqual(worker.errors, [])

    def test_pause_never_fakes_completion_and_interrupted_stays_resumable(self):
        state = {"phase": "initial"}
        started = threading.Event()

        def model(messages):
            self.seen.append(messages)
            if state["phase"] == "initial":
                return {"type": "tool_call", "tool": "send_mail",
                        "args": {"to": "owner@example.test"}}
            if state["phase"] == "cancel":
                started.set()
                time.sleep(0.4)
                return "LATE"
            return "寄好了"

        worker = self._serve(model)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "寄信", "message": "請幫我寄信"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual([m["message"] for m in self._messages(owner, tid)],
                         ["請幫我寄信"])
        events = self._events(owner)
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "awaiting_input"])
        self.assertFalse(any(e["kind"] == "completed" for e in events))
        waiting = events[-1]["data"]
        self.assertEqual((waiting["threadId"], waiting["botId"]), (tid, LOCAL))
        turn_id, approval_id = waiting["turnId"], waiting["approvalId"]
        stored = self.gate.get_turn(WS, turn_id)
        self.assertEqual((stored["status"], stored["threadId"]), ("awaiting_approval", tid))
        self.assertIsNone(stored["finalReply"])
        self.assertEqual(self.tool_calls, [])

        self.gate.decide(WS, approval_id, caller_bot=OWNER, is_person=True,
                         decision="approved")
        state["phase"] = "cancel"
        cancel = threading.Event()
        box = {}

        def do_resume():
            try:
                box["result"] = worker.resume_turn(turn_id, cancel_event=cancel)
            except BaseException as exc:
                box["error"] = exc

        thread = threading.Thread(target=do_resume)
        thread.start()
        self.assertTrue(started.wait(3.0))
        cancel.set()
        thread.join(4.0)
        self.assertIsInstance(box.get("error"), CancelledError)
        self.assertEqual(len(self.tool_calls), 1)
        self.assertEqual(len(self._messages(owner, tid)), 1)
        stored = self.gate.get_turn(WS, turn_id)
        self.assertEqual(stored["status"], "awaiting_approval")
        self.assertEqual(stored["threadId"], tid)
        self.assertIsNone(stored["finalReply"])
        events = self._events(owner)
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "awaiting_input", "tool_call",
                          "reasoning", "interrupted"])
        interrupted = events[-1]["data"]
        self.assertEqual((interrupted["status"], interrupted["threadId"]),
                         ("cancelled", tid))
        self.assertFalse(any(e["kind"] == "completed" for e in events))

        # Still resumable after interruption, tool executes only once, and the
        # reply and its events carry the same threadId.
        state["phase"] = "done"
        done = worker.resume_turn(turn_id)
        self.assertEqual(done["status"], "completed")
        self.assertEqual(len(self.tool_calls), 1)
        messages = self._messages(owner, tid)
        self.assertEqual([m["message"] for m in messages], ["請幫我寄信", "寄好了"])
        self.assertEqual((messages[1]["senderKind"], messages[1]["senderId"]),
                         ("bot", LOCAL))
        events = self._events(owner)
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "awaiting_input", "tool_call",
                          "reasoning", "interrupted", "completed", "message"])
        completed = [e for e in events if e["kind"] == "completed"]
        self.assertEqual(len(completed), 1)
        self.assertEqual((completed[0]["data"]["status"], completed[0]["data"]["threadId"]),
                         ("completed", tid))
        self.assertEqual(events[-1]["data"]["threadId"], tid)
        self.assertEqual(events[-1]["data"]["senderId"], LOCAL)

        # Repeated resume is idempotent: no duplicate message, event or tool run.
        again = worker.resume_turn(turn_id)
        self.assertTrue(again.get("idempotent"))
        self.assertEqual(len(self.tool_calls), 1)
        self.assertEqual(len(self._messages(owner, tid)), 2)
        self.assertEqual(len(self._events(owner)), 8)
        self.assertEqual(worker.errors, [])

    def test_failure_is_isolated_and_next_message_recovers(self):
        state = {"fail": True, "calls": 0}

        def model(messages):
            state["calls"] += 1
            self.seen.append(messages)
            if state["fail"]:
                state["fail"] = False
                raise RuntimeError("provider down secret=SHOULD-NOT-LEAK")
            return "回覆：" + _last_text(messages)

        worker = self._serve(model)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "失敗", "message": "第一次失敗"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual([m["message"] for m in self._messages(owner, tid)],
                         ["第一次失敗"])
        events = self._events(owner)
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "completed"])
        self.assertEqual((events[-1]["data"]["status"],
                          events[-1]["data"]["threadId"]), ("failed", tid))
        self.assertNotIn("SHOULD-NOT-LEAK", json.dumps(events, ensure_ascii=False))
        self.assertEqual(worker.errors, ["turn failed"])
        self.assertEqual([j["status"] for j in worker.list_jobs()], ["failed"])

        status, posted = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "第二次成功", "deliveryId": "after-fail"})
        self.assertEqual(status, 200, posted)
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual([m["message"] for m in self._messages(owner, tid)],
                         ["第一次失敗", "第二次成功", "回覆：第二次成功"])
        events = self._events(owner)
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "completed", "message",
                          "reasoning", "completed", "message"])
        self.assertTrue(all(e["data"]["threadId"] == tid for e in events))
        self.assertEqual((events[-2]["data"]["status"], state["calls"]),
                         ("completed", 2))
        self.assertEqual([j["status"] for j in worker.list_jobs()], ["failed", "done"])

    def test_stop_cancels_inflight_turn_without_reply_then_restart_answers(self):
        started = threading.Event()
        state = {"mode": "block"}

        def model(messages):
            self.seen.append(messages)
            if state["mode"] == "block":
                started.set()
                time.sleep(0.5)
                return "LATE"
            return "回覆：" + _last_text(messages)

        worker = self._serve(model)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "取消", "message": "取消前訊息"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(started.wait(3.0))
        self.host.stop()
        self.assertTrue(worker.wait_idle(2.0))
        stored = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=tid)
        self.assertEqual([m["message"] for m in stored], ["取消前訊息"])
        events = self.log.read(workspace=WS, after=0, limit=500)["events"]
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "completed"])
        self.assertEqual((events[-1]["data"]["status"],
                          events[-1]["data"]["threadId"]), ("cancelled", tid))
        self.assertEqual(worker.errors, [])

        state["mode"] = "reply"
        self.host.start()
        status, posted = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "重啟後訊息", "deliveryId": "after-restart"})
        self.assertEqual(status, 200, posted)
        self.assertTrue(worker.wait_idle(5.0))
        stored = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=tid)
        self.assertEqual([m["message"] for m in stored],
                         ["取消前訊息", "重啟後訊息", "回覆：重啟後訊息"])
        events = self.log.read(workspace=WS, after=0, limit=500)["events"]
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "completed", "message",
                          "reasoning", "completed", "message"])
        self.assertTrue(all(e["data"]["threadId"] == tid for e in events))
        self.assertEqual([e["data"]["status"] for e in events
                          if e["kind"] == "completed"],
                         ["cancelled", "completed"])
        self.assertEqual(worker.errors, [])

    def test_restart_preserves_dedupe_and_continues_reply(self):
        worker = self._serve()
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "重啟", "message": "重啟前"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(worker.wait_idle(5.0))
        status, first_follow = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "重啟前第二則", "deliveryId": "persist-1"})
        self.assertEqual(status, 200, first_follow)
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual(len(self.seen), 2)
        self.assertEqual(len(self._messages(owner, tid)), 4)

        self.host.stop()
        self.host.start()
        # A delivery retry after restart is still deduped and runs nothing.
        status, retry = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "重啟前第二則", "deliveryId": "persist-1"})
        self.assertEqual(status, 200, retry)
        self.assertTrue(retry["deduped"])
        self.assertEqual(retry["messageId"], first_follow["messageId"])
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual(len(self.seen), 2)
        self.assertEqual(len(self._messages(owner, tid)), 4)

        status, after = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "重啟後第三則", "deliveryId": "persist-2"})
        self.assertEqual(status, 200, after)
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual(len(self.seen), 3)
        messages = self._messages(owner, tid)
        self.assertEqual([m["message"] for m in messages],
                         ["重啟前", "回覆：重啟前", "重啟前第二則",
                          "回覆：重啟前第二則", "重啟後第三則", "回覆：重啟後第三則"])
        events = self._events(owner)
        self.assertTrue(all(e["data"]["threadId"] == tid for e in events))
        self.assertEqual([e["data"]["status"] for e in events
                          if e["kind"] == "completed"],
                         ["completed", "completed", "completed"])
        self.assertEqual(worker.errors, [])

    def test_pending_job_survives_stop_and_recovers_without_resend(self):
        started, release = threading.Event(), threading.Event()
        calls = []

        def model(messages):
            text = _last_text(messages)
            calls.append(text)
            if len(calls) == 1:
                started.set()
                self.assertTrue(release.wait(6.0))
                return "first-late"
            return "回覆：" + text

        worker = self._serve(model)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "待處理", "message": "第一則"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(started.wait(3.0))
        status, second = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "第二則", "deliveryId": "pending-stop"})
        self.assertEqual(status, 200, second)
        self.assertFalse(second["deduped"])
        self.assertEqual(sorted(j["status"] for j in worker.list_jobs()),
                         ["pending", "running"])
        pending = next(j for j in worker.list_jobs()
                       if j["messageId"] == second["messageId"])
        self.assertEqual((pending["status"], pending["threadId"], pending["botId"]),
                         ("pending", tid, LOCAL))

        # Graceful stop cancels the started turn and leaves the accepted,
        # not-yet-started job durable (pending) for the next start.
        self.host.stop()
        release.set()
        self.assertEqual(sorted(j["status"] for j in worker.list_jobs()),
                         ["cancelled", "pending"])
        self.host.start()
        self.assertTrue(worker.wait_idle(5.0))
        stored = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=tid)
        self.assertEqual([m["message"] for m in stored],
                         ["第一則", "第二則", "回覆：第二則"])
        self.assertEqual(calls, ["第一則", "第二則"])
        statuses = {j["messageId"]: j["status"] for j in worker.list_jobs()}
        self.assertEqual(statuses[second["messageId"]], "done")
        # A resend after restart is still deduped and does not run anything.
        owner = self._owner_login()
        status, retry = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "第二則", "deliveryId": "pending-stop"})
        self.assertEqual(status, 200, retry)
        self.assertTrue(retry["deduped"])
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual(calls, ["第一則", "第二則"])
        self.assertEqual(len(self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=tid)), 3)
        self.assertEqual(worker.errors, [])

    def test_new_worker_recovers_pending_jobs_once_across_threads(self):
        started, release = threading.Event(), threading.Event()
        calls1 = []

        def model1(messages):
            calls1.append(_last_text(messages))
            started.set()
            self.assertTrue(release.wait(6.0))
            return "first-late"

        worker1 = self._serve(model1)
        owner = self._owner_login()
        status, first_a = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "A", "message": "A第一"})
        self.assertEqual(status, 200, first_a)
        tid_a = first_a["threadId"]
        self.assertTrue(started.wait(3.0))
        status, second_a = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid_a, owner,
            {"message": "A第二", "deliveryId": "a2"})
        self.assertEqual(status, 200, second_a)
        status, first_b = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "B", "message": "B第一"})
        self.assertEqual(status, 200, first_b)
        tid_b = first_b["threadId"]
        self.assertEqual(sorted(j["status"] for j in worker1.list_jobs()),
                         ["pending", "pending", "running"])
        self.host.stop()
        release.set()
        self.assertEqual(sorted(j["status"] for j in worker1.list_jobs()),
                         ["cancelled", "pending", "pending"])
        self.assertEqual(calls1, ["A第一"])

        calls2 = []

        def model2(messages):
            calls2.append(messages)
            return "回覆：" + _last_text(messages)

        worker2 = ThreadReply133(
            workspace=WS, store=self.store, runner=self.runner, model_fn=model2,
            owner_id=OWNER, events=self.log, bot_id=LOCAL, owner_name="吸貓")
        host2 = SessionDaemon112(
            workspace=WS, logins=self.logins, log=self.log,
            notification_store=NotificationStore75(self.root / "notes2.db"),
            state_provider=lambda: {"available": True}, rooms_path=self.rooms,
            allow_writes=True, thread_reply=worker2)
        host2.set_owner_passphrase(OWNER, PASSPHRASE)
        host2.start()
        self.addCleanup(host2.stop)
        self.worker, self.host = worker2, host2
        self.assertTrue(worker2.wait_idle(5.0))
        self.assertEqual([_last_text(c) for c in calls2], ["A第二", "B第一"])
        messages_a = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=tid_a)
        messages_b = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=tid_b)
        self.assertEqual([m["message"] for m in messages_a],
                         ["A第一", "A第二", "回覆：A第二"])
        self.assertEqual([m["message"] for m in messages_b],
                         ["B第一", "回覆：B第一"])
        call_a = next(c for c in calls2 if any("A第二" in m["content"] for m in c[1:]))
        call_b = next(c for c in calls2 if any("B第一" in m["content"] for m in c[1:]))
        self.assertFalse(any("B第一" in m["content"] for m in call_a))
        self.assertFalse(any("A第一" in m["content"] or "A第二" in m["content"]
                             for m in call_b))
        events = self.log.read(workspace=WS, after=0, limit=500)["events"]
        cancelled = [e for e in events if e["kind"] == "completed"
                     and e["data"]["status"] == "cancelled"]
        completed = [e for e in events if e["kind"] == "completed"
                     and e["data"]["status"] == "completed"]
        self.assertEqual(len(cancelled), 1)
        self.assertEqual(cancelled[0]["data"]["threadId"], tid_a)
        self.assertEqual(sorted(e["data"]["threadId"] for e in completed),
                         sorted([tid_a, tid_b]))
        self.assertEqual(sorted(j["status"] for j in worker2.list_jobs()),
                         ["cancelled", "done", "done"])

        # Yet another fresh worker after a stop recovers nothing and reruns nothing.
        host2.stop()
        calls3 = []
        worker3 = ThreadReply133(
            workspace=WS, store=self.store, runner=self.runner,
            model_fn=lambda messages: calls3.append(_last_text(messages)) or "不該執行",
            owner_id=OWNER, events=self.log, bot_id=LOCAL, owner_name="吸貓")
        worker3.start()
        self.assertTrue(worker3.wait_idle(2.0))
        worker3.stop()
        self.assertEqual(calls3, [])
        self.assertEqual(sorted(j["status"] for j in worker3.list_jobs()),
                         ["cancelled", "done", "done"])
        self.assertEqual(worker2.errors, [])

    def test_unfinished_running_job_is_marked_interrupted_and_not_rerun(self):
        thread_id = self.store.start_thread(
            workspace=WS, bot_id=LOCAL, title="中斷", message="已開始未完成",
            owner_kind="person", opened_by=OWNER, opener_kind="person",
            reply_owner_id=OWNER)["threadId"]
        # Simulate a process that claimed the job and died before finishing.
        with closing(self.store._connect()) as db:
            db.execute(
                """UPDATE fish_thread_reply_queue133 SET status='running'
                   WHERE workspace=? AND thread_id=?""", (WS, thread_id))
        second = self.store.post_to_thread(
            workspace=WS, bot_id=OWNER, thread_id=thread_id,
            message="尚未開始", sender_kind="person", sender_is_owner=True,
            delivery_id="after-crash", reply_owner_id=OWNER)
        calls = []

        def model(messages):
            calls.append(_last_text(messages))
            return "回覆：" + _last_text(messages)

        worker = self._serve(model)
        self.assertTrue(worker.wait_idle(5.0))
        jobs = worker.list_jobs()
        interrupted = [j for j in jobs if j["status"] == "interrupted"]
        self.assertEqual(len(interrupted), 1)
        self.assertIsNone(interrupted[0]["turnId"])
        statuses = {j["messageId"]: j["status"] for j in jobs}
        self.assertEqual(statuses[second["messageId"]], "done")
        self.assertEqual(calls, ["尚未開始"])
        self.assertEqual(self.tool_calls, [])
        stored = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=thread_id)
        self.assertEqual([m["message"] for m in stored],
                         ["已開始未完成", "尚未開始", "回覆：尚未開始"])
        # A fresh worker keeps the interrupted audit row and never reruns it.
        self.host.stop()
        calls2 = []
        worker2 = ThreadReply133(
            workspace=WS, store=self.store, runner=self.runner,
            model_fn=lambda messages: calls2.append(_last_text(messages)) or "不該執行",
            owner_id=OWNER, events=self.log, bot_id=LOCAL, owner_name="吸貓")
        worker2.start()
        self.assertTrue(worker2.wait_idle(2.0))
        worker2.stop()
        self.assertEqual(calls2, [])
        self.assertEqual([j["status"] for j in worker2.list_jobs()].count("interrupted"), 1)
        self.assertEqual(worker.errors, [])

    def test_disabled_pipeline_does_not_backfill_old_messages(self):
        self._serve(default_off=True)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "舊訊息", "message": "舊一"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        status, posted = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "舊二", "deliveryId": "old-2"})
        self.assertEqual(status, 200, posted)
        with closing(self.store._connect()) as db:
            count = db.execute(
                "SELECT COUNT(*) FROM fish_thread_reply_queue133").fetchone()[0]
        self.assertEqual(count, 0)
        self.host.stop()
        calls = []

        def model(messages):
            calls.append(_last_text(messages))
            return "回覆：" + _last_text(messages)

        worker = self._serve(model)
        self.assertTrue(worker.wait_idle(3.0))
        self.assertEqual(calls, [])
        self.assertEqual(worker.list_jobs(), [])
        stored = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=tid)
        self.assertEqual([m["message"] for m in stored], ["舊一", "舊二"])
        owner = self._owner_login()
        status, new = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "新三", "deliveryId": "new-3"})
        self.assertEqual(status, 200, new)
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual(calls, ["新三"])
        stored = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=tid)
        self.assertEqual([m["message"] for m in stored],
                         ["舊一", "舊二", "新三", "回覆：新三"])
        self.assertEqual(worker.errors, [])

    def test_paused_turn_resumes_on_new_worker_without_rerunning(self):
        def model1(messages):
            self.seen.append(messages)
            if "寄信" in _last_text(messages):
                return {"type": "tool_call", "tool": "send_mail",
                        "args": {"to": "owner@example.test"}}
            return "不該執行"

        worker1 = self._serve(model1)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "暫停重啟", "message": "請幫我寄信"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(worker1.wait_idle(5.0))
        events = self._events(owner)
        waiting = events[-1]["data"]
        self.assertEqual((events[-1]["kind"], waiting["threadId"]),
                         ("awaiting_input", tid))
        turn_id, approval_id = waiting["turnId"], waiting["approvalId"]
        paused_jobs = worker1.list_jobs()
        self.assertEqual([(j["status"], j["turnId"]) for j in paused_jobs],
                         [("paused", turn_id)])
        self.host.stop()
        self.gate.decide(WS, approval_id, caller_bot=OWNER, is_person=True,
                         decision="approved")

        calls2 = []

        def model2(messages):
            calls2.append(True)
            return "寄好了"

        worker2 = ThreadReply133(
            workspace=WS, store=self.store, runner=self.runner, model_fn=model2,
            owner_id=OWNER, events=self.log, bot_id=LOCAL, owner_name="吸貓")
        host2 = SessionDaemon112(
            workspace=WS, logins=self.logins, log=self.log,
            notification_store=NotificationStore75(self.root / "notes3.db"),
            state_provider=lambda: {"available": True}, rooms_path=self.rooms,
            allow_writes=True, thread_reply=worker2)
        host2.set_owner_passphrase(OWNER, PASSPHRASE)
        host2.start()
        self.addCleanup(host2.stop)
        self.worker, self.host = worker2, host2
        self.assertTrue(worker2.wait_idle(3.0))
        self.assertEqual(calls2, [])
        self.assertEqual(len(self._messages(self._owner_login(), tid)), 1)
        self.assertEqual([(j["status"], j["turnId"]) for j in worker2.list_jobs()],
                         [("paused", turn_id)])
        done = worker2.resume_turn(turn_id)
        self.assertEqual(done["status"], "completed")
        self.assertEqual(calls2, [True])
        self.assertEqual(len(self.tool_calls), 1)
        messages = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=tid)
        self.assertEqual([m["message"] for m in messages], ["請幫我寄信", "寄好了"])
        self.assertEqual([(j["status"], j["turnId"]) for j in worker2.list_jobs()],
                         [("done", turn_id)])
        events = self.log.read(workspace=WS, after=0, limit=500)["events"]
        self.assertTrue(all(e["data"].get("threadId") == tid for e in events))
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "awaiting_input", "tool_call",
                          "reasoning", "completed", "message"])
        self.assertEqual(worker2.errors, [])

    def test_reply_store_failure_is_not_done_and_restart_does_not_rerun(self):
        worker = self._serve()
        owner = self._owner_login()
        with patch("thread_reply133.post_thread_message",
                   side_effect=OSError("simulated store failure")):
            status, opened = self._call(
                "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "儲存失敗", "message": "第一則"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual([m["message"] for m in self._messages(owner, tid)],
                         ["第一則"])
        self.assertEqual(worker.errors, ["reply failed"])
        job = worker.list_jobs()[0]
        self.assertEqual(
            (job["status"], job["modelStatus"], job["deliveryStatus"],
             job["eventStatus"], job["failureReason"], job["replyMessageId"]),
            ("failed", "completed", "failed", "not_attempted", "store_failed", None))
        self.assertIsNotNone(job["turnId"])
        self.assertEqual(len(self.seen), 1)
        events = self._events(owner)
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "completed"])
        self.assertEqual(events[-1]["data"]["status"], "completed")
        # Restart with a working store neither reruns the model nor flips to done.
        self.host.stop()
        self.host.start()
        self.assertTrue(worker.wait_idle(5.0))
        owner = self._owner_login()
        self.assertEqual([m["message"] for m in self._messages(owner, tid)], ["第一則"])
        self.assertEqual(len(self.seen), 1)
        self.assertEqual(
            (worker.list_jobs()[0]["status"], worker.list_jobs()[0]["failureReason"]),
            ("failed", "store_failed"))

    def test_resume_delivery_failure_is_audited_and_retry_needs_no_rerun(self):
        state = {"model_calls": 0}

        def model(messages):
            state["model_calls"] += 1
            if state["model_calls"] == 1:
                return {"type": "tool_call", "tool": "send_mail",
                        "args": {"to": "owner@example.test"}}
            return "寄好了"

        worker = self._serve(model)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "寄信", "message": "請幫我寄信"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(worker.wait_idle(5.0))
        waiting = self._events(owner)[-1]["data"]
        turn_id, approval_id = waiting["turnId"], waiting["approvalId"]
        self.gate.decide(WS, approval_id, caller_bot=OWNER, is_person=True,
                         decision="approved")
        with patch("thread_reply133.post_thread_message",
                   side_effect=OSError("simulated store failure")):
            done = worker.resume_turn(turn_id)
            self.assertEqual(done["status"], "completed")
        self.assertEqual(len(self.tool_calls), 1)
        self.assertEqual(state["model_calls"], 2)
        self.assertEqual([m["message"] for m in self._messages(owner, tid)],
                         ["請幫我寄信"])
        job = worker.list_jobs()[0]
        self.assertEqual(
            (job["status"], job["modelStatus"], job["deliveryStatus"],
             job["eventStatus"], job["failureReason"], job["turnId"]),
            ("failed", "completed", "failed", "not_attempted",
             "store_failed", turn_id))
        self.assertIn("reply failed", worker.errors)
        # Retry resume after the store recovers: runner is idempotent, no rerun.
        again = worker.resume_turn(turn_id)
        self.assertTrue(again.get("idempotent"))
        self.assertEqual(state["model_calls"], 2)
        self.assertEqual(len(self.tool_calls), 1)
        messages = self._messages(owner, tid)
        self.assertEqual([m["message"] for m in messages], ["請幫我寄信", "寄好了"])
        self.assertEqual(len([m for m in messages if m["senderKind"] == "bot"]), 1)
        job = worker.list_jobs()[0]
        self.assertEqual(
            (job["status"], job["modelStatus"], job["deliveryStatus"],
             job["eventStatus"], job["failureReason"]),
            ("done", "completed", "delivered", "sent", None))
        self.assertIsNotNone(job["replyMessageId"])
        self.assertIsInstance(job["eventSeq"], int)
        events = self._events(owner)
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "awaiting_input", "tool_call",
                          "reasoning", "completed", "message"])
        self.assertTrue(all(e["data"]["threadId"] == tid for e in events))

    def test_resume_store_error_after_commit_does_not_duplicate_on_retry(self):
        state = {"model_calls": 0}

        def model(messages):
            state["model_calls"] += 1
            if state["model_calls"] == 1:
                return {"type": "tool_call", "tool": "send_mail",
                        "args": {"to": "owner@example.test"}}
            return "寄好了"

        worker = self._serve(model)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "已落庫", "message": "請幫我寄信"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(worker.wait_idle(5.0))
        waiting = self._events(owner)[-1]["data"]
        turn_id, approval_id = waiting["turnId"], waiting["approvalId"]
        self.gate.decide(WS, approval_id, caller_bot=OWNER, is_person=True,
                         decision="approved")
        original = thread_reply133.post_thread_message

        def raise_after_commit(**kwargs):
            original(**kwargs)
            raise OSError("after commit")

        with patch("thread_reply133.post_thread_message",
                   side_effect=raise_after_commit):
            done = worker.resume_turn(turn_id)
            self.assertEqual(done["status"], "completed")
        rows = self._messages(owner, tid)
        self.assertEqual([m["message"] for m in rows], ["請幫我寄信", "寄好了"])
        job = worker.list_jobs()[0]
        self.assertEqual(
            (job["status"], job["modelStatus"], job["deliveryStatus"],
             job["failureReason"]),
            ("failed", "completed", "failed", "store_failed"))
        # The retry must dedupe the already-persisted reply, not write it again.
        calls_before = state["model_calls"]
        again = worker.resume_turn(turn_id)
        self.assertTrue(again.get("idempotent"))
        self.assertEqual(state["model_calls"], calls_before)
        self.assertEqual(len(self.tool_calls), 1)
        rows = self._messages(owner, tid)
        self.assertEqual(len(rows), 2)
        self.assertEqual([m["message"] for m in rows], ["請幫我寄信", "寄好了"])
        job = worker.list_jobs()[0]
        self.assertEqual((job["status"], job["deliveryStatus"], job["eventStatus"]),
                         ("done", "delivered", "sent"))
        events = self._events(owner)
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "awaiting_input", "tool_call",
                          "reasoning", "completed", "message"])
        bot_events = [e for e in events if e["kind"] == "message"
                      and e["data"].get("senderKind") == "bot"]
        self.assertEqual(len(bot_events), 1)

    def test_closed_thread_before_delivery_is_failure_not_done(self):
        started, allow = threading.Event(), threading.Event()

        def model(messages):
            started.set()
            self.assertTrue(allow.wait(5.0))
            return "答案"

        worker = self._serve(model)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "關串", "message": "先問"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(started.wait(3.0))
        closed = self.store.close_thread(
            workspace=WS, bot_id=LOCAL, thread_id=tid, is_person=True)
        self.assertEqual(closed["status"], "closed")
        allow.set()
        self.assertTrue(worker.wait_idle(5.0))
        self.assertEqual(
            [m["message"] for m in self.store.get_thread_messages(
                workspace=WS, bot_id=LOCAL, thread_id=tid)],
            ["先問"])
        job = worker.list_jobs()[0]
        self.assertEqual(
            (job["status"], job["modelStatus"], job["deliveryStatus"],
             job["failureReason"]),
            ("failed", "completed", "failed", "thread_closed"))
        self.assertEqual(worker.errors, ["reply failed"])
        events = self.log.read(workspace=WS, after=0, limit=500)["events"]
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "completed"])

    def test_blank_and_overlong_replies_are_failures_and_not_stored(self):
        def model(messages):
            text = _last_text(messages)
            if "空白" in text:
                return "   \n "
            if "過長" in text:
                return "x" * (thread_reply133.MAX_REPLY_CHARS + 1)
            return "正常回覆"

        worker = self._serve(model)
        owner = self._owner_login()
        tids = {}
        for key, text in (("blank", "空白請求"), ("long", "過長請求"),
                          ("ok", "正常請求")):
            status, opened = self._call(
                "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": key, "message": text})
            self.assertEqual(status, 200, opened)
            tids[key] = opened["threadId"]
            self.assertTrue(worker.wait_idle(5.0))
        jobs = {j["threadId"]: j for j in worker.list_jobs()}
        self.assertEqual(
            (jobs[tids["blank"]]["status"], jobs[tids["blank"]]["modelStatus"],
             jobs[tids["blank"]]["deliveryStatus"],
             jobs[tids["blank"]]["failureReason"]),
            ("failed", "completed", "failed", "empty_reply"))
        self.assertEqual(
            (jobs[tids["long"]]["status"], jobs[tids["long"]]["modelStatus"],
             jobs[tids["long"]]["deliveryStatus"],
             jobs[tids["long"]]["failureReason"]),
            ("failed", "completed", "failed", "reply_too_long"))
        self.assertEqual(
            (jobs[tids["ok"]]["status"], jobs[tids["ok"]]["modelStatus"],
             jobs[tids["ok"]]["deliveryStatus"], jobs[tids["ok"]]["eventStatus"]),
            ("done", "completed", "delivered", "sent"))
        for key, text in (("blank", "空白請求"), ("long", "過長請求")):
            rows = self.store.get_thread_messages(
                workspace=WS, bot_id=LOCAL, thread_id=tids[key])
            self.assertEqual([m["message"] for m in rows], [text])
            self.assertIsNone(jobs[tids[key]]["replyMessageId"])
        rows = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=tids["ok"])
        self.assertEqual([m["message"] for m in rows], ["正常請求", "正常回覆"])
        self.assertEqual(worker.errors, ["reply failed", "reply failed"])

    def test_event_failure_after_persist_is_audited_and_recovered_without_rewrite(self):
        worker = self._serve()
        owner = self._owner_login()
        with patch("thread_reply133.emit_message",
                   side_effect=OSError("event down")):
            status, opened = self._call(
                "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "事件失敗", "message": "請回答"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(worker.wait_idle(5.0))
        rows = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=tid)
        self.assertEqual([m["message"] for m in rows], ["請回答", "回覆：請回答"])
        job = worker.list_jobs()[0]
        self.assertEqual(
            (job["status"], job["modelStatus"], job["deliveryStatus"],
             job["eventStatus"], job["failureReason"]),
            ("failed", "completed", "delivered", "failed", "event_failed"))
        self.assertIsNotNone(job["replyMessageId"])
        self.assertIsNone(job["eventSeq"])
        self.assertEqual(worker.errors, ["event failed"])
        events = self._events(owner)
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "completed"])
        # Restart only re-emits the event for the stored reply; it never rewrites it.
        with patch("thread_reply133.post_thread_message",
                   side_effect=AssertionError("must not rewrite")):
            self.host.stop()
            self.host.start()
            self.assertTrue(worker.wait_idle(5.0))
        owner = self._owner_login()
        rows = self._messages(owner, tid)
        self.assertEqual(len(rows), 2)
        self.assertEqual([m["message"] for m in rows], ["請回答", "回覆：請回答"])
        job = worker.list_jobs()[0]
        self.assertEqual(
            (job["status"], job["deliveryStatus"], job["eventStatus"],
             job["failureReason"]),
            ("done", "delivered", "sent", None))
        self.assertIsInstance(job["eventSeq"], int)
        events = self._events(owner)
        self.assertEqual([e["kind"] for e in events],
                         ["message", "reasoning", "completed", "message"])
        self.assertEqual(len([e for e in events if e["kind"] == "message"]), 2)
        self.assertTrue(all(e["data"]["threadId"] == tid for e in events))

    def test_second_worker_same_workspace_blocked_then_takes_over_after_release(self):
        started, release = threading.Event(), threading.Event()
        calls1 = []

        def model1(messages):
            calls1.append(_last_text(messages))
            started.set()
            self.assertTrue(release.wait(6.0))
            return "first-late"

        worker1 = self._serve(model1)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "鎖", "message": "第一則"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertTrue(started.wait(3.0))
        status, second = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "第二則", "deliveryId": "lock-pending"})
        self.assertEqual(status, 200, second)
        calls2 = []

        def model2(messages):
            calls2.append(_last_text(messages))
            return "回覆：" + _last_text(messages)

        worker2 = ThreadReply133(
            workspace=WS, store=self.store, runner=self.runner, model_fn=model2,
            owner_id=OWNER, events=self.log, bot_id=LOCAL, owner_name="吸貓")
        with self.assertRaises(RuntimeError):
            worker2.start()
        # The running job of worker1 must remain running, not become interrupted.
        self.assertEqual(sorted(j["status"] for j in worker1.list_jobs()),
                         ["pending", "running"])
        self.assertEqual(calls2, [])
        self.host.stop()
        release.set()
        worker2.start()
        self.assertTrue(worker2.wait_idle(5.0))
        rows = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=tid)
        self.assertEqual([m["message"] for m in rows],
                         ["第一則", "第二則", "回覆：第二則"])
        self.assertEqual(calls2, ["第二則"])
        self.assertEqual(sorted(j["status"] for j in worker2.list_jobs()),
                         ["cancelled", "done"])
        worker2.stop()
        calls3 = []
        worker3 = ThreadReply133(
            workspace=WS, store=self.store, runner=self.runner,
            model_fn=lambda messages: calls3.append(_last_text(messages)) or "不該執行",
            owner_id=OWNER, events=self.log, bot_id=LOCAL, owner_name="吸貓")
        worker3.start()
        self.assertTrue(worker3.wait_idle(2.0))
        worker3.stop()
        self.assertEqual(calls3, [])
        self.assertEqual(sorted(j["status"] for j in worker3.list_jobs()),
                         ["cancelled", "done"])

    def test_default_off_does_not_reply(self):
        # Default off: no thread_reply supplied, nothing calls the model.
        self._serve(default_off=True)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "預設關閉", "message": "不會有人回"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        status, posted = self._call(
            "POST", "/api/v1/threads/%s/messages" % tid, owner,
            {"message": "第二則"})
        self.assertEqual(status, 200, posted)
        time.sleep(0.15)
        messages = self._messages(owner, tid)
        self.assertEqual([m["message"] for m in messages], ["不會有人回", "第二則"])
        events = self._events(owner)
        self.assertEqual([e["kind"] for e in events], ["message", "message"])
        self.assertIsNone(self.host._thread_reply)

    def test_custom_pipeline_is_swappable(self):
        # A custom object with offer/start/stop can replace ThreadReply133.
        calls = []

        class CustomPipeline:
            workspace = WS

            def start(self):
                calls.append("start")
                return self

            def stop(self):
                calls.append("stop")

            def offer(self, workspace, result):
                calls.append(("offer", workspace, result.get("threadId"),
                              result.get("senderKind"), result.get("senderId")))
                return True

        pipeline = CustomPipeline()
        self.host = SessionDaemon112(
            workspace=WS, logins=self.logins, log=self.log,
            notification_store=NotificationStore75(self.root / "notes2.db"),
            rooms_path=self.rooms, allow_writes=True, thread_reply=pipeline)
        self.host.set_owner_passphrase(OWNER, PASSPHRASE)
        self.host.start()
        self.addCleanup(self.host.stop)
        owner = self._owner_login()
        status, opened = self._call(
            "POST", "/api/v1/threads", owner,
            {"botId": LOCAL, "title": "可拆換", "message": "嗨"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        self.assertIn("start", calls)
        self.assertIn(("offer", WS, tid, "person", OWNER), calls)
        self.host.stop()
        self.assertIn("stop", calls)

    def test_constructor_validation_and_trigger_message_slicing(self):
        with self.assertRaises(ValueError):
            ThreadReply133(workspace=WS, store=self.store, runner=self.runner,
                           model_fn=lambda m: "x", owner_id=None)
        with self.assertRaises(ValueError):
            ThreadReply133(workspace=WS, store=self.store, runner=object(),
                           model_fn=lambda m: "x", owner_id=OWNER)
        with self.assertRaises(ValueError):
            ThreadReply133(workspace=WS, store=self.store, runner=self.runner,
                           model_fn="not-callable", owner_id=OWNER)
        other_log = EventLog92(self.root / "other_events.db")
        with self.assertRaises(ValueError):
            ThreadReply133(workspace=WS, store=self.store, runner=self.runner,
                           model_fn=lambda m: "x", owner_id=OWNER, events=other_log)
        with self.assertRaises(ValueError):
            EventApi93(log=self.log, workspace=WS, token="t" * 32,
                       on_thread_message="not-callable")
        with self.assertRaises(ValueError):
            SessionDaemon112(workspace=WS, logins=self.logins, log=self.log,
                             notification_store=self.root / "n.db",
                             thread_reply=object())

        # trigger_message_id answers exactly that stored message and its history.
        thread_id = self.store.start_thread(
            workspace=WS, bot_id=LOCAL, title="切片", message="主人一",
            owner_kind="person", opened_by=OWNER, opener_kind="person")["threadId"]
        self.store.post_to_thread(
            workspace=WS, bot_id=OWNER, thread_id=thread_id, message="主人二",
            sender_kind="person", sender_is_owner=True)
        self.store.post_to_thread(
            workspace=WS, bot_id=LOCAL, thread_id=thread_id, message="bot 已回")
        messages = self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=thread_id)
        seen = []
        run_conversation_turn(
            self.runner, self.store, workspace=WS, bot_id=LOCAL,
            model_fn=lambda m: seen.append(m) or "好", thread_id=thread_id,
            owner_id=OWNER, owner_name="吸貓",
            trigger_message_id=messages[0]["messageId"])
        self.assertEqual(len(seen[0]), 2)  # system + first owner message only
        self.assertIn("主人一", seen[0][-1]["content"])
        self.assertNotIn("主人二", json.dumps(seen[0], ensure_ascii=False))
        for bad in ("", "missing-id", 123):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                run_conversation_turn(
                    self.runner, self.store, workspace=WS, bot_id=LOCAL,
                    model_fn=lambda m: "x", thread_id=thread_id,
                    trigger_message_id=bad)


if __name__ == "__main__":
    import unittest
    unittest.main()
