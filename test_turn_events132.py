"""Step 132 (G3): turn-state events from the agent loop and dispatch message events."""
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import tempfile
import unittest

from agent_loop77 import AgentToolCatalog77, AgentTurnRunner77, ApprovalGateStore77
from eventstream92 import EventLog92
from thread_dispatch65 import post_to_room, post_to_thread, start_thread
from threads65 import ThreadRoomStore
from turn_events132 import turn_event

WS = "ws1"
SECRET = "SECRET-ARG-9f3c"


def _events(log, kinds=None):
    page = log.read(workspace=WS, after=0, limit=500)
    out = [(e["kind"], e["data"]) for e in page["events"]]
    return out if kinds is None else [e for e in out if e[0] in kinds]


class TurnEventTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="turn132_"))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        clock = lambda: datetime(2026, 12, 17, 6, 0, tzinfo=timezone.utc)  # noqa: E731
        self.store = ApprovalGateStore77(self.root / "agent.sqlite3", clock=clock)
        self.catalog = AgentToolCatalog77()
        self.ran = []
        self.catalog.register("lookup", description="safe", requires_approval=False,
                              handler=lambda args: self.ran.append(args) or "結果 " + SECRET)
        self.catalog.register("send_mail", description="gated", requires_approval=True,
                              handler=lambda args: self.ran.append(args) or "sent")
        self.log = EventLog92(self.root / "events.db")
        self.runner = AgentTurnRunner77(self.store, self.catalog, clock=clock, events=self.log)

    def test_tool_turn_writes_reasoning_tool_call_completed(self):
        replies = iter([{"type": "tool_call", "tool": "lookup", "args": {"q": SECRET}},
                        "好了，答案是 " + SECRET])
        res = self.runner.run_turn(WS, "botA", "幫我查 " + SECRET, model_fn=lambda m: next(replies),
                                   thread_id="thr_1")
        self.assertEqual(res["status"], "completed")
        events = _events(self.log)
        self.assertEqual([k for k, _ in events],
                         ["reasoning", "tool_call", "reasoning", "completed"])
        self.assertEqual(events[1][1], {"type": "tool_call", "turnId": res["turnId"],
                                        "botId": "botA", "threadId": "thr_1", "step": 1,
                                        "tool": "lookup", "ok": True})
        self.assertEqual(events[3][1]["status"], "completed")
        self.assertEqual(events[3][1]["steps"], 2)
        # References only: no prompt, reply, arguments or tool output.
        self.assertNotIn(SECRET, json.dumps(events, ensure_ascii=False))

    def test_approval_pause_then_approved_resume(self):
        paused = self.runner.run_turn(
            WS, "botA", "寄信", model_fn=lambda m: {"type": "tool_call", "tool": "send_mail",
                                                     "args": {"to": SECRET}})
        self.assertEqual([k for k, _ in _events(self.log)], ["reasoning", "awaiting_input"])
        waiting = _events(self.log)[-1][1]
        self.assertEqual((waiting["tool"], waiting["approvalId"]),
                         ("send_mail", paused["approvalId"]))
        self.store.decide(WS, paused["approvalId"], caller_bot="human", is_person=True,
                          decision="approved")
        done = self.runner.resume_turn(WS, paused["turnId"], model_fn=lambda m: "寄好了")
        self.assertEqual(done["status"], "completed")
        self.assertEqual([k for k, _ in _events(self.log)],
                         ["reasoning", "awaiting_input", "tool_call", "reasoning", "completed"])
        # A repeated resume is idempotent and writes nothing new.
        self.runner.resume_turn(WS, paused["turnId"], model_fn=lambda m: "unused")
        self.assertEqual(len(_events(self.log)), 5)

    def test_denied_resume_ends_as_denied_without_tool_call(self):
        paused = self.runner.run_turn(
            WS, "botA", "寄信", model_fn=lambda m: {"type": "tool_call", "tool": "send_mail",
                                                     "args": {}})
        self.store.decide(WS, paused["approvalId"], caller_bot="human", is_person=True,
                          decision="denied")
        self.runner.resume_turn(WS, paused["turnId"], model_fn=lambda m: "不寄了")
        events = _events(self.log)
        self.assertNotIn("tool_call", [k for k, _ in events])
        self.assertEqual(events[-1][1]["status"], "denied")
        self.assertEqual(self.ran, [])

    def test_failed_tool_and_step_limit(self):
        res = self.runner.run_turn(
            WS, "botA", "亂叫", max_steps=2,
            model_fn=lambda m: {"type": "tool_call", "tool": "no such tool!", "args": {}})
        self.assertEqual(res["status"], "max_steps_exceeded")
        events = _events(self.log)
        self.assertEqual([k for k, _ in events],
                         ["reasoning", "tool_call", "reasoning", "tool_call", "completed"])
        self.assertEqual((events[1][1]["tool"], events[1][1]["ok"]), ("unknown", False))
        self.assertEqual(events[-1][1]["status"], "max_steps_exceeded")

    def test_no_log_or_broken_log_never_fails_the_turn(self):
        plain = AgentTurnRunner77(self.store, self.catalog)
        self.assertEqual(plain.run_turn(WS, "botA", "嗨", model_fn=lambda m: "嗨")["status"],
                         "completed")

        class Broken(EventLog92):
            def append(self, **kwargs):
                raise OSError("disk full")

        broken = AgentTurnRunner77(self.store, self.catalog,
                                   events=Broken(self.root / "broken.db"))
        self.assertEqual(broken.run_turn(WS, "botA", "嗨", model_fn=lambda m: "嗨")["status"],
                         "completed")
        with self.assertRaises(ValueError):
            AgentTurnRunner77(self.store, self.catalog, events=object())

    def test_turn_event_shape(self):
        with self.assertRaises(ValueError):
            turn_event("fallback", turn_id="t", bot_id="b", step=1)
        with self.assertRaises(ValueError):
            turn_event("completed", turn_id="t", bot_id="b", status="running")
        a = turn_event("reasoning", turn_id="t", bot_id="b", step=1)[1]
        b = turn_event("reasoning", turn_id="t", bot_id="b", step=2)[1]
        self.assertNotEqual(a, b)
        self.assertRegex(a, r"^turn:[0-9a-f]{40}$")


class DispatchMessageEventTests(unittest.TestCase):
    def setUp(self):
        root = Path(tempfile.mkdtemp(prefix="turn132d_"))
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        self.store = ThreadRoomStore(root / "rooms.db")
        self.store.register_member(WS, "botA", "A", "", True)
        self.store.register_member(WS, "botB", "B", "", False)
        self.log = EventLog92(root / "events.db")
        self.room = self.store.manage_room(workspace=WS, bot_id="botA", action="create",
                                           name="魚缸", member_bot_ids=["botA", "botB"],
                                           is_chief=True)["roomId"]

    def test_dispatch_writes_announce_messages(self):
        kw = {"store": self.store, "caller_workspace": WS, "caller_bot": "botA",
              "events": self.log}
        out = start_thread({"title": "新串", "message": "開場"}, **kw)
        tid = out["threadId"]
        post_to_thread({"thread_id": tid, "message": "第二則", "delivery_id": "d1"}, **kw)
        post_to_thread({"thread_id": tid, "message": "第二則", "delivery_id": "d1"}, **kw)  # retry
        post_to_room({"group_id": self.room, "message": "大家好"}, **kw)
        events = _events(self.log)
        self.assertEqual([(k, d["scope"]) for k, d in events],
                         [("message", "thread"), ("message", "thread"), ("message", "room")])
        self.assertEqual(events[0][1]["threadId"], tid)
        self.assertEqual(events[0][1]["messageId"], out["initialMessage"]["messageId"])
        self.assertEqual(events[2][1]["roomId"], self.room)
        self.assertNotIn("大家好", json.dumps(events, ensure_ascii=False))

    def test_without_events_nothing_is_written(self):
        start_thread({"title": "新串", "message": "開場"}, store=self.store,
                     caller_workspace=WS, caller_bot="botA")
        self.assertEqual(_events(self.log), [])


if __name__ == "__main__":
    unittest.main()
