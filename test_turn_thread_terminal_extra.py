"""Extra tests: conversation thread tagging, approval thread persistence, and
terminal events for cancelled and failed turns. Offline fakes only."""
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile
import threading
import time
import unittest

from agent_loop77 import (AgentToolCatalog77, AgentTurnRunner77,
                          ApprovalGateStore77, CancelledError)
from conversation_turn128 import run_conversation_turn
from eventstream92 import EventLog92
from threads65 import ThreadRoomStore
from turn_events132 import turn_event

WS = "home"
CLOUD = "miki-cloud"
LOCAL = "miki-local"
OUTSIDER = "nemo"
OWNER = "cmeow"
SECRET = "SECRET-ARG-9f3c"


def _events(log, workspace=WS):
    page = log.read(workspace=workspace, after=0, limit=500)
    return [(e["kind"], e["data"]) for e in page["events"]]


class ConversationThreadEventTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="ds_thread_"))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.rooms = ThreadRoomStore(self.root / "rooms.db")
        self.rooms.register_member(WS, CLOUD, "雲端未晞", "", True)
        self.rooms.register_member(WS, LOCAL, "本地未晞", "", False)
        self.rooms.register_member(WS, OUTSIDER, "妮莫", "", False)
        self.thread = self.rooms.start_thread(
            workspace=WS, bot_id=LOCAL, title="兩位未晞", message="開場",
            opened_by=CLOUD)["threadId"]
        self.room = self.rooms.manage_room(
            workspace=WS, bot_id=CLOUD, action="create", name="魚缸",
            member_bot_ids=[CLOUD, LOCAL], is_chief=True)["roomId"]
        clock = lambda: datetime(2026, 12, 17, 6, 0, tzinfo=timezone.utc)  # noqa: E731
        self.gate = ApprovalGateStore77(self.root / "agent.db", clock=clock)
        self.catalog = AgentToolCatalog77()
        self.ran = []
        self.catalog.register(
            "send_mail", description="gated", requires_approval=True,
            handler=lambda args: self.ran.append(args) or "sent")
        self.log = EventLog92(self.root / "events.db")
        self.runner = AgentTurnRunner77(
            self.gate, self.catalog, clock=clock, events=self.log)

    def _thread_post(self, who, text, kind="bot"):
        self.rooms.post_to_thread(
            workspace=WS, bot_id=who, thread_id=self.thread, message=text,
            sender_kind=kind, sender_is_owner=(kind == "person"))

    def test_thread_conversation_events_carry_thread_id(self):
        self._thread_post(CLOUD, "第1輪")
        self._thread_post(OWNER, "我是吸貓，晚安", kind="person")
        res = run_conversation_turn(
            self.runner, self.rooms, workspace=WS, bot_id=LOCAL,
            model_fn=lambda m: "好的", thread_id=self.thread,
            owner_id=OWNER, owner_name="吸貓")
        self.assertEqual(res["status"], "completed")
        events = _events(self.log)
        self.assertEqual([k for k, _ in events], ["reasoning", "completed"])
        self.assertTrue(all(d.get("threadId") == self.thread for _, d in events))
        self.assertEqual(events[-1][1]["status"], "completed")

    def test_room_conversation_never_labels_thread_id(self):
        self.rooms.post_to_room(workspace=WS, bot_id=CLOUD, room_id=self.room,
                                message="房間裡")
        res = run_conversation_turn(
            self.runner, self.rooms, workspace=WS, bot_id=LOCAL,
            model_fn=lambda m: "好的", thread_id=None, room_id=self.room)
        self.assertEqual(res["status"], "completed")
        events = _events(self.log)
        self.assertEqual([k for k, _ in events], ["reasoning", "completed"])
        for _, data in events:
            self.assertNotIn("threadId", data)

    def test_paused_thread_turn_resumes_in_same_thread_and_rejects_other(self):
        self._thread_post(CLOUD, "請寄信")
        paused = run_conversation_turn(
            self.runner, self.rooms, workspace=WS, bot_id=LOCAL,
            model_fn=lambda m: {"type": "tool_call", "tool": "send_mail",
                                "args": {"to": "a@example.test"}},
            thread_id=self.thread)
        self.assertEqual(paused["status"], "awaiting_approval")
        stored = self.gate.get_turn(WS, paused["turnId"])
        self.assertEqual(stored.get("threadId"), self.thread)
        events = _events(self.log)
        self.assertEqual([k for k, _ in events], ["reasoning", "awaiting_input"])
        self.assertTrue(all(d.get("threadId") == self.thread for _, d in events))
        self.gate.decide(WS, paused["approvalId"], caller_bot="human",
                         is_person=True, decision="approved")
        with self.assertRaises(ValueError):
            self.runner.resume_turn(WS, paused["turnId"], thread_id="thr_other",
                                    model_fn=lambda m: "不該執行")
        self.assertEqual(self.ran, [])
        done = self.runner.resume_turn(
            WS, paused["turnId"], model_fn=lambda m: "寄好了")
        self.assertEqual(done["status"], "completed")
        self.assertEqual(len(self.ran), 1)
        events = _events(self.log)
        self.assertEqual([k for k, _ in events],
                         ["reasoning", "awaiting_input", "tool_call", "reasoning",
                          "completed"])
        self.assertTrue(all(d.get("threadId") == self.thread for _, d in events))
        self.assertEqual(self.gate.get_turn(WS, paused["turnId"])["threadId"],
                         self.thread)
        again = self.runner.resume_turn(
            WS, paused["turnId"], model_fn=lambda m: "不該再跑")
        self.assertTrue(again["idempotent"])
        self.assertEqual(len(_events(self.log)), 5)

    def test_room_paused_turn_has_no_thread_and_rejects_foreign_thread(self):
        self.rooms.post_to_room(workspace=WS, bot_id=CLOUD, room_id=self.room,
                                message="房間寄信")
        paused = run_conversation_turn(
            self.runner, self.rooms, workspace=WS, bot_id=LOCAL,
            model_fn=lambda m: {"type": "tool_call", "tool": "send_mail",
                                "args": {"to": "a@example.test"}},
            thread_id=None, room_id=self.room)
        self.assertEqual(paused["status"], "awaiting_approval")
        self.assertIsNone(self.gate.get_turn(WS, paused["turnId"]).get("threadId"))
        self.gate.decide(WS, paused["approvalId"], caller_bot="human",
                         is_person=True, decision="approved")
        with self.assertRaises(ValueError):
            self.runner.resume_turn(WS, paused["turnId"], thread_id="thr_foreign",
                                    model_fn=lambda m: "不該執行")
        self.assertEqual(self.ran, [])
        done = self.runner.resume_turn(
            WS, paused["turnId"], model_fn=lambda m: "寄好了")
        self.assertEqual(done["status"], "completed")
        for _, data in _events(self.log):
            self.assertNotIn("threadId", data)


class TerminalEventTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="ds_terminal_"))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        clock = lambda: datetime(2026, 12, 17, 6, 0, tzinfo=timezone.utc)  # noqa: E731
        self.gate = ApprovalGateStore77(self.root / "agent.sqlite3", clock=clock)
        self.catalog = AgentToolCatalog77()
        self.ran = []
        self.catalog.register(
            "send_mail", description="gated", requires_approval=True,
            handler=lambda args: self.ran.append(args) or "sent")
        self.log = EventLog92(self.root / "events.db")
        self.runner = AgentTurnRunner77(
            self.gate, self.catalog, clock=clock, events=self.log)

    def test_cancelled_new_turn_writes_one_terminal_and_no_turn_row(self):
        ev = threading.Event()
        started = threading.Event()
        finished = threading.Event()

        def slow_model(msgs):
            started.set()
            time.sleep(0.25)
            finished.set()
            return "LATE " + SECRET

        threading.Thread(
            target=lambda: (started.wait(2.0), ev.set()), daemon=True).start()
        with self.assertRaises(CancelledError):
            self.runner.run_turn(
                WS, "botA", "問題 " + SECRET, model_fn=slow_model,
                cancel_event=ev, thread_id="thr_cancel")
        finished.wait(2.0)
        time.sleep(0.02)
        events = _events(self.log)
        self.assertEqual([k for k, _ in events], ["reasoning", "completed"])
        terminal = events[-1][1]
        self.assertEqual(terminal, {
            "type": "completed", "turnId": terminal["turnId"], "botId": "botA",
            "threadId": "thr_cancel", "status": "cancelled", "steps": 1})
        self.assertNotIn(SECRET, json.dumps(events, ensure_ascii=False))
        self.assertIsNone(self.gate.get_turn(WS, terminal["turnId"]))

    def test_pause_is_not_terminal_and_resume_cancel_then_complete(self):
        paused = self.runner.run_turn(
            WS, "botA", "寄信",
            model_fn=lambda m: {"type": "tool_call", "tool": "send_mail",
                                "args": {"to": "a@example.test"}},
            thread_id="thr_pause")
        self.assertEqual(paused["status"], "awaiting_approval")
        events = _events(self.log)
        self.assertEqual([k for k, _ in events], ["reasoning", "awaiting_input"])
        self.gate.decide(WS, paused["approvalId"], caller_bot="human",
                         is_person=True, decision="approved")

        ev = threading.Event()
        started = threading.Event()
        finished = threading.Event()

        def slow_model(msgs):
            started.set()
            time.sleep(0.25)
            finished.set()
            return "LATE " + SECRET

        threading.Thread(
            target=lambda: (started.wait(2.0), ev.set()), daemon=True).start()
        with self.assertRaises(CancelledError):
            self.runner.resume_turn(
                WS, paused["turnId"], model_fn=slow_model, cancel_event=ev)
        finished.wait(2.0)
        time.sleep(0.02)
        self.assertEqual(len(self.ran), 1)
        stored = self.gate.get_turn(WS, paused["turnId"])
        self.assertEqual(stored["status"], "awaiting_approval")
        self.assertEqual(stored["threadId"], "thr_pause")
        self.assertIsNone(stored["finalReply"])
        events = _events(self.log)
        terminal = events[-1][1]
        self.assertEqual(events[-1][0], "interrupted")
        self.assertFalse(any(k == "completed" for k, _ in events))
        self.assertEqual(terminal["status"], "cancelled")
        self.assertEqual((terminal["step"] if "step" in terminal else None), None)
        self.assertEqual(terminal["steps"], 2)
        self.assertEqual(terminal["threadId"], "thr_pause")
        self.assertNotIn(SECRET, json.dumps(events, ensure_ascii=False))

        # A second mid-flight cancel on the same paused turn repeats neither the
        # step-2 reasoning event nor the interruption event.
        ev2 = threading.Event()
        started2 = threading.Event()
        finished2 = threading.Event()

        def slow_model2(msgs):
            started2.set()
            time.sleep(0.15)
            finished2.set()
            return "LATE2"

        threading.Thread(
            target=lambda: (started2.wait(2.0), ev2.set()), daemon=True).start()
        before = len(events)
        with self.assertRaises(CancelledError):
            self.runner.resume_turn(
                WS, paused["turnId"], model_fn=slow_model2, cancel_event=ev2)
        finished2.wait(2.0)
        time.sleep(0.02)
        self.assertEqual(len(self.ran), 1)
        self.assertEqual(len(_events(self.log)), before)

        done = self.runner.resume_turn(
            WS, paused["turnId"], model_fn=lambda m: "寄好了")
        self.assertEqual(done["status"], "completed")
        self.assertEqual(len(self.ran), 1)
        events = _events(self.log)
        self.assertEqual([k for k, _ in events],
                         ["reasoning", "awaiting_input", "tool_call", "reasoning",
                          "interrupted", "completed"])
        terminals = [d for k, d in events if k == "completed"]
        self.assertEqual([d["status"] for d in terminals],
                         ["completed"])
        self.assertEqual(terminals[-1]["steps"], 2)
        again = self.runner.resume_turn(
            WS, paused["turnId"], model_fn=lambda m: "不該再跑")
        self.assertTrue(again["idempotent"])
        self.assertEqual(len(_events(self.log)), 6)

    def test_failed_turn_writes_failed_terminal_and_persists_failed(self):
        def boom(msgs):
            raise RuntimeError("provider down; token=" + SECRET)

        with self.assertRaises(RuntimeError):
            self.runner.run_turn(
                WS, "botA", "問題 " + SECRET, model_fn=boom,
                thread_id="thr_fail")
        events = _events(self.log)
        self.assertEqual([k for k, _ in events], ["reasoning", "completed"])
        terminal = events[-1][1]
        self.assertEqual(terminal, {
            "type": "completed", "turnId": terminal["turnId"], "botId": "botA",
            "threadId": "thr_fail", "status": "failed", "steps": 1})
        self.assertNotIn(SECRET, json.dumps(events, ensure_ascii=False))
        stored = self.gate.get_turn(WS, terminal["turnId"])
        self.assertEqual(stored["status"], "failed")
        self.assertEqual(stored["threadId"], "thr_fail")
        self.assertIsNone(stored["finalReply"])
        with self.assertRaises(ValueError):
            self.runner.resume_turn(WS, terminal["turnId"],
                                    model_fn=lambda m: "不能再跑")

    def test_resume_failure_is_failed_terminal_after_single_tool_run(self):
        paused = self.runner.run_turn(
            WS, "botA", "寄信",
            model_fn=lambda m: {"type": "tool_call", "tool": "send_mail",
                                "args": {"to": SECRET}},
            thread_id="thr_rf")
        self.gate.decide(WS, paused["approvalId"], caller_bot="human",
                         is_person=True, decision="approved")

        def boom(msgs):
            raise RuntimeError("resume failed " + SECRET)

        with self.assertRaises(RuntimeError):
            self.runner.resume_turn(WS, paused["turnId"], model_fn=boom)
        self.assertEqual(len(self.ran), 1)
        events = _events(self.log)
        self.assertEqual([k for k, _ in events],
                         ["reasoning", "awaiting_input", "tool_call", "reasoning",
                          "completed"])
        terminal = events[-1][1]
        self.assertEqual(terminal["status"], "failed")
        self.assertEqual(terminal["threadId"], "thr_rf")
        self.assertNotIn(SECRET, json.dumps(events, ensure_ascii=False))
        stored = self.gate.get_turn(WS, paused["turnId"])
        self.assertEqual(stored["status"], "failed")
        self.assertEqual(stored["threadId"], "thr_rf")
        with self.assertRaises(ValueError):
            self.runner.resume_turn(WS, paused["turnId"],
                                    model_fn=lambda m: "不能再跑")
        self.assertEqual(len(self.ran), 1)

    def test_broken_log_or_failed_save_never_masks_model_error(self):
        class BrokenLog(EventLog92):
            def append(self, **kwargs):
                raise OSError("disk full")

        runner = AgentTurnRunner77(
            self.gate, self.catalog,
            events=BrokenLog(self.root / "broken_events.db"))

        def boom(msgs):
            raise RuntimeError("model exploded")

        with self.assertRaisesRegex(RuntimeError, "model exploded"):
            runner.run_turn(WS, "botA", "嗨", model_fn=boom)

        class FailingSave(ApprovalGateStore77):
            def save_turn(self, **kwargs):
                if kwargs.get("status") == "failed":
                    raise OSError("turn disk full")
                return super().save_turn(**kwargs)

        gate2 = FailingSave(self.root / "agent2.sqlite3")
        log2 = EventLog92(self.root / "events2.db")
        runner2 = AgentTurnRunner77(gate2, self.catalog, events=log2)
        with self.assertRaisesRegex(RuntimeError, "model exploded"):
            runner2.run_turn(WS, "botA", "嗨", model_fn=boom)
        events = _events(log2)
        self.assertEqual([k for k, _ in events], ["reasoning", "completed"])
        self.assertEqual(events[-1][1]["status"], "failed")

    def test_terminal_event_contract_keys_and_backward_compatibility(self):
        data_c, key_c = turn_event("completed", turn_id="t1", bot_id="b",
                                   thread_id="thr", step=2, status="cancelled")
        self.assertEqual(data_c, {
            "type": "completed", "turnId": "t1", "botId": "b",
            "threadId": "thr", "status": "cancelled", "steps": 2})
        data_f, key_f = turn_event("completed", turn_id="t1", bot_id="b",
                                   thread_id="thr", step=2, status="failed")
        self.assertEqual(data_f["status"], "failed")
        data_ok, key_ok = turn_event("completed", turn_id="t1", bot_id="b",
                                     thread_id="thr", step=2,
                                     status="completed")
        self.assertEqual(data_ok, {
            "type": "completed", "turnId": "t1", "botId": "b",
            "threadId": "thr", "status": "completed", "steps": 2})
        expected_ok = "turn:" + hashlib.sha256(
            "\x00".join(("t1", "end", "completed")).encode("utf-8")
        ).hexdigest()[:40]
        self.assertEqual(key_ok, expected_ok)
        self.assertEqual(turn_event("completed", turn_id="t1", bot_id="b",
                                    thread_id="thr", step=2,
                                    status="cancelled")[1], key_c)
        self.assertEqual(len({key_c, key_f, key_ok}), 1)
        with self.assertRaises(ValueError):
            turn_event("completed", turn_id="t", bot_id="b", status="running")


class LegacyStoreMigrationTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="ds_legacy_"))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)

    def test_old_turn_table_gains_thread_column_without_losing_rows(self):
        path = self.root / "legacy.sqlite3"
        with closing(sqlite3.connect(str(path))) as db:
            db.execute("""CREATE TABLE fish_agent_turns77 (
                turn_id TEXT PRIMARY KEY,
                workspace TEXT NOT NULL,
                bot_id TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN (
                    'running', 'awaiting_approval', 'completed', 'denied',
                    'max_steps_exceeded', 'failed'
                )),
                step_count INTEGER NOT NULL DEFAULT 0,
                max_steps INTEGER NOT NULL DEFAULT 8,
                messages_json TEXT NOT NULL,
                pending_approval_id TEXT,
                pending_tool TEXT,
                pending_args_json TEXT,
                tool_executed INTEGER NOT NULL DEFAULT 0 CHECK(tool_executed IN (0, 1)),
                tool_result_id TEXT,
                tool_output_json TEXT,
                final_reply TEXT,
                tool_trace_json TEXT NOT NULL DEFAULT '[]',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )""")
            db.execute(
                "INSERT INTO fish_agent_turns77(turn_id, workspace, bot_id, status,"
                " messages_json, created_at, updated_at) VALUES(?,?,?,?,?,?,?)",
                ("turn-legacy", "ws1", "botA", "running", "[]", "t0", "t0"))
            db.commit()
        gate = ApprovalGateStore77(path)
        with closing(sqlite3.connect(str(path))) as db:
            cols = [row[1] for row in db.execute(
                "PRAGMA table_info(fish_agent_turns77)").fetchall()]
        self.assertIn("thread_id", cols)
        turn = gate.get_turn("ws1", "turn-legacy")
        self.assertEqual(turn["status"], "running")
        self.assertIsNone(turn["threadId"])
        gate.save_turn(
            turn_id="turn-legacy", workspace="ws1", bot_id="botA",
            status="failed", step_count=0, max_steps=8, messages=[],
            tool_trace=[], thread_id="thr_legacy")
        self.assertEqual(gate.get_turn("ws1", "turn-legacy")["threadId"],
                         "thr_legacy")


if __name__ == "__main__":
    unittest.main()
