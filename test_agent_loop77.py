"""Offline unit tests for Step 77 (`agent_loop77.py`)."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

from agent_loop77 import (
    TAIPEI_TZ,
    AgentToolCatalog77,
    AgentTurnRunner77,
    ApprovalGateStore77,
    CancelledError,
    format_taipei_time,
    redact_credentials,
    should_wake_in_room,
)


class _MutableClock:
    def __init__(self, dt):
        self.dt = dt

    def __call__(self):
        return self.dt


class AgentLoop77Tests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="test_step77_"))
        self.db_path = self.root / "agent77.sqlite3"
        self.clock = _MutableClock(datetime(2026, 12, 15, 14, 0, 0, tzinfo=timezone.utc))
        self.store = ApprovalGateStore77(self.db_path, clock=self.clock)
        self.catalog = AgentToolCatalog77()
        self.runner = AgentTurnRunner77(self.store, self.catalog, clock=self.clock)

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    # ------------------------------------------------------------------
    # 1. PERSIST pragma & DB path validation
    # ------------------------------------------------------------------
    def test_persist_pragma_enforced_and_bad_paths_rejected(self):
        for bad in (":memory:", "file:test.db", "", "../escape.db", str(self.root)):
            with self.assertRaises(ValueError):
                ApprovalGateStore77(bad)

        orig_connect = sqlite3.connect
        seen_pragmas = []

        def tracked_connect(*args, **kwargs):
            conn = orig_connect(*args, **kwargs)
            orig_exec = conn.execute

            class Proxy:
                def __getattr__(self, item):
                    return getattr(conn, item)

                def execute(self, sql, *p, **kw):
                    if "journal_mode" in sql.lower():
                        seen_pragmas.append(sql)
                    return orig_exec(sql, *p, **kw)

            return Proxy()

        with mock.patch("agent_loop77.sqlite3.connect", side_effect=tracked_connect):
            s2 = ApprovalGateStore77(self.root / "tracked.sqlite3")
            s2.save_tool_result("ws", "bot1", "echo", "ok")

        self.assertTrue(any("PRAGMA journal_mode=PERSIST" in q for q in seen_pragmas), seen_pragmas)
        with closing(s2._connect()) as db:
            mode = db.execute("PRAGMA journal_mode").fetchone()[0]
            self.assertEqual(str(mode).lower(), "persist")

    # ------------------------------------------------------------------
    # 2. ApprovalGateStore77: decide human-only, idempotency, anti-flip
    # ------------------------------------------------------------------
    def test_decide_requires_strict_bool_human_and_blocks_chief_bot(self):
        apr = self.store.create_tool_approval("ws1", "worker", "turn-1", "deploy", {"env": "prod"})
        aid = apr["approvalId"]

        for bad_is_person in (False, 0, 1, "true", "True", None, [True]):
            with self.assertRaises(PermissionError) as ctx:
                self.store.decide(
                    "ws1",
                    aid,
                    caller_bot="chief_bot",
                    is_person=bad_is_person,
                    is_chief=True,
                    decision="approved",
                )
            self.assertEqual(str(ctx.exception), "human decision required")

        # Still pending after blocked attempts
        self.assertEqual(self.store.get_approval("ws1", aid)["status"], "pending")

        # Human approves once -> changed
        res1 = self.store.decide(
            "ws1", aid, caller_bot="human_owner", is_person=True, decision="approved", note="准許"
        )
        self.assertEqual(res1["status"], "approved")
        self.assertFalse(res1["idempotent"])

        # Same decision repeated -> idempotent
        res2 = self.store.decide(
            "ws1", aid, caller_bot="human_owner", is_person=True, decision="approved"
        )
        self.assertEqual(res2["status"], "approved")
        self.assertTrue(res2["idempotent"])

        # Flipping approved -> denied must fail
        with self.assertRaises(ValueError):
            self.store.decide(
                "ws1", aid, caller_bot="human_owner", is_person=True, decision="denied"
            )

    def test_options_card_validation_and_anti_flip(self):
        card = self.store.create_options_card(
            "ws1", "botA", "請選擇部署方式", ["藍綠切換", "金絲雀"], detail="影響線上服務"
        )
        cid = card["approvalId"]

        with self.assertRaises(ValueError):
            self.store.decide(
                "ws1", cid, caller_bot="human", is_person=True, decision="approved", selected_option="不存在"
            )
        with self.assertRaises(ValueError):
            self.store.decide(
                "ws1", cid, caller_bot="human", is_person=True, decision="approved"
            )

        res = self.store.decide(
            "ws1", cid, caller_bot="human", is_person=True, decision="approved", selected_option="金絲雀"
        )
        self.assertEqual(res["selectedOption"], "金絲雀")
        self.assertFalse(res["idempotent"])

        # Changing selected option on repeat -> rejected
        with self.assertRaises(ValueError):
            self.store.decide(
                "ws1", cid, caller_bot="human", is_person=True, decision="approved", selected_option="藍綠切換"
            )

        # Workspace isolation on approval lookup and decide
        self.assertIsNone(self.store.get_approval("ws_other", cid))
        with self.assertRaises(PermissionError):
            self.store.decide(
                "ws_other", cid, caller_bot="human", is_person=True, decision="approved", selected_option="金絲雀"
            )

    # ------------------------------------------------------------------
    # 3. fish_tool_results77 ownership & credential redaction
    # ------------------------------------------------------------------
    def test_tool_results_ownership_pagination_and_secret_redaction(self):
        raw_secret = (
            "token=sk-liveSecretKey9876543210 "
            "google=AIzaSyDummySecretValue123456 "
            "auth='Bearer mySecretTokenValue999' "
            "密碼：SuperPass1234 "
            "zw=sk-\u200blive-ZeroWidth9999 "
            "safe=env:FISHHUB_KEY "
            + ("X" * 4500)
        )
        saved = self.store.save_tool_result("ws1", "botA", "inspect", raw_secret, turn_id="t1")
        self.assertTrue(saved["redacted"])
        rid = saved["resultId"]

        # Direct SQLite check: plaintext secrets never persisted
        with closing(sqlite3.connect(str(self.db_path))) as db:
            stored_text = db.execute("SELECT content FROM fish_tool_results77 WHERE id=?", (rid,)).fetchone()[0]
        self.assertNotIn("liveSecretKey9876543210", stored_text)
        self.assertNotIn("AIzaSyDummySecretValue123456", stored_text)
        self.assertNotIn("mySecretTokenValue999", stored_text)
        self.assertNotIn("SuperPass1234", stored_text)
        self.assertNotIn("ZeroWidth9999", stored_text)
        self.assertIn("[REDACTED]", stored_text)
        self.assertIn("env:FISHHUB_KEY", stored_text)

        # Cross-member & cross-workspace reads forbidden
        with self.assertRaises(PermissionError):
            self.store.read_tool_result("ws1", "botB", rid)
        with self.assertRaises(PermissionError):
            self.store.read_tool_result("ws2", "botA", rid)

        # Pagination for owner works
        p1 = self.store.read_tool_result("ws1", "botA", rid, offset=0, limit=4000)
        self.assertEqual(len(p1["content"]), 4000)
        self.assertTrue(p1["hasMore"])
        self.assertEqual(p1["nextOffset"], 4000)

        p2 = self.store.read_tool_result("ws1", "botA", rid, offset=p1["nextOffset"], limit=4000)
        self.assertFalse(p2["hasMore"])
        self.assertIsNone(p2["nextOffset"])
        self.assertEqual(p1["content"] + p2["content"], stored_text)

    # ------------------------------------------------------------------
    # 4. Built-in tools + approval gate interception + resume_turn
    # ------------------------------------------------------------------
    def test_builtin_find_tool_use_tool_and_tool_result_read(self):
        long_text = "ROW-" + ("0123456789" * 450)
        self.catalog.register(
            "fetch_big_report",
            description="Fetch a long report",
            handler=lambda args: long_text,
            requires_approval=False,
        )

        step_calls = []

        def fake_model(messages):
            step_calls.append(messages)
            idx = len(step_calls)
            if idx == 1:
                return {"type": "tool_call", "tool": "find_tool", "args": {"query": "report"}}
            if idx == 2:
                return {"type": "tool_call", "tool": "use_tool", "args": {"tool": "fetch_big_report", "args": {}}}
            if idx == 3:
                last = json.loads(messages[-1]["content"].split("[TOOL_RESULT] ", 1)[1])
                rid = last["resultId"]
                return {"type": "tool_call", "tool": "tool_result_read", "args": {"result_id": rid, "offset": 4000, "limit": 4000}}
            last = json.loads(messages[-1]["content"].split("[TOOL_RESULT] ", 1)[1])
            return f"讀取到剩餘字數：{len(last['output']['content'])}"

        res = self.runner.run_turn("ws1", "botA", "查報表", model_fn=fake_model)
        self.assertEqual(res["status"], "completed")
        self.assertEqual(res["reply"], f"讀取到剩餘字數：{len(long_text) - 4000}")
        self.assertEqual(res["steps"], 4)

    def test_system_gate_blocks_direct_and_use_tool_approval_and_resume_once(self):
        executions = []

        def danger_handler(args):
            executions.append(dict(args))
            return {"written": args["target"], "api_key": "sk-ShouldBeRedacted12345"}

        self.catalog.register(
            "write_prod",
            description="Write production file",
            handler=danger_handler,
            requires_approval=True,
        )

        # Direct call AND use_tool wrapper must both intercept before execution
        for use_wrapper in (False, True):
            executions.clear()

            def model_step1(messages):
                if use_wrapper:
                    return {"type": "tool_call", "tool": "use_tool", "args": {"tool": "write_prod", "args": {"target": "cfg.json"}}}
                return {"type": "tool_call", "tool": "write_prod", "args": {"target": "cfg.json"}}

            paused = self.runner.run_turn("ws1", "botA", "請寫入設定", model_fn=model_step1)
            self.assertEqual(paused["status"], "awaiting_approval")
            self.assertEqual(len(executions), 0)

            # Reopen store from disk (simulate process restart)
            reopened_store = ApprovalGateStore77(self.db_path, clock=self.clock)
            reopened_runner = AgentTurnRunner77(reopened_store, self.catalog, clock=self.clock)

            # Pending cannot resume
            with self.assertRaises(ValueError):
                reopened_runner.resume_turn("ws1", paused["turnId"], model_fn=lambda m: "nope")

            # Bot cannot approve
            with self.assertRaises(PermissionError):
                reopened_store.decide(
                    "ws1", paused["approvalId"], caller_bot="chief", is_person=False, is_chief=True, decision="approved"
                )
            self.assertEqual(len(executions), 0)

            # Human approves
            reopened_store.decide(
                "ws1", paused["approvalId"], caller_bot="fish_owner", is_person=True, decision="approved", note="OK"
            )

            seen_resume_msgs = []

            def model_step2(messages):
                seen_resume_msgs.append(messages)
                return "已於人類核准後完成寫入 cfg.json。"

            done = reopened_runner.resume_turn("ws1", paused["turnId"], model_fn=model_step2)
            self.assertEqual(done["status"], "completed")
            self.assertEqual(len(executions), 1)
            self.assertEqual(executions[0], {"target": "cfg.json"})
            self.assertIn("已於人類核准後完成寫入", done["reply"])
            # Secret returned by handler was redacted before feeding back to model
            self.assertNotIn("ShouldBeRedacted12345", json.dumps(seen_resume_msgs, ensure_ascii=False))

            # Idempotent second resume_turn must NOT run handler or model again
            done_again = reopened_runner.resume_turn(
                "ws1", paused["turnId"], model_fn=lambda m: (_ for _ in ()).throw(AssertionError("must not re-run model"))
            )
            self.assertTrue(done_again["idempotent"])
            self.assertEqual(len(executions), 1)

    def test_denied_approval_never_executes_handler(self):
        executions = []
        self.catalog.register(
            "drop_table",
            description="Drop data",
            handler=lambda args: executions.append(args) or "dropped",
            requires_approval=True,
        )

        paused = self.runner.run_turn(
            "ws1",
            "botA",
            "刪除資料",
            model_fn=lambda m: {"type": "tool_call", "tool": "drop_table", "args": {"table": "x"}},
        )
        self.assertEqual(len(executions), 0)
        self.store.decide(
            "ws1", paused["approvalId"], caller_bot="human", is_person=True, decision="denied", note="禁止刪除"
        )
        res = self.runner.resume_turn(
            "ws1",
            paused["turnId"],
            model_fn=lambda m: "收到，因為您已拒絕，未執行刪除。",
        )
        self.assertEqual(res["status"], "denied")
        self.assertFalse(res["toolExecuted"])
        self.assertEqual(len(executions), 0)
        self.assertIn("拒絕", res["reply"])

        # Repeating resume_turn stays denied and handler still 0
        res2 = self.runner.resume_turn("ws1", paused["turnId"], model_fn=lambda m: "unused")
        self.assertTrue(res2["idempotent"])
        self.assertEqual(len(executions), 0)

    def test_create_options_card_turn_pause_and_resume(self):
        paused = self.runner.run_turn(
            "ws1",
            "botA",
            "幫我決定選項",
            model_fn=lambda m: {
                "type": "tool_call",
                "tool": "create_options_card",
                "args": {"title": "今天吃什麼？", "options": ["白飯配魚", "拉麵"], "detail": "晚餐選擇"},
            },
        )
        self.assertEqual(paused["status"], "awaiting_approval")
        self.store.decide(
            "ws1", paused["approvalId"], caller_bot="human", is_person=True, decision="approved", selected_option="白飯配魚"
        )
        captured = []

        def model_after(msgs):
            captured.append(msgs[-1]["content"])
            return "好的，已選定白飯配魚！"

        done = self.runner.resume_turn("ws1", paused["turnId"], model_fn=model_after)
        self.assertEqual(done["status"], "completed")
        self.assertIn("白飯配魚", captured[0])

    # ------------------------------------------------------------------
    # 5. Three guardrails: Asia/Taipei time, cancel_event, room loop, max_steps
    # ------------------------------------------------------------------
    def test_taipei_time_and_weekday_injected(self):
        # 2026-12-15 20:00:00 UTC (Tuesday) == 2026-12-16 04:00:00 Asia/Taipei (Wednesday 星期三)
        self.clock.dt = datetime(2026, 12, 15, 20, 0, 0, tzinfo=timezone.utc)
        self.assertEqual(format_taipei_time(self.clock()), "2026-12-16 04:00:00（星期三，Asia/Taipei UTC+08:00）")

        seen_systems = []

        def model_fn(msgs):
            seen_systems.append(msgs[0]["content"])
            return "早安"

        self.runner.run_turn("ws1", "botA", "現在幾點", model_fn=model_fn)
        self.assertIn("2026-12-16 04:00:00", seen_systems[0])
        self.assertIn("星期三", seen_systems[0])
        self.assertIn("Asia/Taipei", seen_systems[0])

    def test_cancel_event_real_interrupt_and_no_late_persistence(self):
        # 1. Pre-cancelled turn
        ev1 = threading.Event()
        ev1.set()
        with self.assertRaises(CancelledError):
            self.runner.run_turn("ws1", "botA", "hi", model_fn=lambda m: "late", cancel_event=ev1)

        # 2. Mid-flight cancel while model_fn is still running slowly
        ev2 = threading.Event()
        model_started = threading.Event()
        model_finished = threading.Event()

        def slow_model(msgs):
            model_started.set()
            time.sleep(0.25)
            model_finished.set()
            return "LATE_REPLY_MUST_NOT_PERSIST"

        def cancel_soon():
            model_started.wait(timeout=2.0)
            ev2.set()

        t = threading.Thread(target=cancel_soon, daemon=True)
        t.start()
        t0 = time.monotonic()
        with self.assertRaises(CancelledError):
            self.runner.run_turn("ws1", "botA", "慢速查詢", model_fn=slow_model, cancel_event=ev2)
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 0.2)  # True immediate interrupt, did not wait full 0.25s

        # Wait for late model_fn to finish and prove nothing leaked into SQLite
        model_finished.wait(timeout=2.0)
        time.sleep(0.02)
        with closing(sqlite3.connect(str(self.db_path))) as db:
            rows = db.execute("SELECT turn_id, final_reply FROM fish_agent_turns77").fetchall()
        self.assertEqual(rows, [])

    def test_resume_turn_cancel_blocks_late_reply_and_preserves_single_exec(self):
        runs = []
        self.catalog.register(
            "deploy_cfg",
            description="Deploy config",
            handler=lambda a: runs.append(a) or "DEPLOYED",
            requires_approval=True,
        )
        paused = self.runner.run_turn(
            "ws1", "botA", "deploy", model_fn=lambda m: {"type": "tool_call", "tool": "deploy_cfg", "args": {"v": 1}}
        )
        self.store.decide("ws1", paused["approvalId"], caller_bot="owner", is_person=True, decision="approved")

        ev = threading.Event()
        started = threading.Event()
        finished = threading.Event()

        def slow_resume_model(msgs):
            started.set()
            time.sleep(0.2)
            finished.set()
            return "LATE_RESUME_REPLY"

        threading.Thread(target=lambda: (started.wait(2.0), ev.set()), daemon=True).start()
        with self.assertRaises(CancelledError):
            self.runner.resume_turn("ws1", paused["turnId"], model_fn=slow_resume_model, cancel_event=ev)
        finished.wait(2.0)
        time.sleep(0.02)

        turn = self.store.get_turn("ws1", paused["turnId"])
        self.assertEqual(turn["status"], "awaiting_approval")
        self.assertIsNone(turn["finalReply"])
        self.assertEqual(len(runs), 1)

        # Later clean resume finishes without re-executing handler
        done = self.runner.resume_turn("ws1", paused["turnId"], model_fn=lambda m: "已完成部署")
        self.assertEqual(done["status"], "completed")
        self.assertEqual(len(runs), 1)

    def test_room_anti_loop_and_max_steps_guardrail(self):
        self.assertFalse(should_wake_in_room(False, [], depth=0))
        self.assertTrue(should_wake_in_room(False, ["未晞"], depth=0))
        self.assertFalse(should_wake_in_room(True, ["未央"], depth=1, max_bot_hops=1))
        self.assertTrue(should_wake_in_room(True, ["未央"], depth=0, max_bot_hops=1))
        self.assertFalse(should_wake_in_room(True, ["未央"], depth=0, max_bot_hops=0))
        self.assertTrue(should_wake_in_room(True, ["未央"], depth=1, max_bot_hops=2))
        self.assertFalse(should_wake_in_room(True, ["未央"], depth=2, max_bot_hops=2))

        with self.assertRaises(ValueError):
            should_wake_in_room("yes", ["bot"], depth=0)

        # max_steps default = 8 stops runaway tool loop
        calls = []

        def looper(msgs):
            calls.append(len(calls) + 1)
            return {"type": "tool_call", "tool": "find_tool", "args": {"query": ""}}

        out = self.runner.run_turn("ws1", "botA", "loop forever", model_fn=looper)
        self.assertEqual(out["status"], "max_steps_exceeded")
        self.assertEqual(out["steps"], 8)
        self.assertEqual(len(calls), 8)

    # ------------------------------------------------------------------
    # 6. Subprocess tests WITH and WITHOUT sitecustomize.py
    # ------------------------------------------------------------------
    def _run_clean_probe(self, extra_sitecustomize=False):
        pkg_dir = Path(__file__).resolve().parent
        work = self.root / ("with_site" if extra_sitecustomize else "no_site")
        work.mkdir()
        if extra_sitecustomize:
            (work / "sitecustomize.py").write_text("STEP77_SITECUSTOMIZE_LOADED = True\n", encoding="utf-8")

        probe = """
import sys
from pathlib import Path

expect_site = sys.argv[2] == "1"
if expect_site:
    assert "sitecustomize" in sys.modules
else:
    assert "sitecustomize" not in sys.modules

sys.path.insert(0, sys.argv[1])
from agent_loop77 import ApprovalGateStore77, AgentToolCatalog77, AgentTurnRunner77

db = Path(sys.argv[3]) / "probe.sqlite3"
store = ApprovalGateStore77(db)
cat = AgentToolCatalog77()
called = []
cat.register("act", description="Act", handler=lambda a: called.append(a) or "done", requires_approval=True)
runner = AgentTurnRunner77(store, cat)
p = runner.run_turn("ws", "b1", "go", model_fn=lambda m: {"type": "tool_call", "tool": "act", "args": {"k": 1}})
assert p["status"] == "awaiting_approval" and len(called) == 0
store.decide("ws", p["approvalId"], caller_bot="u", is_person=True, decision="approved")
r = runner.resume_turn("ws", p["turnId"], model_fn=lambda m: "完成")
assert r["status"] == "completed" and len(called) == 1
print("PROBE_OK")
"""
        env = dict(os.environ)
        env["PYTHONIOENCODING"] = "utf-8"
        if extra_sitecustomize:
            env["PYTHONPATH"] = str(work)
        else:
            env.pop("PYTHONPATH", None)

        proc = subprocess.run(
            [sys.executable, "-X", "utf8", "-B", "-c", probe, str(pkg_dir), "1" if extra_sitecustomize else "0", str(work)],
            cwd=str(work),
            env=env,
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(proc.returncode, 0, f"stderr={proc.stderr}\nstdout={proc.stdout}")
        self.assertIn("PROBE_OK", proc.stdout)

    def test_works_without_and_with_sitecustomize(self):
        self._run_clean_probe(extra_sitecustomize=False)
        self._run_clean_probe(extra_sitecustomize=True)


if __name__ == "__main__":
    unittest.main()
