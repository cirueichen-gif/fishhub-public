"""Step 138a: deterministic UTF-8 pipes and approval pending->paused race."""
from contextlib import closing
from datetime import datetime, timezone
import http.client
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
import threading
from unittest import TestCase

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

ROOT = Path(__file__).resolve().parent
CLI = ROOT / "fishhub138.py"
SELFTEST = ROOT / "selftest138.py"
WS = "home"
LOCAL = "miki-local"
OWNER = "cmeow"
PASSPHRASE = "correct-horse-battery"
NOW = datetime(2026, 12, 18, 3, 0, tzinfo=timezone.utc)
NOW_EPOCH = NOW.timestamp()


class Step138aTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="step138a_"))
        team_db = self.root / (WS + ".db")
        team = TeamGovStore(team_db)
        team.register_bot(bot_id=LOCAL, name="本地未晞")
        team.register_engine(instance_id="local", name="Local", models=["m"])
        WorkflowHost({WS: team_db}, lambda ctx: ctx)
        self.logins = HostLogins({WS: team_db})
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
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

    def _model_runner(self):
        def runner(model_str, messages):
            self.model_calls.append([dict(m) for m in messages])
            last = messages[-1]["content"]
            if "[APPROVED_TOOL_RESULT]" in last:
                return {"reply": "寄好了", "model": "fake-final",
                        "usage": {"prompt_tokens": 12, "completion_tokens": 4}}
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

    def _runtime(self, srv):
        registry = ProviderRegistry()
        registry.add("main", base_url=srv.base_url, model="fake-model-high")
        runtime = assemble_thread_host135(
            workspace=WS, owner_id=OWNER, owner_name="吸貓", bot_id=LOCAL,
            rooms_path=self.rooms, agent_path=self.agent, events_path=self.events,
            logins=self.logins, registry=registry, model_timeout=3.0,
            usage_path=self.usage_db, journal_path=self.journal,
            usage_clock=lambda: NOW_EPOCH, notifications_path=self.notes,
            catalog=self.catalog, gate=self.gate, runner=self.runner,
            store=self.store, log=self.log, mount_owner_approval=True)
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

    def _login(self, runtime):
        status, out = self._call(
            runtime, "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": PASSPHRASE})
        self.assertEqual(status, 200, out)
        return out["token"]

    def _race(self, decision):
        with LocalAgyLoopbackServer(runner=self._model_runner()) as srv:
            runtime = self._runtime(srv)
            entered = threading.Event()
            release = threading.Event()
            wait_entered = threading.Event()
            self.addCleanup(release.set)
            original_after = runtime.worker._after_run

            def gated_after(workspace, thread_id, bot_id, message_id, result):
                if result.get("status") == "awaiting_approval":
                    entered.set()
                    if not release.wait(5.0):
                        raise RuntimeError("test gate timed out")
                return original_after(workspace, thread_id, bot_id,
                                      message_id, result)

            runtime.worker._after_run = gated_after
            real_wait = runtime.worker.wait_turn_ready

            def observed_wait(turn_id, *, timeout=10.0):
                wait_entered.set()
                return real_wait(turn_id, timeout=timeout)

            runtime.worker.wait_turn_ready = observed_wait
            owner = self._login(runtime)
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "時序測試", "message": "請幫我寄信"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(entered.wait(5.0), "runner never reached approval pause")

            # The gate has an approval, but the queue job has not reached paused.
            rows = self.gate.list_approvals(WS, status="pending")
            self.assertEqual(len(rows), 1)
            aid = rows[0]["approvalId"]
            self.assertEqual(runtime.worker.list_jobs()[0]["status"], "running")
            status, page = self._call(
                runtime, "GET", "/api/v1/approvals?status=pending", owner)
            self.assertEqual(status, 200, page)
            self.assertEqual(page["count"], 0, page)
            status, detail = self._call(
                runtime, "GET", "/api/v1/approvals/%s" % aid, owner)
            self.assertEqual(status, 200, detail)
            self.assertEqual(detail["approval"]["status"], "pending")
            self.assertFalse(detail["approval"]["operable"])
            self.assertIn(detail["approval"]["jobStatus"], (None, "running"))

            box = {}
            worker_done = threading.Event()

            def decide():
                try:
                    box["response"] = self._call(
                        runtime, "POST",
                        "/api/v1/approvals/%s/decision" % aid, owner,
                        {"decision": decision, "note": "時序測試"})
                except Exception as exc:
                    box["exception"] = exc
                finally:
                    worker_done.set()

            thread = threading.Thread(target=decide, daemon=True)
            thread.start()
            self.assertTrue(wait_entered.wait(5.0),
                            "decision did not wait for the transition")
            self.assertFalse(worker_done.is_set(), "decision ran before paused")
            self.assertEqual(runtime.worker.list_jobs()[0]["status"], "running")
            self.assertEqual(self.tool_calls, [])
            self.assertEqual(len(self.model_calls), 1)

            release.set()
            thread.join(10.0)
            self.assertFalse(thread.is_alive())
            self.assertNotIn("exception", box)
            status, out = box["response"]
            self.assertEqual(status, 200, out)
            self.assertTrue(out["resumed"], out)
            self.assertTrue(out["approval"]["operable"])
            self.assertEqual(out["job"]["status"], "done")
            if decision == "approved":
                self.assertEqual(out["result"]["status"], "completed")
                self.assertEqual(out["result"]["reply"], "寄好了")
                self.assertEqual(out["result"]["toolExecuted"], True)
                self.assertEqual(len(self.tool_calls), 1)
                self.assertEqual(len(self.model_calls), 2)
                expected = ["請幫我寄信", "寄好了"]
            else:
                self.assertEqual(out["result"]["status"], "denied")
                self.assertEqual(out["result"]["reply"], "已取消，不會寄出")
                self.assertEqual(out["result"]["toolExecuted"], False)
                self.assertEqual(self.tool_calls, [])
                self.assertEqual(len(self.model_calls), 2)
                expected = ["請幫我寄信", "已取消，不會寄出"]
            status, messages = self._call(
                runtime, "GET",
                "/api/v1/threads/%s/messages?after=0&limit=100" % tid, owner)
            self.assertEqual(status, 200, messages)
            self.assertEqual([m["message"] for m in messages["messages"]], expected)
            self.assertEqual(runtime.worker.errors, [])

    def test_pending_before_paused_immediate_approve_resumes_once(self):
        self._race("approved")

    def test_pending_before_paused_immediate_deny_resumes_once(self):
        self._race("denied")

    def test_selftest_passes_in_default_and_forced_utf8_modes(self):
        clean_env = {key: value for key, value in os.environ.items()
                     if key not in ("PYTHONUTF8", "PYTHONIOENCODING")}
        cases = (
            ("default", ["-B", str(SELFTEST)], {}),
            ("x-utf8", ["-B", "-X", "utf8", str(SELFTEST)],
             {"PYTHONUTF8": "1"}),
        )
        for label, flags, extra in cases:
            with self.subTest(mode=label):
                env = dict(clean_env)
                env.update(extra)
                proc = subprocess.run(
                    [sys.executable] + flags, cwd=str(ROOT), env=env,
                    capture_output=True, timeout=90)
                stdout = proc.stdout.decode("utf-8", "strict")
                stderr = proc.stderr.decode("utf-8", "strict")
                self.assertEqual(proc.returncode, 0, stderr[:500])
                summary = json.loads(stdout.strip().splitlines()[-1])
                self.assertTrue(summary["ok"])
                self.assertIn("approve-and-reply-in-thread", summary["steps"])

    def test_cli_chinese_help_init_and_errors_are_utf8(self):
        clean_env = {key: value for key, value in os.environ.items()
                     if key not in ("PYTHONUTF8", "PYTHONIOENCODING")}
        help_proc = subprocess.run(
            [sys.executable, "-B", str(CLI), "--help"], cwd=str(ROOT),
            env=clean_env, capture_output=True, timeout=30)
        self.assertEqual(help_proc.returncode, 0)
        help_text = help_proc.stdout.decode("utf-8", "strict")
        self.assertIn("僅監聽 127.0.0.1", help_text)
        err_proc = subprocess.run(
            [sys.executable, "-B", str(CLI), "check", "--data-dir",
             str(self.root / "missing")], cwd=str(ROOT), env=clean_env,
            capture_output=True, timeout=30)
        self.assertNotEqual(err_proc.returncode, 0)
        error_json = json.loads(err_proc.stderr.decode("utf-8", "strict"))
        self.assertFalse(error_json["ok"])
        models = self.root / "models.json"
        models.write_text(json.dumps([{
            "id": "main", "baseUrl": "http://127.0.0.1:9/v1",
            "model": "fake-model-high",
        }], ensure_ascii=False), encoding="utf-8")
        data_dir = self.root / "utf8data"
        password = "correct-horse-battery-pass"
        init_proc = subprocess.run(
            [sys.executable, "-B", str(CLI), "init",
             "--data-dir", str(data_dir), "--workspace", WS,
             "--owner-id", OWNER, "--owner-name", "吸貓",
             "--bot-id", LOCAL, "--bot-name", "本地未晞",
             "--models", str(models)],
            cwd=str(ROOT), env=clean_env,
            input=(password + "\n" + password + "\n").encode("utf-8"),
            capture_output=True, timeout=30)
        self.assertEqual(init_proc.returncode, 0,
                         init_proc.stderr.decode("utf-8", "strict"))
        init_out = json.loads(
            init_proc.stdout.decode("utf-8", "strict").strip())
        self.assertTrue(init_out["ok"])
        config = json.loads(
            (data_dir / "config.json").read_text(encoding="utf-8"))
        self.assertEqual(config["owner"]["name"], "吸貓")
        self.assertNotIn(password, init_out)


if __name__ == "__main__":
    import unittest
    unittest.main()
