"""Pure offline synthetic tests for Step 74 (`live_model74.py`)."""

from contextlib import closing
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from core import Hub
from providers29 import ProviderRegistry
from steps51 import Uncertain
from tasks import Tasks
from triggers64 import TriggerStore
from usage_ledger63 import UsageLedger
from worker53 import run_once

from live_model74 import (
    AgyQuotaReader,
    LocalAgyLoopbackServer,
    _DefaultAgyRunner,
    bind_live_model_worker,
    parse_agy_model_id,
    parse_agy_usage,
)

SAMPLE_TSV_EXHAUSTED = (
    "Gemini Models\tWeekly Limit Remaining\t0%\t2027-01-20T07:08:11Z\n"
    "Gemini Models\tFive Hour Limit Remaining\tdisabled\t\n"
    "Claude and GPT models\tWeekly Limit Remaining\t0%\t2027-01-16T05:47:52Z\n"
    "Claude and GPT models\tFive Hour Limit Remaining\tdisabled\t\n"
)

NOW_EPOCH = 1800000000  # 2027-01-15T08:00:00Z


class _FakeAcpPopen:
    """In-memory fake Popen simulating `agy.exe acp` stdio JSON-RPC."""

    def __init__(self, *, send_permission=True, fail_on_prompt=False, reply_text="ACP_OK"):
        self.send_permission = send_permission
        self.fail_on_prompt = fail_on_prompt
        self.reply_text = reply_text
        self.terminated = False
        self.killed = False
        self.returncode = None
        self.requests = []
        self.permission_replies = []
        self._out_r, self._out_w = os.pipe()
        self.stdout = os.fdopen(self._out_r, "r", encoding="utf-8", buffering=1)
        self._out_writer = os.fdopen(self._out_w, "w", encoding="utf-8", buffering=1)
        self.stderr = io.StringIO("")
        self.stdin = _FakeStdin(self._handle_write)

    def _emit(self, obj):
        self._out_writer.write(json.dumps(obj) + "\n")
        self._out_writer.flush()

    def _handle_write(self, line):
        msg = json.loads(line)
        if "method" in msg:
            self.requests.append(msg)
            req_id = msg["id"]
            method = msg["method"]
            if method == "initialize":
                self._emit({"jsonrpc": "2.0", "id": req_id, "result": {"protocolVersion": 1}})
            elif method == "session/new":
                self._emit({"jsonrpc": "2.0", "id": req_id, "result": {"sessionId": "sess-74"}})
            elif method == "session/set_config_option":
                self._emit({"jsonrpc": "2.0", "id": req_id, "result": {"configOptions": []}})
            elif method == "session/prompt":
                if self.fail_on_prompt:
                    self._emit({"jsonrpc": "2.0", "id": req_id, "error": {"code": -32000, "message": "acp failed"}})
                    return
                if self.send_permission:
                    self._emit({
                        "jsonrpc": "2.0",
                        "id": 999,
                        "method": "session/request_permission",
                        "params": {"sessionId": "sess-74", "toolCall": {"title": "Bash"}},
                    })
                    return
                self._emit_prompt_success(req_id)
        elif msg.get("id") == 999:
            self.permission_replies.append(msg)
            prompt_reqs = [r for r in self.requests if r["method"] == "session/prompt"]
            self._emit_prompt_success(prompt_reqs[-1]["id"])

    def _emit_prompt_success(self, req_id):
        self._emit({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "sess-74",
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": self.reply_text},
                },
            },
        })
        self._emit({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "stopReason": "end_turn",
                "usage": {"inputTokens": 42, "outputTokens": 8, "cachedReadTokens": 2},
            },
        })

    def poll(self):
        return self.returncode

    def terminate(self):
        self.terminated = True
        self.returncode = 0
        try:
            self._out_writer.close()
        except OSError:
            pass

    def kill(self):
        self.killed = True
        self.returncode = -9

    def wait(self, timeout=None):
        return 0 if self.returncode is None else self.returncode


class _FakeStdin:
    def __init__(self, on_line):
        self._on_line = on_line
        self._buf = ""

    def write(self, data):
        self._buf += data
        while "\n" in self._buf:
            line, self._buf = self._buf.split("\n", 1)
            if line.strip():
                self._on_line(line)

    def flush(self):
        pass

    def close(self):
        pass


class LiveModel74Tests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="test_live74_"))
        self.steps_db = self.root / "steps.sqlite3"
        self.usage_db = self.root / "usage.sqlite3"
        self.hub_db = self.root / "hub.sqlite3"

    def test_parse_agy_model_id(self):
        self.assertEqual(parse_agy_model_id("gemini-4-hydrogen-high"), ("gemini-4-hydrogen", "high"))
        self.assertEqual(parse_agy_model_id("gemini-4-hydrogen-medium"), ("gemini-4-hydrogen", "medium"))
        self.assertEqual(parse_agy_model_id("gemini-4-hydrogen-low"), ("gemini-4-hydrogen", "low"))
        self.assertEqual(parse_agy_model_id("gemini-4-hydrogen-xhigh"), ("gemini-4-hydrogen", "xhigh"))
        self.assertEqual(parse_agy_model_id("claude-sonnet-5-5-high"), ("claude-sonnet-5-5", "high"))
        self.assertEqual(parse_agy_model_id("gemini-pro-orchestrator"), ("gemini-pro-orchestrator", None))

        for bad in ("", "  ", None, 123, "bad model", "sk-secret1234567890"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                parse_agy_model_id(bad)

    def test_pro_claude_exhausted_selects_hydrogen_and_records_usage(self):
        observed_cwds = []

        def fake_usage_runner(cmd, *, cwd):
            observed_cwds.append(cwd)
            temp_root = Path(tempfile.gettempdir()).resolve()
            cwd_path = Path(cwd).resolve()
            self.assertTrue(cwd_path.is_relative_to(temp_root))
            self.assertEqual(list(cwd_path.iterdir()), [])
            self.assertEqual(cmd[1:], ["usage"])
            return SAMPLE_TSV_EXHAUSTED

        reader = AgyQuotaReader("agy.exe", account="local", clock=lambda: NOW_EPOCH, runner=fake_usage_runner)
        snap = reader(scope="subscription")
        by_eng = {a["engine"]: a for a in snap["accounts"]}
        self.assertEqual(by_eng["agy-gemini-pro"]["windows"][0]["usedPercent"], 100)
        self.assertEqual(by_eng["agy-claude-gpt"]["windows"][0]["usedPercent"], 100)
        self.assertEqual(by_eng["agy-hydrogen"]["windows"][0]["usedPercent"], 0)
        self.assertEqual(len(observed_cwds), 1)
        self.assertFalse(Path(observed_cwds[0]).exists())

        called_models = []

        def fake_llm_runner(model_str, messages):
            called_models.append(model_str)
            return {
                "reply": "HYDROGEN_OK",
                "model": model_str,
                "usage": {"input_tokens": 120, "output_tokens": 30, "cache_read_input_tokens": 20},
            }

        hub = Hub(self.hub_db, {"live-w": lambda _: True})
        self.addCleanup(hub.db.close)
        Tasks(hub).add("job-h1", "Verify hydrogen fallback", [])

        ul = UsageLedger(self.usage_db)
        deliveries = []
        with LocalAgyLoopbackServer(runner=fake_llm_runner) as srv:
            reg = ProviderRegistry()
            reg.add("pro", base_url=srv.base_url, model="gemini-4-neon-high", priority=1)
            reg.add("claude", base_url=srv.base_url, model="claude-sonnet-5-5-high", priority=2)
            reg.add("hydrogen", base_url=srv.base_url, model="gemini-4-hydrogen-high", priority=3)

            bindings = {
                "pro": ("agy-gemini-pro", "local"),
                "claude": ("agy-claude-gpt", "local"),
                "hydrogen": ("agy-hydrogen", "local"),
            }
            execute = bind_live_model_worker(
                reg,
                self.steps_db,
                reader,
                bindings,
                lambda j: (["pro", "claude", "hydrogen"], "Ping", f"dest:{j}"),
                lambda j, v, r: deliveries.append((j, v, r)) is None,
                usage_ledger=ul,
                workspace="ws-live74",
                clock=lambda: NOW_EPOCH,
            )
            res = run_once(hub, "live-w", execute)
            self.assertEqual(res, ("job-h1", "done"))

        self.assertIsNone(srv.port)
        self.assertEqual(called_models, ["gemini-4-hydrogen-high"])
        self.assertEqual(len(deliveries), 1)
        self.assertEqual(deliveries[0][2]["provider_id"], "hydrogen")
        self.assertTrue(deliveries[0][2]["fallback"])
        self.assertEqual(deliveries[0][2]["reply"], "HYDROGEN_OK")

        bot_reader = ul.bind_reader(
            workspace="ws-live74",
            member="hydrogen",
            current_thread="job-h1",
            visible_threads=lambda: ["job-h1"],
            clock=lambda: datetime.fromtimestamp(NOW_EPOCH, tz=timezone.utc),
        )
        totals = bot_reader(scope="bot", period="today", thread="this")["totals"]
        self.assertEqual(totals["turns"], 1)
        self.assertEqual(totals["input"], 120)
        self.assertEqual(totals["output"], 30)
        self.assertEqual(totals["cachedInput"], 20)
        self.assertEqual(totals["barTokens"], 130)

        with closing(sqlite3.connect(self.usage_db)) as con:
            occ = con.execute("SELECT occurred FROM fish_usage63 WHERE workspace='ws-live74'").fetchone()[0]
        self.assertTrue(occ.endswith("+00:00"))

    def test_http_429_cooldown_and_failover(self):
        attempts = []

        def runner_429(model_str, messages):
            attempts.append(model_str)
            if model_str == "gemini-4-hydrogen-high":
                return {"status": 429, "retry_after": "45", "error": "rate limit exceeded"}
            return {"reply": "MEDIUM_OK", "usage": {"input_tokens": 10, "output_tokens": 5}}

        reader = AgyQuotaReader("agy.exe", clock=lambda: NOW_EPOCH, runner=lambda cmd, cwd: SAMPLE_TSV_EXHAUSTED)
        ul = UsageLedger(self.usage_db)
        deliveries = []
        with LocalAgyLoopbackServer(runner=runner_429) as srv:
            reg = ProviderRegistry()
            reg.add("h_high", base_url=srv.base_url, model="gemini-4-hydrogen-high", priority=1)
            reg.add("h_med", base_url=srv.base_url, model="gemini-4-hydrogen-medium", priority=2)

            execute = bind_live_model_worker(
                reg,
                self.steps_db,
                reader,
                {"h_high": ("agy-hydrogen", "local"), "h_med": ("agy-hydrogen", "local")},
                lambda j: (["h_high", "h_med"], "Hello", "dest"),
                lambda j, v, r: deliveries.append(r) is None,
                usage_ledger=ul,
                workspace="ws-429",
                clock=lambda: NOW_EPOCH,
            )
            self.assertTrue(execute("job-429", 1))

            self.assertEqual(attempts, ["gemini-4-hydrogen-high", "gemini-4-hydrogen-medium"])
            self.assertEqual(deliveries[0]["provider_id"], "h_med")
            self.assertTrue(deliveries[0]["fallback"])
            st_high, _ = reg.status_of(reg.list_profiles()[0])
            self.assertEqual(st_high, "cooldown")
            # Second job while h_high is in cooldown must skip h_high directly
            self.assertTrue(execute("job-429-next", 1))
            self.assertEqual(attempts, ["gemini-4-hydrogen-high", "gemini-4-hydrogen-medium", "gemini-4-hydrogen-medium"])

    def test_steps51_idempotency_and_unconfirmed_delivery(self):
        calls = []

        def fake_runner(model_str, messages):
            calls.append(model_str)
            return {"reply": "ONCE_ONLY", "usage": {"input_tokens": 15, "output_tokens": 5}}

        reader = AgyQuotaReader("agy.exe", clock=lambda: NOW_EPOCH, runner=lambda cmd, cwd: SAMPLE_TSV_EXHAUSTED)
        ul = UsageLedger(self.usage_db)
        deliveries = []
        confirm = [True]

        with LocalAgyLoopbackServer(runner=fake_runner) as srv:
            reg = ProviderRegistry()
            reg.add("hydrogen", base_url=srv.base_url, model="gemini-4-hydrogen-high", priority=1)
            execute = bind_live_model_worker(
                reg,
                self.steps_db,
                reader,
                {"hydrogen": ("agy-hydrogen", "local")},
                lambda j: (["hydrogen"], "Idempotent prompt", f"dest:{j}"),
                lambda j, v, r: deliveries.append((j, v)) or confirm[0],
                usage_ledger=ul,
                workspace="ws-idem",
                clock=lambda: NOW_EPOCH,
            )
            self.assertTrue(execute("job-idem", 1))
            self.assertTrue(execute("job-idem", 1))
            self.assertEqual(len(calls), 1)
            self.assertEqual(len(deliveries), 1)

            confirm[0] = False
            with self.assertRaises(Uncertain):
                execute("job-uncertain", 1)
            self.assertEqual(len(calls), 2)

        bot_reader = ul.bind_reader(
            workspace="ws-idem",
            member="hydrogen",
            current_thread=None,
            visible_threads=lambda: ["job-idem", "job-uncertain"],
            clock=lambda: datetime.fromtimestamp(NOW_EPOCH, tz=timezone.utc),
        )
        totals = bot_reader(scope="bot", period="today")["totals"]
        self.assertEqual(totals["turns"], 1)

    def test_secret_filtering_and_malformed_usage_zero_echo(self):
        secrets = [
            "sk-live-abcdef1234567890",
            "AIzaSySecretKeyToken987654",
            "Bearer secretBearerToken123456",
            "password=topSecretPassword99",
            "金鑰：機密金鑰字串測試",
            "sk-\u200blive-zeroWidthBypass999",
        ]
        for sec in secrets:
            tsv_with_secret = (
                f"Gemini Models\tWeekly Limit Remaining\t50%\t2027-01-20T07:08:11Z\n"
                f"Claude and GPT models\tWeekly Limit Remaining\t{sec}\t2027-01-16T05:47:52Z\n"
            )
            snap = parse_agy_usage(tsv_with_secret, checked_at=NOW_EPOCH, account="local")
            serialized = json.dumps(snap, ensure_ascii=False)
            self.assertNotIn(sec, serialized)
            self.assertNotIn("sk-", serialized)
            self.assertNotIn("AIza", serialized)
            for row in snap["accounts"]:
                self.assertEqual(row["status"], "unavailable")
                self.assertEqual(row["windows"], [])

        malformed_cases = [
            "",
            "error: authentication failed token=abc12345",
            "Gemini Models\tWeekly Limit Remaining\t150%\t2027-01-20T07:08:11Z\n",
            "Gemini Models\tWeekly Limit Remaining\tNaN%\t2027-01-20T07:08:11Z\n",
            "Gemini Models\tWeekly Limit Remaining\t10%\tnot-a-timestamp\n",
            "Unknown Group\tWeekly Limit Remaining\t10%\t2027-01-20T07:08:11Z\n",
        ]
        for raw in malformed_cases:
            snap = parse_agy_usage(raw, checked_at=NOW_EPOCH, account="local")
            serialized = json.dumps(snap, ensure_ascii=False)
            if raw.strip():
                self.assertNotIn(raw.strip(), serialized)
            self.assertTrue(any(r["status"] == "unavailable" for r in snap["accounts"]))
            by_eng = {r["engine"]: r for r in snap["accounts"]}
            self.assertEqual(by_eng["agy-gemini-pro"]["status"], "unavailable")

        # Runner failure in AgyQuotaReader must also fail closed without echoing secret
        def failing_runner(cmd, cwd):
            raise OSError("sk-secretLeakInException123456")

        reader = AgyQuotaReader("agy.exe", clock=lambda: NOW_EPOCH, runner=failing_runner)
        res = reader(scope="subscription")
        self.assertNotIn("sk-secret", json.dumps(res))
        self.assertTrue(all(r["status"] == "unavailable" for r in res["accounts"]))

        # Loopback server redacts secrets returned/raised by runner directly at HTTP boundary
        def leaky_runner(model_str, messages):
            raise RuntimeError("boom AIzaSyLeakySecretKey123456")

        import http.client
        with LocalAgyLoopbackServer(runner=leaky_runner) as srv:
            con = http.client.HTTPConnection(srv.host, srv.port, timeout=5)
            try:
                body = json.dumps({"model": "gemini-4-hydrogen-high", "messages": [{"role": "user", "content": "hi"}]})
                con.request("POST", "/v1/chat/completions", body, {"Content-Type": "application/json"})
                raw_resp = con.getresponse().read().decode("utf-8")
            finally:
                con.close()
            self.assertNotIn("AIzaSyLeakySecretKey123456", raw_resp)
            reg = ProviderRegistry()
            reg.add("h", base_url=srv.base_url, model="gemini-4-hydrogen-high")
            with self.assertRaises(RuntimeError) as caught:
                bind_live_model_worker(
                    reg, self.steps_db, reader, {"h": ("agy-hydrogen", "local")},
                    lambda j: (["h"], "hi", "dest"), lambda j, v, r: True, clock=lambda: NOW_EPOCH,
                )("j-leak", 1)
            self.assertNotIn("AIzaSyLeakySecretKey123456", str(caught.exception))

    def test_acp_permission_always_cancelled_and_print_fallback(self):
        fake_proc = _FakeAcpPopen(send_permission=True, reply_text="ACP_REPLY_OK")
        with patch("live_model74.subprocess.Popen", return_value=fake_proc):
            runner = _DefaultAgyRunner(exe_path="agy.exe", timeout=5.0)
            try:
                out = runner("gemini-4-hydrogen-high", [{"role": "user", "content": "hi"}])
            finally:
                runner.close()

        self.assertEqual(out["reply"], "ACP_REPLY_OK")
        self.assertEqual(out["transport"], "acp")
        self.assertEqual(out["usage"]["input_tokens"], 42)
        self.assertEqual(runner.permission_requests_cancelled, 1)
        self.assertEqual(
            fake_proc.permission_replies[0]["result"],
            {"outcome": {"outcome": "cancelled"}},
        )
        cfg_calls = [r for r in fake_proc.requests if r["method"] == "session/set_config_option"]
        self.assertEqual(
            [(c["params"]["configId"], c["params"]["value"]) for c in cfg_calls],
            [("model", "gemini-4-hydrogen"), ("thought_level", "high")],
        )
        self.assertTrue(fake_proc.terminated)

        # Fallback to `agy.exe -p --model <id> --disable-slash-commands --sandbox` when ACP fails
        failing_proc = _FakeAcpPopen(fail_on_prompt=True)
        fb_cmds = []

        def fake_subproc_run(cmd, *, cwd, **kwargs):
            fb_cmds.append((cmd, cwd))
            temp_root = Path(tempfile.gettempdir()).resolve()
            self.assertTrue(Path(cwd).resolve().is_relative_to(temp_root))

            class Done:
                returncode = 0
                stdout = json.dumps({"response": "FALLBACK_OK", "usage": {"input_tokens": 11, "output_tokens": 3}})
                stderr = ""

            return Done()

        with patch("live_model74.subprocess.Popen", return_value=failing_proc), \
             patch("live_model74.subprocess.run", side_effect=fake_subproc_run):
            runner = _DefaultAgyRunner(exe_path="agy.exe", timeout=5.0)
            try:
                out = runner("gemini-4-hydrogen-low", [{"role": "user", "content": "hi"}])
            finally:
                runner.close()

        self.assertEqual(out["reply"], "FALLBACK_OK")
        self.assertEqual(out["transport"], "print-fallback")
        self.assertEqual(runner.fallback_invocations, 1)
        cmd = fb_cmds[0][0]
        self.assertIn("-p", cmd)
        self.assertIn("--model", cmd)
        self.assertIn("gemini-4-hydrogen-low", cmd)
        self.assertIn("--disable-slash-commands", cmd)
        self.assertIn("--sandbox", cmd)

    def test_triggers64_limit_reset_compatibility(self):
        store = TriggerStore(self.root / "triggers.sqlite3")
        t0 = datetime.fromtimestamp(NOW_EPOCH, tz=timezone.utc)
        store.create(
            workspace="ws-t",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "limit_reset",
                "name": "Pro quota reset",
                "instructions": "Resume Pro",
                "engine": "agy-gemini-pro",
                "account": "local",
                "repeat": "once",
            },
            now=t0,
        )
        dispatched = []
        snap_exhausted = parse_agy_usage(SAMPLE_TSV_EXHAUSTED, checked_at=t0, account="local")
        self.assertEqual(store.poll_limit_resets(snap_exhausted, now=t0, dispatch=lambda t, p, fk: dispatched.append(p)), [])

        tsv_reset = SAMPLE_TSV_EXHAUSTED.replace("0%\t2027-01-20T07:08:11Z", "100%\t2027-01-27T07:08:11Z", 1)
        t1 = datetime(2027, 1, 20, 7, 10, 0, tzinfo=timezone.utc)
        snap_reset = parse_agy_usage(tsv_reset, checked_at=t1, account="local")
        runs = store.poll_limit_resets(snap_reset, now=t1, dispatch=lambda t, p, fk: dispatched.append(p))
        self.assertEqual(len(runs), 1)
        self.assertEqual(dispatched, ["Resume Pro"])


if __name__ == "__main__":
    unittest.main()
