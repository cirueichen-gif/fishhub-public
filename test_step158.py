"""Step 158: mount the four V1.1 modules into the thread runner and host."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import sys
from tempfile import mkdtemp
import threading
from unittest import TestCase
from unittest.mock import patch

from agent_loop77 import AgentToolCatalog77, AgentTurnRunner77, ApprovalGateStore77
from cmd_exec152 import ShellMount152
from context_condense154 import ContextCondenser154
from file_tools153 import FsMount153
import fishhub_standalone138 as standalone
from host_auth72 import HostLogins
from host_assembly135 import assemble_thread_host135
from host_mounts158 import (
    HostContextCondenser158,
    normalize_context_condenser_config158,
    normalize_fs_config158,
    normalize_mcp_config158,
    normalize_shell_config158,
)
from mcp_hub76 import McpHubStore76
from mcp_mount151 import McpMount151
from measure_step158 import measure_prefix_cache158
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from tool_context142 import bind_tool_context
from workflow_host71 import WorkflowHost

ROOT = Path(__file__).resolve().parent
FAKE_MCP = ROOT / "fake_mcp_server151.py"
WS = "home158"
OWNER = "owner158"
BOT = "bot158"
PASSPHRASE = "correct-horse-battery-158"
NOW = datetime(2026, 12, 19, 4, 0, tzinfo=timezone.utc)


class _FakeCondenser:
    def __init__(self, result=None, *, raises=None):
        self.result = result
        self.raises = raises
        self.calls = []
        self.closed = 0

    def prepare_view(self, messages):
        self.calls.append([dict(item) for item in messages])
        if self.raises is not None:
            raise self.raises
        return self.result

    def close(self):
        self.closed += 1
        return {"ok": True}


class _FakeMount:
    def __init__(self, workspace, name, events, *, fail=False):
        self.workspace = workspace
        self.name = name
        self.events = events
        self.fail = fail
        self.registered = False
        self.close_calls = 0

    def register_tools(self, catalog):
        self.events.append("register:" + self.name)
        if self.fail:
            raise ValueError("mount registration failed")
        self.registered = True
        catalog.register(
            "fake_" + self.name,
            description="fake mount tool",
            handler=lambda args: {"ok": True, "mount": self.name},
        )
        return self

    def close(self):
        self.close_calls += 1
        self.events.append("close:" + self.name)


class _RunnerStoreMixin:
    def _gate_and_runner(self, *, condenser=None):
        root = Path(mkdtemp(prefix="step158_runner_"))
        self.addCleanup(shutil.rmtree, root, True)
        gate = ApprovalGateStore77(root / "agent.db", clock=lambda: NOW)
        runner = AgentTurnRunner77(
            gate, AgentToolCatalog77(), clock=lambda: NOW,
            context_condenser=condenser)
        return gate, runner


class RunnerHook158Tests(_RunnerStoreMixin, TestCase):
    def _run(self, runner, *, model, history=None, system_prompt="固定提示"):
        return runner.run_turn(
            "ws158", "bot158", "現在的問題", model_fn=model,
            system_prompt=system_prompt, history=history or [], max_steps=1)

    def test_default_runner_without_condenser_matches_v1_1(self):
        gate, runner = self._gate_and_runner()
        self.assertIsNone(runner.context_condenser)
        seen = []
        history = [{"role": "user", "content": "先前問題"},
                   {"role": "assistant", "content": "先前回覆"}]

        def model(messages, **kwargs):
            seen.append([dict(item) for item in messages])
            return "預設路徑完成"

        result = self._run(runner, model=model, history=history)
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["reply"], "預設路徑完成")
        self.assertEqual(len(seen), 1)
        self.assertEqual(
            [m["role"] for m in seen[0]],
            ["system", "user", "assistant", "user"])
        self.assertEqual(seen[0][1:], history + [
            {"role": "user", "content": "現在的問題"}])
        saved = gate.get_turn("ws158", result["turnId"])
        self.assertEqual(saved["messages"][-2],
                         {"role": "user", "content": "現在的問題"})
        self.assertEqual(saved["messages"][-1],
                         {"role": "assistant", "content": "預設路徑完成"})

    def test_condenser_view_reaches_model_but_not_messages_or_save_turn(self):
        view = [{"role": "system", "content": "condensed system"},
                {"role": "user", "content": "[先前對話摘要]\n視圖摘要"}]
        condenser = _FakeCondenser({"ok": True, "messages": view})
        gate, runner = self._gate_and_runner(condenser=condenser)
        seen = []

        def model(messages, **kwargs):
            seen.append([dict(item) for item in messages])
            return "完成回覆"

        result = self._run(runner, model=model)
        self.assertEqual(result["status"], "completed")
        self.assertEqual(seen, [view])
        self.assertEqual(len(condenser.calls), 1)
        self.assertNotIn("[先前對話摘要]", json.dumps(
            condenser.calls[0], ensure_ascii=False))
        saved = gate.get_turn("ws158", result["turnId"])
        saved_json = json.dumps(saved["messages"], ensure_ascii=False)
        self.assertNotIn("[先前對話摘要]", saved_json)
        self.assertEqual(saved["messages"][-2]["content"], "現在的問題")
        self.assertEqual(saved["messages"][-1]["content"], "完成回覆")

    def test_condenser_failure_bad_shapes_and_exception_fallback_original(self):
        cases = [
            {"ok": False, "code": "summary_failed", "error": "摘要模型失敗"},
            None,
            [],
            {"ok": True},
            {"ok": True, "messages": "not-a-list"},
            {"ok": True, "messages": []},
            {"ok": True, "messages": None},
        ]
        for index, response in enumerate(cases):
            with self.subTest(case=index):
                condenser = _FakeCondenser(response)
                gate, runner = self._gate_and_runner(condenser=condenser)
                seen = []

                def model(messages, **kwargs):
                    seen.append([dict(item) for item in messages])
                    return "fallback-%d" % index

                result = self._run(runner, model=model)
                self.assertEqual(result["status"], "completed")
                self.assertEqual(seen[0][-1],
                                 {"role": "user", "content": "現在的問題"})
                self.assertNotIn("[先前對話摘要]",
                                 json.dumps(seen, ensure_ascii=False))
                saved = gate.get_turn("ws158", result["turnId"])
                self.assertEqual(saved["messages"][-1]["content"],
                                 "fallback-%d" % index)
        for exception in (RuntimeError("boom"), ValueError("bad")):
            with self.subTest(exception=type(exception).__name__):
                condenser = _FakeCondenser(raises=exception)
                gate, runner = self._gate_and_runner(condenser=condenser)
                seen = []

                def model(messages, **kwargs):
                    seen.append([dict(item) for item in messages])
                    return "例外退回原對話"

                result = self._run(runner, model=model)
                self.assertEqual(result["status"], "completed")
                self.assertEqual(seen[0][-1]["content"], "現在的問題")
                saved = gate.get_turn("ws158", result["turnId"])
                self.assertEqual(saved["messages"][-2]["content"], "現在的問題")
                self.assertEqual(saved["messages"][-1]["content"],
                                 "例外退回原對話")

    def test_real_condenser_returns_summary_view_without_changing_turn_record(self):
        root = Path(mkdtemp(prefix="step158_real_condenser_"))
        self.addCleanup(shutil.rmtree, root, True)
        condenser = ContextCondenser154(
            db_path=root / "context.db",
            model_fn=lambda prompt: "中段決策摘要",
            max_size=160, keep_first=1, keep_recent=1)
        gate, runner = self._gate_and_runner(condenser=condenser)
        history = []
        for index in range(6):
            history.append({
                "role": "user" if index % 2 == 0 else "assistant",
                "content": "歷史%02d-" % index + "字" * 40,
            })
        seen = []

        def model(messages, **kwargs):
            seen.append([dict(item) for item in messages])
            return "摘要後完成"

        result = self._run(runner, model=model, history=history)
        self.assertEqual(result["status"], "completed")
        view_text = json.dumps(seen[0], ensure_ascii=False)
        self.assertIn("先前對話摘要", view_text)
        self.assertIn("中段決策摘要", view_text)
        saved = gate.get_turn("ws158", result["turnId"])
        saved_text = json.dumps(saved["messages"], ensure_ascii=False)
        self.assertNotIn("先前對話摘要", saved_text)
        self.assertNotIn("中段決策摘要", saved_text)
        self.assertEqual(saved["messages"][1:7], history)
        self.assertEqual(saved["messages"][-2]["content"], "現在的問題")
        self.assertEqual(saved["messages"][-1]["content"], "摘要後完成")
        self.assertGreaterEqual(condenser.stats()["condensationCount"], 1)

    def test_real_condenser_summary_failure_falls_back_to_original(self):
        root = Path(mkdtemp(prefix="step158_failed_condenser_"))
        self.addCleanup(shutil.rmtree, root, True)

        def failing_model(_prompt):
            raise RuntimeError("summary model unavailable")

        condenser = ContextCondenser154(
            db_path=root / "context.db", model_fn=failing_model,
            max_size=160, keep_first=1, keep_recent=1)
        gate, runner = self._gate_and_runner(condenser=condenser)
        history = [
            {"role": "user" if index % 2 == 0 else "assistant",
             "content": "對話%02d-" % index + "字" * 40}
            for index in range(6)
        ]
        seen = []

        def model(messages, **kwargs):
            seen.append([dict(item) for item in messages])
            return "失敗仍完成"

        result = self._run(runner, model=model, history=history)
        self.assertEqual(result["status"], "completed")
        self.assertNotIn("先前對話摘要",
                         json.dumps(seen[0], ensure_ascii=False))
        self.assertEqual(seen[0][1:7], history)
        self.assertEqual(seen[0][-1]["content"], "現在的問題")
        saved = gate.get_turn("ws158", result["turnId"])
        self.assertEqual(saved["messages"][1:7], history)
        self.assertEqual(saved["messages"][-1]["content"], "失敗仍完成")


class HostAssemblyMounts158Tests(_RunnerStoreMixin, TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="step158_host_"))
        self.addCleanup(shutil.rmtree, self.root, True)
        team_db = self.root / "home.db"
        team = TeamGovStore(team_db)
        team.register_bot(bot_id=BOT, name="測試機器人")
        team.register_engine(instance_id="local", name="Local", models=["m"])
        WorkflowHost({WS: team_db}, lambda ctx: ctx)
        self.logins = HostLogins({WS: team_db})
        self.logins.register_person(WS, OWNER, "主人", is_owner=True)
        self.rooms = self.root / "rooms.db"
        store = ThreadRoomStore(self.rooms)
        store.register_member(WS, BOT, "測試機器人", "", False)
        self.paths = {
            "agent": self.root / "agent.db",
            "events": self.root / "events.db",
            "notes": self.root / "notes.db",
        }

    def _assemble(self, **overrides):
        kwargs = {
            "workspace": WS, "owner_id": OWNER, "owner_name": "主人",
            "bot_id": BOT, "rooms_path": self.rooms,
            "agent_path": self.paths["agent"],
            "events_path": self.paths["events"],
            "notifications_path": self.paths["notes"],
            "logins": self.logins, "offline_model": True,
            "model_timeout": 3.0, "host_options": {"port": 0},
        }
        kwargs.update(overrides)
        runtime = assemble_thread_host135(**kwargs)
        self.addCleanup(runtime.close)
        return runtime

    def test_mounts_register_in_order_and_close_in_reverse_order(self):
        events = []
        mounts = [
            _FakeMount(WS, "one", events),
            _FakeMount(WS, "two", events),
            _FakeMount(WS, "three", events),
        ]
        runtime = self._assemble(mounts=mounts)
        self.assertEqual(events, ["register:one", "register:two",
                                  "register:three"])
        self.assertEqual(
            {item["name"] for item in runtime.catalog.list_tools()},
            {"find_tool", "use_tool", "tool_result_read", "create_options_card",
             "fake_one", "fake_two", "fake_three"})
        self.assertEqual(
            runtime.catalog.get("fake_two").handler({}),
            {"ok": True, "mount": "two"})
        runtime.close()
        self.assertEqual(events[3:], ["close:three", "close:two", "close:one"])
        runtime.close()
        self.assertEqual(len(events), 6)

    def test_mount_workspace_mismatch_rejected_before_any_registration(self):
        events = []
        good = _FakeMount(WS, "good", events)
        bad = _FakeMount("other-workspace", "bad", events)
        with self.assertRaisesRegex(ValueError, "mount workspace mismatch"):
            self._assemble(mounts=[good, bad])
        self.assertEqual(events, [])
        with self.assertRaisesRegex(ValueError, "mounts must be"):
            self._assemble(mounts="not-a-list")

    def test_context_condenser_wires_runner_and_workers_and_closes_last(self):
        events = []
        mounts = [_FakeMount(WS, "a", events), _FakeMount(WS, "b", events)]
        condenser = _FakeCondenser({"ok": True, "messages": [
            {"role": "system", "content": "s"},
            {"role": "user", "content": "u"}]})

        class TrackingCondenser(_FakeCondenser):
            def close(self):
                events.append("close:condenser")
                return super().close()

        tracking = TrackingCondenser({"ok": True, "messages": [
            {"role": "system", "content": "s"},
            {"role": "user", "content": "u"}]})
        runtime = self._assemble(mounts=mounts, context_condenser=tracking)
        self.assertIs(runtime.context_condenser, tracking)
        self.assertIs(runtime.runner.context_condenser, tracking)
        self.assertEqual(runtime.worker._max_items, 1000)
        self.assertEqual(runtime.room_worker._max_items, 1000)
        runtime.close()
        self.assertEqual(
            events[-3:], ["close:b", "close:a", "close:condenser"])
        self.assertEqual(tracking.closed, 1)

    def test_default_off_assembly_keeps_v1_1_runner_and_history_window(self):
        runtime = self._assemble()
        self.assertEqual(runtime.mounts, ())
        self.assertIsNone(runtime.context_condenser)
        self.assertIsNone(runtime.runner.context_condenser)
        self.assertEqual(runtime.worker._max_items, 200)
        self.assertEqual(runtime.room_worker._max_items, 200)
        expected = {item["name"] for item in
                    AgentToolCatalog77().list_tools()}
        self.assertEqual(
            {item["name"] for item in runtime.catalog.list_tools()}, expected)


class ConfigAndStandalone158Tests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="step158_standalone_"))
        self.addCleanup(shutil.rmtree, self.root, True)

    def _init(self, name="data", **overrides):
        data_dir = self.root / name
        kwargs = {
            "data_dir": data_dir, "workspace": WS, "owner_id": OWNER,
            "owner_name": "主人", "bot_id": BOT, "bot_name": "測試機器人",
            "passphrase": PASSPHRASE, "port": 0,
        }
        kwargs.update(overrides)
        result = standalone.initialize_data_dir(**kwargs)
        return data_dir, result

    def _serve_capture(self, data_dir, inspect=None, **serve_kwargs):
        captured = {}
        observed = {}
        original = standalone.assemble_thread_host135

        def wrapper(*args, **kwargs):
            runtime = original(*args, **kwargs)
            captured["runtime"] = runtime
            return runtime

        stop_event = threading.Event()

        def on_started(info):
            captured["info"] = info
            try:
                if inspect is not None:
                    observed["value"] = inspect(captured["runtime"], info)
            finally:
                stop_event.set()

        with patch.object(standalone, "assemble_thread_host135", side_effect=wrapper):
            info = standalone.serve_data_dir(
                data_dir, stop_event=stop_event, on_started=on_started,
                clock=lambda: NOW, **serve_kwargs)
        return info, captured, observed

    def test_all_four_config_switches_default_off_and_config_omits_them(self):
        data_dir, result = self._init()
        directory, config = standalone.load_config(data_dir)
        for key in ("mcp", "shell", "fs", "contextCondenser"):
            self.assertNotIn(key, config)
        self.assertFalse(result["mcpEnabled"])
        self.assertFalse(result["shellEnabled"])
        self.assertFalse(result["fsEnabled"])
        self.assertFalse(result["contextCondenserEnabled"])
        checked = standalone.check_data_dir(data_dir)
        self.assertFalse(checked["mcpEnabled"])
        self.assertEqual(checked["mcpTools"], [])
        self.assertFalse(checked["shellEnabled"])
        self.assertEqual(checked["shellTools"], [])
        self.assertFalse(checked["fsEnabled"])
        self.assertEqual(checked["fsTools"], [])
        self.assertFalse(checked["contextCondenserEnabled"])

        info, captured, observed = self._serve_capture(data_dir)
        runtime = captured["runtime"]
        self.assertFalse(info["mcpEnabled"])
        self.assertFalse(info["shellEnabled"])
        self.assertFalse(info["fsEnabled"])
        self.assertFalse(info["contextCondenserEnabled"])
        self.assertEqual(runtime.mounts, ())
        self.assertIsNone(runtime.context_condenser)
        self.assertEqual(runtime.worker._max_items, 200)
        self.assertEqual(runtime.room_worker._max_items, 200)
        expected = {item["name"] for item in AgentToolCatalog77().list_tools()}
        self.assertEqual(
            {item["name"] for item in runtime.catalog.list_tools()}, expected)

    def test_config_normalizers_defaults_disabled_and_reject_bad_input(self):
        self.assertIsNone(normalize_mcp_config158(None))
        self.assertIsNone(normalize_mcp_config158(False))
        self.assertIsNone(normalize_mcp_config158({"enabled": False}))
        self.assertEqual(normalize_mcp_config158(True)["timeoutSeconds"], 10.0)
        self.assertEqual(
            normalize_shell_config158({"enabled": True})["workspaceDir"],
            "workspace")
        self.assertEqual(
            normalize_fs_config158({"enabled": True})["workspaceDir"],
            "workspace")
        self.assertEqual(
            normalize_context_condenser_config158({"enabled": True})["maxSize"],
            12000)
        with self.assertRaises(ValueError):
            normalize_mcp_config158({"enabled": True, "unknown": 1})
        with self.assertRaises(ValueError):
            normalize_shell_config158({"enabled": "yes"})
        with self.assertRaises(ValueError):
            normalize_shell_config158({
                "enabled": True, "defaultTimeout": 20, "maxTimeout": 10})
        with self.assertRaises(ValueError):
            normalize_fs_config158({"enabled": True, "workspaceDir": "../out"})
        with self.assertRaises(ValueError):
            normalize_fs_config158({"enabled": True, "workspaceDir": "/abs"})
        with self.assertRaises(ValueError):
            normalize_fs_config158({
                "enabled": True, "workspaceDir": "C:/outside"})
        with self.assertRaises(ValueError):
            normalize_context_condenser_config158({
                "enabled": True, "dbPath": "state/../../escape.db"})
        with self.assertRaises(ValueError):
            normalize_context_condenser_config158({
                "enabled": True, "keepFirst": -1})

    def test_validate_config_rejects_secret_values_and_accepts_env_reference(self):
        _, result = self._init("base")
        raw = json.loads((self.root / "base" / "config.json").read_text(
            encoding="utf-8"))
        tampered = dict(raw)
        tampered["mcp"] = {
            "enabled": True,
            "store": "state/sk-step158SECRETabcdef123456.db",
        }
        with self.assertRaises(ValueError):
            standalone.validate_config(tampered)
        tampered = dict(raw)
        tampered["shell"] = {
            "enabled": True, "workspaceDir": "workspace",
            "alpha": "sk-step158SECRETabcdef123456",
        }
        with self.assertRaises(ValueError):
            standalone.validate_config(tampered)
        accepted = dict(raw)
        accepted["mcp"] = {
            "enabled": True,
            "store": "state/mcp_hub76.db",
        }
        normalized = standalone.validate_config(accepted)
        self.assertIn("mcp", normalized)
        self.assertNotIn("sk-", json.dumps(normalized, ensure_ascii=False))

    def test_each_switch_init_config_and_check_outputs(self):
        cases = [
            ("mcp", {"mcp": {"enabled": True, "maxResultChars": 2048}},
             "mcpEnabled", "mcp"),
            ("shell", {"shell": {"enabled": True, "maxOutputChars": 1024}},
             "shellEnabled", "shell"),
            ("fs", {"fs": {"enabled": True, "workspaceDir": "workspace"}},
             "fsEnabled", "fs"),
            ("condenser", {"context_condenser": {
                "enabled": True, "maxSize": 500, "keepFirst": 1,
                "keepRecent": 2}}, "contextCondenserEnabled",
             "contextCondenser"),
        ]
        for name, options, output_key, config_key in cases:
            with self.subTest(switch=name):
                data_dir, initialized = self._init(name, **options)
                self.assertTrue(initialized[output_key])
                _directory, config = standalone.load_config(data_dir)
                self.assertIn(config_key, config)
                checked = standalone.check_data_dir(data_dir)
                self.assertTrue(checked[output_key])
                for other_name, _opts, other_key, _cfg in cases:
                    if other_name != name:
                        self.assertFalse(initialized[other_key])
                if name == "shell":
                    self.assertTrue((data_dir / "workspace").is_dir())
                    self.assertEqual(config["shell"]["maxOutputChars"], 1024)
                if name == "fs":
                    self.assertTrue((data_dir / "workspace").is_dir())
                if name == "mcp":
                    self.assertEqual(config["mcp"]["maxResultChars"], 2048)
                if name == "condenser":
                    self.assertEqual(config["contextCondenser"]["maxSize"], 500)

    def test_each_switch_standalone_tools_register_call_and_close(self):
        # MCP switch: seed the isolated store with a real local fake stdio server.
        with self.subTest(switch="mcp"):
            data_dir, _ = self._init("mcp_live", mcp=True)
            store = McpHubStore76(data_dir / "state" / "mcp_hub76.db")
            store.import_servers(
                WS, {"mcpServers": {"fake158": {
                    "command": sys.executable,
                    "args": ["-B", str(FAKE_MCP)],
                    "env": {"MCP_TEST_TOKEN_158": "env:MCP_TEST_TOKEN_158"},
                }}}, caller_bot=OWNER, is_person=True)
            store.record_probe(
                WS, "fake158", status_code=200, connected=True, tools=[{
                    "name": "echo", "description": "Echo",
                    "inputSchema": {"type": "object"}}])
            store.set_enabled(WS, "fake158", True)
            config_text = (data_dir / "config.json").read_text(encoding="utf-8")
            self.assertNotIn("fake-test-value-158", config_text)
            self.assertNotIn("MCP_TEST_TOKEN_158=", config_text)

            def inspect_mcp(runtime, _info):
                self.assertIsInstance(runtime.mcp_mount, McpMount151)
                self.assertIn(runtime.mcp_mount, runtime.mounts)
                names = {item["name"] for item in runtime.catalog.list_tools()}
                self.assertIn("mcp_list_tools", names)
                self.assertIn("mcp_call", names)
                with bind_tool_context(workspace=WS, bot_id=BOT):
                    result = runtime.catalog.get("mcp_list_tools").handler({})
                self.assertTrue(result["ok"], result)
                self.assertEqual(
                    result["servers"][0]["tools"][0]["name"], "echo")
                return result

            with patch.dict(os.environ, {
                    "MCP_TEST_TOKEN_158": "fake-test-value-158"}):
                info, captured, observed = self._serve_capture(
                    data_dir, inspect_mcp)
            self.assertTrue(info["mcpEnabled"])
            runtime = captured["runtime"]
            self.assertTrue(observed["value"]["ok"])
            self.assertTrue(runtime.mcp_mount._closed)
            with bind_tool_context(workspace=WS, bot_id=BOT):
                closed = runtime.catalog.get("mcp_list_tools").handler({})
            self.assertFalse(closed["ok"])
            self.assertEqual(closed["code"], "closed")

        # Shell switch: real tiny read-only command on the isolated workspace.
        with self.subTest(switch="shell"):
            data_dir, _ = self._init("shell_live", shell=True)

            def inspect_shell(runtime, _info):
                self.assertIsInstance(runtime.shell_mount, ShellMount152)
                self.assertIn(runtime.shell_mount, runtime.mounts)
                self.assertIn(
                    "shell_run",
                    {item["name"] for item in runtime.catalog.list_tools()})
                spec = runtime.catalog.get("shell_run")
                decision = spec.precheck({"command": "echo step158"})
                self.assertTrue(decision["ok"], decision)
                self.assertFalse(decision["requires_approval"])
                result = spec.handler({"command": "echo step158", "cwd": "."})
                self.assertTrue(result["ok"], result)
                self.assertIn("step158", result["stdout"])
                return result

            info, captured, observed = self._serve_capture(
                data_dir, inspect_shell)
            self.assertTrue(info["shellEnabled"])
            runtime = captured["runtime"]
            self.assertTrue(runtime.shell_mount.closed)
            closed = runtime.catalog.get("shell_run").handler(
                {"command": "echo step158"})
            self.assertFalse(closed["ok"])
            self.assertEqual(closed["code"], "mount_closed")

        # Fs switch: view a fake file created under dataDir/workspace.
        with self.subTest(switch="fs"):
            data_dir, _ = self._init("fs_live", fs=True)
            (data_dir / "workspace").mkdir(parents=True, exist_ok=True)
            (data_dir / "workspace" / "hello158.txt").write_text(
                "hello step158 file\n", encoding="utf-8")

            def inspect_fs(runtime, _info):
                self.assertIsInstance(runtime.fs_mount, FsMount153)
                self.assertIn(runtime.fs_mount, runtime.mounts)
                names = {item["name"] for item in runtime.catalog.list_tools()}
                for name in ("fs_view_file", "fs_str_replace_editor",
                             "fs_apply_patch", "fs_search_files"):
                    self.assertIn(name, names)
                with bind_tool_context(workspace=WS, bot_id=BOT):
                    result = runtime.catalog.get("fs_view_file").handler(
                        {"path": "hello158.txt"})
                self.assertTrue(result["ok"], result)
                self.assertIn("hello step158 file", result["content"])
                return result

            info, captured, observed = self._serve_capture(data_dir, inspect_fs)
            self.assertTrue(info["fsEnabled"])
            runtime = captured["runtime"]
            self.assertTrue(runtime.fs_mount._closed)
            with bind_tool_context(workspace=WS, bot_id=BOT):
                closed = runtime.catalog.get("fs_view_file").handler(
                    {"path": "hello158.txt"})
            self.assertFalse(closed["ok"])
            self.assertEqual(closed["code"], "closed")

        # Condenser switch: per-conversation real ContextCondenser154 streams.
        with self.subTest(switch="contextCondenser"):
            data_dir, _ = self._init(
                "condenser_live", context_condenser={
                    "enabled": True, "maxSize": 500,
                    "keepFirst": 1, "keepRecent": 1})

            def inspect_condenser(runtime, _info):
                wrapper = runtime.context_condenser
                self.assertIsInstance(wrapper, HostContextCondenser158)
                self.assertIs(runtime.runner.context_condenser, wrapper)
                self.assertEqual(runtime.worker._max_items, 1000)
                self.assertEqual(runtime.room_worker._max_items, 1000)
                messages = [
                    {"role": "system", "content": "系統"},
                    {"role": "user", "content": "問題"},
                ]
                with bind_tool_context(workspace=WS, bot_id=BOT,
                                       channel_kind="thread",
                                       thread_id="t1"):
                    first = wrapper.prepare_view(messages)
                with bind_tool_context(workspace=WS, bot_id=BOT,
                                       channel_kind="thread",
                                       thread_id="t2"):
                    second = wrapper.prepare_view(messages)
                self.assertTrue(first["ok"], first)
                self.assertTrue(second["ok"], second)
                self.assertEqual(len(wrapper.stream_keys), 2)
                return wrapper

            info, captured, observed = self._serve_capture(
                data_dir, inspect_condenser)
            self.assertTrue(info["contextCondenserEnabled"])
            runtime = captured["runtime"]
            wrapper = runtime.context_condenser
            self.assertTrue(wrapper.closed)
            closed = wrapper.prepare_view([
                {"role": "user", "content": "x"}])
            self.assertFalse(closed["ok"])
            self.assertEqual(closed["code"], "closed")

    def test_workspace_dirs_cannot_escape_data_dir(self):
        for bad in ("../escape", "C:/escape", "/escape", "workspace/../../x"):
            with self.subTest(path=bad):
                with self.assertRaises(ValueError):
                    self._init(
                        "bad_" + str(abs(hash(bad))),
                        fs={"enabled": True, "workspaceDir": bad})

    def test_120_turn_overall_prefix_stability_improves_with_numbers(self):
        report = measure_prefix_cache158()
        self.assertEqual(report["before"]["turns"], 120)
        self.assertEqual(report["before"]["comparisons"], 119)
        self.assertEqual(report["after"]["comparisons"], 119)
        self.assertEqual(report["before"]["matchingFirstHistoryMessage"], 99)
        self.assertEqual(report["after"]["matchingFirstHistoryMessage"], 119)
        self.assertAlmostEqual(report["before"]["ratio"], 99 / 119, places=6)
        self.assertEqual(report["after"]["ratio"], 1.0)
        self.assertEqual(report["before"]["percent"], 83.19)
        self.assertEqual(report["after"]["percent"], 100.0)
        self.assertGreater(report["after"]["condensationCount"], 0)
        self.assertGreater(report["after"]["summaryViewTurns"], 0)
        self.assertGreater(report["after"]["ratio"], report["before"]["ratio"])


if __name__ == "__main__":
    import unittest
    unittest.main()
