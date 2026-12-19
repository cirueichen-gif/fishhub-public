"""Step 151 tests: MCP stdio client and V1.1-standardized McpMount151.

Every test uses temporary directories in the repository and the local fake MCP
server script in this repository. No external network, real MCP server, npx,
or third-party package is used.
"""
import json
import os
from pathlib import Path
import shutil
import sys
import threading
import time
import uuid
from unittest import TestCase
from unittest.mock import patch

from agent_loop77 import (
    AgentToolCatalog77,
    AgentTurnRunner77,
    ApprovalGateStore77,
)
from mcp_client151 import (
    McpCrashedError,
    McpProtocolError,
    McpRpcError,
    McpStartError,
    McpStdioError,
    McpTimeoutError,
    PopenReaper151,
    StdioMCPClient,
)
from mcp_mount151 import (
    MCP_CALL_PARAMETERS,
    MCP_LIST_TOOLS_PARAMETERS,
    TOOL_CALL,
    TOOL_LIST,
    McpAccessDenied,
    McpMount151,
    McpRejected,
)
from mcp_hub76 import McpHubStore76
from tool_context142 import bind_tool_context

ROOT = Path(__file__).resolve().parent
FAKE_SERVER = ROOT / "fake_mcp_server151.py"
BROWSER_EXAMPLE = ROOT / "mcp_playwright_disabled.example.json"
WS = "home"
OWNER = "cmeow"
BOT = "mio-local"
PRIVATE = "opaque-151-record-value-XYZ"


def _bind_ctx(bot=BOT):
    return bind_tool_context(
        workspace=WS, bot_id=bot, channel_kind="thread",
        thread_id="thread-151", room_id=None, trigger_message_id="msg-151")


class _CountingCatalog(AgentToolCatalog77):
    def __init__(self):
        super().__init__()
        self.calls = []

    def register(self, name, **kwargs):
        self.calls.append(name)
        return super().register(name, **kwargs)


class _RecordingReaper(PopenReaper151):
    def __init__(self):
        self.calls = []

    def reap(self, process, *, grace_seconds=0.3):
        self.calls.append(getattr(process, "pid", None))
        return super().reap(process, grace_seconds=grace_seconds)


class Step151Tests(TestCase):
    def _tempdir(self):
        root = ROOT / ("step151_tmp_" + uuid.uuid4().hex)
        root.mkdir()
        self.addCleanup(shutil.rmtree, root, True)
        return root

    def _client(self, mode="normal", *, env=None, **kwargs):
        client = StdioMCPClient(
            sys.executable,
            ["-B", str(FAKE_SERVER), "--mode", mode],
            env or {},
            **kwargs,
        )
        self.addCleanup(client.close)
        return client

    def _registry(self, root, *, mode="normal", env=None, name="fake",
                  access=None):
        root.mkdir(parents=True, exist_ok=True)
        store = McpHubStore76(root / "mcp_hub76.db")
        spec = {
            "command": sys.executable,
            "args": ["-B", str(FAKE_SERVER), "--mode", mode],
            "env": dict(env or {}),
        }
        store.import_servers(
            WS, {"mcpServers": {name: spec}},
            caller_bot=OWNER, is_person=True,
        )
        store.record_probe(
            WS, name, status_code=200, connected=True,
            tools=[{
                "name": "echo", "description": "Echo",
                "inputSchema": {"type": "object"},
            }],
        )
        store.set_enabled(WS, name, True)
        if access is not None:
            store.set_bot_access(WS, name, access[0], access[1])
        return store

    def _mount(self, store, *, bots=(BOT,), **kwargs):
        mount = McpMount151(
            workspace=WS, bot_ids=list(bots), store=store,
            timeout_seconds=kwargs.pop("timeout_seconds", 2.0),
            **kwargs,
        )
        self.addCleanup(mount.close)
        return mount

    @staticmethod
    def _tool_model(first_tool, args):
        state = {"calls": 0}

        def model(messages):
            state["calls"] += 1
            if state["calls"] == 1:
                return {
                    "type": "tool_call",
                    "tool": first_tool,
                    "args": args,
                }
            return {"type": "final", "content": "工具流程完成。"}

        return model, state

    # -- StdioMCPClient ----------------------------------------------------

    def test_handshake_tools_list_and_tools_call(self):
        root = self._tempdir()
        events_path = root / "events.jsonl"
        client = self._client(env={"FAKE_MCP_EVENTS": str(events_path)})
        client.start()
        tools = client.list_tools()
        self.assertIn("echo", [tool["name"] for tool in tools])
        result = client.call_tool("echo", {"text": "白龍測試"})
        self.assertIs(result["isError"], False)
        payload = json.loads(result["content"][0]["text"])
        self.assertEqual(payload["echo"], "白龍測試")
        self.assertEqual(payload["arguments"], {"text": "白龍測試"})
        self.assertIsInstance(client.pid, int)
        client.close()
        events = [
            json.loads(line)
            for line in events_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        self.assertEqual(
            [item["method"] for item in events],
            ["initialize", "notifications/initialized",
             "tools/list", "tools/call"],
        )
        self.assertTrue(events[0]["idPresent"])
        self.assertEqual(
            events[0]["params"]["protocolVersion"], "2025-06-18")
        self.assertEqual(events[0]["params"]["clientInfo"]["name"], "FishHub")
        self.assertFalse(events[1]["idPresent"])
        self.assertEqual(events[1]["params"], {})

    def test_tools_list_pagination(self):
        client = self._client("paged")
        tools = client.list_tools()
        self.assertEqual(
            [tool["name"] for tool in tools],
            ["echo", "slow", "crash", "flood", "leak_value", "rpc_error"],
        )

    def test_server_timeout_reaps_process_via_swappable_reaper(self):
        root = self._tempdir()
        events_path = root / "events.jsonl"
        reaper = _RecordingReaper()
        client = self._client(
            env={"FAKE_MCP_EVENTS": str(events_path)},
            timeout=0.25, reaper=reaper, grace_seconds=0.2,
        )
        client.start()
        started = time.monotonic()
        with self.assertRaises(McpTimeoutError) as caught:
            client.call_tool("slow", {})
        elapsed = time.monotonic() - started
        self.assertEqual(caught.exception.code, "server_timeout")
        self.assertLess(elapsed, 2.5)
        self.assertEqual(client.failed_code, "server_timeout")
        self.assertEqual(len(reaper.calls), 1)
        self.assertIsNotNone(client._process.poll())
        client.close()
        self.assertEqual(len(reaper.calls), 1)

    def test_server_crash_on_call_raises_fixed_error(self):
        client = self._client(timeout=5.0)
        client.start()
        client.list_tools()
        started = time.monotonic()
        with self.assertRaises(McpCrashedError) as caught:
            client.call_tool("crash", {})
        self.assertEqual(caught.exception.code, "server_crashed")
        self.assertLess(time.monotonic() - started, 2.0)
        self.assertEqual(client.failed_code, "server_crashed")

    def test_server_crash_during_initialize_raises_fixed_error(self):
        client = self._client("crash_init", timeout=5.0)
        started = time.monotonic()
        with self.assertRaises(McpCrashedError) as caught:
            client.start()
        self.assertEqual(caught.exception.code, "server_crashed")
        self.assertLess(time.monotonic() - started, 2.0)

    def test_malformed_json_response_rejected(self):
        client = self._client("malformed_json_list", timeout=2.0)
        client.start()
        with self.assertRaises(McpProtocolError) as caught:
            client.list_tools()
        self.assertEqual(caught.exception.code, "invalid_response")

    def test_malformed_response_shape_rejected(self):
        client = self._client("malformed_shape_list", timeout=2.0)
        client.start()
        with self.assertRaises(McpProtocolError) as caught:
            client.list_tools()
        self.assertEqual(caught.exception.code, "invalid_response")

    def test_malformed_tool_list_and_tool_result_rejected(self):
        client = self._client("bad_tools_list", timeout=2.0)
        client.start()
        with self.assertRaises(McpProtocolError) as caught:
            client.list_tools()
        self.assertEqual(caught.exception.code, "invalid_tool_list")

        client2 = self._client("bad_call_result", timeout=2.0)
        client2.start()
        client2.list_tools()
        with self.assertRaises(McpProtocolError) as caught2:
            client2.call_tool("echo", {})
        self.assertEqual(caught2.exception.code, "invalid_tool_result")

    def test_rpc_error_sanitized_and_connection_remains_usable(self):
        client = self._client(timeout=2.0)
        client.start()
        with self.assertRaises(McpRpcError) as caught:
            client.call_tool("rpc_error", {})
        self.assertEqual(caught.exception.rpc_code, -32001)
        self.assertEqual(caught.exception.rpc_message, "safe fake failure")
        result = client.call_tool("echo", {"text": "still-alive"})
        self.assertIn("still-alive", result["content"][0]["text"])

    def test_large_stderr_flood_does_not_deadlock_and_tail_is_bounded(self):
        chunks = []
        client = self._client(
            "flood", timeout=5.0, stderr_limit=2048,
            stderr_sink=chunks.append,
        )
        started = time.monotonic()
        client.start()
        tools = client.list_tools()
        self.assertIn("flood", [t["name"] for t in tools])
        result = client.call_tool("flood", {})
        self.assertEqual(result["content"][0]["text"], "flood complete")
        self.assertLess(time.monotonic() - started, 5.0)
        self.assertGreater(sum(len(chunk) for chunk in chunks), 800_000)
        self.assertLessEqual(len(client.stderr_tail), 2048)
        self.assertEqual(client.failed_code, None)

    def test_env_ref_resolved_at_start_and_missing_ref_fails_closed(self):
        with patch.dict(os.environ, {"MCP_TEST_API_KEY": PRIVATE}):
            client = self._client(env={"MCP_TEST_API_KEY": "env:MCP_TEST_API_KEY"})
            client.start()
            result = client.call_tool("leak_value", {})
            self.assertIn("[REDACTED]", result["content"][0]["text"])
            self.assertNotIn(PRIVATE, result["content"][0]["text"])
            self.assertNotIn(PRIVATE, client.stderr_tail)
            client.close()
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("MCP_TEST_API_KEY", None)
            missing = self._client(env={"MCP_TEST_API_KEY": "env:MCP_TEST_API_KEY"})
            with self.assertRaises(McpStartError) as caught:
                missing.start()
            self.assertEqual(caught.exception.code, "env_unavailable")

    # -- McpMount151 shape and contract -----------------------------------

    def test_mount_shape_and_standard_tool_schemas(self):
        root = self._tempdir()
        store = self._registry(root)
        mount = self._mount(store)
        self.assertEqual(mount.workspace, WS)
        self.assertIs(mount.registered, False)
        catalog = AgentToolCatalog77()
        returned = mount.register_tools(catalog)
        self.assertIs(returned, mount)
        self.assertIs(mount.registered, True)
        listed = {item["name"]: item for item in catalog.list_tools()}
        self.assertIn(TOOL_LIST, listed)
        self.assertIn(TOOL_CALL, listed)
        self.assertFalse(listed[TOOL_LIST]["requiresApproval"])
        self.assertTrue(listed[TOOL_CALL]["requiresApproval"])
        self.assertTrue(TOOL_LIST.startswith("mcp_"))
        self.assertTrue(TOOL_CALL.startswith("mcp_"))
        for schema in (MCP_LIST_TOOLS_PARAMETERS, MCP_CALL_PARAMETERS):
            self.assertEqual(schema["type"], "object")
            self.assertIsInstance(schema["properties"], dict)
            self.assertIsInstance(schema["required"], list)
            self.assertIs(schema["additionalProperties"], False)
        spec_list = catalog.get(TOOL_LIST)
        spec_call = catalog.get(TOOL_CALL)
        self.assertEqual(spec_list.parameters, MCP_LIST_TOOLS_PARAMETERS)
        self.assertEqual(spec_call.parameters, MCP_CALL_PARAMETERS)
        self.assertIn("server", MCP_CALL_PARAMETERS["required"])
        self.assertIn("tool", MCP_CALL_PARAMETERS["required"])

    def test_registration_is_idempotent(self):
        root = self._tempdir()
        events_path = root / "events.jsonl"
        store = self._registry(root, env={"FAKE_MCP_EVENTS": str(events_path)})
        mount = self._mount(store)
        catalog = _CountingCatalog()
        mount.register_tools(catalog)
        first_count = len(catalog.calls)
        first_tools = len(catalog.list_tools())
        mount.register_tools(catalog)
        mount.register_tools(catalog)
        self.assertEqual(first_count, 2)
        self.assertEqual(len(catalog.calls), first_count)
        self.assertEqual(len(catalog.list_tools()), first_tools)
        self.assertEqual(set(catalog.calls), {TOOL_LIST, TOOL_CALL})
        methods = [
            json.loads(line)["method"]
            for line in events_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        self.assertEqual(methods.count("tools/list"), 1)

    def test_name_conflict_rejected_without_overwrite_or_spawn(self):
        root = self._tempdir()
        events_path = root / "events.jsonl"
        store = self._registry(root, env={"FAKE_MCP_EVENTS": str(events_path)})
        mount = self._mount(store)
        catalog = AgentToolCatalog77()

        def dummy_handler(args):
            return {"ok": True, "dummy": True}

        catalog.register(TOOL_CALL, description="existing",
                         parameters={}, handler=dummy_handler)
        original = catalog.get(TOOL_CALL)
        with self.assertRaises(ValueError) as caught:
            mount.register_tools(catalog)
        self.assertEqual(str(caught.exception), "tool name conflict")
        self.assertIs(catalog.get(TOOL_CALL), original)
        self.assertIsNone(catalog.get(TOOL_LIST))
        self.assertIs(mount.registered, False)
        self.assertFalse(events_path.exists())

    def test_mount_lists_tools_and_calls_via_mcp_call(self):
        root = self._tempdir()
        events_path = root / "events.jsonl"
        store = self._registry(root, env={"FAKE_MCP_EVENTS": str(events_path)})
        mount = self._mount(store)
        catalog = AgentToolCatalog77()
        mount.register_tools(catalog)
        with _bind_ctx():
            listed = catalog.get(TOOL_LIST).handler({})
            self.assertTrue(listed["ok"])
            self.assertEqual([s["name"] for s in listed["servers"]], ["fake"])
            names = [t["name"] for t in listed["servers"][0]["tools"]]
            self.assertIn("echo", names)
            filtered = catalog.get(TOOL_LIST).handler({"server": "fake"})
            self.assertTrue(filtered["ok"])
            called = catalog.get(TOOL_CALL).handler({
                "server": "fake",
                "tool": "echo",
                "arguments": {"text": "mount-call"},
            })
            self.assertTrue(called["ok"])
            self.assertEqual(called["server"], "fake")
            self.assertEqual(called["tool"], "echo")
            payload = json.loads(
                called["result"]["content"][0]["text"])
            self.assertEqual(payload["echo"], "mount-call")
        methods = [
            json.loads(line)["method"]
            for line in events_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        self.assertIn("tools/call", methods)

    def test_mcp_call_returns_safe_errors_never_raises(self):
        root = self._tempdir()
        store = self._registry(root)
        mount = self._mount(store)
        catalog = AgentToolCatalog77()
        mount.register_tools(catalog)
        call_handler = catalog.get(TOOL_CALL).handler
        list_handler = catalog.get(TOOL_LIST).handler
        with _bind_ctx():
            for bad in (
                None, [], {"server": "fake"},
                {"server": "fake", "tool": "echo", "extra": 1},
                {"server": "fake", "tool": "echo", "arguments": []},
            ):
                res = call_handler(bad)
                self.assertEqual(res, {
                    "ok": False, "code": "invalid_request",
                    "error": "invalid_request"})
            self.assertEqual(
                call_handler({"server": "nope", "tool": "echo"})["code"],
                "unknown_server")
            self.assertEqual(
                call_handler({"server": "fake", "tool": "nope"})["code"],
                "unknown_tool")
            self.assertEqual(
                list_handler({"server": "nope"})["code"], "unknown_server")
            self.assertEqual(
                list_handler({"extra": 1})["code"], "invalid_request")
        without_context = call_handler({
            "server": "fake", "tool": "echo", "arguments": {}})
        self.assertEqual(without_context["code"], "access_denied")
        with self.assertRaises(McpRejected):
            catalog.get(TOOL_CALL).precheck({"server": "fake", "tool": "echo",
                                             "extra": 1})

    def test_mcp_call_crash_returns_fixed_error(self):
        root = self._tempdir()
        store = self._registry(root)
        mount = self._mount(store)
        catalog = AgentToolCatalog77()
        mount.register_tools(catalog)
        with _bind_ctx():
            result = catalog.get(TOOL_CALL).handler({
                "server": "fake", "tool": "crash", "arguments": {}})
        self.assertEqual(result, {
            "ok": False, "code": "server_crashed", "error": "server_crashed"})

    def test_result_redacts_secret_patterns_and_bounds_length(self):
        root = self._tempdir()
        store = self._registry(root)
        mount = self._mount(
            store, max_result_chars=700, max_string_chars=4000)
        catalog = AgentToolCatalog77()
        mount.register_tools(catalog)
        text = "sk-1234567890abcdef " + ("X" * 2000)
        with _bind_ctx():
            result = catalog.get(TOOL_CALL).handler({
                "server": "fake",
                "tool": "echo",
                "arguments": {"text": text},
            })
        encoded = json.dumps(result, ensure_ascii=False)
        self.assertLessEqual(len(encoded), 700)
        self.assertNotIn("sk-1234567890abcdef", encoded)
        self.assertEqual(result["ok"], True)
        self.assertIs(result["truncated"], True)

    # -- approval gate -----------------------------------------------------

    def test_denied_approval_never_executes_mcp_tool(self):
        root = self._tempdir()
        counter = root / "counter.txt"
        events_path = root / "events.jsonl"
        store = self._registry(root, env={
            "FAKE_MCP_COUNTER": str(counter),
            "FAKE_MCP_EVENTS": str(events_path),
        })
        mount = self._mount(store)
        catalog = AgentToolCatalog77()
        mount.register_tools(catalog)
        gate = ApprovalGateStore77(root / "agent.db")
        runner = AgentTurnRunner77(gate, catalog)
        model, state = self._tool_model(
            TOOL_CALL,
            {"server": "fake", "tool": "echo",
             "arguments": {"text": "denied-should-not-run"}})
        with _bind_ctx():
            first = runner.run_turn(
                WS, BOT, "請呼叫", model_fn=model, max_steps=3)
            self.assertEqual(first["status"], "awaiting_approval")
            self.assertEqual(state["calls"], 1)
            self.assertFalse(counter.exists())
            gate.decide(
                WS, first["approvalId"], caller_bot=OWNER,
                is_person=True, decision="denied")
            result = runner.resume_turn(
                WS, first["turnId"], model_fn=model)
        self.assertEqual(result["status"], "denied")
        self.assertFalse(result["toolExecuted"])
        self.assertFalse(counter.exists())
        methods = [
            json.loads(line)["method"]
            for line in events_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        self.assertNotIn("tools/call", methods)

    def test_approved_approval_executes_mcp_tool_once(self):
        root = self._tempdir()
        counter = root / "counter.txt"
        store = self._registry(root, env={"FAKE_MCP_COUNTER": str(counter)})
        mount = self._mount(store)
        catalog = AgentToolCatalog77()
        mount.register_tools(catalog)
        gate = ApprovalGateStore77(root / "agent.db")
        runner = AgentTurnRunner77(gate, catalog)
        model, state = self._tool_model(
            TOOL_CALL,
            {"server": "fake", "tool": "echo",
             "arguments": {"text": "approved-once"}})
        with _bind_ctx():
            first = runner.run_turn(
                WS, BOT, "請呼叫", model_fn=model, max_steps=3)
            self.assertEqual(first["status"], "awaiting_approval")
            self.assertFalse(counter.exists())
            gate.decide(
                WS, first["approvalId"], caller_bot=OWNER,
                is_person=True, decision="approved")
            result = runner.resume_turn(
                WS, first["turnId"], model_fn=model)
            self.assertEqual(result["status"], "completed")
            self.assertTrue(result["toolExecuted"])
            self.assertEqual(counter.read_text(encoding="utf-8").splitlines(),
                             ["echo"])
            again = runner.resume_turn(
                WS, first["turnId"], model_fn=model)
        self.assertTrue(again.get("idempotent"))
        self.assertEqual(counter.read_text(encoding="utf-8").splitlines(),
                         ["echo"])
        self.assertEqual(state["calls"], 2)
        self.assertEqual(result["toolTrace"][-1]["ok"], True)

    # -- access, discovery, secrets, close, browser example ----------------

    def test_mount_enforces_workspace_bot_and_selected_access(self):
        root = self._tempdir()
        store = self._registry(root)
        mount = self._mount(store)
        catalog = AgentToolCatalog77()
        mount.register_tools(catalog)
        call_spec = catalog.get(TOOL_CALL)
        valid = {"server": "fake", "tool": "echo", "arguments": {}}
        with self.assertRaises(McpAccessDenied):
            call_spec.precheck(valid)
        with _bind_ctx(bot="other-bot"):
            with self.assertRaises(McpAccessDenied):
                call_spec.precheck(valid)
        with _bind_ctx():
            call_spec.precheck(valid)

        store2 = self._registry(
            root / "second", access=("selected", ["other-bot"]))
        mount2 = self._mount(store2, bots=(BOT, "other-bot"))
        catalog2 = AgentToolCatalog77()
        mount2.register_tools(catalog2)
        with _bind_ctx(bot=BOT):
            with self.assertRaises(McpAccessDenied):
                catalog2.get(TOOL_CALL).precheck(valid)
            denied = catalog2.get(TOOL_CALL).handler(valid)
            self.assertEqual(denied["code"], "access_denied")
        with _bind_ctx(bot="other-bot"):
            catalog2.get(TOOL_CALL).precheck(valid)

    def test_mount_discovery_failure_is_fail_closed(self):
        root = self._tempdir()
        store = self._registry(root, mode="malformed_json_list")
        mount = self._mount(store)
        catalog = AgentToolCatalog77()
        with self.assertRaises(McpStdioError) as caught:
            mount.register_tools(catalog)
        self.assertEqual(caught.exception.code, "discovery_failed")
        self.assertFalse(mount.registered)
        self.assertIsNone(catalog.get(TOOL_CALL))
        self.assertEqual(mount.server_names, ())

    def test_secret_masked_in_stderr_errors_results_and_records(self):
        root = self._tempdir()
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("MCP_TEST_API_KEY", None)
            store = self._registry(
                root, env={"MCP_TEST_API_KEY": "env:MCP_TEST_API_KEY"})
            log_path = root / "stderr.log"
            sink_chunks = []

            def sink(text):
                sink_chunks.append(text)
                with open(log_path, "a", encoding="utf-8") as fh:
                    fh.write(text)

            mount = self._mount(store, stderr_sink=sink)
            # Constructor must not resolve or require the referenced key.
            self.assertNotIn(PRIVATE, repr(mount))
            with patch.dict(os.environ, {"MCP_TEST_API_KEY": PRIVATE}):
                catalog = AgentToolCatalog77()
                mount.register_tools(catalog)
                gate = ApprovalGateStore77(root / "agent.db")
                runner = AgentTurnRunner77(gate, catalog)
                model, state = self._tool_model(
                    TOOL_CALL,
                    {"server": "fake", "tool": "leak_value",
                     "arguments": {}})
                with _bind_ctx():
                    first = runner.run_turn(
                        WS, BOT, "呼叫工具", model_fn=model, max_steps=3)
                    self.assertEqual(first["status"], "awaiting_approval")
                    gate.decide(
                        WS, first["approvalId"], caller_bot=OWNER,
                        is_person=True, decision="approved")
                    done = runner.resume_turn(
                        WS, first["turnId"], model_fn=model)
                    self.assertEqual(done["status"], "completed")
                    self.assertTrue(done["toolExecuted"])
                    error_result = catalog.get(TOOL_CALL).handler({
                        "server": "fake", "tool": "rpc_error",
                        "arguments": {}})
                    self.assertEqual(error_result, {
                        "ok": False, "code": "rpc_error",
                        "error": "rpc_error"})
                mount.close()
                self.assertNotIn(PRIVATE, json.dumps(done, ensure_ascii=False))
                self.assertNotIn(
                    PRIVATE, json.dumps(gate.get_turn(WS, first["turnId"]),
                                        ensure_ascii=False))
                self.assertGreater(len(sink_chunks), 0)
                self.assertNotIn(PRIVATE, "".join(sink_chunks))
                found = []
                for path in root.rglob("*"):
                    if path.is_file():
                        if PRIVATE.encode("utf-8") in path.read_bytes():
                            found.append(str(path))
                self.assertEqual(found, [])

    def test_close_is_idempotent_and_calls_return_ok_false(self):
        root = self._tempdir()
        store = self._registry(root)
        mount = self._mount(store)
        catalog = AgentToolCatalog77()
        mount.register_tools(catalog)
        valid = {"server": "fake", "tool": "echo", "arguments": {"text": "x"}}
        with _bind_ctx():
            before = catalog.get(TOOL_CALL).handler(valid)
            self.assertTrue(before["ok"])
        mount.close()
        mount.close()
        with _bind_ctx():
            after_call = catalog.get(TOOL_CALL).handler(valid)
            after_list = catalog.get(TOOL_LIST).handler({})
            after_public = mount.call_tool("fake", "echo", {"text": "x"})
        expected = {"ok": False, "code": "closed", "error": "closed"}
        self.assertEqual(after_call, expected)
        self.assertEqual(after_list, expected)
        self.assertEqual(after_public, expected)
        self.assertIs(mount.registered, True)

    def test_browser_example_registers_disabled_without_executing_npx(self):
        raw = json.loads(BROWSER_EXAMPLE.read_text(encoding="utf-8"))
        self.assertFalse(raw["enabled"])
        server_spec = raw["mcpServers"]["playwright"]
        self.assertEqual(server_spec["command"], "npx")
        self.assertEqual(
            server_spec["args"][:3],
            ["-y", "@playwright/mcp@latest", "--headless"],
        )
        root = self._tempdir()
        store = McpHubStore76(root / "mcp.db")
        servers = store.import_servers(
            WS, raw, caller_bot=OWNER, is_person=True)
        self.assertEqual(len(servers), 1)
        server = servers[0]
        self.assertEqual(server["name"], "playwright")
        self.assertFalse(server["enabled"])
        self.assertFalse(server["canEnable"])
        self.assertEqual(server["probeStatus"], "untested")
        self.assertEqual(server["command"], "npx")
        self.assertEqual(server["args"][0], "-y")
        self.assertEqual(server["args"][1], "@playwright/mcp@latest")
