"""Step 152 / V1.1 MOUNT_CONTRACT tests: ShellMount152, proc_tree152,
JSON-Schema registration, tiered precheck, approval gate, output cap/redaction,
workspace cwd confinement, environment allowlist and process-tree cleanup.

Only harmless local commands are executed (python -c, echo, dir). Hard-deny
cases verify rejection without ever spawning a process.
"""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

from agent_loop77 import AgentToolCatalog77, AgentTurnRunner77, ApprovalGateStore77
import cmd_exec152 as ce
from cmd_exec152 import (
    CommandDecision,
    CommandExecutor152,
    CommandPolicyError,
    CwdEscape152,
    ENV_ALLOWLIST,
    ShellMount152,
    build_child_env,
    classify_command,
)
import proc_tree152 as pt


def pycmd(code):
    """Build a harmless Windows/POSIX shell command running isolated Python."""
    if '"' in code:
        raise AssertionError("test code must not contain double quotes")
    return '"%s" -c "%s"' % (sys.executable, code)


class WorkspaceCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="step152_")
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name).resolve()
        self.ws = self.root / "ws"
        self.ws.mkdir()

    def executor(self, **kwargs):
        kwargs.setdefault("max_output_chars", 2000)
        kwargs.setdefault("default_timeout", 5.0)
        return CommandExecutor152(self.ws, **kwargs)

    def mount(self, **kwargs):
        kwargs.setdefault("max_output_chars", 2000)
        kwargs.setdefault("default_timeout", 5.0)
        mount = ShellMount152(workspace="home", root_dir=self.ws, **kwargs)
        self.addCleanup(mount.close)
        return mount


class ProcessTree152Tests(WorkspaceCase):
    def test_job_object_flags_and_explicit_ctypes_signatures(self):
        guard = pt.create_tree_guard()
        try:
            if os.name == "nt":
                self.assertIsNotNone(guard.handle)
                self.assertEqual(
                    guard.limit_flags, pt.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE)
                self.assertFalse(
                    guard.limit_flags & pt.JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK)
                k32 = pt._kernel32
                for fn in (
                        k32.CreateJobObjectW, k32.SetInformationJobObject,
                        k32.AssignProcessToJobObject, k32.CloseHandle,
                        k32.TerminateJobObject, k32.QueryInformationJobObject,
                        k32.OpenProcess):
                    self.assertIsNotNone(fn.argtypes)
                    self.assertIsNotNone(fn.restype)
                self.assertEqual(pt.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, 0x2000)
                self.assertEqual(pt.JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK, 0x1000)
            else:
                self.assertEqual(pt.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, 0x2000)
        finally:
            guard.close()

    def test_proc_tree_independent_module_has_no_shell_import(self):
        source = Path(pt.__file__).read_text(encoding="utf-8")
        self.assertNotIn("from cmd_exec152", source)
        self.assertNotIn("import cmd_exec152", source)
        self.assertNotIn("from process_tree152", source)

    def test_reusable_interface_kills_grandchild(self):
        code = (
            "import subprocess,sys;"
            "q=subprocess.Popen([sys.executable,'-c','import time; time.sleep(30)']);"
            "print(q.pid, flush=True);"
            "q.wait()"
        )
        proc, guard = pt.spawn_process_tree(
            [sys.executable, "-c", code],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        try:
            line = proc.stdout.readline().decode("utf-8", "replace").strip()
            grandchild_pid = int(line)
            self.assertTrue(pt.is_process_alive(grandchild_pid))
            guard.kill(proc)
            proc.wait(timeout=3)
            self.assertFalse(pt.is_process_alive(grandchild_pid))
        finally:
            guard.close()
            for stream in (proc.stdout, proc.stderr):
                try:
                    stream.close()
                except Exception:
                    pass

    def test_timeout_kills_grandchild_pid_gone(self):
        ex = self.executor()
        code = (
            "import subprocess,sys;"
            "q=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)']);"
            "print(q.pid, flush=True);"
            "q.wait()"
        )
        result = ex.execute(pycmd(code), timeout=1.0)
        self.assertFalse(result["ok"])
        self.assertEqual(result["code"], "timed_out")
        self.assertTrue(result["timedOut"])
        grandchild_pid = int(result["stdout"].strip())
        parent_alive = pt.is_process_alive(result["pid"])
        grandchild_alive = pt.is_process_alive(grandchild_pid)
        print(
            "STEP152_GRANDCHILD_TIMEOUT parent_pid=%s grandchild_pid=%s "
            "parent_alive=%s grandchild_alive=%s timed_out=%s" % (
                result["pid"], grandchild_pid, parent_alive,
                grandchild_alive, result["timedOut"]),
            flush=True,
        )
        self.assertFalse(parent_alive)
        self.assertFalse(grandchild_alive)

    def test_normal_exit_reaps_lingering_grandchild(self):
        ex = self.executor()
        code = (
            "import subprocess,sys;"
            "q=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)']);"
            "print(q.pid, flush=True)"
        )
        result = ex.execute(pycmd(code), timeout=5.0)
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["exitCode"], 0)
        grandchild_pid = int(result["stdout"].strip())
        grandchild_alive = pt.is_process_alive(grandchild_pid)
        print(
            "STEP152_LINGERING_GRANDCHILD grandchild_pid=%s alive=%s" % (
                grandchild_pid, grandchild_alive),
            flush=True,
        )
        self.assertFalse(grandchild_alive)


class MountContractTests(WorkspaceCase):
    def test_shape_readonly_properties_and_close_idempotent(self):
        mount = ShellMount152(workspace="home", root_dir=self.ws)
        self.assertEqual(mount.workspace, "home")
        self.assertIs(mount.registered, False)
        self.assertIs(mount.closed, False)
        with self.assertRaises(AttributeError):
            mount.workspace = "other"
        with self.assertRaises(AttributeError):
            mount.registered = True
        mount.close()
        mount.close()
        self.assertTrue(mount.closed)
        self.assertEqual(
            mount.handler({"command": "echo hi"}),
            {"ok": False, "code": "mount_closed", "error": "mount_closed"})
        self.assertEqual(
            mount.precheck({"command": "echo hi"}),
            {"ok": False, "code": "mount_closed", "error": "mount_closed"})

    def test_register_tools_idempotent_and_schema(self):
        mount = self.mount()
        catalog = AgentToolCatalog77()
        base_names = {t["name"] for t in catalog.list_tools()}
        returned = mount.register_tools(catalog)
        self.assertIs(returned, mount)
        self.assertIs(mount.registered, True)
        names = {t["name"] for t in catalog.list_tools()}
        self.assertEqual(names, base_names | {"shell_run"})
        spec = catalog.get("shell_run")
        self.assertIsNotNone(spec)
        self.assertIs(spec.requires_approval, True)
        self.assertTrue(callable(spec.precheck))
        schema = spec.parameters
        self.assertEqual(schema["type"], "object")
        self.assertIs(schema["additionalProperties"], False)
        self.assertEqual(schema["required"], ["command"])
        self.assertEqual(
            set(schema["properties"]),
            {"command", "cwd", "timeout"})
        self.assertEqual(schema["properties"]["command"]["type"], "string")
        self.assertEqual(schema["properties"]["cwd"]["type"], "string")
        self.assertEqual(schema["properties"]["timeout"]["type"], "number")
        self.assertEqual(schema["properties"]["timeout"]["minimum"], 0.05)
        self.assertEqual(schema["properties"]["timeout"]["maximum"], 60.0)
        count_before = len(catalog.list_tools())
        spec_before = catalog.get("shell_run")
        mount.register_tools(catalog)
        self.assertEqual(len(catalog.list_tools()), count_before)
        self.assertIs(catalog.get("shell_run"), spec_before)

    def test_register_uses_only_standard_contract_kwargs(self):
        class StrictCatalog:
            def __init__(self):
                self.tools = {}

            def get(self, name):
                return self.tools.get(name)

            def list_tools(self):
                return [{"name": k} for k in self.tools]

            def register(self, name, *, description, parameters, handler,
                         requires_approval, precheck):
                self.tools[name] = {
                    "description": description, "parameters": parameters,
                    "handler": handler, "requires_approval": requires_approval,
                    "precheck": precheck,
                }

        catalog = StrictCatalog()
        mount = self.mount()
        mount.register_tools(catalog)
        self.assertIn("shell_run", catalog.tools)
        self.assertIs(catalog.tools["shell_run"]["requires_approval"], True)

    def test_tool_name_conflict_rejected(self):
        mount = self.mount()
        catalog = AgentToolCatalog77()
        original = lambda args: {"seen": True}
        catalog.register(
            "shell_run", description="existing", parameters={},
            handler=original, requires_approval=False)
        with self.assertRaises(ValueError):
            mount.register_tools(catalog)
        self.assertIs(mount.registered, False)
        spec = catalog.get("shell_run")
        self.assertIs(spec.handler, original)
        self.assertIs(spec.requires_approval, False)

    def test_invalid_constructor_arguments_rejected(self):
        for kwargs in (
                dict(workspace="", root_dir=self.ws),
                dict(workspace="home", root_dir=self.root / "missing"),
                dict(workspace="home", root_dir=self.ws,
                     max_output_chars=1),
                dict(workspace="home", root_dir=self.ws,
                     default_timeout=True)):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises((ValueError, CommandPolicyError)):
                    ShellMount152(**kwargs)

    def test_close_kills_active_child_and_is_idempotent(self):
        mount = self.mount()
        result_box = {}

        def worker():
            result_box["result"] = mount.handler({
                "command": pycmd("import time; time.sleep(30)"),
                "timeout": 20,
            })

        t = threading.Thread(target=worker)
        t.start()
        time.sleep(0.4)
        mount.close()
        mount.close()
        t.join(timeout=5)
        self.assertFalse(t.is_alive())
        self.assertFalse(result_box["result"]["ok"])
        self.assertIn(
            result_box["result"].get("code"),
            {"mount_closed", "nonzero_exit", "timed_out"})


class CwdConfinementTests(WorkspaceCase):
    def test_relative_parent_traversal_rejected(self):
        mount = self.mount()
        code = pycmd("print(1)")
        for cwd in ("..", "sub/../../"):
            with self.subTest(cwd=cwd):
                result = mount.handler({"command": code, "cwd": cwd})
                self.assertFalse(result["ok"])
                self.assertEqual(result["code"], "cwd_outside_workspace")

    def test_absolute_path_outside_workspace_rejected(self):
        outside = self.root / "outside"
        outside.mkdir()
        result = self.mount().handler({
            "command": pycmd("print(1)"), "cwd": str(outside)})
        self.assertFalse(result["ok"])
        self.assertEqual(result["code"], "cwd_outside_workspace")

    def test_absolute_path_inside_workspace_allowed(self):
        sub = self.ws / "nested"
        sub.mkdir()
        result = self.mount().handler({
            "command": pycmd("import os; print(os.getcwd())"),
            "cwd": str(sub),
        })
        self.assertTrue(result["ok"], result)
        self.assertEqual(
            Path(result["stdout"].strip()).resolve(), sub.resolve())
        self.assertEqual(result["cwd"], "nested")

    def test_relative_subdir_allowed_and_default_dot(self):
        sub = self.ws / "sub"
        sub.mkdir()
        mount = self.mount()
        result = mount.handler({
            "command": pycmd("import os; print(os.getcwd())"),
            "cwd": "sub"})
        self.assertTrue(result["ok"])
        self.assertEqual(Path(result["stdout"].strip()).resolve(), sub.resolve())
        result2 = mount.handler({
            "command": pycmd("import os; print(os.getcwd())")})
        self.assertTrue(result2["ok"])
        self.assertEqual(
            Path(result2["stdout"].strip()).resolve(), self.ws)
        self.assertEqual(result2["cwd"], ".")

    def test_cwd_must_exist_and_be_directory(self):
        (self.ws / "afile.txt").write_text("x", encoding="utf-8")
        mount = self.mount()
        for cwd in ("missing", "afile.txt"):
            with self.subTest(cwd=cwd):
                result = mount.handler({
                    "command": pycmd("print(1)"), "cwd": cwd})
                self.assertFalse(result["ok"])
                self.assertEqual(result["code"], "invalid_args")

    def test_shell_cd_traversal_is_blocked_without_side_effect(self):
        mount = self.mount()
        marker = self.root / "escape_marker.txt"
        result = mount.handler({
            "command": "cd .. && echo escaped > escape_marker.txt"})
        self.assertFalse(result["ok"])
        self.assertEqual(result["code"], "hard_denied")
        self.assertFalse(marker.exists())

    def test_shell_cd_absolute_escape_is_blocked_in_precheck(self):
        mount = self.mount()
        result = mount.precheck({"command": "cd C:\\Windows && dir"})
        self.assertFalse(result["ok"])
        self.assertEqual(result["code"], "hard_denied")
        self.assertEqual(result["reason"], "cwd_change_blocked")


class EnvironmentAllowlistTests(WorkspaceCase):
    def test_secret_env_vars_are_not_passed(self):
        secrets = {
            "FISHHUB152_FAKE_API_KEY": "SENTINEL_ENV_VALUE_152_A",
            "OPENAI_API_KEY": "SENTINEL_ENV_VALUE_152_B",
            "AWS_SECRET_ACCESS_KEY": "SENTINEL_ENV_VALUE_152_C",
            "MY_PASSWORD": "SENTINEL_ENV_VALUE_152_D",
            "SOME_TOKEN": "SENTINEL_ENV_VALUE_152_E",
        }
        code = (
            "import os;"
            "print('\\n'.join(k+'='+v for k,v in sorted(os.environ.items())))"
        )
        with mock.patch.dict(os.environ, secrets, clear=False):
            result = self.mount().handler({"command": pycmd(code)})
        self.assertTrue(result["ok"], result)
        out = result["stdout"]
        for name, value in secrets.items():
            self.assertNotIn(name, out)
            self.assertNotIn(value, out)
        self.assertIn("PATH=", out.upper())

    def test_allowlist_keeps_path_and_forces_utf8(self):
        env = build_child_env({
            "PATH": "C:\\fake\\bin",
            "OPENAI_API_KEY": "secret",
            "FISHHUB_TOKEN": "secret",
            "UNRELATED": "nope",
        })
        self.assertEqual(env["PATH"], "C:\\fake\\bin")
        self.assertEqual(env["PYTHONUTF8"], "1")
        self.assertEqual(env["PYTHONIOENCODING"], "utf-8")
        self.assertNotIn("OPENAI_API_KEY", env)
        self.assertNotIn("FISHHUB_TOKEN", env)
        self.assertNotIn("UNRELATED", env)
        for key in env:
            self.assertIn(key.upper(), ENV_ALLOWLIST)
            self.assertNotRegex(
                key.upper(), r"(KEY|TOKEN|SECRET|PASSWORD|PASSWD|CREDENTIAL)")

    def test_child_cannot_read_secret_value(self):
        secret = "SENTINEL_ENV_VALUE_152_F"
        code = (
            "import os;"
            "print('LEAK' if any('SENTINEL_ENV_VALUE_152_F' in v "
            "for v in os.environ.values()) else 'MISSING')"
        )
        with mock.patch.dict(
                os.environ, {"FISHHUB152_SECRET_TOKEN": secret}, clear=False):
            result = self.mount().handler({"command": pycmd(code)})
        self.assertTrue(result["ok"])
        self.assertEqual(result["stdout"].strip(), "MISSING")


class OutputLimitAndRedactionTests(WorkspaceCase):
    def test_stdout_cap_truncates(self):
        result = self.mount(max_output_chars=80).handler({
            "command": pycmd("print('A'*500)")})
        self.assertTrue(result["ok"], result)
        self.assertTrue(result["truncated"])
        self.assertLessEqual(len(result["stdout"]), 80)
        self.assertLessEqual(len(result["output"]), 80)
        self.assertIn("truncated", result["stdout"])

    def test_stderr_cap_truncates(self):
        result = self.mount(max_output_chars=80).handler({
            "command": pycmd("import sys; sys.stderr.write('B'*500)")})
        self.assertTrue(result["ok"])
        self.assertTrue(result["truncated"])
        self.assertLessEqual(len(result["stderr"]), 80)
        self.assertLessEqual(len(result["output"]), 80)

    def test_combined_output_cap(self):
        result = self.mount(max_output_chars=80).handler({
            "command": pycmd(
                "import sys; print('C'*100); sys.stderr.write('D'*100)")})
        self.assertTrue(result["truncated"])
        self.assertLessEqual(len(result["stdout"]), 80)
        self.assertLessEqual(len(result["stderr"]), 80)
        self.assertLessEqual(len(result["output"]), 80)

    def test_exact_cap_not_truncated(self):
        result = self.mount(max_output_chars=64).handler({
            "command": pycmd(
                "import sys; sys.stdout.write('X'*64)")})
        self.assertFalse(result["truncated"])
        self.assertEqual(len(result["output"]), 64)

    def test_output_secrets_are_redacted_via_providers29(self):
        secrets = [
            "sk-live-abcdefghijklmnop12345",
            "ghp_abcdefghijklmnopqrstuvwxyz",
            "password=supersecret",
            "api_key=mysecretvalue",
        ]
        code = "print('\\n'.join(%r))" % (secrets,)
        result = self.mount().handler({"command": pycmd(code)})
        self.assertTrue(result["ok"], result)
        self.assertTrue(result["redacted"])
        self.assertIn("[REDACTED]", result["stdout"])
        blob = json.dumps(result, ensure_ascii=False)
        for value in (
                "sk-live-abcdefghijklmnop12345",
                "ghp_abcdefghijklmnopqrstuvwxyz",
                "supersecret", "mysecretvalue"):
            self.assertNotIn(value, result["stdout"])
            self.assertNotIn(value, result["output"])
            self.assertNotIn(value, blob)

    def test_stderr_secrets_are_redacted(self):
        result = self.mount().handler({
            "command": pycmd(
                "import sys; sys.stderr.write('token=stderrsecret123')")})
        self.assertTrue(result["redacted"])
        self.assertNotIn("stderrsecret123", result["stderr"])
        self.assertIn("[REDACTED]", result["stderr"])

    def test_echo_secret_redacted_in_all_fields(self):
        result = self.mount().handler({
            "command": "echo sk-live-abcdefghijklmnop12345"})
        self.assertTrue(result["ok"], result)
        self.assertTrue(result["redacted"])
        self.assertNotIn(
            "sk-live-abcdefghijklmnop12345",
            json.dumps(result, ensure_ascii=False))

    def test_internal_error_hides_exception_stack_and_path(self):
        mount = self.mount()
        with mock.patch.object(
                mount.executor, "_execute_prepared",
                side_effect=RuntimeError(
                    "C:\\secret\\path token=sk-live-abcdefghijklmnop12345")):
            result = mount.handler({"command": "echo hi"})
        self.assertEqual(result["ok"], False)
        self.assertEqual(result["code"], "internal_error")
        self.assertEqual(result["error"], "internal_error")
        self.assertNotIn("secret", json.dumps(result, ensure_ascii=False))
        self.assertNotIn("Traceback", json.dumps(result, ensure_ascii=False))


class ClassificationTests(unittest.TestCase):
    def test_tier0_readonly_cases(self):
        cases = [
            "dir", "ls", "echo hello", "git status", "git diff",
            "rg pattern", "python -m unittest", "cat file.txt",
            "git log --oneline -5", "reg query HKCU\\Software",
        ]
        for cmd in cases:
            with self.subTest(cmd=cmd):
                d = classify_command(cmd)
                self.assertEqual(d.tier, 0, (cmd, d))
                self.assertEqual(d.tier_name, "auto_allow")

    def test_tier1_write_cases(self):
        cases = [
            "git commit -m \"msg\"", "rm file.txt", "del file.txt",
            "pip install requests", "mkdir newdir",
            "echo hi > out.txt", "curl -X POST http://127.0.0.1/x",
            "python -c \"print(1)\"", "npm install", "git add file.txt",
        ]
        for cmd in cases:
            with self.subTest(cmd=cmd):
                d = classify_command(cmd)
                self.assertEqual(d.tier, 1, (cmd, d))
                self.assertEqual(d.tier_name, "ask_approval")

    def test_tier2_hard_deny_cases(self):
        cases = [
            "rm -rf /",
            "rm -rf C:\\Windows",
            "Remove-Item -Recurse -Force C:\\Windows",
            "rd /s /q C:\\",
            "format C:",
            "reg delete HKLM\\Software\\X /f",
            "diskpart",
            "echo %OPENAI_API_KEY%",
            "echo $env:OPENAI_API_KEY",
            "printenv",
            "cd ..",
        ]
        for cmd in cases:
            with self.subTest(cmd=cmd):
                d = classify_command(cmd)
                self.assertEqual(d.tier, 2, (cmd, d))
                self.assertEqual(d.tier_name, "hard_deny")

    def test_quoted_danger_text_is_not_dangerous(self):
        self.assertEqual(classify_command('echo "rm -rf /"').tier, 0)
        self.assertEqual(classify_command('echo "a > b"').tier, 0)

    def test_compound_commands_use_highest_tier(self):
        self.assertEqual(classify_command("echo hi && rm -rf /").tier, 2)
        self.assertEqual(
            classify_command("echo hi && git commit -m x").tier, 1)
        self.assertEqual(classify_command("dir | findstr foo").tier, 0)

    def test_shell_wrappers_are_unwrapped(self):
        self.assertEqual(classify_command('cmd /c "rm -rf /"').tier, 2)
        self.assertEqual(
            classify_command(
                'powershell -NoProfile -Command '
                '"Remove-Item -Recurse -Force C:\\Windows"').tier,
            2,
        )
        self.assertEqual(classify_command('cmd /c dir').tier, 0)
        self.assertEqual(
            classify_command('powershell -Command "echo hi"').tier, 0)


class ApprovalGateIntegrationTests(WorkspaceCase):
    def setUp(self):
        super().setUp()
        self.store = ApprovalGateStore77(self.root / "agent.db")
        self.catalog = AgentToolCatalog77()
        self.mount = ShellMount152(
            workspace="home", root_dir=self.ws, max_output_chars=2000)
        self.addCleanup(self.mount.close)
        self.mount.register_tools(self.catalog)
        self.runner = AgentTurnRunner77(self.store, self.catalog)

    @staticmethod
    def scripted_model(replies):
        pending = list(replies)

        def model(messages):
            if pending:
                return pending.pop(0)
            return {"type": "final", "content": "done"}

        return model

    def test_precheck_returns_three_tier_decisions(self):
        mount = self.mount
        d0 = mount.precheck({"command": "dir"})
        self.assertEqual(d0["ok"], True)
        self.assertIs(d0["requires_approval"], False)
        self.assertEqual(d0["tier"], 0)
        d1 = mount.precheck({"command": "echo hi > out.txt"})
        self.assertEqual(d1["ok"], True)
        self.assertIs(d1["requires_approval"], True)
        self.assertEqual(d1["tier"], 1)
        d2 = mount.precheck({"command": "format C:"})
        self.assertFalse(d2["ok"])
        self.assertEqual(d2["code"], "hard_denied")
        self.assertEqual(d2["tier"], 2)

    def test_hard_deny_never_spawns_process(self):
        mount = self.mount
        with mock.patch(
                "cmd_exec152.spawn_process_tree",
                side_effect=AssertionError("must not spawn")) as spawn:
            for command in ("format C:", "rm -rf /",
                            "reg delete HKLM\\Software\\X /f"):
                result = mount.handler({"command": command})
                self.assertFalse(result["ok"])
                self.assertEqual(result["code"], "hard_denied")
            spawn.assert_not_called()

    def test_tier0_auto_executes_without_approval(self):
        tool_call = {
            "type": "tool_call", "tool": "shell_run",
            "args": {"command": "echo hello152"},
        }
        result = self.runner.run_turn(
            "home", "bot-1", "READ",
            model_fn=self.scripted_model(
                [tool_call, {"type": "final", "content": "ok"}]),
        )
        self.assertEqual(result["status"], "completed")
        self.assertEqual(self.store.list_approvals("home"), [])
        self.assertIn("hello152", json.dumps(result["toolTrace"]))

    def test_tier1_pauses_then_executes_after_approval(self):
        tool_call = {
            "type": "tool_call", "tool": "shell_run",
            "args": {"command": "echo approved152 > approved.txt"},
        }
        paused = self.runner.run_turn(
            "home", "bot-1", "WRITE",
            model_fn=self.scripted_model([tool_call]),
        )
        self.assertEqual(paused["status"], "awaiting_approval")
        self.assertEqual(paused["tool"], "shell_run")
        target = self.ws / "approved.txt"
        self.assertFalse(target.exists())
        approvals = self.store.list_approvals("home")
        self.assertEqual(len(approvals), 1)
        self.assertEqual(approvals[0]["tool"], "shell_run")
        self.store.decide(
            "home", paused["approvalId"], caller_bot="owner",
            is_person=True, decision="approved")
        resumed = self.runner.resume_turn(
            "home", paused["turnId"],
            model_fn=self.scripted_model(
                [{"type": "final", "content": "approved done"}]),
        )
        self.assertEqual(resumed["status"], "completed")
        self.assertTrue(resumed["toolExecuted"])
        self.assertTrue(target.exists())
        self.assertIn("approved152", target.read_text(
            encoding="utf-8", errors="replace"))

    def test_tier1_denied_never_executes(self):
        tool_call = {
            "type": "tool_call", "tool": "shell_run",
            "args": {"command": "echo denied152 > denied.txt"},
        }
        paused = self.runner.run_turn(
            "home", "bot-1", "WRITE",
            model_fn=self.scripted_model([tool_call]),
        )
        self.assertEqual(paused["status"], "awaiting_approval")
        target = self.ws / "denied.txt"
        self.assertFalse(target.exists())
        self.store.decide(
            "home", paused["approvalId"], caller_bot="owner",
            is_person=True, decision="denied")
        resumed = self.runner.resume_turn(
            "home", paused["turnId"],
            model_fn=self.scripted_model(
                [{"type": "final", "content": "denied done"}]),
        )
        self.assertEqual(resumed["status"], "denied")
        self.assertFalse(resumed["toolExecuted"])
        self.assertFalse(target.exists())
        self.assertTrue(any(
            item.get("status") == "denied"
            for item in resumed["toolTrace"]))

    def test_tier2_hard_deny_no_approval_and_no_execution(self):
        tool_call = {
            "type": "tool_call", "tool": "shell_run",
            "args": {"command": "format C:"},
        }
        with mock.patch(
                "cmd_exec152.spawn_process_tree",
                side_effect=AssertionError("must not spawn")) as spawn:
            result = self.runner.run_turn(
                "home", "bot-1", "DANGER",
                model_fn=self.scripted_model(
                    [tool_call, {"type": "final", "content": "blocked"}]),
            )
            spawn.assert_not_called()
        self.assertEqual(result["status"], "completed")
        self.assertFalse(result["toolExecuted"])
        self.assertEqual(self.store.list_approvals("home"), [])
        trace = result["toolTrace"]
        self.assertTrue(any(
            item.get("ok") is False and item.get("code") == "hard_denied"
            for item in trace))
        self.assertIn("hard_denied", json.dumps(trace, ensure_ascii=False))

    def test_direct_use_tool_cannot_bypass_approval_gate(self):
        target = self.ws / "bypass.txt"
        with self.assertRaises(PermissionError):
            self.catalog._builtin_use_tool({
                "tool": "shell_run",
                "args": {"command": "echo bypass > bypass.txt"},
            })
        self.assertFalse(target.exists())

    def test_tier1_runner_nonzero_result_reports_ok_false(self):
        tool_call = {
            "type": "tool_call", "tool": "shell_run",
            "args": {"command": pycmd("import sys; sys.exit(3)")},
        }
        paused = self.runner.run_turn(
            "home", "bot-1", "RUN3",
            model_fn=self.scripted_model([tool_call]),
        )
        self.assertEqual(paused["status"], "awaiting_approval")
        self.store.decide(
            "home", paused["approvalId"], caller_bot="owner",
            is_person=True, decision="approved")
        resumed = self.runner.resume_turn(
            "home", paused["turnId"],
            model_fn=self.scripted_model(
                [{"type": "final", "content": "done"}]),
        )
        self.assertEqual(resumed["status"], "completed")
        trace = resumed["toolTrace"]
        self.assertTrue(any(
            item.get("approved") is True and item.get("ok") is False
            and item.get("code") == "nonzero_exit" for item in trace))


class ExecutorMiscTests(WorkspaceCase):
    def test_stateless_between_calls(self):
        mount = self.mount()
        first = mount.handler({"command": pycmd(
            "import os; os.environ['STEP152_X']='1'; print('set')")})
        second = mount.handler({"command": pycmd(
            "import os; print(os.environ.get('STEP152_X', 'absent'))")})
        self.assertTrue(first["ok"])
        self.assertEqual(second["stdout"].strip(), "absent")
        self.assertNotEqual(first["pid"], second["pid"])

    def test_nonzero_exit_code(self):
        result = self.mount().handler({
            "command": pycmd("import sys; sys.exit(3)")})
        self.assertFalse(result["ok"])
        self.assertEqual(result["code"], "nonzero_exit")
        self.assertEqual(result["exitCode"], 3)
        self.assertFalse(result["timedOut"])
        self.assertRegex(result["error"], r"^[\w .:-]+$")

    def test_stdout_and_stderr_captured(self):
        result = self.mount().handler({
            "command": pycmd(
                "import sys; print('OUT152'); sys.stderr.write('ERR152')")})
        self.assertTrue(result["ok"])
        self.assertIn("OUT152", result["stdout"])
        self.assertIn("ERR152", result["stderr"])
        self.assertIn("ERR152", result["output"])

    def test_invalid_args_return_contract_error_not_exception(self):
        mount = self.mount()
        bad_args = [
            {}, {"command": ""}, {"command": "x\x00y"},
            {"command": "echo hi", "extra": 1},
            {"command": ["echo", "hi"]},
            {"command": "echo hi", "cwd": 1},
            {"command": "echo hi", "timeout": True},
            {"command": "echo hi", "timeout": 0},
            {"command": "echo hi", "timeout": 999},
            None,
        ]
        for args in bad_args:
            with self.subTest(args=args):
                result = mount.handler(args)
                self.assertEqual(result["ok"], False)
                self.assertEqual(result["code"], "invalid_args")
                self.assertEqual(result["error"], "invalid_args")
                pre = mount.precheck(args)
                self.assertEqual(pre["ok"], False)
                self.assertEqual(pre["code"], "invalid_args")

    def test_spawn_failure_returns_internal_error_without_path(self):
        mount = self.mount()
        with mock.patch(
                "cmd_exec152.spawn_process_tree",
                side_effect=OSError(r"C:\Windows\secret\lane.exe")):
            result = mount.handler({"command": "echo hi"})
        self.assertEqual(result["ok"], False)
        self.assertEqual(result["code"], "internal_error")
        self.assertEqual(result["error"], "internal_error")
        self.assertNotIn("Windows", json.dumps(result))

    def test_precheck_never_raises_for_bad_input(self):
        mount = self.mount()
        self.assertIsInstance(mount.precheck({"command": "echo hi"}), dict)
        self.assertIsInstance(mount.precheck(None), dict)


if __name__ == "__main__":
    unittest.main()
