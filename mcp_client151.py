"""Step 151: pure-standard-library MCP stdio JSON-RPC 2.0 client.

Only Python standard-library modules and existing FishHub modules are imported.
The client speaks newline-delimited UTF-8 JSON-RPC 2.0 to one local MCP child
process. Secrets are accepted only as explicit ``env:NAME`` references and are
resolved at process start, never stored or logged.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import threading
import time

from agent_loop77 import redact_credentials
from collab68 import contains_secret
from proc_tree152 import spawn_process_tree
from providers29 import redact_secrets

PROTOCOL_VERSION = "2025-06-18"
CLIENT_NAME = "FishHub"
CLIENT_VERSION = "1.1"
DEFAULT_TIMEOUT_SECONDS = 10.0
DEFAULT_STDERR_LIMIT = 65536
DEFAULT_MAX_MESSAGE_BYTES = 4 * 1024 * 1024
DEFAULT_REAP_GRACE_SECONDS = 0.3
MAX_TOOL_PAGES = 20
_ENV_REF_RE = re.compile(r"^env:[A-Za-z_][A-Za-z0-9_]{0,127}\Z")


class McpStdioError(RuntimeError):
    """Fixed-code MCP client failure (never carries secrets or paths)."""

    def __init__(self, code):
        self.code = str(code)
        super().__init__(self.code)


class McpStartError(McpStdioError):
    pass


class McpTimeoutError(McpStdioError):
    pass


class McpCrashedError(McpStdioError):
    pass


class McpProtocolError(McpStdioError):
    pass


class McpRpcError(McpStdioError):
    def __init__(self, rpc_code, rpc_message=""):
        self.rpc_code = rpc_code if type(rpc_code) is int else None
        self.rpc_message = rpc_message if type(rpc_message) is str else ""
        super().__init__("rpc_error")


class McpRejected(ValueError):
    pass


def _error_for_code(code):
    if code == "server_timeout":
        return McpTimeoutError(code)
    if code in ("server_crashed", "server_start_failed", "closed", "env_unavailable"):
        return McpCrashedError(code) if code != "env_unavailable" else McpStartError(code)
    if code in (
        "invalid_response",
        "response_too_large",
        "invalid_tool_list",
        "invalid_tool_result",
        "rpc_notification_failed",
    ):
        return McpProtocolError(code)
    return McpStdioError(code)


class ProcessReaper151:
    """Swappable process cleanup interface for the Step 152 adapter."""

    def reap(self, process, *, grace_seconds=0.3):
        raise NotImplementedError


class PopenReaper151(ProcessReaper151):
    """Legacy parent-only reaper kept for API compatibility and tests."""

    def reap(self, process, *, grace_seconds=0.3):
        if process is None:
            return
        try:
            if process.poll() is not None:
                return
        except Exception:
            return
        try:
            process.terminate()
        except Exception:
            pass
        try:
            process.wait(timeout=max(0.0, float(grace_seconds)))
            return
        except Exception:
            pass
        try:
            if process.poll() is None:
                process.kill()
        except Exception:
            pass
        try:
            process.wait(timeout=max(0.0, float(grace_seconds)))
        except Exception:
            pass


class ProcTreeReaper152(ProcessReaper151):
    """Step 156 default reaper: terminate the whole process tree via proc_tree152."""

    def reap(self, process, *, grace_seconds=0.3):
        if process is None:
            return
        guard = getattr(process, "_fishhub_tree_guard152", None)
        if guard is None:
            PopenReaper151().reap(process, grace_seconds=grace_seconds)
            return
        grace = max(0.0, float(grace_seconds))
        try:
            guard.kill(process, wait_seconds=grace)
        finally:
            try:
                guard.close()
            except Exception:
                pass
        try:
            process.wait(timeout=grace)
        except Exception:
            pass


def _validate_timeout(value, field="timeout"):
    if (type(value) not in (int, float) or isinstance(value, bool)
            or value != value or not 0.05 <= float(value) <= 300.0):
        raise ValueError("invalid " + field)
    return float(value)


class StdioMCPClient:
    """One MCP stdio child process with handshake, timeout, and cleanup."""

    def __init__(
        self,
        command,
        args=(),
        env=None,
        *,
        timeout=DEFAULT_TIMEOUT_SECONDS,
        stderr_limit=DEFAULT_STDERR_LIMIT,
        max_message_bytes=DEFAULT_MAX_MESSAGE_BYTES,
        stderr_sink=None,
        reaper=None,
        popen_factory=None,
        grace_seconds=DEFAULT_REAP_GRACE_SECONDS,
        client_name=CLIENT_NAME,
        client_version=CLIENT_VERSION,
    ):
        if (type(command) is not str or not command.strip()
                or "\x00" in command or "\r" in command or "\n" in command
                or len(command) > 512):
            raise ValueError("invalid command")
        if args is None:
            args = []
        if type(args) not in (list, tuple):
            raise ValueError("args must be a list of strings")
        clean_args = []
        for item in args:
            if (type(item) is not str or "\x00" in item
                    or "\r" in item or "\n" in item or len(item) > 2048):
                raise ValueError("invalid argument")
            clean_args.append(item)
        if env is None:
            env = {}
        if type(env) is not dict:
            raise ValueError("env must be a mapping")
        clean_env = {}
        for key, value in env.items():
            if (type(key) is not str or not key or "=" in key or "\x00" in key
                    or type(value) is not str or "\x00" in value):
                raise ValueError("invalid environment mapping")
            clean_env[key] = value
        if (type(stderr_limit) is not int or isinstance(stderr_limit, bool)
                or not 256 <= stderr_limit <= 10 * 1024 * 1024):
            raise ValueError("invalid stderr limit")
        if (type(max_message_bytes) is not int or isinstance(max_message_bytes, bool)
                or not 1024 <= max_message_bytes <= 64 * 1024 * 1024):
            raise ValueError("invalid message limit")
        if stderr_sink is not None and not callable(stderr_sink):
            raise ValueError("stderr_sink must be callable")
        if type(client_name) is not str or not client_name.strip() or len(client_name) > 80:
            raise ValueError("invalid client name")
        if type(client_version) is not str or not client_version.strip() or len(client_version) > 40:
            raise ValueError("invalid client version")

        self._command = command
        self._args = tuple(clean_args)
        self._env = dict(clean_env)
        self._secret_values = tuple(sorted({
            value for value in clean_env.values()
            if type(value) is str and len(value) >= 4
            and not _ENV_REF_RE.fullmatch(value)
        }, key=len, reverse=True))
        self._timeout = _validate_timeout(timeout)
        self._stderr_limit = stderr_limit
        self._max_message_bytes = max_message_bytes
        self._stderr_sink = stderr_sink
        if reaper is None:
            reaper = ProcTreeReaper152()
        if not callable(getattr(reaper, "reap", None)):
            raise ValueError("reaper must provide reap(process, grace_seconds=...)")
        self._reaper = reaper
        self._popen_factory = popen_factory
        if self._popen_factory is not None and not callable(self._popen_factory):
            raise ValueError("popen_factory must be callable")
        self._grace = max(0.0, float(grace_seconds))
        self._client_name = client_name
        self._client_version = client_version

        self._cond = threading.Condition(threading.RLock())
        self._request_lock = threading.RLock()
        self._reap_lock = threading.Lock()
        self._process = None
        self._tree_guard = None
        self._last_pid = None
        self._started = False
        self._closing = False
        self._reaped = False
        self._failed = None
        self._next_id = 0
        self._pending = {}
        self._stderr_tail = ""
        self._stdout_thread = None
        self._stderr_thread = None

    # -- public state ------------------------------------------------------

    @property
    def pid(self):
        proc = self._process
        return proc.pid if proc is not None else self._last_pid

    @property
    def stderr_tail(self):
        with self._cond:
            return self._stderr_tail

    @property
    def failed_code(self):
        with self._cond:
            return self._failed

    @property
    def timeout(self):
        return self._timeout

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    # -- redaction ---------------------------------------------------------

    def _sanitize_text(self, text):
        raw = str(text or "")
        for secret in self._secret_values:
            if secret:
                raw = raw.replace(secret, "[REDACTED]")
        safe = redact_secrets(raw, extra_secrets=self._secret_values)
        safe, _ = redact_credentials(safe)
        for secret in self._secret_values:
            if secret:
                safe = safe.replace(secret, "[REDACTED]")
        if contains_secret(safe):
            return "[REDACTED]"
        return safe

    def _sanitize_value(self, value):
        if type(value) is str:
            return self._sanitize_text(value)
        if isinstance(value, list):
            return [self._sanitize_value(item) for item in value]
        if isinstance(value, tuple):
            return [self._sanitize_value(item) for item in value]
        if isinstance(value, dict):
            return {
                self._sanitize_value(str(key)): self._sanitize_value(item)
                for key, item in value.items()
            }
        return value

    # -- process lifecycle -------------------------------------------------

    def _spawn_env(self):
        merged = os.environ.copy()
        secret_values = []
        for key, value in self._env.items():
            if _ENV_REF_RE.fullmatch(value):
                env_name = value[4:]
                resolved = os.environ.get(env_name)
                if resolved is None or resolved == "":
                    raise McpStartError("env_unavailable")
                merged[key] = resolved
                secret_values.append(resolved)
            else:
                merged[key] = value
                secret_values.append(value)
        self._secret_values = tuple(sorted(
            {value for value in secret_values if type(value) is str and len(value) >= 4},
            key=len, reverse=True))
        return merged

    def _start_locked(self):
        with self._cond:
            if self._started and self._failed is None and not self._closing:
                return
            if self._failed is not None:
                code = self._failed
                raise _error_for_code(code)
            if self._closing:
                raise McpCrashedError("closed")
        try:
            spawn_env = self._spawn_env()
        except McpStdioError as exc:
            with self._cond:
                self._failed = exc.code
                self._cond.notify_all()
            raise
        try:
            argv = [self._command, *self._args]
            popen_kwargs = {
                "stdin": subprocess.PIPE,
                "stdout": subprocess.PIPE,
                "stderr": subprocess.PIPE,
                "env": spawn_env,
                "bufsize": -1,
            }
            if self._popen_factory is not None:
                proc = self._popen_factory(argv, **popen_kwargs)
                guard = None
            else:
                proc, guard = spawn_process_tree(argv, **popen_kwargs)
        except Exception:
            with self._cond:
                self._failed = "server_start_failed"
                self._cond.notify_all()
            raise McpStartError("server_start_failed") from None

        with self._cond:
            self._process = proc
            self._tree_guard = guard
            if guard is not None:
                try:
                    proc._fishhub_tree_guard152 = guard
                except Exception:
                    pass
            self._last_pid = getattr(proc, "pid", None)
            self._started = True
            self._closing = False
            self._reaped = False
            self._failed = None
            self._stdout_thread = threading.Thread(
                target=self._read_stdout,
                name="FishHub-Mcp151-Stdout",
                daemon=True,
            )
            self._stderr_thread = threading.Thread(
                target=self._read_stderr,
                name="FishHub-Mcp151-Stderr",
                daemon=True,
            )
        self._stdout_thread.start()
        self._stderr_thread.start()
        try:
            init_result = self._request_locked(
                "initialize",
                {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": {
                        "name": self._client_name,
                        "version": self._client_version,
                    },
                },
                timeout=self._timeout,
            )
            if (type(init_result) is not dict
                    or type(init_result.get("protocolVersion")) is not str):
                self._abort("invalid_response")
            self._write_message({
                "jsonrpc": "2.0",
                "method": "notifications/initialized",
            })
        except Exception:
            self._reap_process()
            self._join_threads()
            self._close_streams()
            raise

    def start(self):
        with self._request_lock:
            self._start_locked()
        return self

    def close(self):
        with self._cond:
            self._closing = True
            if self._failed is None:
                self._failed = "closed"
            self._cond.notify_all()
        proc = self._process
        if proc is not None and proc.stdin is not None:
            try:
                proc.stdin.close()
            except Exception:
                pass
        self._reap_process()
        self._join_threads()
        self._close_streams()

    def _join_threads(self):
        current = threading.current_thread()
        for thread in (self._stdout_thread, self._stderr_thread):
            if thread is not None and thread is not current:
                try:
                    thread.join(timeout=0.5)
                except Exception:
                    pass

    def _close_streams(self):
        proc = self._process
        if proc is None:
            return
        for name in ("stdin", "stdout", "stderr"):
            stream = getattr(proc, name, None)
            if stream is not None:
                try:
                    stream.close()
                except Exception:
                    pass

    def _reap_process(self):
        with self._reap_lock:
            if self._reaped:
                return
            proc = self._process
            if proc is None:
                return
            self._reaped = True
            guard = self._tree_guard
            self._tree_guard = None
            try:
                self._reaper.reap(proc, grace_seconds=self._grace)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
            finally:
                if guard is not None:
                    try:
                        guard.close()
                    except Exception:
                        pass
            self._last_pid = getattr(proc, "pid", self._last_pid)

    def _fail(self, code):
        with self._cond:
            if self._failed is None:
                self._failed = code
            self._cond.notify_all()

    def _abort(self, code, *, reap=True):
        self._fail(code)
        if reap:
            self._reap_process()
        raise _error_for_code(code)

    # -- pipe readers ------------------------------------------------------

    def _read_stdout(self):
        proc = self._process
        if proc is None or proc.stdout is None:
            self._fail("server_crashed")
            return
        while True:
            try:
                chunk = proc.stdout.readline(self._max_message_bytes + 1)
            except Exception:
                with self._cond:
                    closing = self._closing
                if not closing:
                    self._fail("server_crashed")
                return
            if not chunk:
                with self._cond:
                    closing = self._closing
                if not closing:
                    self._fail("server_crashed")
                return
            if len(chunk) > self._max_message_bytes or not chunk.endswith(b"\n"):
                self._fail("response_too_large")
                return
            try:
                text = chunk.decode("utf-8")
            except UnicodeDecodeError:
                self._fail("invalid_response")
                return
            text = text.strip()
            if not text:
                continue
            try:
                message = json.loads(text)
            except Exception:
                self._fail("invalid_response")
                return
            if type(message) is not dict or message.get("jsonrpc") != "2.0":
                self._fail("invalid_response")
                return
            if "id" not in message:
                if "method" in message:
                    continue
                self._fail("invalid_response")
                return
            msg_id = message.get("id")
            has_result = "result" in message
            has_error = "error" in message
            if has_result == has_error:
                self._fail("invalid_response")
                return
            with self._cond:
                if msg_id not in self._pending:
                    self._failed = "invalid_response"
                    self._cond.notify_all()
                    return
                if has_result:
                    self._pending[msg_id] = ("ok", message.get("result"))
                else:
                    err = message.get("error")
                    if type(err) is not dict:
                        self._failed = "invalid_response"
                        self._cond.notify_all()
                        return
                    rpc_code = err.get("code")
                    if type(rpc_code) is not int or isinstance(rpc_code, bool):
                        self._failed = "invalid_response"
                        self._cond.notify_all()
                        return
                    rpc_message = err.get("message")
                    if type(rpc_message) is not str:
                        rpc_message = ""
                    self._pending[msg_id] = (
                        "err", rpc_code, self._sanitize_text(rpc_message)[:300])
                self._cond.notify_all()

    def _read_stderr(self):
        proc = self._process
        if proc is None or proc.stderr is None:
            return
        while True:
            try:
                reader = getattr(proc.stderr, "read1", proc.stderr.read)
                chunk = reader(4096)
            except Exception:
                return
            if not chunk:
                return
            try:
                text = chunk.decode("utf-8", errors="replace")
            except Exception:
                text = ""
            safe = self._sanitize_text(text)
            if not safe:
                continue
            with self._cond:
                merged = self._stderr_tail + safe
                if len(merged) > self._stderr_limit:
                    merged = merged[-self._stderr_limit:]
                self._stderr_tail = merged
            sink = self._stderr_sink
            if sink is not None:
                try:
                    sink(safe)
                except Exception:
                    pass

    # -- JSON-RPC ----------------------------------------------------------

    def _write_message(self, message):
        try:
            payload = json.dumps(
                message, ensure_ascii=False, separators=(",", ":"))
            data = (payload + "\n").encode("utf-8")
            if len(data) > self._max_message_bytes:
                self._abort("response_too_large", reap=True)
            proc = self._process
            if proc is None or proc.stdin is None:
                self._abort("server_crashed", reap=True)
            proc.stdin.write(data)
            proc.stdin.flush()
        except McpStdioError:
            raise
        except Exception:
            self._abort("server_crashed", reap=True)

    def _request_locked(self, method, params=None, *, timeout=None):
        wait_timeout = self._timeout if timeout is None else _validate_timeout(timeout)
        with self._cond:
            if self._failed is not None:
                code = self._failed
                raise _error_for_code(code)
            self._next_id += 1
            req_id = self._next_id
            self._pending[req_id] = None
        message = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            message["params"] = params
        try:
            self._write_message(message)
        except Exception:
            with self._cond:
                self._pending.pop(req_id, None)
            raise

        deadline = time.monotonic() + wait_timeout
        response = None
        failure = None
        with self._cond:
            while True:
                if self._pending.get(req_id) is not None:
                    response = self._pending.pop(req_id, None)
                    break
                if self._failed is not None:
                    failure = self._failed
                    self._pending.pop(req_id, None)
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._pending.pop(req_id, None)
                    if self._failed is None:
                        self._failed = "server_timeout"
                    failure = self._failed
                    self._cond.notify_all()
                    break
                self._cond.wait(min(remaining, 0.05))
        if failure is not None:
            self._reap_process()
            raise _error_for_code(failure)
        kind = response[0]
        if kind == "ok":
            return response[1]
        raise McpRpcError(response[1], response[2])

    def _request(self, method, params=None, *, timeout=None):
        with self._request_lock:
            if not self._started:
                self._start_locked()
            with self._cond:
                if self._failed is not None:
                    code = self._failed
                    raise _error_for_code(code)
            return self._request_locked(method, params, timeout=timeout)

    def _ensure_started(self):
        if not self._started:
            self.start()
        with self._cond:
            if self._failed is not None:
                code = self._failed
                if code != "closed":
                    self._reap_process()
                raise _error_for_code(code)

    def list_tools(self, *, timeout=None):
        self._ensure_started()
        tools = []
        cursor = None
        seen_cursors = set()
        for _ in range(MAX_TOOL_PAGES):
            params = {} if cursor is None else {"cursor": cursor}
            result = self._request("tools/list", params, timeout=timeout)
            if type(result) is not dict or type(result.get("tools")) is not list:
                self._abort("invalid_tool_list")
            for item in result["tools"]:
                if type(item) is not dict:
                    self._abort("invalid_tool_list")
                name = item.get("name")
                desc = item.get("description", "")
                schema = item.get("inputSchema", {"type": "object"})
                if (type(name) is not str or not name.strip()
                        or len(name) > 128
                        or any(ord(ch) < 32 or ord(ch) == 127 for ch in name)
                        or type(desc) is not str
                        or type(schema) is not dict):
                    self._abort("invalid_tool_list")
                tools.append({
                    "name": name,
                    "description": self._sanitize_text(desc),
                    "inputSchema": schema,
                })
            next_cursor = result.get("nextCursor")
            if next_cursor is None:
                break
            if (type(next_cursor) is not str or not next_cursor
                    or next_cursor in seen_cursors):
                self._abort("invalid_tool_list")
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        else:
            self._abort("invalid_tool_list")
        return tools

    def call_tool(self, name, arguments=None, *, timeout=None):
        self._ensure_started()
        if (type(name) is not str or not name.strip()
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in name)
                or len(name) > 256):
            raise McpRejected("invalid tool name")
        if arguments is None:
            arguments = {}
        if type(arguments) is not dict:
            raise McpRejected("arguments must be an object")
        try:
            json.dumps(arguments, ensure_ascii=False, allow_nan=False)
        except Exception:
            raise McpRejected("arguments must be JSON serializable") from None
        result = self._request(
            "tools/call",
            {"name": name, "arguments": arguments},
            timeout=timeout,
        )
        if (type(result) is not dict or type(result.get("content")) is not list
                or ("isError" in result and type(result.get("isError")) is not bool)):
            self._abort("invalid_tool_result")
        return self._sanitize_value(result)


def __getattr__(name):
    if name == "McpMount151":
        from mcp_mount151 import McpMount151
        return McpMount151
    raise AttributeError(name)
