"""Step 151: standardized FishHub V1.1 MCP stdio mount.

Provides ``McpMount151`` following ``MOUNT_CONTRACT_V1.1.md``:

- read-only ``workspace`` and ``registered`` properties;
- idempotent ``register_tools(catalog)`` with conflict rejection;
- generic prefixed tools ``mcp_list_tools`` and ``mcp_call`` with complete
  JSON Schemas and ``additionalProperties: false`` at the parameters root;
- all handlers return ``{"ok": true, ...}`` or
  ``{"ok": false, "code": ..., "error": ...}`` and never raise;
- all string outputs pass ``providers29.redact_secrets`` and are bounded;
- secrets are accepted only as explicit ``env:NAME`` references and resolved
  at process start, never stored or logged;
- process cleanup uses Step 152 ``proc_tree152`` through the default
  ``ProcTreeReaper152`` (injectable via ``reaper=``; one-way dependency only).
"""

from __future__ import annotations

import json
import os
import re
import threading

from collab68 import contains_secret
from mcp_client151 import (
    DEFAULT_TIMEOUT_SECONDS,
    DEFAULT_REAP_GRACE_SECONDS,
    McpCrashedError,
    McpRpcError,
    McpStartError,
    McpStdioError,
    ProcTreeReaper152,
    StdioMCPClient,
)
from mcp_hub76 import McpHubStore76
from providers29 import redact_secrets
from tool_context142 import current_tool_context
from usage_host82 import _identity

TOOL_LIST = "mcp_list_tools"
TOOL_CALL = "mcp_call"
DEFAULT_MAX_RESULT_CHARS = 16000
DEFAULT_MAX_STRING_CHARS = 4000
MAX_RESULT_CHARS_LIMIT = 200000
MAX_STRING_CHARS_LIMIT = 50000
MAX_MCP_SERVERS = 32
MAX_MCP_TOOLS_PER_SERVER = 256
_ENV_REF_RE = re.compile(r"^env:[A-Za-z_][A-Za-z0-9_]{0,127}\Z")
_SECRET_KEY_MARKERS = (
    "KEY", "TOKEN", "SECRET", "PASSWORD", "PASSWD", "CREDENTIAL", "AUTH",
)

MCP_LIST_TOOLS_PARAMETERS = {
    "type": "object",
    "properties": {
        "server": {
            "type": "string",
            "minLength": 1,
            "maxLength": 32,
            "description": (
                "Optional registered MCP server name to filter; omit to list "
                "every discovered server."
            ),
        },
    },
    "required": [],
    "additionalProperties": False,
}

MCP_CALL_PARAMETERS = {
    "type": "object",
    "properties": {
        "server": {
            "type": "string",
            "minLength": 1,
            "maxLength": 32,
            "description": "Registered local stdio MCP server name.",
        },
        "tool": {
            "type": "string",
            "minLength": 1,
            "maxLength": 128,
            "description": "Discovered MCP tool name from mcp_list_tools.",
        },
        "arguments": {
            "type": "object",
            "description": "JSON object passed to MCP tools/call.",
            "additionalProperties": True,
        },
    },
    "required": ["server", "tool"],
    "additionalProperties": False,
}


class McpAccessDenied(PermissionError):
    pass


class McpRejected(ValueError):
    pass


def _looks_secret_key(name):
    upper = str(name or "").upper()
    return any(marker in upper for marker in _SECRET_KEY_MARKERS)


def _validate_limit(value, field, minimum, maximum):
    if (type(value) is not int or isinstance(value, bool)
            or not minimum <= value <= maximum):
        raise ValueError("invalid " + field)
    return value


class McpMount151:
    """Approval-gated mount for registered local stdio MCP servers."""

    def __init__(
        self,
        *,
        workspace,
        bot_ids,
        store,
        timeout_seconds=DEFAULT_TIMEOUT_SECONDS,
        max_result_chars=DEFAULT_MAX_RESULT_CHARS,
        max_string_chars=DEFAULT_MAX_STRING_CHARS,
        reaper=None,
        stderr_sink=None,
        popen_factory=None,
        grace_seconds=DEFAULT_REAP_GRACE_SECONDS,
    ):
        self._workspace = _identity(workspace)
        if type(bot_ids) not in (list, tuple, set, frozenset) or not bot_ids:
            raise ValueError("invalid mcp bot configuration")
        clean_bots = []
        for item in bot_ids:
            bid = _identity(item)
            if bid not in clean_bots:
                clean_bots.append(bid)
        if not clean_bots:
            raise ValueError("invalid mcp bot configuration")
        self._bot_ids = frozenset(clean_bots)
        if isinstance(store, McpHubStore76):
            self._store = store
        elif isinstance(store, (str, os.PathLike)):
            self._store = McpHubStore76(store)
        else:
            raise ValueError("mcp store must be McpHubStore76 or a path")
        if (type(timeout_seconds) not in (int, float)
                or isinstance(timeout_seconds, bool)
                or timeout_seconds != timeout_seconds
                or not 0.05 <= float(timeout_seconds) <= 300.0):
            raise ValueError("invalid mcp timeout")
        self._timeout = float(timeout_seconds)
        self._max_result_chars = _validate_limit(
            max_result_chars, "mcp result limit",
            256, MAX_RESULT_CHARS_LIMIT)
        self._max_string_chars = _validate_limit(
            max_string_chars, "mcp string limit",
            64, MAX_STRING_CHARS_LIMIT)
        if reaper is None:
            reaper = ProcTreeReaper152()
        if not callable(getattr(reaper, "reap", None)):
            raise ValueError("reaper must provide reap(process, grace_seconds=...)")
        if stderr_sink is not None and not callable(stderr_sink):
            raise ValueError("stderr_sink must be callable")
        self._reaper = reaper
        self._stderr_sink = stderr_sink
        self._popen_factory = popen_factory
        self._grace = max(0.0, float(grace_seconds))
        self._lock = threading.RLock()
        self._clients = {}
        self._servers = {}
        self._tools = {}
        self._errors = {}
        self._registered = False
        self._closed = False

    @property
    def workspace(self):
        return self._workspace

    @property
    def registered(self):
        return self._registered

    @property
    def errors(self):
        with self._lock:
            return dict(self._errors)

    @property
    def server_names(self):
        with self._lock:
            return tuple(self._servers)

    def list_discovered_tools(self):
        with self._lock:
            return {
                server: tuple(tool["name"] for tool in tools)
                for server, tools in self._tools.items()
            }

    # -- registration ------------------------------------------------------

    @staticmethod
    def _catalog_has(catalog, name):
        getter = getattr(catalog, "get", None)
        if callable(getter):
            return getter(name) is not None
        return False

    def _check_conflicts(self, catalog):
        for name in (TOOL_LIST, TOOL_CALL):
            if self._catalog_has(catalog, name):
                raise ValueError("tool name conflict")

    @staticmethod
    def _validate_server_env(server):
        env = server.get("env") or {}
        if type(env) is not dict:
            raise McpStdioError("invalid_env")
        for key, value in env.items():
            if type(key) is not str or not key or type(value) is not str:
                raise McpStdioError("invalid_env")
            if _ENV_REF_RE.fullmatch(value):
                continue
            if _looks_secret_key(key) or contains_secret(value):
                raise McpStdioError("invalid_env")

    def _new_client(self, server):
        if server.get("transport") != "stdio":
            raise McpStdioError("unsupported_transport")
        self._validate_server_env(server)
        kwargs = {
            "timeout": self._timeout,
            "stderr_sink": self._stderr_sink,
            "grace_seconds": self._grace,
        }
        if self._reaper is not None:
            kwargs["reaper"] = self._reaper
        if self._popen_factory is not None:
            kwargs["popen_factory"] = self._popen_factory
        return StdioMCPClient(
            server.get("command"),
            server.get("args") or (),
            server.get("env") or {},
            **kwargs,
        )

    def register_tools(self, catalog):
        if not callable(getattr(catalog, "register", None)):
            raise ValueError("tool catalog required")
        with self._lock:
            if self._registered:
                return self
            if self._closed:
                raise McpStdioError("closed")
        self._check_conflicts(catalog)

        clients = {}
        servers = {}
        tools_by_server = {}
        errors = {}
        try:
            entries = self._store.list_servers(self._workspace)
            for server in entries:
                name = server.get("name")
                if (not server.get("enabled") or not server.get("canEnable")
                        or server.get("transport") != "stdio"):
                    continue
                mode = server.get("botAccessMode", "all")
                if mode == "none":
                    continue
                if mode == "selected":
                    allowed = set(server.get("botIds") or [])
                    if not (allowed & self._bot_ids):
                        continue
                if len(clients) >= MAX_MCP_SERVERS:
                    raise McpStdioError("too_many_servers")
                client = self._new_client(server)
                try:
                    client.start()
                    discovered = client.list_tools()
                except Exception:
                    try:
                        client.close()
                    except Exception:
                        pass
                    errors[name] = "discovery_failed"
                    raise McpStdioError("discovery_failed") from None
                if len(discovered) > MAX_MCP_TOOLS_PER_SERVER:
                    discovered = discovered[:MAX_MCP_TOOLS_PER_SERVER]
                clients[name] = client
                servers[name] = dict(server)
                tools_by_server[name] = self._sanitize_value(
                    discovered, self._active_secret_values(servers))
            self._check_conflicts(catalog)
            catalog.register(
                TOOL_CALL,
                description=(
                    "Call a discovered tool on a registered local stdio MCP "
                    "server. Always requires human approval; arguments must "
                    "be a JSON object matching the discovered tool schema."
                ),
                parameters=MCP_CALL_PARAMETERS,
                handler=self._handle_call,
                requires_approval=True,
                precheck=self._precheck_call,
            )
            catalog.register(
                TOOL_LIST,
                description=(
                    "List discovered tools (name, description, inputSchema) "
                    "from registered local stdio MCP servers. Read-only; "
                    "optional server filter, no host paths or credentials."
                ),
                parameters=MCP_LIST_TOOLS_PARAMETERS,
                handler=self._handle_list,
                requires_approval=False,
                precheck=self._precheck_list,
            )
        except Exception:
            for client in clients.values():
                try:
                    client.close()
                except Exception:
                    pass
            with self._lock:
                self._errors = errors
            raise
        with self._lock:
            self._clients = clients
            self._servers = servers
            self._tools = tools_by_server
            self._errors = errors
            self._registered = True
        return self

    # -- redaction and bounded results ------------------------------------

    def _active_secret_values(self, servers=None):
        values = set()
        source = self._servers if servers is None else servers
        for server in source.values():
            env = server.get("env") or {}
            if type(env) is not dict:
                continue
            for value in env.values():
                if type(value) is not str:
                    continue
                if _ENV_REF_RE.fullmatch(value):
                    resolved = os.environ.get(value[4:])
                    if type(resolved) is str and len(resolved) >= 4:
                        values.add(resolved)
                elif len(value) >= 4:
                    values.add(value)
        return tuple(sorted(values, key=len, reverse=True))

    def _sanitize_value(self, value, secrets=(), *, string_limit=None):
        limit = self._max_string_chars if string_limit is None else string_limit
        if type(value) is str:
            safe = redact_secrets(value, extra_secrets=secrets)
            for secret in secrets:
                if secret:
                    safe = safe.replace(secret, "[REDACTED]")
            if len(safe) > limit:
                safe = safe[:limit]
            return safe
        if isinstance(value, list):
            return [self._sanitize_value(item, secrets, string_limit=limit)
                    for item in value]
        if isinstance(value, tuple):
            return [self._sanitize_value(item, secrets, string_limit=limit)
                    for item in value]
        if isinstance(value, dict):
            out = {}
            for key, item in value.items():
                safe_key = self._sanitize_value(
                    str(key), secrets, string_limit=min(256, limit))
                out[safe_key] = self._sanitize_value(
                    item, secrets, string_limit=limit)
            return out
        return value

    def _limit_result(self, result):
        serialized = json.dumps(result, ensure_ascii=False, allow_nan=False)
        if len(serialized) <= self._max_result_chars:
            return result
        base = {
            "ok": bool(result.get("ok")) if isinstance(result, dict) else True,
            "truncated": True,
            "totalChars": len(serialized),
            "preview": "",
        }
        if base["ok"] is False:
            base["code"] = "truncated"
            base["error"] = "truncated"
        preview = serialized
        while True:
            base["preview"] = preview
            encoded = json.dumps(base, ensure_ascii=False, allow_nan=False)
            if len(encoded) <= self._max_result_chars or not preview:
                return base
            excess = len(encoded) - self._max_result_chars
            preview = preview[:max(0, len(preview) - max(1, excess))]

    def _finalize(self, result, secrets=()):
        safe = self._sanitize_value(result, secrets)
        return self._limit_result(safe)

    @staticmethod
    def _error(code):
        if type(code) is not str or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", code):
            code = "internal_error"
        code = redact_secrets(code)[:64]
        return {"ok": False, "code": code, "error": code}

    # -- validation and access --------------------------------------------

    def _validate_list_args(self, args):
        if type(args) is not dict or set(args) - {"server"}:
            raise McpRejected("invalid_request")
        server = args.get("server")
        if server is None:
            return None
        if (type(server) is not str or not server.strip()
                or len(server) > 32
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in server)):
            raise McpRejected("invalid_request")
        return server

    def _validate_call_args(self, args):
        if type(args) is not dict or set(args) - {"server", "tool", "arguments"}:
            raise McpRejected("invalid_request")
        server = args.get("server")
        tool = args.get("tool")
        arguments = args.get("arguments", {})
        if (type(server) is not str or not re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", server)
                or type(tool) is not str or not tool.strip()
                or len(tool) > 128
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in tool)
                or type(arguments) is not dict):
            raise McpRejected("invalid_request")
        try:
            json.dumps(arguments, ensure_ascii=False, allow_nan=False)
        except Exception:
            raise McpRejected("invalid_request") from None
        return server, tool, arguments

    def _check_access(self, server_name=None):
        ctx = current_tool_context()
        if type(ctx) is not dict or ctx.get("workspace") != self._workspace:
            raise McpAccessDenied("mcp access denied")
        bot = ctx.get("bot_id")
        if type(bot) is not str or bot not in self._bot_ids:
            raise McpAccessDenied("mcp access denied")
        if server_name is not None:
            with self._lock:
                server = self._servers.get(server_name)
            if server is not None:
                mode = server.get("botAccessMode", "all")
                if mode == "none":
                    raise McpAccessDenied("mcp access denied")
                if mode == "selected" and bot not in set(server.get("botIds") or []):
                    raise McpAccessDenied("mcp access denied")

    def _precheck_list(self, args):
        wanted = self._validate_list_args(args)
        self._check_access()
        if wanted is not None:
            with self._lock:
                if wanted not in self._servers:
                    raise McpRejected("unknown_server")

    def _precheck_call(self, args):
        server, tool, _arguments = self._validate_call_args(args)
        self._check_access(server)
        with self._lock:
            if server not in self._servers:
                raise McpRejected("unknown_server")
            tools = self._tools.get(server, [])
        if not any(item.get("name") == tool for item in tools):
            raise McpRejected("unknown_tool")

    # -- handlers ----------------------------------------------------------

    def _handle_list(self, args):
        try:
            if self._closed:
                return self._error("closed")
            wanted = self._validate_list_args(args)
            self._check_access(wanted)
            with self._lock:
                if wanted is not None and wanted not in self._servers:
                    return self._error("unknown_server")
                names = [wanted] if wanted is not None else list(self._servers)
                servers = []
                for name in names:
                    servers.append({
                        "name": name,
                        "tools": list(self._tools.get(name, [])),
                    })
            secrets = self._active_secret_values()
            return self._finalize({"ok": True, "servers": servers}, secrets)
        except McpRejected:
            return self._error("invalid_request")
        except McpAccessDenied:
            return self._error("access_denied")
        except McpStdioError as exc:
            return self._error(exc.code)
        except Exception:
            return self._error("internal_error")

    def _handle_call(self, args):
        try:
            if self._closed:
                return self._error("closed")
            server_name, tool_name, arguments = self._validate_call_args(args)
            self._check_access(server_name)
            with self._lock:
                client = self._clients.get(server_name)
                server = self._servers.get(server_name)
                tools = self._tools.get(server_name, [])
            if client is None or server is None:
                return self._error("unknown_server")
            if not any(item.get("name") == tool_name for item in tools):
                return self._error("unknown_tool")
            result = client.call_tool(tool_name, arguments, timeout=self._timeout)
            if type(result) is dict and result.get("isError") is True:
                return self._error("tool_error")
            secrets = self._active_secret_values()
            return self._finalize({
                "ok": True,
                "server": server_name,
                "tool": tool_name,
                "result": result,
            }, secrets)
        except McpRejected:
            return self._error("invalid_request")
        except McpAccessDenied:
            return self._error("access_denied")
        except McpRpcError:
            return self._error("rpc_error")
        except McpStartError as exc:
            code = exc.code if type(exc.code) is str else "server_start_failed"
            if code not in ("env_unavailable", "server_start_failed"):
                code = "server_start_failed"
            return self._error(code)
        except McpCrashedError as exc:
            code = exc.code if exc.code in ("closed", "server_crashed") else "server_crashed"
            return self._error(code)
        except McpStdioError as exc:
            allowed = {
                "server_timeout", "server_crashed", "server_start_failed",
                "closed", "invalid_response", "response_too_large",
                "invalid_tool_list", "invalid_tool_result", "env_unavailable",
            }
            return self._error(exc.code if exc.code in allowed else "internal_error")
        except Exception:
            return self._error("internal_error")

    def call_tool(self, server, tool, arguments=None):
        return self._handle_call({
            "server": server,
            "tool": tool,
            "arguments": {} if arguments is None else arguments,
        })

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            clients = list(self._clients.values())
            self._clients = {}
        for client in clients:
            try:
                client.close()
            except Exception:
                pass
