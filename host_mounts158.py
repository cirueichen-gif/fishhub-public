"""Step 158 host helpers for mounting V1.1 modules in the standalone host.

Only standard-library and existing FishHub imports are used.  Configuration
normalizers return plain JSON-serialisable dicts and never store credential
values; MCP credentials remain ``env:NAME`` references in the MCP store.
"""
from __future__ import annotations

import hashlib
import math
import os
from pathlib import Path
import stat
import threading

from context_condense154 import ContextCondenser154
from tool_context142 import current_tool_context

_SECRET_MARKERS = (
    "KEY", "TOKEN", "SECRET", "PASSWORD", "PASSWD", "CREDENTIAL", "AUTH",
)
_REPARSE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)


def _bool(value, field):
    if type(value) is not bool:
        raise ValueError("invalid " + field)
    return value


def _int(value, field, minimum, maximum):
    if (type(value) is not int or isinstance(value, bool)
            or not minimum <= value <= maximum):
        raise ValueError("invalid " + field)
    return value


def _float(value, field, minimum, maximum):
    if (type(value) not in (int, float) or isinstance(value, bool)
            or not math.isfinite(float(value))
            or not minimum <= float(value) <= maximum):
        raise ValueError("invalid " + field)
    return float(value)


def _relative_path(value, field):
    if (type(value) is not str or not value.strip() or len(value) > 500
            or "\x00" in value or any(ord(ch) < 32 or ord(ch) == 127
                                      for ch in value)):
        raise ValueError("invalid " + field)
    text = value.strip()
    if text.startswith(("/", "\\")) or ":" in text:
        raise ValueError("invalid " + field)
    parts = [part for part in text.replace("\\", "/").split("/")
             if part not in ("", ".")]
    if not parts or any(part == ".." for part in parts):
        raise ValueError("invalid " + field)
    return "/".join(parts)


def resolve_data_path158(data_dir, value, field="data path"):
    """Resolve a data-dir-relative path without allowing escape or reparse points."""
    relative = _relative_path(value, field)
    base = Path(data_dir).expanduser().resolve()
    current = base
    for part in relative.split("/"):
        current = current / part
        if not os.path.lexists(current):
            continue
        try:
            info = os.lstat(current)
        except OSError:
            raise ValueError("invalid " + field) from None
        if (os.path.islink(current)
                or bool(getattr(info, "st_file_attributes", 0) & _REPARSE)):
            raise ValueError("invalid " + field)
    resolved = current.resolve()
    if resolved != base and base not in resolved.parents:
        raise ValueError("invalid " + field)
    return resolved


def _enabled_dict(raw, keys, name):
    if raw is None or raw is False:
        return None
    if raw is True:
        return {}
    if type(raw) is not dict:
        raise ValueError("invalid " + name + " config")
    if set(raw) - (set(keys) | {"enabled"}):
        raise ValueError("unexpected " + name + " config field")
    enabled = raw.get("enabled", False)
    _bool(enabled, name + " enabled flag")
    if not enabled:
        return None
    return dict(raw)


def normalize_mcp_config158(raw):
    data = _enabled_dict(raw, {
        "store", "timeoutSeconds", "maxResultChars", "maxStringChars",
    }, "mcp")
    if data is None:
        return None
    return {
        "enabled": True,
        "store": _relative_path(data.get("store", "state/mcp_hub76.db"),
                                "mcp store"),
        "timeoutSeconds": _float(
            data.get("timeoutSeconds", 10.0), "mcp timeout", 0.05, 300.0),
        "maxResultChars": _int(
            data.get("maxResultChars", 16000), "mcp result limit",
            256, 200000),
        "maxStringChars": _int(
            data.get("maxStringChars", 4000), "mcp string limit",
            64, 50000),
    }


def normalize_shell_config158(raw):
    data = _enabled_dict(raw, {
        "workspaceDir", "maxOutputChars", "defaultTimeout", "maxTimeout",
    }, "shell")
    if data is None:
        return None
    default_timeout = _float(
        data.get("defaultTimeout", 10.0), "shell default timeout",
        0.05, 60.0)
    max_timeout = _float(
        data.get("maxTimeout", 60.0), "shell max timeout", 0.05, 60.0)
    if default_timeout > max_timeout:
        raise ValueError("shell default timeout exceeds max timeout")
    return {
        "enabled": True,
        "workspaceDir": _relative_path(
            data.get("workspaceDir", "workspace"), "shell workspace directory"),
        "maxOutputChars": _int(
            data.get("maxOutputChars", 4000), "shell max output chars",
            16, 200000),
        "defaultTimeout": default_timeout,
        "maxTimeout": max_timeout,
    }


def normalize_fs_config158(raw):
    data = _enabled_dict(raw, {"workspaceDir"}, "fs")
    if data is None:
        return None
    return {
        "enabled": True,
        "workspaceDir": _relative_path(
            data.get("workspaceDir", "workspace"), "fs workspace directory"),
    }


def normalize_context_condenser_config158(raw):
    data = _enabled_dict(raw, {
        "dbPath", "maxSize", "keepFirst", "keepRecent",
        "maxSummaryChars", "maxMessageChars", "maxTranscriptChars",
    }, "contextCondenser")
    if data is None:
        return None
    return {
        "enabled": True,
        "dbPath": _relative_path(
            data.get("dbPath", "state/context_condenser.db"),
            "condenser database path"),
        "maxSize": _int(data.get("maxSize", 12000), "condenser maxSize",
                        1, 10000000),
        "keepFirst": _int(data.get("keepFirst", 2), "condenser keepFirst",
                          0, 1000),
        "keepRecent": _int(data.get("keepRecent", 2), "condenser keepRecent",
                           0, 1000),
        "maxSummaryChars": _int(
            data.get("maxSummaryChars", 12000), "condenser maxSummaryChars",
            1, 32000),
        "maxMessageChars": _int(
            data.get("maxMessageChars", 32000), "condenser maxMessageChars",
            1, 32000),
        "maxTranscriptChars": _int(
            data.get("maxTranscriptChars", 28000),
            "condenser maxTranscriptChars", 1, 32000),
    }


def config_value158(value, normalizer):
    """Normalise a trusted init/serve override (None/False/True/dict)."""
    return normalizer(value)


def ensure_workspace_dir158(data_dir, relative):
    """Create and return an enabled workspace root strictly under data_dir."""
    root = resolve_data_path158(data_dir, relative, "workspace directory")
    root.mkdir(parents=True, exist_ok=True)
    # Re-check after creation so a component swapped to a reparse point fails.
    root = resolve_data_path158(data_dir, relative, "workspace directory")
    if not root.is_dir():
        raise ValueError("invalid workspace directory")
    return root


class HostContextCondenser158:
    """Route one condenser stream per verified workspace/bot/conversation.

    ``ContextCondenser154`` is intentionally unchanged: each stream gets a real
    instance backed by its own ``stream_key`` in the shared append-only SQLite
    database.  A host owns one runner, while a runner serves many threads and
    rooms; routing on the host-bound tool context keeps those histories
    isolated and lets the runner hook remain the simple single-object call
    required by Step 158.
    """

    def __init__(self, *, db_path, model_fn, stream_prefix="host",
                 keep_first=2, keep_recent=2, max_size=12000,
                 max_summary_chars=12000, max_message_chars=32000,
                 max_transcript_chars=28000):
        if not callable(model_fn):
            raise ValueError("model_fn must be callable")
        if (type(stream_prefix) is not str or not stream_prefix.strip()
                or len(stream_prefix) > 40):
            raise ValueError("invalid stream_prefix")
        self._db_path = db_path
        self._model_fn = model_fn
        self._stream_prefix = stream_prefix.strip()
        self._kwargs = {
            "keep_first": keep_first,
            "keep_recent": keep_recent,
            "max_size": max_size,
            "max_summary_chars": max_summary_chars,
            "max_message_chars": max_message_chars,
            "max_transcript_chars": max_transcript_chars,
        }
        self._lock = threading.RLock()
        self._condensers = {}
        self._closed = False

    @property
    def stream_keys(self):
        with self._lock:
            return tuple(self._condensers.keys())

    @property
    def closed(self):
        return self._closed

    def _current_stream_key(self):
        ctx = current_tool_context() or {}
        workspace = str(ctx.get("workspace") or "default")
        bot = str(ctx.get("bot_id") or "default")
        if ctx.get("channel_kind") == "room":
            conversation = "room:" + str(ctx.get("room_id") or "default")
        elif ctx.get("thread_id") is not None:
            conversation = "thread:" + str(ctx.get("thread_id"))
        else:
            conversation = "default"
        raw = "\x1f".join((self._stream_prefix, workspace, bot, conversation))
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        return self._stream_prefix + ":" + digest

    def prepare_view(self, messages):
        if self._closed:
            return {"ok": False, "code": "closed", "error": "module closed"}
        try:
            key = self._current_stream_key()
            with self._lock:
                if self._closed:
                    return {"ok": False, "code": "closed",
                            "error": "module closed"}
                condenser = self._condensers.get(key)
                if condenser is None:
                    condenser = ContextCondenser154(
                        db_path=self._db_path, model_fn=self._model_fn,
                        stream_key=key, **self._kwargs)
                    self._condensers[key] = condenser
            return condenser.prepare_view(messages)
        except Exception:
            return {"ok": False, "code": "internal_error",
                    "error": "internal_error"}

    def close(self):
        with self._lock:
            self._closed = True
            condensers = list(self._condensers.values())
        for condenser in condensers:
            try:
                condenser.close()
            except Exception:
                pass
        return {"ok": True, "closed": True}
