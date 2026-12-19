"""Step 153: FsMount153 workspace file tools (pure Python standard library).

V1.1 Mount Contract compliant module with ``workspace`` (read-only),
``registered``, ``register_tools(catalog)`` and idempotent ``close()``.

Registered tools (all with complete JSON Schema parameters):

- ``fs_view_file``          read-only line-numbered view with range/char cap
- ``fs_str_replace_editor`` create / str_replace / insert / undo_edit
- ``fs_apply_patch``        multi-file ``*** Begin Patch`` context patch
- ``fs_search_files``       ripgrep ``--json`` when available, os.walk + re fallback

Write tools are registered with ``requires_approval=True`` so the existing
AgentTurnRunner77 system-layer approval gate decides before any handler runs.
Every path is validated relative to one configured workspace root; ``..``,
absolute paths, drive/ADS/device paths and symlink/reparse-point components
are rejected. UTF-8 bytes, BOM and the original newline style are preserved.
All returned strings pass through ``providers29.redact_secrets`` with bounded
length; exceptions never escape tool handlers.
"""
from __future__ import annotations

import base64
import copy
import fnmatch
import json
import os
from pathlib import Path, PurePosixPath, PureWindowsPath
import re
import shutil
import subprocess
import threading

from providers29 import redact_secrets
from tool_context142 import current_tool_context

FILE_TOOLS153 = (
    "fs_view_file", "fs_str_replace_editor", "fs_apply_patch", "fs_search_files")
WRITE_TOOLS153 = ("fs_str_replace_editor", "fs_apply_patch")

_MAX_FILE_BYTES = 2_000_000
_MAX_PATCH_BYTES = 2_000_000
_MAX_VIEW_CHARS = 200_000
_DEFAULT_VIEW_CHARS = 20_000
_DEFAULT_SEARCH_RESULTS = 100
_MAX_SEARCH_RESULTS = 500
_DEFAULT_SEARCH_LINE_CHARS = 240
_MAX_SEARCH_LINE_CHARS = 4_000
_MAX_OUTPUT_STRING = 200_000
_MAX_ERROR_CHARS = 500
_FILE_ATTRIBUTE_REPARSE_POINT = 0x400


def _object_schema(properties, required):
    return {
        "type": "object",
        "properties": properties,
        "required": list(required),
        "additionalProperties": False,
    }


_PATH_SCHEMA = {
    "type": "string", "minLength": 1, "maxLength": 4096,
    "description": "relative path inside the configured workspace root",
}

VIEW_FILE_SCHEMA = _object_schema({
    "path": _PATH_SCHEMA,
    "start_line": {"type": "integer", "minimum": 1,
                   "description": "1-based first line (default 1)"},
    "end_line": {"type": "integer", "minimum": 0,
                 "description": "inclusive last line (default EOF)"},
    "max_chars": {"type": "integer", "minimum": 1, "maximum": _MAX_VIEW_CHARS,
                  "description": "character cap for returned content"},
}, ["path"])

STR_REPLACE_SCHEMA = _object_schema({
    "action": {"type": "string",
               "enum": ["create", "str_replace", "insert", "undo_edit"]},
    "path": _PATH_SCHEMA,
    "file_text": {"type": "string", "maxLength": _MAX_FILE_BYTES},
    "old_str": {"type": "string", "maxLength": _MAX_FILE_BYTES},
    "new_str": {"type": "string", "maxLength": _MAX_FILE_BYTES},
    "insert_line": {"type": "integer", "minimum": 0},
}, ["action", "path"])

APPLY_PATCH_SCHEMA = _object_schema({
    "patch": {"type": "string", "minLength": 1, "maxLength": _MAX_PATCH_BYTES},
}, ["patch"])

SEARCH_FILES_SCHEMA = _object_schema({
    "pattern": {"type": "string", "minLength": 1, "maxLength": 2_000},
    "path": {"type": "string", "minLength": 1, "maxLength": 4096,
             "description": "relative directory or file (default '.')"},
    "glob": {"type": "string", "minLength": 1, "maxLength": 1_000},
    "case_sensitive": {"type": "boolean"},
    "max_results": {"type": "integer", "minimum": 1,
                    "maximum": _MAX_SEARCH_RESULTS},
    "max_line_chars": {"type": "integer", "minimum": 20,
                       "maximum": _MAX_SEARCH_LINE_CHARS},
}, ["pattern"])


class FileAccessDenied(PermissionError):
    """Trusted tool context is missing or belongs to another workspace/bot."""


class FileToolError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = str(code)
        self.message = str(message)


def _err(code, message, **extra):
    message = str(message or code)
    if len(message) > _MAX_ERROR_CHARS:
        message = message[:_MAX_ERROR_CHARS]
    out = {"ok": False, "code": code, "error": message}
    out.update(extra)
    return out


def _is_int(value):
    return type(value) is int


def _validate_args(args, schema):
    """Validate tool args against the small JSON Schema subset we publish."""
    if type(args) is not dict:
        raise FileToolError("invalid_args", "arguments must be an object")
    props = schema["properties"]
    extra = set(args) - set(props)
    if extra:
        raise FileToolError("invalid_args", "unexpected argument")
    for key in schema.get("required", []):
        if key not in args:
            raise FileToolError("invalid_args", f"missing required argument: {key}")
    for key, value in args.items():
        spec = props[key]
        kind = spec.get("type")
        if kind == "string":
            if type(value) is not str:
                raise FileToolError("invalid_args", f"{key} must be a string")
            if len(value) < spec.get("minLength", 0):
                raise FileToolError("invalid_args", f"{key} is too short")
            if "maxLength" in spec and len(value) > spec["maxLength"]:
                raise FileToolError("invalid_args", f"{key} is too long")
            if "enum" in spec and value not in spec["enum"]:
                raise FileToolError("invalid_args", f"invalid {key}")
        elif kind == "integer":
            if not _is_int(value):
                raise FileToolError("invalid_args", f"{key} must be an integer")
            if "minimum" in spec and value < spec["minimum"]:
                raise FileToolError("invalid_args", f"{key} is below minimum")
            if "maximum" in spec and value > spec["maximum"]:
                raise FileToolError("invalid_args", f"{key} is above maximum")
        elif kind == "boolean":
            if type(value) is not bool:
                raise FileToolError("invalid_args", f"{key} must be a boolean")
        else:
            raise FileToolError("invalid_args", f"unsupported schema for {key}")


def _is_reparse_point(path):
    try:
        if path.is_symlink():
            return True
        st = os.lstat(path)
        return bool(
            getattr(st, "st_file_attributes", 0) & _FILE_ATTRIBUTE_REPARSE_POINT)
    except FileNotFoundError:
        return False
    except OSError:
        return True


def _normalize_newlines(text):
    return text.replace("\r\n", "\n").replace("\r", "\n")


def _detect_eol(text):
    if "\r\n" in text:
        return "\r\n"
    if "\r" in text and "\n" not in text:
        return "\r"
    return "\n"


def _decode_text(raw, *, rel):
    if len(raw) > _MAX_FILE_BYTES:
        raise FileToolError("file_too_large", f"file too large: {rel}")
    if b"\x00" in raw:
        raise FileToolError("binary_file", f"binary file is not editable: {rel}")
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        raise FileToolError("binary_file", f"binary file is not valid UTF-8: {rel}") from None


def _encode_text(text):
    return text.encode("utf-8")


def _find_rg():
    return shutil.which("rg")


def _parse_rg_json(raw_text, *, limit, max_line_chars, root):
    """Parse ``rg --json`` NDJSON into bounded match rows."""
    matches = []
    truncated = False
    for line in raw_text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if type(event) is not dict or event.get("type") != "match":
            continue
        data = event.get("data")
        if type(data) is not dict:
            continue
        if len(matches) >= limit:
            truncated = True
            break
        path_obj = data.get("path")
        path_text = None
        if type(path_obj) is dict:
            path_text = path_obj.get("text")
            if type(path_text) is not str and path_obj.get("bytes") is not None:
                try:
                    import base64
                    path_text = base64.b64decode(path_obj["bytes"]).decode("utf-8")
                except Exception:
                    path_text = None
        line_no = data.get("line_number")
        lines_obj = data.get("lines")
        line_text = lines_obj.get("text") if type(lines_obj) is dict else None
        if type(path_text) is not str or not _is_int(line_no) or type(line_text) is not str:
            continue
        p = Path(path_text)
        if p.is_absolute():
            try:
                rel = p.resolve().relative_to(root).as_posix()
            except Exception:
                rel = p.as_posix()
        else:
            rel = PurePosixPath(str(path_text).replace("\\", "/")).as_posix()
        clean = line_text.rstrip("\r\n")
        if len(clean) > max_line_chars:
            clean = clean[:max_line_chars]
        matches.append({"path": rel, "line": line_no, "text": clean})
    return matches, truncated


def _fallback_search(target, *, root, regex, glob, max_results, max_line_chars):
    matches = []
    truncated = False

    def _match_file(file_path, rel_posix):
        nonlocal matches, truncated
        if glob and not fnmatch.fnmatch(rel_posix, glob):
            return False
        try:
            if file_path.stat().st_size > _MAX_FILE_BYTES:
                return False
            raw = file_path.read_bytes()
        except OSError:
            return False
        if b"\x00" in raw:
            return False
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            return False
        for idx, line in enumerate(_normalize_newlines(text).split("\n"), 1):
            if not regex.search(line):
                continue
            if len(matches) >= max_results:
                truncated = True
                return True
            shown = line[:max_line_chars]
            matches.append({"path": rel_posix, "line": idx, "text": shown})
        return False

    if target.is_file():
        try:
            rel = target.relative_to(root).as_posix()
        except ValueError:
            return matches, truncated
        try:
            if _is_reparse_point(target):
                return matches, truncated
        except OSError:
            return matches, truncated
        _match_file(target, rel)
        return matches, truncated
    if not target.is_dir():
        return matches, truncated
    for current, dirnames, filenames in os.walk(target, followlinks=False):
        current_path = Path(current)
        kept = []
        for d in sorted(dirnames):
            dp = current_path / d
            if d in (".git", "__pycache__"):
                continue
            if _is_reparse_point(dp):
                continue
            kept.append(d)
        dirnames[:] = kept
        for name in sorted(filenames):
            fp = current_path / name
            if _is_reparse_point(fp):
                continue
            try:
                rel = fp.relative_to(root).as_posix()
            except ValueError:
                continue
            if _match_file(fp, rel):
                return matches, truncated
    return matches, truncated


class FsMount153:
    """V1.1 mount binding fs_ tools to one workspace root and trusted context."""

    def __init__(self, *, workspace, root, bot_ids=None, rg_path=None):
        if type(workspace) is not str or not workspace.strip():
            raise ValueError("invalid workspace")
        self._workspace = workspace
        try:
            root_path = Path(root).expanduser().resolve()
        except Exception:
            raise ValueError("invalid file workspace root") from None
        if not root_path.is_dir():
            raise ValueError("file workspace root must be an existing directory")
        self.root = root_path
        bots = None
        if bot_ids is not None:
            if type(bot_ids) not in (list, tuple, set, frozenset) or not bot_ids:
                raise ValueError("invalid bot_ids")
            bots = frozenset(str(b) for b in bot_ids if type(b) is str and b.strip())
            if not bots:
                raise ValueError("invalid bot_ids")
        self._bot_ids = bots
        self._rg_path = rg_path
        self._lock = threading.RLock()
        self._undo = {}
        self.registered = False
        self._closed = False

    @property
    def workspace(self):
        return self._workspace

    def close(self):
        """Release in-memory state; safe to call more than once."""
        with self._lock:
            self._closed = True
            self._undo.clear()
        return None

    def _guard(self, fn, args):
        if self._closed:
            return self._sanitize_result(_err("closed", "mount is closed"))
        try:
            result = fn(args)
        except FileAccessDenied as exc:
            result = _err("access_denied", str(exc))
        except FileToolError as exc:
            result = _err(exc.code, exc.message)
        except Exception:
            result = _err("internal_error", "internal_error")
        try:
            return self._sanitize_result(result)
        except Exception:
            return _err("internal_error", "internal_error")

    def _sanitize_result(self, value):
        if type(value) is dict:
            return {k: self._sanitize_result(v) for k, v in value.items()}
        if type(value) in (list, tuple):
            return [self._sanitize_result(v) for v in value]
        if type(value) is str:
            text = redact_secrets(value)
            if len(text) > _MAX_OUTPUT_STRING:
                text = text[:_MAX_OUTPUT_STRING]
            return text
        return value

    # -- context / paths ---------------------------------------------------

    def _check_context(self):
        ctx = current_tool_context()
        if type(ctx) is not dict:
            raise FileAccessDenied("file tool access denied")
        if ctx.get("workspace") != self.workspace:
            raise FileAccessDenied("file tool access denied")
        if self._bot_ids is not None:
            bot = ctx.get("bot_id")
            if type(bot) is not str or bot not in self._bot_ids:
                raise FileAccessDenied("file tool access denied")

    def _resolve(self, raw_path, *, allow_root=False):
        if type(raw_path) is not str or not raw_path or "\x00" in raw_path:
            raise FileToolError("invalid_path", "path must be a non-empty relative string")
        if len(raw_path) > 4096:
            raise FileToolError("invalid_path", "path is too long")
        if ":" in raw_path:
            raise FileToolError("invalid_path", "absolute, drive and stream paths are not allowed")
        if (raw_path.startswith(("/", "\\"))
                or Path(raw_path).is_absolute()
                or PurePosixPath(raw_path).is_absolute()
                or PureWindowsPath(raw_path).is_absolute()
                or PureWindowsPath(raw_path).drive
                or PureWindowsPath(raw_path).anchor):
            raise FileToolError("invalid_path", "absolute paths are not allowed")
        parts = [p for p in re.split(r"[\\/]+", raw_path) if p not in ("", ".")]
        if any(p == ".." for p in parts):
            raise FileToolError("invalid_path", "path traversal ('..') is not allowed")
        if any(p.strip() != p or p in (".", "..") for p in parts):
            raise FileToolError("invalid_path", "invalid path component")
        if not parts and not allow_root:
            raise FileToolError("invalid_path", "file path required")
        cur = self.root
        for part in parts:
            cur = cur / part
            if os.path.lexists(cur) and _is_reparse_point(cur):
                raise FileToolError("invalid_path", "symlink or reparse points are not allowed")
        try:
            resolved = cur.resolve(strict=False)
        except Exception:
            raise FileToolError("invalid_path", "invalid path") from None
        if resolved != self.root and self.root not in resolved.parents:
            raise FileToolError("invalid_path", "path escapes workspace root")
        rel = "." if resolved == self.root else resolved.relative_to(self.root).as_posix()
        return resolved, rel

    @staticmethod
    def _undo_key(path):
        return os.path.normcase(str(path))

    def _read_existing(self, path, rel):
        if not path.exists():
            raise FileToolError("not_found", f"file not found: {rel}")
        if not path.is_file():
            raise FileToolError("not_file", f"not a regular file: {rel}")
        if _is_reparse_point(path):
            raise FileToolError("invalid_path", "symlink or reparse points are not allowed")
        try:
            raw = path.read_bytes()
        except OSError:
            raise FileToolError("io_error", f"cannot read file: {rel}") from None
        text = _decode_text(raw, rel=rel)
        return raw, text

    def _write_bytes(self, path, data):
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        except OSError:
            raise FileToolError("io_error", "cannot write file") from None

    def _commit_snapshot(self, path, old_raw, new_raw):
        if new_raw is None:
            try:
                path.unlink()
            except FileNotFoundError:
                pass
            except OSError:
                raise FileToolError("io_error", "cannot delete file") from None
        else:
            self._write_bytes(path, new_raw)
        key = self._undo_key(path)
        self._undo.setdefault(key, []).append(old_raw)

    @staticmethod
    def _validate_str_replace_args(args):
        _validate_args(args, STR_REPLACE_SCHEMA)
        action = args["action"]
        allowed = {
            "create": {"action", "path", "file_text"},
            "str_replace": {"action", "path", "old_str", "new_str"},
            "insert": {"action", "path", "insert_line", "new_str"},
            "undo_edit": {"action", "path"},
        }[action]
        if set(args) - allowed:
            raise FileToolError("invalid_args", "invalid str_replace_editor arguments")
        if action == "create":
            if type(args.get("file_text")) is not str:
                raise FileToolError("invalid_args", "file_text must be a string")
        elif action == "str_replace":
            if (type(args.get("old_str")) is not str or args["old_str"] == ""
                    or type(args.get("new_str")) is not str):
                raise FileToolError(
                    "invalid_args", "old_str must be non-empty and new_str a string")
        elif action == "insert":
            if (not _is_int(args.get("insert_line")) or args["insert_line"] < 0
                    or type(args.get("new_str")) is not str):
                raise FileToolError(
                    "invalid_args", "insert_line must be >= 0 and new_str a string")

    # -- tool handlers -----------------------------------------------------

    def view_file(self, args):
        return self._guard(self._view_file_raw, args)

    def str_replace_editor(self, args):
        return self._guard(self._str_replace_editor_raw, args)

    def apply_patch(self, args):
        return self._guard(self._apply_patch_raw, args)

    def search_files(self, args):
        return self._guard(self._search_files_raw, args)

    def _view_file_raw(self, args):
        try:
            self._check_context()
            _validate_args(args, VIEW_FILE_SCHEMA)
            path, rel = self._resolve(args["path"])
            raw, text = self._read_existing(path, rel)
            norm = _normalize_newlines(text)
            lines = norm.splitlines()
            total = len(lines)
            start = args.get("start_line", 1)
            end = args.get("end_line", total if total else 0)
            max_chars = args.get("max_chars", _DEFAULT_VIEW_CHARS)
            if not _is_int(start) or start < 1:
                raise FileToolError("invalid_args", "start_line must be an integer >= 1")
            if not _is_int(end) or end < 0:
                raise FileToolError("invalid_args", "end_line must be an integer >= 0")
            if total and end < start:
                raise FileToolError("invalid_args", "end_line must be >= start_line")
            if not _is_int(max_chars) or not 1 <= max_chars <= _MAX_VIEW_CHARS:
                raise FileToolError("invalid_args", f"max_chars must be 1..{_MAX_VIEW_CHARS}")
            if total == 0:
                return {"ok": True, "path": rel, "start_line": start, "end_line": 0,
                        "total_lines": 0, "truncated": False, "next_start_line": 1,
                        "content": "", "chars": 0}
            if start > total:
                return {"ok": True, "path": rel, "start_line": start, "end_line": total,
                        "total_lines": total, "truncated": False,
                        "next_start_line": start, "content": "", "chars": 0}
            end_clamped = min(end, total)
            parts = []
            used = 0
            char_cut = False
            last_line = start - 1
            next_line = start
            for i in range(start, end_clamped + 1):
                rendered = f"{i:5d}: {lines[i - 1]}"
                sep = 1 if parts else 0
                remain = max_chars - used - sep
                if remain <= 0:
                    char_cut = True
                    next_line = i
                    break
                if len(rendered) > remain:
                    parts.append(rendered[:remain])
                    used += sep + remain
                    char_cut = True
                    last_line = i
                    next_line = i
                    break
                parts.append(rendered)
                used += sep + len(rendered)
                last_line = i
                next_line = i + 1
            content = "\n".join(parts)
            truncated = char_cut or end_clamped < total
            return {
                "ok": True,
                "path": rel,
                "start_line": start,
                "end_line": last_line,
                "total_lines": total,
                "truncated": truncated,
                "next_start_line": next_line,
                "content": content,
                "chars": len(content),
            }
        except FileAccessDenied as exc:
            return _err("access_denied", str(exc))
        except FileToolError as exc:
            return _err(exc.code, exc.message)

    def _str_replace_editor_raw(self, args):
        try:
            self._check_context()
            self._validate_str_replace_args(args)
            action = args["action"]
            path, rel = self._resolve(args["path"])
            with self._lock:
                if action == "create":
                    file_text = args.get("file_text")
                    if type(file_text) is not str:
                        raise FileToolError("invalid_args", "file_text must be a string")
                    if "\x00" in file_text:
                        raise FileToolError("binary_file", "binary content is not allowed in create")
                    if os.path.lexists(path):
                        raise FileToolError("file_exists", f"file already exists: {rel}")
                    data = _encode_text(file_text)
                    if len(data) > _MAX_FILE_BYTES:
                        raise FileToolError("file_too_large", f"file too large: {rel}")
                    self._write_bytes(path, data)
                    self._undo.setdefault(self._undo_key(path), []).append(None)
                    return {"ok": True, "action": action, "path": rel,
                            "bytes": len(data), "undo_depth": len(self._undo[self._undo_key(path)])}

                if action == "str_replace":
                    old_str = args.get("old_str")
                    new_str = args.get("new_str")
                    if type(old_str) is not str or old_str == "" or type(new_str) is not str:
                        raise FileToolError("invalid_args", "old_str must be non-empty and new_str a string")
                    raw, text = self._read_existing(path, rel)
                    eol = _detect_eol(text)
                    norm = _normalize_newlines(text)
                    old_norm = _normalize_newlines(old_str)
                    new_norm = _normalize_newlines(new_str)
                    count = norm.count(old_norm)
                    if count != 1:
                        code = "str_replace_no_match" if count == 0 else "str_replace_multiple_matches"
                        msg = (f"old_str matched 0 times in {rel}; exactly 1 match required"
                               if count == 0 else
                               f"old_str matched {count} times in {rel}; exactly 1 match required")
                        raise FileToolError(code, msg)
                    updated = norm.replace(old_norm, new_norm, 1)
                    new_raw = _encode_text(updated.replace("\n", eol))
                    self._commit_snapshot(path, raw, new_raw)
                    return {"ok": True, "action": action, "path": rel,
                            "matches": 1, "bytes": len(new_raw),
                            "undo_depth": len(self._undo[self._undo_key(path)])}

                if action == "insert":
                    insert_line = args.get("insert_line")
                    new_str = args.get("new_str")
                    if not _is_int(insert_line) or insert_line < 0 or type(new_str) is not str:
                        raise FileToolError("invalid_args", "insert_line must be >= 0 and new_str a string")
                    if "\x00" in new_str:
                        raise FileToolError("binary_file", "binary content is not allowed in insert")
                    raw, text = self._read_existing(path, rel)
                    eol = _detect_eol(text)
                    norm = _normalize_newlines(text)
                    lines = norm.split("\n")
                    if insert_line > len(lines):
                        raise FileToolError("invalid_args", f"insert_line out of range: 0..{len(lines)}")
                    ins = _normalize_newlines(new_str)
                    if ins.endswith("\n"):
                        ins = ins[:-1]
                    ins_lines = ins.split("\n")
                    lines[insert_line:insert_line] = ins_lines
                    updated = "\n".join(lines)
                    new_raw = _encode_text(updated.replace("\n", eol))
                    if len(new_raw) > _MAX_FILE_BYTES:
                        raise FileToolError("file_too_large", f"file too large: {rel}")
                    self._commit_snapshot(path, raw, new_raw)
                    return {"ok": True, "action": action, "path": rel,
                            "insert_line": insert_line, "bytes": len(new_raw),
                            "undo_depth": len(self._undo[self._undo_key(path)])}

                # undo_edit
                key = self._undo_key(path)
                stack = self._undo.get(key) or []
                if not stack:
                    raise FileToolError("nothing_to_undo", f"no edit history for: {rel}")
                snapshot = stack.pop()
                if snapshot is None:
                    try:
                        path.unlink()
                    except FileNotFoundError:
                        pass
                    except OSError:
                        stack.append(snapshot)
                        raise FileToolError("io_error", "cannot undo file creation") from None
                    restored = "deleted_created_file"
                else:
                    self._write_bytes(path, snapshot)
                    restored = "restored_previous_content"
                if not stack:
                    self._undo.pop(key, None)
                return {"ok": True, "action": action, "path": rel,
                        "restored": restored,
                        "undo_depth": len(self._undo.get(key, []))}
        except FileAccessDenied as exc:
            return _err("access_denied", str(exc))
        except FileToolError as exc:
            return _err(exc.code, exc.message)

    def _apply_patch_raw(self, args):
        try:
            self._check_context()
            _validate_args(args, APPLY_PATCH_SCHEMA)
            patch = args["patch"]
            if len(patch) > _MAX_PATCH_BYTES:
                raise FileToolError("invalid_args", "patch is too large")
            with self._lock:
                ops = self._parse_patch(patch)
                staged = []
                seen = set()
                for op in ops:
                    path, rel = self._resolve(op["path"])
                    if rel in seen:
                        raise FileToolError("invalid_patch", f"duplicate file operation: {rel}")
                    seen.add(rel)
                    if op["kind"] == "add":
                        if os.path.lexists(path):
                            raise FileToolError("file_exists", f"file already exists: {rel}")
                        if "\x00" in op["text"]:
                            raise FileToolError("binary_file", f"binary content not allowed: {rel}")
                        data = _encode_text(op["text"])
                        if len(data) > _MAX_FILE_BYTES:
                            raise FileToolError("file_too_large", f"file too large: {rel}")
                        staged.append({"kind": "add", "path": path, "rel": rel,
                                       "old_raw": None, "new_raw": data})
                    elif op["kind"] == "delete":
                        raw, _text = self._read_existing(path, rel)
                        staged.append({"kind": "delete", "path": path, "rel": rel,
                                       "old_raw": raw, "new_raw": None})
                    else:
                        raw, text = self._read_existing(path, rel)
                        eol = _detect_eol(text)
                        norm = _normalize_newlines(text)
                        lines = norm.split("\n")
                        for hunk_no, hunk in enumerate(op["hunks"], 1):
                            old = hunk["old"]
                            new = hunk["new"]
                            if not old:
                                raise FileToolError(
                                    "patch_context_mismatch",
                                    f"{rel}: hunk {hunk_no} has no context or removal lines")
                            start_idx = 0
                            anchor = hunk.get("anchor") or ""
                            if anchor:
                                hits = [j for j, ln in enumerate(lines) if anchor in ln]
                                if not hits:
                                    raise FileToolError(
                                        "patch_context_mismatch",
                                        f"{rel}: hunk {hunk_no} anchor not found: {anchor}")
                                if len(hits) > 1:
                                    raise FileToolError(
                                        "patch_context_ambiguous",
                                        f"{rel}: hunk {hunk_no} anchor matched {len(hits)} times")
                                start_idx = hits[0]
                            positions = []
                            if len(old) <= len(lines):
                                for p in range(start_idx, len(lines) - len(old) + 1):
                                    if lines[p:p + len(old)] == old:
                                        positions.append(p)
                            if hunk.get("eof"):
                                effective_end = len(lines) - 1 if lines and lines[-1] == "" else len(lines)
                                positions = [p for p in positions if p + len(old) == effective_end]
                            if not positions:
                                raise FileToolError(
                                    "patch_context_mismatch",
                                    f"{rel}: hunk {hunk_no} context did not match")
                            if len(positions) > 1:
                                raise FileToolError(
                                    "patch_context_ambiguous",
                                    f"{rel}: hunk {hunk_no} context matched {len(positions)} times")
                            p = positions[0]
                            lines[p:p + len(old)] = new
                        updated = "\n".join(lines)
                        new_raw = _encode_text(updated.replace("\n", eol))
                        if len(new_raw) > _MAX_FILE_BYTES:
                            raise FileToolError("file_too_large", f"file too large: {rel}")
                        staged.append({"kind": "update", "path": path, "rel": rel,
                                       "old_raw": raw, "new_raw": new_raw})
                # Every path and hunk was validated; only now perform writes.
                applied = []
                for item in staged:
                    self._commit_snapshot(item["path"], item["old_raw"], item["new_raw"])
                    applied.append({"action": item["kind"], "path": item["rel"]})
                return {"ok": True, "applied": applied, "count": len(applied)}
        except FileAccessDenied as exc:
            return _err("access_denied", str(exc))
        except FileToolError as exc:
            return _err(exc.code, exc.message)

    @staticmethod
    def _parse_patch(patch):
        text = _normalize_newlines(patch)
        if "\x00" in text:
            raise FileToolError("binary_file", "patch contains NUL")
        lines = text.split("\n")
        i = 0
        n = len(lines)
        while i < n and lines[i] == "":
            i += 1
        if i >= n or lines[i] != "*** Begin Patch":
            raise FileToolError("invalid_patch", "patch must start with *** Begin Patch")
        i += 1
        ops = []
        ended = False
        headers = ("*** Add File:", "*** Update File:", "*** Delete File:")

        def is_boundary(s):
            return s == "*** End Patch" or any(s.startswith(h + " ") for h in headers)

        while i < n:
            line = lines[i]
            if line == "":
                i += 1
                continue
            if line == "*** End Patch":
                ended = True
                i += 1
                break
            if line.startswith("*** Add File: "):
                raw_path = line[len("*** Add File: "):].strip()
                if not raw_path:
                    raise FileToolError("invalid_patch", "Add File missing path")
                i += 1
                body = []
                while i < n and not is_boundary(lines[i]):
                    ln = lines[i]
                    if ln.startswith("*** "):
                        raise FileToolError("invalid_patch", f"unexpected patch line: {ln[:40]}")
                    if not ln.startswith("+"):
                        raise FileToolError("invalid_patch", "Add File lines must start with '+'")
                    body.append(ln[1:])
                    i += 1
                content = "\n".join(body) + ("\n" if body else "")
                ops.append({"kind": "add", "path": raw_path, "text": content})
            elif line.startswith("*** Delete File: "):
                raw_path = line[len("*** Delete File: "):].strip()
                if not raw_path:
                    raise FileToolError("invalid_patch", "Delete File missing path")
                i += 1
                if i < n and not is_boundary(lines[i]):
                    raise FileToolError("invalid_patch", "Delete File takes no body")
                ops.append({"kind": "delete", "path": raw_path})
            elif line.startswith("*** Update File: "):
                raw_path = line[len("*** Update File: "):].strip()
                if not raw_path:
                    raise FileToolError("invalid_patch", "Update File missing path")
                i += 1
                body = []
                while i < n and not is_boundary(lines[i]):
                    if lines[i].startswith("*** Move to:"):
                        raise FileToolError("invalid_patch", "Move to is not supported")
                    body.append(lines[i])
                    i += 1
                hunks = []
                cur = None

                def finish():
                    nonlocal cur
                    if cur is not None:
                        if not cur["old"] and not cur["new"]:
                            raise FileToolError("invalid_patch", "empty update hunk")
                        hunks.append(cur)
                        cur = None

                for ln in body:
                    if ln.startswith("@@"):
                        finish()
                        cur = {"anchor": ln[2:].strip(), "old": [], "new": [],
                               "eof": False}
                        continue
                    if cur is None:
                        cur = {"anchor": "", "old": [], "new": [], "eof": False}
                    if ln == "*** End of File":
                        cur["eof"] = True
                        continue
                    if ln == "":
                        cur["old"].append("")
                        cur["new"].append("")
                    elif ln.startswith(" "):
                        c = ln[1:]
                        cur["old"].append(c)
                        cur["new"].append(c)
                    elif ln.startswith("-"):
                        cur["old"].append(ln[1:])
                    elif ln.startswith("+"):
                        cur["new"].append(ln[1:])
                    else:
                        raise FileToolError("invalid_patch", f"invalid hunk line: {ln[:40]}")
                finish()
                if not hunks:
                    raise FileToolError("invalid_patch", f"Update File has no hunks: {raw_path}")
                ops.append({"kind": "update", "path": raw_path, "hunks": hunks})
            else:
                raise FileToolError("invalid_patch", f"unexpected patch line: {line[:40]}")
        if not ended:
            raise FileToolError("invalid_patch", "patch must end with *** End Patch")
        for rest in lines[i:]:
            if rest != "":
                raise FileToolError("invalid_patch", "content after *** End Patch")
        if not ops:
            raise FileToolError("invalid_patch", "patch has no file operations")
        return ops

    def _search_files_raw(self, args):
        try:
            self._check_context()
            _validate_args(args, SEARCH_FILES_SCHEMA)
            pattern = args["pattern"]
            if type(pattern) is not str or not pattern or len(pattern) > 2_000:
                raise FileToolError("invalid_args", "pattern must be a non-empty string")
            case_sensitive = args.get("case_sensitive", True)
            if type(case_sensitive) is not bool:
                raise FileToolError("invalid_args", "case_sensitive must be boolean")
            glob = args.get("glob")
            if glob is not None and (type(glob) is not str or not glob):
                raise FileToolError("invalid_args", "glob must be a non-empty string")
            max_results = args.get("max_results", _DEFAULT_SEARCH_RESULTS)
            if not _is_int(max_results) or not 1 <= max_results <= _MAX_SEARCH_RESULTS:
                raise FileToolError("invalid_args", f"max_results must be 1..{_MAX_SEARCH_RESULTS}")
            max_line_chars = args.get("max_line_chars", _DEFAULT_SEARCH_LINE_CHARS)
            if not _is_int(max_line_chars) or not 20 <= max_line_chars <= _MAX_SEARCH_LINE_CHARS:
                raise FileToolError(
                    "invalid_args", f"max_line_chars must be 20..{_MAX_SEARCH_LINE_CHARS}")
            flags = 0 if case_sensitive else re.IGNORECASE
            try:
                regex = re.compile(pattern, flags)
            except re.error:
                raise FileToolError("invalid_regex", "invalid regular expression") from None
            rel_arg = args.get("path", ".")
            if type(rel_arg) is not str or rel_arg == "":
                raise FileToolError("invalid_args", "path must be a non-empty string")
            target, target_rel = self._resolve(rel_arg, allow_root=True)
            if os.path.lexists(target) and _is_reparse_point(target):
                raise FileToolError("invalid_path", "symlink or reparse points are not allowed")
            if not target.exists():
                raise FileToolError("not_found", f"search path not found: {target_rel}")
            if not (target.is_file() or target.is_dir()):
                raise FileToolError("invalid_path", f"not a file or directory: {target_rel}")
            rg_bin = self._rg_path if self._rg_path is not None else _find_rg()
            if rg_bin:
                cmd = [rg_bin, "--json", "--no-config", "--color", "never",
                       "--line-number", "--no-heading"]
                if not case_sensitive:
                    cmd.append("-i")
                if glob:
                    cmd.extend(["--glob", glob])
                cmd.extend(["--regexp", pattern, "--", str(target)])
                try:
                    proc = subprocess.run(
                        cmd, cwd=str(self.root), capture_output=True, text=True,
                        encoding="utf-8", errors="replace", timeout=20)
                except FileNotFoundError:
                    rg_bin = None
                except subprocess.TimeoutExpired:
                    raise FileToolError("search_timeout", "search timed out") from None
                except OSError:
                    rg_bin = None
                else:
                    if proc.returncode not in (0, 1):
                        raise FileToolError("rg_error", "ripgrep failed")
                    matches, truncated = _parse_rg_json(
                        proc.stdout, limit=max_results,
                        max_line_chars=max_line_chars, root=self.root)
                    return {"ok": True, "engine": "rg", "path": target_rel,
                            "pattern": pattern, "count": len(matches),
                            "truncated": truncated, "matches": matches}
            matches, truncated = _fallback_search(
                target, root=self.root, regex=regex, glob=glob,
                max_results=max_results, max_line_chars=max_line_chars)
            return {"ok": True, "engine": "fallback", "path": target_rel,
                    "pattern": pattern, "count": len(matches),
                    "truncated": truncated, "matches": matches}
        except FileAccessDenied as exc:
            return _err("access_denied", str(exc))
        except FileToolError as exc:
            return _err(exc.code, exc.message)

    # -- registration / prechecks -----------------------------------------

    def _precheck_open(self):
        if self._closed:
            raise FileToolError("closed", "mount is closed")

    def _precheck_view(self, args):
        self._precheck_open()
        self._check_context()
        _validate_args(args, VIEW_FILE_SCHEMA)
        self._resolve(args["path"])

    def _precheck_str_replace(self, args):
        self._precheck_open()
        self._check_context()
        self._validate_str_replace_args(args)
        self._resolve(args["path"])

    def _precheck_apply_patch(self, args):
        self._precheck_open()
        self._check_context()
        _validate_args(args, APPLY_PATCH_SCHEMA)
        for op in self._parse_patch(args["patch"]):
            self._resolve(op["path"])

    def _precheck_search(self, args):
        self._precheck_open()
        self._check_context()
        _validate_args(args, SEARCH_FILES_SCHEMA)
        self._resolve(args.get("path", "."), allow_root=True)

    def register_tools(self, catalog):
        if self._closed:
            raise ValueError("mount is closed")
        if (not callable(getattr(catalog, "register", None))
                or not callable(getattr(catalog, "get", None))):
            raise ValueError("tool catalog required")
        if self.registered:
            return self
        for name in FILE_TOOLS153:
            if catalog.get(name) is not None:
                raise ValueError(f"tool name conflict: {name}")
        specs = [
            ("fs_view_file",
             "View a UTF-8 text file inside the workspace with line numbers, "
             "optional start_line/end_line and max_chars cap.",
             VIEW_FILE_SCHEMA, self.view_file, False, self._precheck_view),
            ("fs_str_replace_editor",
             "Edit a workspace text file: create, str_replace (old_str must "
             "match exactly once), insert, undo_edit. Requires approval.",
             STR_REPLACE_SCHEMA, self.str_replace_editor, True,
             self._precheck_str_replace),
            ("fs_apply_patch",
             "Apply a multi-file *** Begin Patch (Add/Update/Delete File) using "
             "exact context matching, not line numbers; all-or-nothing on any "
             "mismatch. Requires approval.",
             APPLY_PATCH_SCHEMA, self.apply_patch, True,
             self._precheck_apply_patch),
            ("fs_search_files",
             "Regex search inside the workspace. Uses ripgrep --json when "
             "installed, otherwise os.walk + re fallback.",
             SEARCH_FILES_SCHEMA, self.search_files, False,
             self._precheck_search),
        ]
        for name, description, schema, handler, approval, precheck in specs:
            catalog.register(
                name, description=description,
                parameters=copy.deepcopy(schema), handler=handler,
                requires_approval=approval, precheck=precheck)
        self.registered = True
        return self
