"""Step 142: optional isolated local read-only memory source and tool dispatch.

The trusted host explicitly mounts one local SQLite memory source (default
disabled). The source is opened read-only (SQLite mode=ro + query_only) and
never modified. Existing ``memory_search66.MemorySearchStore`` search semantics
and ``memory_dispatch66.session_search`` schema validation are reused through a
read-only subclass.

Policy (fail closed when the trusted turn context cannot be determined):
- A single-bot private thread may search the bot's own personal memory/logs,
  the current thread's own direct/thread conversation, and approved shared
  memory (active team memory + workspace about-me).
- Cross-bot dispatch/work turns, schedule-triggered turns, and room turns may
  search only approved shared memory.
- Tool arguments accept only query/since/until/limit. Identity (workspace,
  bot), source path, thread/room, and scope come only from trusted host
  context; extra arguments are rejected. Errors never include source paths,
  queries, or memory content.
"""
from contextlib import closing
from datetime import datetime, timezone
import os
from pathlib import Path
import sqlite3

from identity125 import sender_id
from memory_dispatch66 import session_search as dispatch_session_search
from memory_search66 import MemorySearchStore
from providers29 import redact_secrets
from tool_context142 import current_tool_context

_REQUIRED_MEMORY_TABLES = frozenset({
    "fish_mem_entries66", "fish_team_mem66",
    "fish_conversations66", "fish_mem_logs66",
})
_REQUIRED_ROOM_TABLES = frozenset({
    "fish_threads65", "fish_thread_messages65",
    "fish_rooms65", "fish_room_members65",
})
_REQUIRED_DISPATCH_TABLES = frozenset({"work_dispatch139"})
_SHARED_SOURCES = frozenset({"team_memory", "about_me"})
_PRIVATE_SOURCES = frozenset({"memory", "memory_log", "about_me", "team_memory"})
_MAX_SEARCH_CHARS = 4000
_MAX_QUERY_CHARS = 500
_MAX_TIME_FILTER_CHARS = 64


def _redact_value(value, extra=None):
    if type(value) is str:
        text = value
        if extra is not None:
            text = text.replace(extra, "[REDACTED]")
        return redact_secrets(text)
    if type(value) is dict:
        return {key: _redact_value(item, extra) for key, item in value.items()}
    if type(value) is list:
        return [_redact_value(item, extra) for item in value]
    if type(value) is tuple:
        return tuple(_redact_value(item, extra) for item in value)
    return value


def _clip_redacted(value, limit, extra=None):
    text = _redact_value(str(value), extra)
    if len(text) > limit:
        return text[:limit], True
    return text, False


def _search_parameters():
    return {
        "type": "object",
        "properties": {
            "query": {"type": "string", "minLength": 1,
                      "maxLength": _MAX_QUERY_CHARS},
            "since": {"type": "string", "minLength": 1,
                      "maxLength": _MAX_TIME_FILTER_CHARS},
            "until": {"type": "string", "minLength": 1,
                      "maxLength": _MAX_TIME_FILTER_CHARS},
            "limit": {"type": "integer", "minimum": 1, "maximum": 100},
        },
        "required": [],
        "additionalProperties": False,
    }


def _local_file_uri(path):
    if not isinstance(path, (str, os.PathLike)):
        raise ValueError("invalid local data path")
    raw = os.fspath(path)
    if (type(raw) is not str or not raw.strip() or "\x00" in raw
            or raw.strip().lower().startswith(("file:", ":memory:"))
            or "://" in raw):
        raise ValueError("invalid local data path")
    try:
        p = Path(raw).expanduser()
        if p.is_symlink() or not p.is_file():
            raise ValueError("invalid local data path")
        return p.resolve().as_uri() + "?mode=ro"
    except OSError:
        raise ValueError("invalid local data path") from None


def _connect_ro(uri):
    db = sqlite3.connect(uri, uri=True, timeout=30.0, isolation_level=None)
    try:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA busy_timeout=30000")
        db.execute("PRAGMA foreign_keys=ON")
    except BaseException:
        db.close()
        raise
    return db


def _check_tables(uri, required, label):
    try:
        with closing(_connect_ro(uri)) as db:
            tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if not set(required) <= tables:
                raise ValueError(label)
            for table in required:
                db.execute("SELECT 1 FROM " + table + " LIMIT 1").fetchone()
    except sqlite3.Error:
        raise ValueError(label) from None


class ReadOnlyMemoryStore142(MemorySearchStore):
    """MemorySearchStore read path with a strictly read-only connection."""

    def __init__(self, path, *, clock=None):
        if clock is not None and not callable(clock):
            raise ValueError("invalid memory source")
        uri = _local_file_uri(path)
        _check_tables(uri, _REQUIRED_MEMORY_TABLES, "invalid memory source")
        self._path = str(Path(os.fspath(path)).expanduser().resolve())
        self._ro_uri = uri
        self._clock = clock

    def _connect(self):
        return _connect_ro(self._ro_uri)

    def _init_schema(self):
        raise PermissionError("read-only memory source")

    def _forbidden(self, *args, **kwargs):
        raise PermissionError("read-only memory source")

    memory_update = _forbidden
    memory_log = _forbidden
    propose_team_memory = _forbidden
    undo_memory = _forbidden
    undo_team_memory = _forbidden
    record_conversation_message = _forbidden


def validate_readonly_memory_source142(path):
    """Validate a local memory source without modifying it; returns resolved path."""
    try:
        store = ReadOnlyMemoryStore142(path)
    except Exception:
        raise ValueError("invalid memory source") from None
    return store._path


class MemoryAccessError(PermissionError):
    pass


class MemoryMount142:
    """Trusted host read-only memory mount + tool registration."""

    def __init__(self, *, path, workspace, bot_ids, rooms_path, dispatch_path,
                 clock=None, max_chars=_MAX_SEARCH_CHARS):
        if type(workspace) is not str or not workspace.strip() or len(workspace) > 128:
            raise ValueError("invalid memory mount")
        if (type(max_chars) is not int or isinstance(max_chars, bool)
                or not 100 <= max_chars <= 32000):
            raise ValueError("invalid max_chars")
        if type(bot_ids) not in (list, tuple, set, frozenset) or not bot_ids:
            raise ValueError("invalid memory mount")
        bots = []
        try:
            for item in bot_ids:
                bid = sender_id(item)
                if bid not in bots:
                    bots.append(bid)
        except Exception:
            raise ValueError("invalid memory mount") from None
        if not bots:
            raise ValueError("invalid memory mount")
        self._workspace = workspace
        self._bot_ids = tuple(bots)
        self._max_chars = max_chars
        self._store = ReadOnlyMemoryStore142(path, clock=clock)
        try:
            self._rooms_uri = _local_file_uri(rooms_path)
            self._dispatch_uri = _local_file_uri(dispatch_path)
            _check_tables(self._rooms_uri, _REQUIRED_ROOM_TABLES,
                          "invalid memory host")
            _check_tables(self._dispatch_uri, _REQUIRED_DISPATCH_TABLES,
                          "invalid memory host")
        except ValueError:
            raise ValueError("invalid memory host") from None
        self.registered = False
        self.enabled = True
        self.source_kind = "local-readonly"
        self._closed = False

    @property
    def workspace(self):
        return self._workspace

    @property
    def path(self):
        # Internal diagnostic only; never returned by HTTP/tool results.
        return self._store._path

    def close(self):
        self._closed = True
        return None

    @staticmethod
    def _closed_result():
        return {"ok": False, "code": "closed", "error": "closed"}

    def register_tools(self, catalog):
        if (not callable(getattr(catalog, "register", None))
                or not callable(getattr(catalog, "get", None))):
            raise ValueError("tool catalog required")
        if self.registered:
            return self
        names = ("memory_search", "session_search")
        for name in names:
            if catalog.get(name) is not None:
                raise ValueError("tool name conflict: " + name)
        description = (
            "Search permitted local read-only memory for this bot and context. "
            "Returns only self/approved-shared content with source and date; "
            "scope, identity and path are host-fixed. Args: query (string, "
            "optional, 1-500 chars), since (string, optional, 1-64 chars, e.g. "
            "24h/yesterday/YYYY-MM-DD), until (string, optional, YYYY-MM-DD, "
            "1-64 chars), limit (integer, optional, 1-100; default 20)."
        )
        catalog.register(
            "memory_search", description=description,
            parameters=_search_parameters(),
            handler=self.search_tool, requires_approval=False,
            precheck=self._precheck_search)
        catalog.register(
            "session_search", description="Alias of memory_search (read-only; source and date returned).",
            parameters=_search_parameters(), handler=self.search_tool,
            requires_approval=False, precheck=self._precheck_search)
        self.registered = True
        return self

    def _context_value(self, ctx, key, *, required=False, max_len=128,
                       allow_controls=False):
        value = ctx.get(key)
        if value is None:
            if required:
                raise MemoryAccessError("memory access denied")
            return None
        if (type(value) is not str or not value.strip()
                or len(value) > max_len
                or any(ord(ch) < 32 and not (allow_controls and ch in "\n\t")
                       for ch in value)):
            raise MemoryAccessError("memory access denied")
        return value

    def _resolve_context(self):
        ctx = current_tool_context()
        if type(ctx) is not dict:
            raise MemoryAccessError("memory access denied")
        ws = self._context_value(ctx, "workspace", required=True, max_len=128)
        if ws != self.workspace:
            raise MemoryAccessError("memory access denied")
        raw_bot = self._context_value(ctx, "bot_id", required=True, max_len=100)
        try:
            bot = sender_id(raw_bot)
        except Exception:
            raise MemoryAccessError("memory access denied") from None
        if bot not in self._bot_ids:
            raise MemoryAccessError("memory access denied")
        kind = ctx.get("channel_kind")
        tid = self._context_value(ctx, "thread_id", max_len=100)
        rid = self._context_value(ctx, "room_id", max_len=80)
        trig = self._context_value(ctx, "trigger_message_id", max_len=100)
        if kind == "room":
            if tid is not None or rid is None:
                raise MemoryAccessError("memory access denied")
            try:
                with closing(_connect_ro(self._rooms_uri)) as db:
                    room = db.execute(
                        "SELECT 1 FROM fish_rooms65 WHERE workspace=? AND room_id=?",
                        (ws, rid)).fetchone()
                    member = db.execute(
                        """SELECT 1 FROM fish_room_members65
                           WHERE workspace=? AND room_id=? AND bot_id=?""",
                        (ws, rid, bot)).fetchone()
            except sqlite3.Error:
                raise MemoryAccessError("memory access denied") from None
            if room is None or member is None:
                raise MemoryAccessError("memory access denied")
            return {"workspace": ws, "bot_id": bot, "thread_id": None,
                    "room_id": rid, "mode": "shared"}
        if kind != "thread" or tid is None or rid is not None:
            raise MemoryAccessError("memory access denied")
        try:
            with closing(_connect_ro(self._rooms_uri)) as rdb:
                thread = rdb.execute(
                    """SELECT bot_id, status FROM fish_threads65
                       WHERE workspace=? AND thread_id=?""",
                    (ws, tid)).fetchone()
                if thread is None or thread[0] != bot:
                    raise MemoryAccessError("memory access denied")
                if thread[1] == "closed":
                    raise MemoryAccessError("memory access denied")
                delivery_id = None
                if trig is not None:
                    msg = rdb.execute(
                        """SELECT delivery_id FROM fish_thread_messages65
                           WHERE workspace=? AND thread_id=? AND message_id=?""",
                        (ws, tid, trig)).fetchone()
                    if msg is None:
                        raise MemoryAccessError("memory access denied")
                    if type(msg[0]) is str:
                        delivery_id = msg[0]
            with closing(_connect_ro(self._dispatch_uri)) as ddb:
                rows = ddb.execute(
                    """SELECT dispatch_id, target_bot_id, source_thread_id, dedup_key
                       FROM work_dispatch139 WHERE workspace=? AND thread_id=?""",
                    (ws, tid)).fetchall()
        except MemoryAccessError:
            raise
        except sqlite3.Error:
            raise MemoryAccessError("memory access denied") from None
        if rows:
            for row in rows:
                if row[1] != bot:
                    raise MemoryAccessError("memory access denied")
            if any(type(row[2]) is str and row[2] for row in rows):
                # Isolated cross-bot dispatch / schedule work thread.
                return {"workspace": ws, "bot_id": bot, "thread_id": tid,
                        "room_id": None, "mode": "shared"}
            if delivery_id is not None and delivery_id.startswith("dispatch139:"):
                did = delivery_id[len("dispatch139:"):]
                matched = [row for row in rows if row[0] == did]
                if not matched:
                    raise MemoryAccessError("memory access denied")
                # Same-bot dispatch (including schedule) is shared-only too.
                return {"workspace": ws, "bot_id": bot, "thread_id": tid,
                        "room_id": None, "mode": "shared"}
            if trig is None:
                # Dispatch history exists and the current trigger is unknown.
                raise MemoryAccessError("memory access denied")
        return {"workspace": ws, "bot_id": bot, "thread_id": tid,
                "room_id": None, "mode": "private"}

    def _validate_search_args(self, args):
        if type(args) is not dict or any(type(k) is not str for k in args):
            raise ValueError("invalid search args")
        if not set(args) <= {"query", "since", "until", "limit"}:
            raise ValueError("invalid search args")
        limit = args.get("limit", 20)
        if (type(limit) is not int or isinstance(limit, bool)
                or not 1 <= limit <= 100):
            raise ValueError("invalid search args")
        if "query" in args and args["query"] is not None:
            query = args["query"]
            if (type(query) is not str or not query.strip()
                    or len(query) > _MAX_QUERY_CHARS):
                raise ValueError("invalid search args")
        for key in ("since", "until"):
            if key in args and args[key] is not None:
                value = args[key]
                if (type(value) is not str or not value.strip()
                        or len(value) > _MAX_TIME_FILTER_CHARS):
                    raise ValueError("invalid search args")
        return limit

    def _precheck_search(self, args):
        if self._closed:
            raise MemoryAccessError("closed")
        self._validate_search_args(args)
        self._resolve_context()

    def search_tool(self, args):
        try:
            if self._closed:
                return self._closed_result()
            limit = self._validate_search_args(args)
            ctx = self._resolve_context()
            mode = ctx["mode"]
            call_args = {}
            for key in ("query", "since", "until"):
                if key in args:
                    call_args[key] = args[key]
            call_args["scope"] = "all"
            call_args["limit"] = 100
            try:
                result = dispatch_session_search(
                    call_args, store=self._store,
                    caller_workspace=ctx["workspace"],
                    caller_bot=ctx["bot_id"])
            except ValueError:
                return {"ok": False, "code": "invalid_arguments",
                        "error": "invalid search args"}
            except Exception:
                return {"ok": False, "code": "source_unavailable",
                        "error": "memory source unavailable"}
            filtered = []
            for item in result.get("results", []):
                if type(item) is not dict:
                    continue
                source = item.get("source")
                if mode == "shared":
                    if source not in _SHARED_SOURCES:
                        continue
                    visibility = "approved_shared"
                else:
                    if source in _PRIVATE_SOURCES:
                        visibility = ("approved_shared"
                                      if source in _SHARED_SOURCES else "self")
                    elif (source in ("conversation", "thread")
                          and item.get("threadId") == ctx["thread_id"]
                          and item.get("channelKind") in ("direct", "thread")):
                        visibility = "self_thread"
                    else:
                        continue
                enriched = dict(item)
                date = enriched.get("date")
                if type(date) is not str or not date.strip():
                    ts = enriched.get("timestamp")
                    date = (ts[:10] if type(ts) is str and len(ts) >= 10
                            else None)
                enriched["source"] = source
                enriched["date"] = date
                enriched["visibility"] = visibility
                filtered.append(enriched)
            clipped = []
            truncated = len(filtered) > limit
            for item in filtered[:limit]:
                clean = _redact_value(item)
                text = clean.get("text")
                if type(text) is str:
                    clipped_text, cut = _clip_redacted(
                        text, self._max_chars)
                    clean["text"] = clipped_text
                    if cut:
                        clean["truncated"] = True
                        truncated = True
                clipped.append(clean)
            now_s = self._store._now().isoformat(timespec="seconds")
            return _redact_value({
                "ok": True,
                "workspace": ctx["workspace"],
                "botId": ctx["bot_id"],
                "policy": mode,
                "query": result.get("query"),
                "asOf": now_s,
                "total": len(filtered),
                "returned": len(clipped),
                "truncated": truncated,
                "results": clipped,
            })
        except MemoryAccessError:
            return {"ok": False, "code": "access_denied",
                    "error": "memory access denied"}
        except (ValueError, TypeError):
            return {"ok": False, "code": "invalid_arguments",
                    "error": "invalid search args"}
        except Exception:
            return {"ok": False, "code": "internal_error",
                    "error": "internal_error"}
