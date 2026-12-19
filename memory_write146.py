"""Standalone memory write tools with owner-reviewed shared proposals (Step 146).

Optional, default-off module for the independent FishHub host:
- ``memory_update`` / ``memory_log`` write only the calling bot's own private
  memory/log rows, and only in a single-bot private thread.
- ``propose_team_memory`` never mutates shared memory directly; it persists a
  pending proposal that the owner reviews and approves, rejects or withdraws.
- Room, cross-bot dispatch and schedule/work contexts may only propose shared
  memory; private writes are denied.
- Identity, workspace and paths come only from trusted host context. Tool
  arguments are strictly allow-listed and can never choose a path, workspace or
  another bot's identity.
- Pending/decided proposals persist in the isolated data directory; resending
  an identical proposal deduplicates by deterministic content key. Pending
  content is not visible to memory search or to any bot credential; only the
  workspace owner can list, read or decide approval cards.
- Approved shared memory is applied through the same ``MemorySearchStore``
  used by Step 142 read-only search, so it becomes searchable only after
  approval and a withdrawn/forgotten entry disappears from search.

All memory data is isolated local SQLite under one data directory. No real
Mnemosyne data, external network, provider credential or system setting is
accessed.
"""
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import threading
import uuid

from identity125 import PERSON, sender_id
from memory_dispatch66 import memory_log as dispatch_memory_log
from memory_host142 import MemoryAccessError, MemoryMount142
from memory_search66 import (
    MemorySearchStore,
    _MEM_ACTIONS,
    _MEM_SCOPES,
    _TEAM_ACTIONS,
    _TEAM_KINDS,
    _check_no_secrets,
    _db_path as _memory_db_path,
    _norm_match_key,
    _opt_str,
    _parse_until_date,
    _req_str,
    _ts,
    _utc_dt,
)
from providers29 import redact_secrets
from usage_host82 import _identity

MEMORY_DB_FILENAME = "memory.db"
PROPOSALS_DB_FILENAME = "memory_proposals.db"
PROPOSALS_TABLE = "fish_memory_proposals146"

_UPDATE_KEYS = frozenset({"action", "text", "old_text", "scope", "until"})
_LOG_KEYS = frozenset({"text"})
_TEAM_KEYS = frozenset({"action", "kind", "name", "detail", "aliases", "key"})
_PROPOSAL_STATUSES = frozenset(
    {"pending", "approved", "rejected", "withdrawn"})
_PROPOSAL_ID_RE = re.compile(r"^mp_[0-9a-f]{32}$")
_MAX_TEXT_CHARS = 32000
_MAX_DETAIL_CHARS = 32000
_MAX_OUTPUT_CHARS = 4000


def _redact_value(value):
    if type(value) is str:
        return redact_secrets(value)
    if type(value) is dict:
        return {key: _redact_value(item) for key, item in value.items()}
    if type(value) is list:
        return [_redact_value(item) for item in value]
    if type(value) is tuple:
        return tuple(_redact_value(item) for item in value)
    return value


def _sanitize_output(value, limit):
    """Redact secrets and clip strings; return (clean_value, truncated)."""
    cut = [False]

    def walk(item):
        if type(item) is str:
            text = redact_secrets(item)
            if len(text) > limit:
                cut[0] = True
                return text[:limit]
            return text
        if type(item) is dict:
            return {key: walk(val) for key, val in item.items()}
        if type(item) is list:
            return [walk(val) for val in item]
        if type(item) is tuple:
            return tuple(walk(val) for val in item)
        return item

    return walk(value), cut[0]


def _update_parameters():
    return {
        "type": "object",
        "properties": {
            "action": {"type": "string",
                       "enum": ["append", "replace", "supersede",
                                "remove", "forget"]},
            "text": {"type": "string", "minLength": 1,
                     "maxLength": _MAX_TEXT_CHARS},
            "old_text": {"type": "string", "minLength": 1,
                         "maxLength": _MAX_TEXT_CHARS},
            "scope": {"type": "string", "enum": ["thread", "everywhere"]},
            "until": {"type": "string", "pattern": r"^\d{4}-\d{2}-\d{2}$"},
        },
        "required": ["action"],
        "additionalProperties": False,
    }


def _log_parameters():
    return {
        "type": "object",
        "properties": {
            "text": {"type": "string", "minLength": 1,
                     "maxLength": _MAX_TEXT_CHARS},
        },
        "required": ["text"],
        "additionalProperties": False,
    }


def _team_parameters():
    return {
        "type": "object",
        "properties": {
            "action": {"type": "string", "enum": ["save", "forget"]},
            "kind": {"type": "string",
                     "enum": ["person", "place", "decision", "term"]},
            "name": {"type": "string", "minLength": 1, "maxLength": 120},
            "detail": {"type": "string", "minLength": 1,
                       "maxLength": _MAX_DETAIL_CHARS},
            "aliases": {
                "type": "array", "maxItems": 8,
                "items": {"type": "string", "minLength": 1,
                          "maxLength": 120},
            },
            "key": {"type": "string", "minLength": 1, "maxLength": 120},
        },
        "required": ["kind", "name", "detail"],
        "additionalProperties": False,
    }


class MemoryWriteDenied(PermissionError):
    """Policy denial; fixed message without paths or content."""


class ProposalNotFound146(ValueError):
    pass


class ProposalConflict146(ValueError):
    pass


def memory_write_paths146(data_dir):
    """Return the isolated memory-write store paths inside one data directory."""
    state = Path(data_dir).expanduser().resolve() / "state"
    return {
        "memory": state / MEMORY_DB_FILENAME,
        "proposals": state / PROPOSALS_DB_FILENAME,
        "state": state,
    }


def _check_link_free(path):
    path = Path(path)
    if path.exists() and path.is_symlink():
        raise ValueError("invalid memory write store")


def ensure_memory_write_store146(data_dir):
    """Create/verify the isolated writable memory + proposals stores."""
    directory = Path(data_dir).expanduser().resolve()
    if not directory.is_dir():
        raise ValueError("invalid memory write store")
    paths = memory_write_paths146(directory)
    state = paths["state"]
    _check_link_free(directory)
    if state.exists() and not state.is_dir():
        raise ValueError("invalid memory write store")
    state.mkdir(parents=True, exist_ok=True)
    _check_link_free(state)
    for key in ("memory", "proposals"):
        _check_link_free(paths[key])
    try:
        store = MemorySearchStore(paths["memory"])
        # Opening initializes the schema journal mode and all required tables.
        del store
        MemoryProposalStore146(paths["proposals"])
    except Exception:
        raise ValueError("invalid memory write store") from None
    return paths


def validate_memory_write_store146(data_dir):
    """Read-only validation used by preflight/check; never creates files."""
    directory = Path(data_dir).expanduser().resolve()
    if not directory.is_dir() or directory.is_symlink():
        raise ValueError("invalid memory write store")
    paths = memory_write_paths146(directory)
    state = paths["state"]
    if (not state.is_dir() or state.is_symlink()
            or not paths["memory"].is_file() or paths["memory"].is_symlink()
            or not paths["proposals"].is_file()
            or paths["proposals"].is_symlink()):
        raise ValueError("invalid memory write store")
    required_memory = frozenset({
        "fish_mem_entries66", "fish_team_mem66",
        "fish_conversations66", "fish_mem_logs66",
    })
    try:
        with closing(sqlite3.connect(
                paths["memory"].as_uri() + "?mode=ro", uri=True,
                timeout=30.0, isolation_level=None)) as db:
            db.execute("PRAGMA query_only=ON")
            tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if not required_memory <= tables:
                raise ValueError("invalid memory write store")
            db.execute("SELECT 1 FROM fish_mem_entries66 LIMIT 1").fetchone()
        with closing(sqlite3.connect(
                paths["proposals"].as_uri() + "?mode=ro", uri=True,
                timeout=30.0, isolation_level=None)) as db:
            db.execute("PRAGMA query_only=ON")
            tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if PROPOSALS_TABLE not in tables:
                raise ValueError("invalid memory write store")
            db.execute(
                "SELECT 1 FROM " + PROPOSALS_TABLE + " LIMIT 1").fetchone()
    except sqlite3.Error:
        raise ValueError("invalid memory write store") from None
    return paths


class MemoryProposalStore146:
    """Persistent owner-review proposal store in its own SQLite database."""

    def __init__(self, path, *, clock=None):
        self._path = _memory_db_path(path)
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable")
        self._clock = clock
        self._init_schema()

    def _now(self):
        if self._clock is None:
            return datetime.now(timezone.utc)
        return _utc_dt(self._clock())

    def _connect(self):
        db = sqlite3.connect(self._path, timeout=30.0, isolation_level=None)
        try:
            mode = db.execute("PRAGMA journal_mode=PERSIST").fetchone()[0]
            if str(mode).lower() != "persist":
                raise RuntimeError("SQLite journal_mode must be PERSIST")
            db.execute("PRAGMA busy_timeout=30000")
            db.execute("PRAGMA foreign_keys=ON")
        except BaseException:
            db.close()
            raise
        return db

    def _init_schema(self):
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute(f"""CREATE TABLE IF NOT EXISTS {PROPOSALS_TABLE}(
                    proposal_id TEXT PRIMARY KEY,
                    workspace TEXT NOT NULL,
                    proposer_bot_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    name TEXT NOT NULL,
                    detail TEXT NOT NULL,
                    aliases_json TEXT NOT NULL,
                    entry_key TEXT NOT NULL,
                    dedup_key TEXT NOT NULL,
                    status TEXT NOT NULL,
                    origin_mode TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    decided_at TEXT,
                    decided_by TEXT,
                    decision_note TEXT,
                    applied_revision_id TEXT,
                    withdrawn_at TEXT,
                    withdrawn_by TEXT,
                    withdrawal_revision_id TEXT,
                    seq INTEGER NOT NULL
                )""")
                db.execute(
                    f"""CREATE INDEX IF NOT EXISTS fish_memory_proposals146_lookup
                    ON {PROPOSALS_TABLE}(workspace, status, seq DESC)""")
                db.execute(
                    f"""CREATE INDEX IF NOT EXISTS fish_memory_proposals146_dedup
                    ON {PROPOSALS_TABLE}(workspace, dedup_key, status)""")
                db.execute(
                    f"""CREATE UNIQUE INDEX IF NOT EXISTS
                    fish_memory_proposals146_pending_unique
                    ON {PROPOSALS_TABLE}(workspace, dedup_key)
                    WHERE status='pending'""")
                db.execute("COMMIT")
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise

    @staticmethod
    def _row_to_dict(row):
        (proposal_id, workspace, proposer_bot_id, action, kind, name, detail,
         aliases_json, entry_key, dedup_key, status, origin_mode, created_at,
         updated_at, decided_at, decided_by, decision_note,
         applied_revision_id, withdrawn_at, withdrawn_by,
         withdrawal_revision_id, seq) = row
        return {
            "proposal_id": proposal_id,
            "workspace": workspace,
            "proposer_bot_id": proposer_bot_id,
            "action": action,
            "kind": kind,
            "name": name,
            "detail": detail,
            "aliases_json": aliases_json,
            "aliases": json.loads(aliases_json),
            "entry_key": entry_key,
            "dedup_key": dedup_key,
            "status": status,
            "origin_mode": origin_mode,
            "created_at": created_at,
            "updated_at": updated_at,
            "decided_at": decided_at,
            "decided_by": decided_by,
            "decision_note": decision_note,
            "applied_revision_id": applied_revision_id,
            "withdrawn_at": withdrawn_at,
            "withdrawn_by": withdrawn_by,
            "withdrawal_revision_id": withdrawal_revision_id,
            "seq": seq,
        }

    def _fetch_one(self, db, workspace, proposal_id):
        row = db.execute(
            f"SELECT * FROM {PROPOSALS_TABLE} WHERE workspace=? AND proposal_id=?",
            (workspace, proposal_id)).fetchone()
        return self._row_to_dict(row) if row is not None else None

    def get(self, workspace, proposal_id):
        with closing(self._connect()) as db:
            return self._fetch_one(db, workspace, proposal_id)

    def list(self, workspace, status=None):
        with closing(self._connect()) as db:
            if status is None:
                rows = db.execute(
                    f"""SELECT * FROM {PROPOSALS_TABLE} WHERE workspace=?
                    ORDER BY seq DESC""", (workspace,)).fetchall()
            else:
                rows = db.execute(
                    f"""SELECT * FROM {PROPOSALS_TABLE}
                    WHERE workspace=? AND status=? ORDER BY seq DESC""",
                    (workspace, status)).fetchall()
            return [self._row_to_dict(row) for row in rows]

    def count_pending(self, workspace):
        with closing(self._connect()) as db:
            row = db.execute(
                f"""SELECT COUNT(*) FROM {PROPOSALS_TABLE}
                WHERE workspace=? AND status='pending'""",
                (workspace,)).fetchone()
            return int(row[0])

    @staticmethod
    def _dedup_key(*, workspace, proposer_bot_id, action, kind, name, detail,
                   aliases, entry_key):
        canonical = json.dumps({
            "workspace": workspace,
            "proposerBotId": proposer_bot_id,
            "action": action,
            "kind": kind,
            "name": name,
            "detail": detail,
            "aliases": list(aliases),
            "entryKey": entry_key,
        }, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def create_or_dedup(self, *, workspace, proposer_bot_id, action, kind,
                        name, detail, aliases, entry_key, origin_mode,
                        dedup_valid=None):
        dedup_key = self._dedup_key(
            workspace=workspace, proposer_bot_id=proposer_bot_id,
            action=action, kind=kind, name=name, detail=detail,
            aliases=aliases, entry_key=entry_key)
        now_s = _ts(self._now())
        aliases_json = json.dumps(list(aliases), ensure_ascii=False)
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                rows = db.execute(
                    f"""SELECT * FROM {PROPOSALS_TABLE}
                    WHERE workspace=? AND dedup_key=?
                      AND status IN ('pending','approved')
                    ORDER BY seq DESC""",
                    (workspace, dedup_key)).fetchall()
                for row in rows:
                    existing = self._row_to_dict(row)
                    if existing["status"] == "pending":
                        db.execute("COMMIT")
                        return dict(existing, deduped=True)
                    if (existing["status"] == "approved"
                            and (dedup_valid is None
                                 or bool(dedup_valid(existing)))):
                        db.execute("COMMIT")
                        return dict(existing, deduped=True)
                seq_row = db.execute(
                    f"SELECT COALESCE(MAX(seq), 0) FROM {PROPOSALS_TABLE}").fetchone()
                seq = int(seq_row[0]) + 1
                proposal_id = "mp_" + uuid.uuid4().hex
                db.execute(
                    f"""INSERT INTO {PROPOSALS_TABLE}(
                        proposal_id, workspace, proposer_bot_id, action, kind,
                        name, detail, aliases_json, entry_key, dedup_key,
                        status, origin_mode, created_at, updated_at, seq
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,'pending',?,?,?,?)""",
                    (proposal_id, workspace, proposer_bot_id, action, kind,
                     name, detail, aliases_json, entry_key, dedup_key,
                     origin_mode, now_s, now_s, seq))
                created = self._fetch_one(db, workspace, proposal_id)
                db.execute("COMMIT")
                return dict(created, deduped=False)
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise

    def mark_decided(self, workspace, proposal_id, *, expected_status,
                     new_status, decided_by, note,
                     applied_revision_id=None):
        now_s = _ts(self._now())
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                current = self._fetch_one(db, workspace, proposal_id)
                if current is None:
                    raise ProposalNotFound146("proposal not found")
                if current["status"] != expected_status:
                    raise ProposalConflict146("proposal already decided")
                db.execute(
                    f"""UPDATE {PROPOSALS_TABLE}
                    SET status=?, updated_at=?, decided_at=?, decided_by=?,
                        decision_note=?, applied_revision_id=?
                    WHERE workspace=? AND proposal_id=?""",
                    (new_status, now_s, now_s, decided_by, note,
                     applied_revision_id, workspace, proposal_id))
                updated = self._fetch_one(db, workspace, proposal_id)
                db.execute("COMMIT")
                return updated
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise

    def mark_withdrawn_approved(self, workspace, proposal_id, *, withdrawn_by,
                                withdrawal_revision_id, note=None):
        now_s = _ts(self._now())
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                current = self._fetch_one(db, workspace, proposal_id)
                if current is None:
                    raise ProposalNotFound146("proposal not found")
                if current["status"] != "approved":
                    raise ProposalConflict146("proposal already decided")
                db.execute(
                    f"""UPDATE {PROPOSALS_TABLE}
                    SET status='withdrawn', updated_at=?, withdrawn_at=?,
                        withdrawn_by=?, withdrawal_revision_id=?,
                        decision_note=COALESCE(?, decision_note)
                    WHERE workspace=? AND proposal_id=?""",
                    (now_s, now_s, withdrawn_by, withdrawal_revision_id,
                     note, workspace, proposal_id))
                updated = self._fetch_one(db, workspace, proposal_id)
                db.execute("COMMIT")
                return updated
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise


class MemoryWriteMount146:
    """Trusted-host memory write tools + owner-only proposal review service."""

    def __init__(self, *, path, proposals_path, workspace, owner_id, bot_ids,
                 rooms_path, dispatch_path, clock=None,
                 max_chars=_MAX_OUTPUT_CHARS):
        self._workspace = _identity(workspace)
        self.owner_id = sender_id(owner_id)
        if (type(max_chars) is not int or isinstance(max_chars, bool)
                or not 100 <= max_chars <= 32000):
            raise ValueError("invalid max_chars")
        self._max_chars = max_chars
        if type(bot_ids) not in (list, tuple, set, frozenset) or not bot_ids:
            raise ValueError("invalid memory write mount")
        bots = []
        try:
            for item in bot_ids:
                bid = sender_id(item)
                if bid not in bots:
                    bots.append(bid)
        except Exception:
            raise ValueError("invalid memory write mount") from None
        if not bots:
            raise ValueError("invalid memory write mount")
        self._bot_ids = tuple(bots)
        try:
            self._store = MemorySearchStore(path, clock=clock)
            self._proposals = MemoryProposalStore146(
                proposals_path, clock=clock)
            # Reuse Step 142's context resolution/authorization unchanged.
            self._context = MemoryMount142(
                path=path, workspace=self.workspace, bot_ids=list(self._bot_ids),
                rooms_path=rooms_path, dispatch_path=dispatch_path, clock=clock)
        except ValueError:
            raise
        except Exception:
            raise ValueError("invalid memory write mount") from None
        self._lock = threading.RLock()
        self.registered = False
        self.enabled = True
        self.source_kind = "local-isolated-write"
        self._closed = False

    @property
    def workspace(self):
        return self._workspace

    @property
    def path(self):
        # Internal diagnostic only; never returned by HTTP/tool results.
        return str(self._store._path)

    def close(self):
        self._closed = True
        return None

    @staticmethod
    def _closed_result():
        return {"ok": False, "code": "closed", "error": "closed"}

    # ---- tool registration --------------------------------------------

    def register_tools(self, catalog):
        if (not callable(getattr(catalog, "register", None))
                or not callable(getattr(catalog, "get", None))):
            raise ValueError("tool catalog required")
        if self.registered:
            return self
        names = ("memory_update", "memory_log", "propose_team_memory")
        for name in names:
            if catalog.get(name) is not None:
                raise ValueError("tool name conflict: " + name)
        catalog.register(
            "memory_update",
            description=(
                "Write only this bot's own private personal memory in an owner "
                "private thread. Shared preferences/proposals are not written "
                "here; identity, workspace and storage are host-fixed. "
                "Args: action (required: append|replace|supersede|remove|forget), "
                "text (string, optional/required by action, max 32000), "
                "old_text (string, optional/required by action, max 32000), "
                "scope (thread|everywhere, optional), until (YYYY-MM-DD, optional)."),
            parameters=_update_parameters(), handler=self.write_memory_update,
            requires_approval=False, precheck=self._precheck_update)
        catalog.register(
            "memory_log",
            description=(
                "Append one private daily diary line for this bot in an owner "
                "private thread. Identity and storage are host-fixed. "
                "Args: text (string, required, single line, max 32000)."),
            parameters=_log_parameters(),
            handler=self.write_memory_log, requires_approval=False,
            precheck=self._precheck_log)
        catalog.register(
            "propose_team_memory",
            description=(
                "Propose a shared team-memory save/forget for owner review. "
                "Nothing becomes shared until the owner approves the card. "
                "Proposer identity, workspace and storage are host-fixed. "
                "Args: action (save|forget, optional, default save), "
                "kind (required: person|place|decision|term), name (required "
                "string 1-120), detail (required string, max 32000), "
                "aliases (optional array of up to 8 strings, 1-120 each), "
                "key (optional string 1-120)."),
            parameters=_team_parameters(),
            handler=self.propose_team_memory, requires_approval=False,
            precheck=self._precheck_team)
        self.registered = True
        return self

    # ---- trusted context ---------------------------------------------

    def _resolve_context(self):
        try:
            ctx = self._context._resolve_context()
        except MemoryAccessError:
            raise MemoryWriteDenied("memory write denied") from None
        except Exception:
            raise MemoryWriteDenied("memory write denied") from None
        if (type(ctx) is not dict or ctx.get("workspace") != self.workspace
                or ctx.get("bot_id") not in self._bot_ids):
            raise MemoryWriteDenied("memory write denied")
        return ctx

    def _require_private(self, ctx):
        if ctx.get("mode") != "private":
            raise MemoryWriteDenied("memory write denied")

    # ---- tool handlers -------------------------------------------------

    def _validate_update_args(self, args):
        if (type(args) is not dict or any(type(k) is not str for k in args)
                or not set(args) <= _UPDATE_KEYS):
            raise ValueError("invalid memory_update args")
        action = args.get("action")
        if type(action) is not str or action not in _MEM_ACTIONS:
            raise ValueError("action")
        if action == "prefer":
            # 'prefer' writes workspace-shared about_me rows directly; shared
            # memory is owner-reviewed proposal only.
            raise MemoryWriteDenied("shared memory requires owner approval")
        scope = args.get("scope")
        if scope is not None and (
                type(scope) is not str or scope not in _MEM_SCOPES):
            raise ValueError("scope")
        until = _parse_until_date(args.get("until"))
        text = _opt_str(args.get("text"), "text", max_len=_MAX_TEXT_CHARS)
        old_text = _opt_str(
            args.get("old_text"), "old_text", max_len=_MAX_TEXT_CHARS)
        if action in ("append",) and text is None:
            raise ValueError("text")
        if action in ("replace", "supersede") and (
                text is None or old_text is None):
            raise ValueError("text and old_text required")
        if action in ("remove", "forget") and text is None and old_text is None:
            raise ValueError("target text required")
        if text is not None:
            _check_no_secrets(text, "text")
        if old_text is not None:
            _check_no_secrets(old_text, "old_text")
        return {
            "action": action, "text": text, "old_text": old_text,
            "scope": scope, "until": until,
        }

    @staticmethod
    def _fail(code, error):
        text = redact_secrets(str(error or code))[:300] or code
        return {"ok": False, "code": code, "error": text}

    def _finish_result(self, result):
        clean, cut = _sanitize_output(result, self._max_chars)
        if type(clean) is dict:
            clean.setdefault("ok", True)
            if cut:
                clean["truncated"] = True
            return clean
        return {"ok": True, "value": clean, "truncated": cut}

    def _precheck_update(self, args):
        if self._closed:
            raise MemoryWriteDenied("closed")
        self._validate_update_args(args)
        ctx = self._resolve_context()
        self._require_private(ctx)

    def _validate_log_args(self, args):
        if (type(args) is not dict or any(type(k) is not str for k in args)
                or not set(args) <= _LOG_KEYS):
            raise ValueError("invalid memory_log args")
        text = args.get("text")
        if (type(text) is not str or not text.strip()
                or len(text) > _MAX_TEXT_CHARS
                or "\n" in text or "\r" in text):
            raise ValueError("text")
        return text

    def _precheck_log(self, args):
        if self._closed:
            raise MemoryWriteDenied("closed")
        self._validate_log_args(args)
        ctx = self._resolve_context()
        self._require_private(ctx)

    def _precheck_team(self, args):
        if self._closed:
            raise MemoryWriteDenied("closed")
        self._validate_team_proposal_args(args)
        self._resolve_context()

    def write_memory_update(self, args):
        try:
            if self._closed:
                return self._closed_result()
            parsed = self._validate_update_args(args)
            ctx = self._resolve_context()
            self._require_private(ctx)
            result = self._store.memory_update(
                workspace=ctx["workspace"], bot_id=ctx["bot_id"],
                action=parsed["action"], text=parsed["text"],
                old_text=parsed["old_text"], scope=parsed["scope"],
                until=parsed["until"], include_about_me=False)
            return self._finish_result(result)
        except MemoryWriteDenied as exc:
            return self._fail("access_denied", exc)
        except (ValueError, TypeError) as exc:
            return self._fail("invalid_arguments", exc)
        except Exception:
            return self._fail("internal_error", "internal_error")

    def write_memory_log(self, args):
        try:
            if self._closed:
                return self._closed_result()
            self._validate_log_args(args)
            ctx = self._resolve_context()
            self._require_private(ctx)
            result = dispatch_memory_log(
                args, store=self._store,
                caller_workspace=ctx["workspace"], caller_bot=ctx["bot_id"])
            return self._finish_result(result)
        except MemoryWriteDenied as exc:
            return self._fail("access_denied", exc)
        except (ValueError, TypeError) as exc:
            return self._fail("invalid_arguments", exc)
        except Exception:
            return self._fail("internal_error", "internal_error")

    def _validate_team_proposal_args(self, args):
        if (type(args) is not dict or any(type(k) is not str for k in args)
                or not set(args) <= _TEAM_KEYS):
            raise ValueError("invalid propose_team_memory args")
        action = args.get("action", "save")
        if type(action) is not str or action not in _TEAM_ACTIONS:
            raise ValueError("action")
        kind = args.get("kind")
        if type(kind) is not str or kind not in _TEAM_KINDS:
            raise ValueError("kind")
        name = _req_str(args.get("name"), "name", max_len=120)
        detail = _req_str(
            args.get("detail"), "detail", max_len=_MAX_DETAIL_CHARS)
        key = _opt_str(args.get("key"), "key", max_len=120)
        aliases = []
        if args.get("aliases") is not None:
            raw = args["aliases"]
            if type(raw) is not list or len(raw) > 8:
                raise ValueError("aliases")
            seen = set()
            for item in raw:
                value = _req_str(item, "aliases", max_len=120)
                if value not in seen:
                    seen.add(value)
                    aliases.append(value)
        for field, value in (("name", name), ("detail", detail)):
            _check_no_secrets(value, field)
        if key is not None:
            _check_no_secrets(key, "key")
        for value in aliases:
            _check_no_secrets(value, "aliases")
        entry_key = (key.strip() if key is not None
                     else f"{kind}:{_norm_match_key(name)}")
        return {
            "action": action, "kind": kind, "name": name, "detail": detail,
            "key": key, "aliases": aliases, "entry_key": entry_key,
        }

    def _approved_still_effective(self, existing):
        try:
            with closing(self._store._connect()) as db:
                row = db.execute(
                    """SELECT active, kind, name, detail, aliases_json
                    FROM fish_team_mem66 WHERE workspace=? AND entry_key=?""",
                    (self.workspace, existing["entry_key"])).fetchone()
        except sqlite3.Error:
            return False
        if existing["action"] == "forget":
            return row is None or not bool(row[0])
        if row is None or not bool(row[0]):
            return False
        return (row[1] == existing["kind"] and row[2] == existing["name"]
                and row[3] == existing["detail"]
                and json.loads(row[4]) == list(existing["aliases"]))

    def propose_team_memory(self, args):
        try:
            if self._closed:
                return self._closed_result()
            parsed = self._validate_team_proposal_args(args)
            ctx = self._resolve_context()
            proposal = self._proposals.create_or_dedup(
                workspace=ctx["workspace"], proposer_bot_id=ctx["bot_id"],
                action=parsed["action"], kind=parsed["kind"],
                name=parsed["name"], detail=parsed["detail"],
                aliases=parsed["aliases"], entry_key=parsed["entry_key"],
                origin_mode=ctx["mode"],
                dedup_valid=self._approved_still_effective)
            # Return a minimal receipt; card content stays in the owner-only
            # review surface and is never echoed into shared/room tool output.
            return {
                "ok": True,
                "proposalId": proposal["proposal_id"],
                "status": proposal["status"],
                "action": proposal["action"],
                "kind": proposal["kind"],
                "deduped": bool(proposal["deduped"]),
            }
        except MemoryWriteDenied as exc:
            return self._fail("access_denied", exc)
        except (ValueError, TypeError) as exc:
            return self._fail("invalid_arguments", exc)
        except sqlite3.Error:
            return self._fail("internal_error", "memory write failed")
        except Exception:
            return self._fail("internal_error", "internal_error")

    # ---- owner-only review service ------------------------------------

    def _authorize(self, workspace, principal_kind, person_id, is_owner):
        if workspace != self.workspace:
            raise PermissionError("forbidden")
        if principal_kind != PERSON or is_owner is not True:
            raise PermissionError("forbidden")
        try:
            who = sender_id(person_id)
        except Exception:
            raise PermissionError("forbidden") from None
        if who != self.owner_id:
            raise PermissionError("forbidden")

    @staticmethod
    def _proposal_id(value):
        if type(value) is not str or not _PROPOSAL_ID_RE.fullmatch(value):
            raise ValueError("invalid proposal id")
        return value

    @staticmethod
    def _note(value):
        if value is None:
            return None
        if (type(value) is not str or len(value) > 1000
                or any(ord(ch) < 32 and ch not in "\n\t" for ch in value)):
            raise ValueError("invalid decision")
        return value

    @staticmethod
    def _card_dict(proposal):
        return {
            "proposalId": proposal["proposal_id"],
            "cardType": "memory_proposal",
            "status": proposal["status"],
            "action": proposal["action"],
            "kind": proposal["kind"],
            "name": proposal["name"],
            "detail": proposal["detail"],
            "aliases": list(proposal["aliases"]),
            "key": proposal["entry_key"],
            "proposerBotId": proposal["proposer_bot_id"],
            "originMode": proposal["origin_mode"],
            "createdAt": proposal["created_at"],
            "updatedAt": proposal["updated_at"],
            "decidedAt": proposal["decided_at"],
            "decidedBy": proposal["decided_by"],
            "decisionNote": proposal["decision_note"],
            "appliedRevisionId": proposal["applied_revision_id"],
            "withdrawnAt": proposal["withdrawn_at"],
            "withdrawnBy": proposal["withdrawn_by"],
            "withdrawalRevisionId": proposal["withdrawal_revision_id"],
        }

    def _apply_proposal(self, proposal):
        try:
            revision = self._store.propose_team_memory(
                workspace=proposal["workspace"],
                bot_id=proposal["proposer_bot_id"],
                action=proposal["action"], kind=proposal["kind"],
                name=proposal["name"], detail=proposal["detail"],
                aliases=list(proposal["aliases"]),
                key=proposal["entry_key"])
        except Exception as exc:
            if isinstance(exc, ValueError):
                raise
            raise RuntimeError("memory proposal apply failed") from None
        return revision

    def list_proposals(self, *, workspace, principal_kind, person_id, is_owner,
                       status="pending"):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        if type(status) is not str or status not in (
                _PROPOSAL_STATUSES | {"all"}):
            raise ValueError("invalid query")
        rows = self._proposals.list(
            self.workspace, None if status == "all" else status)
        cards = [self._card_dict(row) for row in rows]
        return {
            "ok": True,
            "workspace": self.workspace,
            "ownerId": self.owner_id,
            "status": status,
            "count": len(cards),
            "pendingCount": self._proposals.count_pending(self.workspace),
            "proposals": cards,
        }

    def get_proposal(self, *, workspace, proposal_id, principal_kind,
                     person_id, is_owner):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        pid = self._proposal_id(proposal_id)
        proposal = self._proposals.get(self.workspace, pid)
        if proposal is None:
            raise ProposalNotFound146("proposal not found")
        return {
            "ok": True,
            "workspace": self.workspace,
            "proposalId": pid,
            "proposal": self._card_dict(proposal),
        }

    def decide_proposal(self, *, workspace, proposal_id, decision,
                        principal_kind, person_id, is_owner, note=None):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        pid = self._proposal_id(proposal_id)
        if type(decision) is not str or decision not in (
                "approve", "reject", "withdraw"):
            raise ValueError("invalid decision")
        note_s = self._note(note)
        with self._lock:
            proposal = self._proposals.get(self.workspace, pid)
            if proposal is None:
                raise ProposalNotFound146("proposal not found")
            status = proposal["status"]
            if status == "pending":
                if decision == "approve":
                    revision = self._apply_proposal(proposal)
                    updated = self._proposals.mark_decided(
                        self.workspace, pid, expected_status="pending",
                        new_status="approved", decided_by=self.owner_id,
                        note=note_s,
                        applied_revision_id=revision.get("revisionId"))
                elif decision == "reject":
                    updated = self._proposals.mark_decided(
                        self.workspace, pid, expected_status="pending",
                        new_status="rejected", decided_by=self.owner_id,
                        note=note_s)
                else:  # withdraw pending proposal
                    updated = self._proposals.mark_decided(
                        self.workspace, pid, expected_status="pending",
                        new_status="withdrawn", decided_by=self.owner_id,
                        note=note_s)
            elif status == "approved":
                if decision != "withdraw" or proposal["action"] != "save":
                    raise ProposalConflict146("proposal already decided")
                # Owner revocation of an approved shared save becomes a
                # store-level forget through the same proposal path.
                forget_args = {
                    "action": "forget", "kind": proposal["kind"],
                    "name": proposal["name"], "detail": proposal["detail"],
                    "aliases": list(proposal["aliases"]),
                    "key": proposal["entry_key"],
                }
                revision = self._store.propose_team_memory(
                    workspace=self.workspace,
                    bot_id=proposal["proposer_bot_id"], **forget_args)
                updated = self._proposals.mark_withdrawn_approved(
                    self.workspace, pid, withdrawn_by=self.owner_id,
                    withdrawal_revision_id=revision.get("revisionId"),
                    note=note_s)
            else:
                raise ProposalConflict146("proposal already decided")
        return {
            "ok": True,
            "workspace": self.workspace,
            "proposalId": pid,
            "decision": decision,
            "proposal": self._card_dict(updated),
        }
