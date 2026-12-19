"""Pure-stdlib headless Agent Tool Loop, Human Approval Gate & Guardrails (Step 77).

SQLite backend strictly enforces ``PRAGMA journal_mode=PERSIST`` and zero
plaintext credential persistence. No UI, no tkinter, no external packages.
"""

from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import inspect
import json
import os
from pathlib import Path
import re
import sqlite3
import threading
import unicodedata
import uuid
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from collab68 import contains_secret, validate_db_path
from providers29 import SECRET_PATTERNS as _PROVIDER_SECRET_PATTERNS

try:
    TAIPEI_TZ = ZoneInfo("Asia/Taipei")
except (ZoneInfoNotFoundError, OSError):
    TAIPEI_TZ = timezone(timedelta(hours=8), name="Asia/Taipei")

WEEKDAYS_ZH = ("一", "二", "三", "四", "五", "六", "日")
DEFAULT_MAX_STEPS = 8
DEFAULT_READ_LIMIT = 4000
MAX_READ_LIMIT = 32000
_PREVIEW_CHARS = 2000
_BUILTIN_TOOLS = frozenset({"find_tool", "use_tool", "tool_result_read", "create_options_card"})
_TOOL_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")

_ZERO_WIDTH_EXTRA = frozenset({
    "\u00ad", "\u034f", "\u061c", "\u180e", "\u200b", "\u200c", "\u200d",
    "\u200e", "\u200f", "\u2060", "\u2061", "\u2062", "\u2063", "\u2064", "\ufeff",
})

_PEM_BLOCK_RE = re.compile(
    r"-----\s*BEGIN\s+[A-Z0-9 ]*PRIVATE\s+KEY(?:\s+BLOCK)?\s*-----"
    r"[\s\S]*?"
    r"(?:-----\s*END\s+[A-Z0-9 ]*PRIVATE\s+KEY(?:\s+BLOCK)?\s*-----|$)",
    re.IGNORECASE,
)

_TOKEN_REDACT_PATTERNS = (
    *_PROVIDER_SECRET_PATTERNS[:-2],  # prefix & bearer patterns (skip generic KV handled below)
    re.compile(r"\b(?:sk|sk_live|sk_test|ghp|github_pat|glpat|npm|hf)[-_][A-Za-z0-9_-]{6,}\b", re.I),
    re.compile(r"\bSG\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\b"),
    re.compile(r"\bya29\.[A-Za-z0-9_.-]{8,}\b"),
    re.compile(r"\bAIza[0-9A-Za-z_-]{8,}\b"),
    re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{12,}\b"),
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{4,}\b"),
    re.compile(r"\bBearer\s+(\[REDACTED\]|\$\{[^}]+\}|<[^>]+>|[^\s,;\"'`\)\]\}]{4,})", re.I),
    re.compile(r"\bBasic\s+(\[REDACTED\]|\$\{[^}]+\}|<[^>]+>|[^\s,;\"'`\)\]\}]{4,})", re.I),
    re.compile(r"((?:postgres(?:ql)?|mysql|mariadb|mongodb(?:\+srv)?|redis|rediss|amqp|amqps|mssql|https?|ftp)://[^:/@\s]+:)([^@\s]+)(@)", re.I),
)

_KV_REDACT_RE = re.compile(
    r"(?i)(\b(?:password|passwd|pwd|api[_-]?key|apikey|access[_-]?token|auth[_-]?token|"
    r"refresh[_-]?token|client[_-]?secret|private[_-]?key|secret[_-]?key|db[_-]?pass(?:word)?|"
    r"access[_-]?key|secret|token)\s*[:=]\s*)"
    r"(?:\"([^\"]+)\"|'([^']+)'|(\[REDACTED\]|\$\{[^}]+\}|<[^>]+>|[^\s,;\)\]\}]+))"
)

_ZH_KV_REDACT_RE = re.compile(
    r"((?:密碼|金鑰|密鑰|權杖|通行碼|口令)\s*[：:=]\s*)"
    r"(?:\"([^\"]+)\"|'([^']+)'|(\[REDACTED\]|\$\{[^}]+\}|<[^>]+>|[^\s,;\)\]\}，。；、]+))"
)

_PLACEHOLDER_RE = re.compile(
    r"env:[A-Za-z_][A-Za-z0-9_]*|<YOUR_(?:API_KEY|KEY|TOKEN|PASSWORD|SECRET)>|"
    r"\$\{[A-Z_][A-Z0-9_]*\}|\*{3,}|\[REDACTED\]"
)

_TOOL_FENCE_RE = re.compile(r"```(?:json)?\s*(\{.*?\})\s*```", re.DOTALL | re.IGNORECASE)
_TOOL_XML_RE = re.compile(r"<tool_call>\s*(\{.*?\})\s*</tool_call>", re.DOTALL | re.IGNORECASE)


class CancelledError(RuntimeError):
    """Raised when a turn or resume operation is aborted via cancel_event."""


TurnCancelledError = CancelledError


def _strip_zero_width(text):
    norm = unicodedata.normalize("NFKC", text)
    return "".join(ch for ch in norm if ch not in _ZERO_WIDTH_EXTRA and unicodedata.category(ch) != "Cf")


def _is_safe_placeholder(val):
    cleaned = val.strip().strip("\"'")
    return _PLACEHOLDER_RE.fullmatch(cleaned) is not None


def redact_credentials(text):
    """Scan text for credentials/secrets and mask them with ``[REDACTED]``.

    Returns ``(redacted_text, was_redacted)``. Preserves safe placeholders
    such as ``env:VAR`` and ``[REDACTED]``.
    """
    raw = str(text or "")
    if not raw:
        return "", False

    def _redact_pass(src):
        out = _PEM_BLOCK_RE.sub("[REDACTED]", src)

        def _mask_uri(m):
            return m.group(1) + "[REDACTED]" + m.group(3)

        for pat in _TOKEN_REDACT_PATTERNS:
            if pat.groups == 3:
                out = pat.sub(_mask_uri, out)
            elif pat.groups == 1:
                def _mask_grp(m):
                    val = m.group(1)
                    if _is_safe_placeholder(val):
                        return m.group(0)
                    full = m.group(0)
                    return full.replace(val, "[REDACTED]", 1)
                out = pat.sub(_mask_grp, out)
            else:
                out = pat.sub(lambda m: m.group(0) if _is_safe_placeholder(m.group(0)) else "[REDACTED]", out)

        def _mask_kv(m):
            prefix = m.group(1)
            val = m.group(2) if m.group(2) is not None else (m.group(3) if m.group(3) is not None else m.group(4))
            if not val or len(val) < 4 or _is_safe_placeholder(val):
                return m.group(0)
            return prefix + "[REDACTED]"

        out = _KV_REDACT_RE.sub(_mask_kv, out)
        out = _ZH_KV_REDACT_RE.sub(_mask_kv, out)
        return out

    redacted = _redact_pass(raw)
    if contains_secret(redacted):
        # Defeat zero-width / NFKC obfuscation bypasses on a normalized pass.
        redacted = _redact_pass(_strip_zero_width(redacted))
    if contains_secret(redacted):
        redacted = "[REDACTED]"
    return redacted, redacted != raw


def _req_text(value, field, *, max_len=32000):
    if type(value) is not str or not value.strip() or "\x00" in value or len(value) > max_len:
        raise ValueError(f"invalid {field}")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(f"invalid {field}") from exc
    return value.strip()


def _req_text_keep_edges(value, field, *, max_len=32000):
    """Validate text but keep leading/trailing whitespace, newlines and formatting."""
    if type(value) is not str or not value.strip() or "\x00" in value or len(value) > max_len:
        raise ValueError(f"invalid {field}")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(f"invalid {field}") from exc
    return value


def _req_str(value, field, *, max_len=256):
    cleaned = _req_text(value, field, max_len=max_len)
    if contains_secret(cleaned):
        raise ValueError(f"credential rejected in {field}")
    return cleaned


def _opt_str(value, field, *, max_len=4000):
    if value is None:
        return None
    if type(value) is not str or "\x00" in value or len(value) > max_len:
        raise ValueError(f"invalid {field}")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(f"invalid {field}") from exc
    return value


def _req_bool(value, field):
    if type(value) is not bool:
        raise ValueError(f"invalid {field}")
    return value


def _req_nonneg_int(value, field, *, minimum=0, maximum=None):
    if type(value) is not int or value < minimum:
        raise ValueError(f"invalid {field}")
    if maximum is not None and value > maximum:
        raise ValueError(f"invalid {field}")
    return value


def _aware_dt(value):
    if type(value) is not datetime or value.utcoffset() is None:
        raise ValueError("clock must return a timezone-aware datetime")
    return value


def format_taipei_time(dt=None):
    """Format an aware datetime (or current time) in exact Asia/Taipei (UTC+08:00) + weekday."""
    now = datetime.now(TAIPEI_TZ) if dt is None else _aware_dt(dt)
    local = now.astimezone(TAIPEI_TZ)
    wd = WEEKDAYS_ZH[local.weekday()]
    return f"{local.strftime('%Y-%m-%d %H:%M:%S')}（星期{wd}，Asia/Taipei UTC+08:00）"


def should_wake_in_room(sender_is_bot, mention_ids, *, depth, max_bot_hops=1):
    """Room anti-loop guard.

    - Requires at least one non-empty mention ID.
    - Human messages (``sender_is_bot=False``) wake mentioned bots.
    - Bot messages (``sender_is_bot=True``) only wake mentioned bots when
      ``depth < max_bot_hops`` (default ``max_bot_hops=1`` stops bot-to-bot loops
      at depth 1 while blocking all bot replies when ``max_bot_hops=0``).
    """
    _req_bool(sender_is_bot, "sender_is_bot")
    _req_nonneg_int(depth, "depth", minimum=0)
    _req_nonneg_int(max_bot_hops, "max_bot_hops", minimum=0)

    if mention_ids is None:
        return False
    if isinstance(mention_ids, (str, bytes, dict)):
        raise ValueError("mention_ids must be a sequence of bot IDs")
    cleaned = []
    for item in mention_ids:
        if type(item) is not str or "\x00" in item:
            raise ValueError("invalid mention_id")
        s = item.strip()
        if s:
            cleaned.append(s)
    if not cleaned:
        return False
    if not sender_is_bot:
        return True
    return depth < max_bot_hops


def _connect_persist(path, *, timeout=30.0):
    """Open a file-backed SQLite connection enforcing PRAGMA journal_mode=PERSIST."""
    validated = validate_db_path(path)
    validated.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(str(validated), timeout=timeout, isolation_level=None)
    try:
        db.execute("PRAGMA busy_timeout=30000")
        row = db.execute("PRAGMA journal_mode=PERSIST").fetchone()
        if not row or str(row[0]).lower() != "persist":
            raise RuntimeError("SQLite database requires PERSIST journal mode")
        return db
    except Exception:
        db.close()
        raise


def _check_cancelled(cancel_event):
    if cancel_event is not None and cancel_event.is_set():
        raise CancelledError("turn cancelled")


def _call_model_interruptible(model_fn, messages, cancel_event, call_context=None):
    """Invoke ``model_fn(messages)`` while watching ``cancel_event`` for real interruption."""
    _check_cancelled(cancel_event)
    kwargs = {}
    try:
        sig = inspect.signature(model_fn)
        if "cancel_event" in sig.parameters:
            kwargs["cancel_event"] = cancel_event
        if call_context is not None and "call_context" in sig.parameters:
            kwargs["call_context"] = call_context
    except (TypeError, ValueError):
        pass

    if cancel_event is None:
        return model_fn(messages, **kwargs)

    done = threading.Event()
    box = {}

    def _worker():
        try:
            box["result"] = model_fn(messages, **kwargs)
        except BaseException as exc:
            box["error"] = exc
        finally:
            done.set()

    t = threading.Thread(target=_worker, daemon=True)
    t.start()
    while not done.wait(0.01):
        if cancel_event.is_set():
            raise CancelledError("turn cancelled during model generation")
    if cancel_event.is_set():
        raise CancelledError("turn cancelled before persistence")
    if "error" in box:
        raise box["error"]
    return box.get("result")


class ApprovalGateStore77:
    """Persistent SQLite (PERSIST) store for approvals, tool results, and turn state."""

    def __init__(self, path, *, clock=None):
        self._path = validate_db_path(path)
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable")
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._init_schema()

    def _now_iso(self):
        dt = _aware_dt(self._clock()).astimezone(timezone.utc)
        return dt.isoformat(timespec="microseconds")

    def _connect(self):
        return _connect_persist(self._path)

    @contextmanager
    def _transaction(self):
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise
            else:
                db.execute("COMMIT")

    def _init_schema(self):
        ddl_statements = (
            """CREATE TABLE IF NOT EXISTS fish_approvals77 (
                id TEXT PRIMARY KEY,
                workspace TEXT NOT NULL,
                turn_id TEXT NOT NULL DEFAULT '',
                bot_id TEXT NOT NULL,
                kind TEXT NOT NULL CHECK(kind IN ('tool_approval', 'options_card')),
                tool_name TEXT NOT NULL DEFAULT '',
                args_json TEXT NOT NULL DEFAULT '{}',
                title TEXT NOT NULL,
                detail TEXT NOT NULL DEFAULT '',
                options_json TEXT NOT NULL DEFAULT '[]',
                status TEXT NOT NULL CHECK(status IN ('pending', 'approved', 'denied')),
                decision_by TEXT,
                selected_option TEXT,
                note TEXT,
                created_at TEXT NOT NULL,
                decided_at TEXT
            )""",
            "CREATE INDEX IF NOT EXISTS idx_approvals77_ws_status ON fish_approvals77(workspace, status)",
            "CREATE INDEX IF NOT EXISTS idx_approvals77_ws_turn ON fish_approvals77(workspace, turn_id)",
            """CREATE TABLE IF NOT EXISTS fish_tool_results77 (
                id TEXT PRIMARY KEY,
                workspace TEXT NOT NULL,
                bot_id TEXT NOT NULL,
                turn_id TEXT NOT NULL DEFAULT '',
                tool_name TEXT NOT NULL,
                content TEXT NOT NULL,
                byte_len INTEGER NOT NULL,
                char_len INTEGER NOT NULL,
                redacted INTEGER NOT NULL DEFAULT 0 CHECK(redacted IN (0, 1)),
                created_at TEXT NOT NULL
            )""",
            "CREATE INDEX IF NOT EXISTS idx_tool_results77_ws_bot ON fish_tool_results77(workspace, bot_id)",
            """CREATE TABLE IF NOT EXISTS fish_agent_turns77 (
                turn_id TEXT PRIMARY KEY,
                workspace TEXT NOT NULL,
                bot_id TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN (
                    'running', 'awaiting_approval', 'completed', 'denied', 'max_steps_exceeded', 'failed'
                )),
                step_count INTEGER NOT NULL DEFAULT 0,
                max_steps INTEGER NOT NULL DEFAULT 8,
                messages_json TEXT NOT NULL,
                pending_approval_id TEXT,
                pending_tool TEXT,
                pending_args_json TEXT,
                tool_executed INTEGER NOT NULL DEFAULT 0 CHECK(tool_executed IN (0, 1)),
                tool_result_id TEXT,
                tool_output_json TEXT,
                final_reply TEXT,
                tool_trace_json TEXT NOT NULL DEFAULT '[]',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                thread_id TEXT
            )""",
            "CREATE INDEX IF NOT EXISTS idx_agent_turns77_ws_bot ON fish_agent_turns77(workspace, bot_id)",
        )
        with self._transaction() as db:
            for stmt in ddl_statements:
                db.execute(stmt)
            columns = {row[1] for row in db.execute(
                "PRAGMA table_info(fish_agent_turns77)").fetchall()}
            if "thread_id" not in columns:
                db.execute("ALTER TABLE fish_agent_turns77 ADD COLUMN thread_id TEXT")

    @staticmethod
    def _row_to_approval(row):
        return {
            "approvalId": row[0],
            "workspace": row[1],
            "turnId": row[2],
            "botId": row[3],
            "kind": row[4],
            "tool": row[5],
            "args": json.loads(row[6] or "{}"),
            "title": row[7],
            "detail": row[8],
            "options": json.loads(row[9] or "[]"),
            "status": row[10],
            "decisionBy": row[11],
            "selectedOption": row[12],
            "note": row[13],
            "createdAt": row[14],
            "decidedAt": row[15],
        }

    def create_tool_approval(self, workspace, bot_id, turn_id, tool_name, args, *, title=None, detail=None):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        tid = _req_str(turn_id, "turn_id")
        tname = _req_str(tool_name, "tool_name")
        if type(args) is not dict:
            raise ValueError("args must be a JSON object")
        raw_args = json.dumps(args, ensure_ascii=False, sort_keys=True)
        safe_args_json, _ = redact_credentials(raw_args)
        # Ensure args_json remains valid JSON even after redaction
        try:
            json.loads(safe_args_json)
        except ValueError:
            safe_args_json = json.dumps({"redacted": True}, ensure_ascii=False)

        safe_title, _ = redact_credentials(title or f"Approval required: {tname}")
        safe_detail, _ = redact_credentials(detail if detail is not None else safe_args_json)
        approval_id = "apr-" + uuid.uuid4().hex[:16]
        now_iso = self._now_iso()

        with self._transaction() as db:
            db.execute(
                """INSERT INTO fish_approvals77(
                    id, workspace, turn_id, bot_id, kind, tool_name, args_json,
                    title, detail, options_json, status, created_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?, 'pending', ?)""",
                (
                    approval_id, ws, tid, bot, "tool_approval", tname, safe_args_json,
                    safe_title[:200], safe_detail[:4000], json.dumps(["approved", "denied"]), now_iso,
                ),
            )
            row = db.execute("SELECT * FROM fish_approvals77 WHERE id=?", (approval_id,)).fetchone()
        return self._row_to_approval(row)

    def create_options_card(self, workspace, bot_id, title, options, *, detail="", turn_id=""):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        raw_title = _req_str(title, "title", max_len=200)
        safe_title, _ = redact_credentials(raw_title)
        raw_detail = _opt_str(detail, "detail", max_len=4000) or ""
        safe_detail, _ = redact_credentials(raw_detail)
        tid = "" if turn_id == "" else _req_str(turn_id, "turn_id")

        if type(options) not in (list, tuple) or not 1 <= len(options) <= 6:
            raise ValueError("options must contain 1 to 6 items")
        clean_opts = []
        for opt in options:
            if type(opt) is not str or not opt.strip() or "\x00" in opt or len(opt) > 60:
                raise ValueError("invalid option")
            safe_opt, _ = redact_credentials(opt.strip())
            if safe_opt not in clean_opts:
                clean_opts.append(safe_opt)
        if not 1 <= len(clean_opts) <= 6:
            raise ValueError("options must contain 1 to 6 unique items")

        approval_id = "card-" + uuid.uuid4().hex[:16]
        now_iso = self._now_iso()
        with self._transaction() as db:
            db.execute(
                """INSERT INTO fish_approvals77(
                    id, workspace, turn_id, bot_id, kind, tool_name, args_json,
                    title, detail, options_json, status, created_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?, 'pending', ?)""",
                (
                    approval_id, ws, tid, bot, "options_card", "create_options_card",
                    json.dumps({"title": safe_title, "options": clean_opts, "detail": safe_detail}, ensure_ascii=False),
                    safe_title, safe_detail, json.dumps(clean_opts, ensure_ascii=False), now_iso,
                ),
            )
            row = db.execute("SELECT * FROM fish_approvals77 WHERE id=?", (approval_id,)).fetchone()
        return self._row_to_approval(row)

    def get_approval(self, workspace, approval_id):
        ws = _req_str(workspace, "workspace")
        aid = _req_str(approval_id, "approval_id")
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT * FROM fish_approvals77 WHERE id=? AND workspace=?",
                (aid, ws),
            ).fetchone()
        return self._row_to_approval(row) if row else None

    def list_approvals(self, workspace, *, status=None, bot_id=None):
        ws = _req_str(workspace, "workspace")
        clauses = ["workspace=?"]
        params = [ws]
        if status is not None:
            if status not in ("pending", "approved", "denied"):
                raise ValueError("invalid approval status")
            clauses.append("status=?")
            params.append(status)
        if bot_id is not None:
            clauses.append("bot_id=?")
            params.append(_req_str(bot_id, "bot_id"))
        sql = "SELECT * FROM fish_approvals77 WHERE " + " AND ".join(clauses) + " ORDER BY created_at ASC"
        with closing(self._connect()) as db:
            rows = db.execute(sql, tuple(params)).fetchall()
        return [self._row_to_approval(r) for r in rows]

    def decide(
        self,
        workspace,
        approval_id,
        *,
        caller_bot,
        is_person,
        decision,
        selected_option=None,
        note=None,
        is_chief=False,
    ):
        """Approve or deny a pending approval request.

        Only ``type(is_person) is bool and is_person is True`` is permitted.
        Any bot (even ``is_chief=True``) raises ``PermissionError("human decision required")``.
        """
        if type(is_person) is not bool or is_person is not True:
            raise PermissionError("human decision required")
        ws = _req_str(workspace, "workspace")
        aid = _req_str(approval_id, "approval_id")
        actor = _req_str(caller_bot, "caller_bot")
        if type(decision) is not str or decision not in ("approved", "denied"):
            raise ValueError("decision must be 'approved' or 'denied'")

        opt_val = None
        if selected_option is not None:
            if type(selected_option) is not str or not selected_option.strip() or "\x00" in selected_option:
                raise ValueError("invalid selected_option")
            opt_val = selected_option.strip()

        safe_note = None
        if note is not None:
            raw_note = _opt_str(note, "note", max_len=1000)
            safe_note, _ = redact_credentials(raw_note)

        with self._transaction() as db:
            row = db.execute("SELECT * FROM fish_approvals77 WHERE id=?", (aid,)).fetchone()
            if row is None:
                raise ValueError("approval not found")
            current = self._row_to_approval(row)
            if current["workspace"] != ws:
                raise PermissionError("approval workspace mismatch")

            if current["kind"] == "options_card" and decision == "approved":
                if not opt_val or opt_val not in current["options"]:
                    raise ValueError("selected_option must match one of the card options")
            elif current["kind"] == "tool_approval" and opt_val is not None:
                if opt_val not in current["options"]:
                    raise ValueError("invalid selected_option")

            if current["status"] == "pending":
                now_iso = self._now_iso()
                db.execute(
                    """UPDATE fish_approvals77
                       SET status=?, decision_by=?, selected_option=?, note=?, decided_at=?
                       WHERE id=? AND workspace=? AND status='pending'""",
                    (decision, actor, opt_val, safe_note, now_iso, aid, ws),
                )
                updated = db.execute("SELECT * FROM fish_approvals77 WHERE id=?", (aid,)).fetchone()
                out = self._row_to_approval(updated)
                out["idempotent"] = False
                return out

            if current["status"] == decision and (opt_val is None or opt_val == current["selectedOption"]):
                current["idempotent"] = True
                return current

            raise ValueError(f"approval already decided as {current['status']}")

    def save_tool_result(self, workspace, bot_id, tool_name, content, *, turn_id=""):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        tname = _req_str(tool_name, "tool_name")
        tid = "" if turn_id == "" else _req_str(turn_id, "turn_id")

        if type(content) is str:
            raw_text = content
        else:
            raw_text = json.dumps(content, ensure_ascii=False)

        safe_text, was_redacted = redact_credentials(raw_text)
        result_id = "res-" + uuid.uuid4().hex[:16]
        byte_len = len(safe_text.encode("utf-8", errors="replace"))
        char_len = len(safe_text)
        now_iso = self._now_iso()

        with self._transaction() as db:
            db.execute(
                """INSERT INTO fish_tool_results77(
                    id, workspace, bot_id, turn_id, tool_name, content,
                    byte_len, char_len, redacted, created_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (result_id, ws, bot, tid, tname, safe_text, byte_len, char_len, int(was_redacted), now_iso),
            )
        return {
            "resultId": result_id,
            "tool": tname,
            "charLen": char_len,
            "byteLen": byte_len,
            "redacted": was_redacted,
        }

    def read_tool_result(self, workspace, caller_bot, result_id, *, offset=0, limit=DEFAULT_READ_LIMIT):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(caller_bot, "caller_bot")
        rid = _req_str(result_id, "result_id")
        off = _req_nonneg_int(offset, "offset", minimum=0)
        lim = _req_nonneg_int(limit, "limit", minimum=1, maximum=MAX_READ_LIMIT)

        with closing(self._connect()) as db:
            row = db.execute(
                """SELECT workspace, bot_id, tool_name, content, char_len, redacted, created_at
                   FROM fish_tool_results77 WHERE id=?""",
                (rid,),
            ).fetchone()
        if row is None:
            raise ValueError("tool result not found")
        row_ws, row_bot, tool_name, content, char_len, redacted_flag, created_at = row
        if row_ws != ws or row_bot != bot:
            raise PermissionError("tool result ownership mismatch")

        chunk = content[off : off + lim]
        next_off = off + len(chunk) if (off + len(chunk)) < char_len else None
        return {
            "resultId": rid,
            "tool": tool_name,
            "offset": off,
            "limit": lim,
            "totalChars": char_len,
            "nextOffset": next_off,
            "hasMore": next_off is not None,
            "content": chunk,
            "redacted": bool(redacted_flag),
            "createdAt": created_at,
        }

    def save_turn(
        self,
        *,
        turn_id,
        workspace,
        bot_id,
        status,
        step_count,
        max_steps,
        messages,
        tool_trace,
        pending_approval_id=None,
        pending_tool=None,
        pending_args=None,
        tool_executed=False,
        tool_result_id=None,
        tool_output=None,
        final_reply=None,
        thread_id=None,
    ):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        tid = _req_str(turn_id, "turn_id")
        thread = None if thread_id is None else _req_str(thread_id, "thread_id", max_len=100)
        now_iso = self._now_iso()
        safe_messages = []
        for m in messages:
            if isinstance(m, dict) and type(m.get("content")) is str:
                red_c, _ = redact_credentials(m["content"])
                safe_messages.append({**m, "content": red_c})
            else:
                safe_messages.append(m)
        msgs_json = json.dumps(safe_messages, ensure_ascii=False)
        trace_json = json.dumps(tool_trace, ensure_ascii=False)
        if pending_args is not None:
            raw_pargs = json.dumps(pending_args, ensure_ascii=False)
            pargs_json, _ = redact_credentials(raw_pargs)
            try:
                json.loads(pargs_json)
            except ValueError:
                pargs_json = json.dumps({"redacted": True}, ensure_ascii=False)
        else:
            pargs_json = None
        tout_json = json.dumps(tool_output, ensure_ascii=False) if tool_output is not None else None

        with self._transaction() as db:
            existing = db.execute(
                "SELECT created_at FROM fish_agent_turns77 WHERE turn_id=?",
                (tid,),
            ).fetchone()
            created_at = existing[0] if existing else now_iso
            db.execute(
                """INSERT INTO fish_agent_turns77(
                    turn_id, workspace, bot_id, status, step_count, max_steps,
                    messages_json, pending_approval_id, pending_tool, pending_args_json,
                    tool_executed, tool_result_id, tool_output_json, final_reply,
                    tool_trace_json, created_at, updated_at, thread_id
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(turn_id) DO UPDATE SET
                    status=excluded.status,
                    step_count=excluded.step_count,
                    messages_json=excluded.messages_json,
                    pending_approval_id=excluded.pending_approval_id,
                    pending_tool=excluded.pending_tool,
                    pending_args_json=excluded.pending_args_json,
                    tool_executed=excluded.tool_executed,
                    tool_result_id=excluded.tool_result_id,
                    tool_output_json=excluded.tool_output_json,
                    final_reply=excluded.final_reply,
                    tool_trace_json=excluded.tool_trace_json,
                    updated_at=excluded.updated_at,
                    thread_id=COALESCE(excluded.thread_id, fish_agent_turns77.thread_id)""",
                (
                    tid, ws, bot, status, int(step_count), int(max_steps),
                    msgs_json, pending_approval_id, pending_tool, pargs_json,
                    int(bool(tool_executed)), tool_result_id, tout_json, final_reply,
                    trace_json, created_at, now_iso, thread,
                ),
            )

    def get_turn(self, workspace, turn_id):
        ws = _req_str(workspace, "workspace")
        tid = _req_str(turn_id, "turn_id")
        with closing(self._connect()) as db:
            row = db.execute(
                """SELECT turn_id, workspace, bot_id, status, step_count, max_steps,
                          messages_json, pending_approval_id, pending_tool,
                          pending_args_json, tool_executed, tool_result_id,
                          tool_output_json, final_reply, tool_trace_json,
                          created_at, updated_at, thread_id
                   FROM fish_agent_turns77 WHERE turn_id=?""",
                (tid,),
            ).fetchone()
        if row is None:
            return None
        if row[1] != ws:
            raise PermissionError("turn workspace mismatch")
        return {
            "turnId": row[0],
            "workspace": row[1],
            "botId": row[2],
            "status": row[3],
            "stepCount": row[4],
            "maxSteps": row[5],
            "messages": json.loads(row[6] or "[]"),
            "pendingApprovalId": row[7],
            "pendingTool": row[8],
            "pendingArgs": json.loads(row[9]) if row[9] is not None else None,
            "toolExecuted": bool(row[10]),
            "toolResultId": row[11],
            "toolOutput": json.loads(row[12]) if row[12] is not None else None,
            "finalReply": row[13],
            "toolTrace": json.loads(row[14] or "[]"),
            "createdAt": row[15],
            "updatedAt": row[16],
            "threadId": row[17],
        }

    def claim_approved_tool_execution(self, workspace, turn_id):
        """Atomically mark a paused turn's pending tool as claimed for single execution."""
        ws = _req_str(workspace, "workspace")
        tid = _req_str(turn_id, "turn_id")
        now_iso = self._now_iso()
        with self._transaction() as db:
            cur = db.execute(
                """UPDATE fish_agent_turns77
                   SET tool_executed=1, updated_at=?
                   WHERE turn_id=? AND workspace=? AND status='awaiting_approval' AND tool_executed=0""",
                (now_iso, tid, ws),
            )
            return cur.rowcount == 1

    def record_executed_tool_output(self, workspace, turn_id, *, result_id, tool_output):
        ws = _req_str(workspace, "workspace")
        tid = _req_str(turn_id, "turn_id")
        now_iso = self._now_iso()
        with self._transaction() as db:
            db.execute(
                """UPDATE fish_agent_turns77
                   SET tool_result_id=?, tool_output_json=?, updated_at=?
                   WHERE turn_id=? AND workspace=?""",
                (result_id, json.dumps(tool_output, ensure_ascii=False), now_iso, tid, ws),
            )


@dataclass(frozen=True)
class ToolSpec77:
    name: str
    description: str
    handler: object
    requires_approval: bool = False
    parameters: dict = field(default_factory=dict)
    builtin: bool = False
    precheck: object = None


class AgentToolCatalog77:
    """Tool registry with built-in find_tool / use_tool / tool_result_read / create_options_card."""

    def __init__(self):
        self._tools = {}
        self._register_builtins()

    def _register_builtins(self):
        self._tools["find_tool"] = ToolSpec77(
            name="find_tool",
            description="Search available tools by keyword query and return matching specs.",
            handler=self._builtin_find_tool,
            requires_approval=False,
            parameters={"query": "string (optional)", "limit": "integer (1-50, optional)"},
            builtin=True,
        )
        self._tools["use_tool"] = ToolSpec77(
            name="use_tool",
            description="Invoke a registered tool by name and args (approval policy still enforced).",
            handler=self._builtin_use_tool,
            requires_approval=False,
            parameters={"tool": "string (required)", "args": "object (optional)"},
            builtin=True,
        )
        self._tools["tool_result_read"] = ToolSpec77(
            name="tool_result_read",
            description="Read paginated output from a previously saved tool result owned by this bot.",
            handler=None,
            requires_approval=False,
            parameters={"result_id": "string", "offset": "integer >= 0", "limit": "integer (1-32000)"},
            builtin=True,
        )
        self._tools["create_options_card"] = ToolSpec77(
            name="create_options_card",
            description="Pause turn and send a human-decision options card to fish_approvals77.",
            handler=None,
            requires_approval=False,
            parameters={"title": "string", "options": "list[str] (1-6 items)", "detail": "string (optional)"},
            builtin=True,
        )

    def _builtin_find_tool(self, args):
        if type(args) is not dict:
            raise ValueError("find_tool args must be an object")
        query = str(args.get("query") or "")
        limit = args.get("limit", 10)
        return self.find(query=query, limit=limit)

    def _builtin_use_tool(self, args):
        # AgentTurnRunner77 unwraps use_tool before checking requires_approval;
        # direct calls still respect requires_approval fail-closed.
        if type(args) is not dict:
            raise ValueError("use_tool args must be an object")
        target = args.get("tool")
        sub_args = args.get("args") or {}
        spec = self.get(target)
        if spec is None or spec.name == "use_tool":
            raise ValueError(f"invalid target tool: {target}")
        if spec.requires_approval or spec.name in ("create_options_card", "tool_result_read"):
            raise PermissionError(f"tool {spec.name} requires runner context / approval gate")
        return spec.handler(sub_args)

    def register(self, name, *, description="", parameters=None, handler,
                 requires_approval=False, precheck=None):
        if type(name) is not str or not _TOOL_NAME_RE.fullmatch(name):
            raise ValueError("invalid tool name")
        if name in _BUILTIN_TOOLS:
            raise ValueError(f"cannot override built-in tool: {name}")
        if not callable(handler):
            raise ValueError("handler must be callable")
        if type(requires_approval) is not bool:
            raise ValueError("requires_approval must be a strict bool")
        if parameters is not None and type(parameters) is not dict:
            raise ValueError("parameters must be a dict")
        if precheck is not None and not callable(precheck):
            raise ValueError("precheck must be callable")
        self._tools[name] = ToolSpec77(
            name=name,
            description=str(description or ""),
            handler=handler,
            requires_approval=requires_approval,
            parameters=dict(parameters or {}),
            builtin=False,
            precheck=precheck,
        )

    def get(self, name):
        if type(name) is not str:
            return None
        return self._tools.get(name)

    def list_tools(self):
        return [
            {
                "name": s.name,
                "description": s.description,
                "requiresApproval": s.requires_approval,
                "parameters": dict(s.parameters),
                "builtin": s.builtin,
            }
            for s in self._tools.values()
        ]

    def find(self, query="", limit=10):
        if type(query) is not str:
            raise ValueError("query must be a string")
        lim = _req_nonneg_int(limit, "limit", minimum=1, maximum=50)
        tokens = [tok for tok in query.strip().lower().split() if tok]
        matches = []
        for s in self._tools.values():
            hay = f"{s.name} {s.description}".lower()
            if not tokens or all(tok in hay for tok in tokens):
                matches.append(
                    {
                        "name": s.name,
                        "description": s.description,
                        "requiresApproval": s.requires_approval,
                        "parameters": dict(s.parameters),
                    }
                )
        return {"tools": matches[:lim], "total": len(matches)}


def _parse_model_output(raw):
    """Parse model_fn output into ``('tool_call', tool, args)`` or ``('final', text)``."""
    if type(raw) is dict:
        if "choices" in raw and isinstance(raw["choices"], list) and raw["choices"]:
            msg = (raw["choices"][0] or {}).get("message") or {}
            content = msg.get("content")
            if type(content) is str:
                return _parse_model_output(content)
        if raw.get("type") == "tool_call":
            tool = raw.get("tool")
            args = raw.get("args") if raw.get("args") is not None else {}
            if type(tool) is not str or not tool.strip():
                raise ValueError("tool_call missing tool name")
            if type(args) is not dict:
                raise ValueError("tool_call args must be a JSON object")
            return ("tool_call", tool.strip(), args)
        if raw.get("type") == "final":
            return ("final", str(raw.get("content") or raw.get("reply") or ""))
        if "reply" in raw:
            return ("final", str(raw["reply"] or ""))
        if "content" in raw:
            return ("final", str(raw["content"] or ""))
        return ("final", json.dumps(raw, ensure_ascii=False))

    if type(raw) is str:
        text = raw.strip()
        candidates = []
        if text.startswith("{") and text.endswith("}"):
            candidates.append(text)
        for m in _TOOL_FENCE_RE.finditer(text):
            candidates.append(m.group(1))
        for m in _TOOL_XML_RE.finditer(text):
            candidates.append(m.group(1))
        if not candidates:
            idx = text.find('{"type"')
            if idx != -1:
                try:
                    obj, _ = json.JSONDecoder().raw_decode(text[idx:])
                    if type(obj) is dict:
                        candidates.append(json.dumps(obj, ensure_ascii=False))
                except ValueError:
                    pass
        for cand in candidates:
            try:
                parsed = json.loads(cand)
            except ValueError:
                continue
            if type(parsed) is dict and parsed.get("type") in ("tool_call", "final"):
                return _parse_model_output(parsed)
        return ("final", text)

    raise ValueError("unsupported model_fn output type")


class AgentTurnRunner77:
    """Headless bounded agent tool loop with mandatory system-layer approval gate."""

    should_wake_in_room = staticmethod(should_wake_in_room)

    def __init__(self, store, catalog=None, *, clock=None, events=None,
                 context_condenser=None):
        """``events``: optional EventLog92; Step 132 writes turn-state events to it.

        ``context_condenser``: optional Step 154-compatible object exposing
        ``prepare_view(messages)``.  It only supplies a model-facing view; the
        original turn ``messages`` and ``save_turn`` records are never changed.
        """
        if events is not None and not (callable(getattr(events, "append", None))
                                       and callable(getattr(events, "prune", None))):
            raise ValueError("events must be an EventLog92")
        self.events = events
        if not isinstance(store, ApprovalGateStore77):
            raise ValueError("store must be an ApprovalGateStore77")
        self.store = store
        self.catalog = catalog if catalog is not None else AgentToolCatalog77()
        if not isinstance(self.catalog, AgentToolCatalog77):
            raise ValueError("catalog must be an AgentToolCatalog77")
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable")
        self._clock = clock or (lambda: datetime.now(TAIPEI_TZ))
        self.context_condenser = context_condenser

    def _emit(self, kind, workspace, **fields):
        """Step 132: reference-only turn event; never fails the turn."""
        if self.events is None:
            return None
        try:
            from turn_events132 import emit_turn
            return emit_turn(self.events, workspace=workspace, kind=kind, **fields)
        except Exception:
            return None

    def _taipei_banner(self):
        return format_taipei_time(self._clock())

    def _build_system_message(self, system_prompt):
        time_line = f"目前台灣時間：{self._taipei_banner()}"
        tools_summary = "\n".join(
            f"- {t['name']}{' [需人類審批]' if t['requiresApproval'] else ''}: {t['description']}"
            for t in self.catalog.list_tools()
        )
        parts = []
        if system_prompt and str(system_prompt).strip():
            parts.append(str(system_prompt).strip())
        parts.append(time_line)
        parts.append(
            "可用工具（如需呼叫工具，請僅回傳單一 JSON 物件 "
            '{"type": "tool_call", "tool": "<工具名>", "args": {...}}；'
            "若已完成，請直接輸出最終繁體中文回覆）：\n"
            + tools_summary
        )
        return {"role": "system", "content": "\n\n".join(parts)}

    def _refresh_system_time(self, messages):
        banner = f"目前台灣時間：{self._taipei_banner()}"
        updated = [dict(m) for m in messages]
        for m in updated:
            if m.get("role") == "system" and type(m.get("content")) is str:
                lines = m["content"].splitlines()
                replaced = False
                for i, ln in enumerate(lines):
                    if ln.startswith("目前台灣時間："):
                        lines[i] = banner
                        replaced = True
                        break
                if not replaced:
                    lines.insert(0, banner)
                m["content"] = "\n".join(lines)
                return updated
        return [{"role": "system", "content": banner}] + updated

    def _resolve_tool(self, tool_name, args):
        spec = self.catalog.get(tool_name)
        if spec is None:
            return None, tool_name, args, f"unknown tool: {tool_name}"
        if spec.name == "use_tool":
            if type(args) is not dict or type(args.get("tool")) is not str:
                return None, tool_name, args, "use_tool requires 'tool' string and optional 'args' object"
            target_name = args["tool"].strip()
            target_args = args.get("args") if args.get("args") is not None else {}
            if target_name == "use_tool":
                return None, target_name, target_args, "cannot nest use_tool"
            if type(target_args) is not dict:
                return None, target_name, {}, "use_tool target 'args' must be an object"
            target_spec = self.catalog.get(target_name)
            if target_spec is None:
                return None, target_name, target_args, f"unknown tool: {target_name}"
            return target_spec, target_spec.name, target_args, None
        return spec, spec.name, args, None

    def _execute_allowed_tool(self, *, workspace, bot_id, turn_id, spec, args, cancel_event):
        _check_cancelled(cancel_event)
        try:
            if spec.name == "tool_result_read":
                if type(args) is not dict:
                    raise ValueError("tool_result_read args must be an object")
                rid = args.get("result_id")
                offset = args.get("offset", 0)
                limit = args.get("limit", DEFAULT_READ_LIMIT)
                out = self.store.read_tool_result(workspace, bot_id, rid, offset=offset, limit=limit)
                _check_cancelled(cancel_event)
                return {"ok": True, "tool": spec.name, "output": out}, None

            from tool_context142 import bind_tool_context, current_tool_context
            base_context = current_tool_context() or {}
            with bind_tool_context(**{**base_context, "turn_id": turn_id}):
                raw_out = spec.handler(args)
            _check_cancelled(cancel_event)
            if (spec.requires_approval is True
                    and type(raw_out) is dict and raw_out.get("ok") is False
                    and ("code" in raw_out or "error" in raw_out)):
                raw_code = raw_out.get("code")
                code = (raw_code if type(raw_code) is str and raw_code.strip()
                        else "tool_error")
                raw_err = raw_out.get("error")
                safe_err, _ = redact_credentials(
                    raw_err if type(raw_err) is str and raw_err.strip()
                    else code)
                return {
                    "ok": False, "tool": spec.name,
                    "code": code, "error": safe_err[:300],
                }, None
            saved = self.store.save_tool_result(workspace, bot_id, spec.name, raw_out, turn_id=turn_id)
            safe_str = raw_out if type(raw_out) is str else json.dumps(raw_out, ensure_ascii=False)
            safe_str, _ = redact_credentials(safe_str)
            preview = safe_str[:_PREVIEW_CHARS]
            payload = {
                "ok": True,
                "tool": spec.name,
                "resultId": saved["resultId"],
                "totalChars": saved["charLen"],
                "redacted": saved["redacted"],
                "truncated": len(safe_str) > _PREVIEW_CHARS,
                "preview": preview,
            }
            return payload, saved["resultId"]
        except CancelledError:
            raise
        except Exception as exc:
            _check_cancelled(cancel_event)
            safe_err, _ = redact_credentials(f"{type(exc).__name__}: {exc}")
            return {"ok": False, "tool": spec.name, "error": safe_err}, None

    def _run_loop(
        self,
        *,
        turn_id,
        workspace,
        bot_id,
        messages,
        trace,
        start_step,
        max_steps,
        model_fn,
        cancel_event,
        approval_status=None,
        tool_executed=False,
        tool_result_id=None,
        tool_output=None,
        thread_id=None,
        state=None,
    ):
        ref = {"turn_id": turn_id, "bot_id": bot_id, "thread_id": thread_id}
        if state is not None:
            state.setdefault("messages", messages)
            state.setdefault("trace", trace)
        for step in range(start_step, max_steps + 1):
            if state is not None:
                state["step"] = step
            _check_cancelled(cancel_event)
            self._emit("reasoning", workspace, step=step, **ref)
            try:
                from tool_context142 import current_tool_context
                turn_context = current_tool_context() or {}
            except Exception:
                turn_context = {}
            context_room_id = (
                turn_context.get("room_id")
                if (turn_context.get("channel_kind") == "room"
                    and turn_context.get("workspace") == workspace
                    and turn_context.get("bot_id") == bot_id)
                else None)
            call_context = {
                "turnId": turn_id,
                "workspace": workspace,
                "botId": bot_id,
                "threadId": thread_id,
                "roomId": context_room_id,
                "step": step,
                "callIndex": step,
                "callToken": uuid.uuid4().hex,
            }
            view_messages = list(messages)
            if self.context_condenser is not None:
                try:
                    prepared = self.context_condenser.prepare_view(
                        list(messages))
                except Exception:
                    prepared = None
                if (type(prepared) is dict
                        and prepared.get("ok") is True
                        and type(prepared.get("messages")) is list
                        and prepared["messages"]):
                    view_messages = prepared["messages"]
            raw_reply = _call_model_interruptible(
                model_fn, view_messages, cancel_event, call_context)
            _check_cancelled(cancel_event)

            kind, payload, extra = None, None, None
            parsed = _parse_model_output(raw_reply)
            if parsed[0] == "final":
                safe_reply, _ = redact_credentials(parsed[1])
                _check_cancelled(cancel_event)
                final_status = "denied" if approval_status == "denied" else "completed"
                self.store.save_turn(
                    turn_id=turn_id,
                    workspace=workspace,
                    bot_id=bot_id,
                    status=final_status,
                    step_count=step,
                    max_steps=max_steps,
                    messages=messages + [{"role": "assistant", "content": safe_reply}],
                    tool_trace=trace,
                    tool_executed=tool_executed,
                    tool_result_id=tool_result_id,
                    tool_output=tool_output,
                    final_reply=safe_reply,
                    thread_id=thread_id,
                )
                res = {
                    "status": final_status,
                    "turnId": turn_id,
                    "reply": safe_reply,
                    "steps": step,
                    "toolTrace": list(trace),
                    "toolExecuted": bool(tool_executed),
                }
                if approval_status is not None:
                    res["approvalStatus"] = approval_status
                self._emit("completed", workspace, step=step, status=final_status, **ref)
                return res

            _, raw_tool_name, raw_args = parsed
            spec, resolved_name, resolved_args, resolve_err = self._resolve_tool(raw_tool_name, raw_args)
            assistant_call_msg = {
                "role": "assistant",
                "content": json.dumps({"type": "tool_call", "tool": raw_tool_name, "args": raw_args}, ensure_ascii=False),
            }

            if resolve_err is not None:
                err_payload = {"ok": False, "tool": resolved_name, "error": resolve_err}
                self._emit("tool_call", workspace, step=step, tool=resolved_name, ok=False, **ref)
                trace.append({"step": step, **err_payload})
                messages.append(assistant_call_msg)
                messages.append({"role": "user", "content": f"[TOOL_RESULT] {json.dumps(err_payload, ensure_ascii=False)}"})
                continue

            needs_approval_override = None
            precheck_result = None
            if spec.precheck is not None:
                try:
                    precheck_result = spec.precheck(resolved_args)
                except CancelledError:
                    raise
                except Exception as exc:
                    safe_err, _ = redact_credentials(
                        f"{type(exc).__name__}: {exc}")
                    err_payload = {
                        "ok": False, "tool": spec.name, "error": safe_err}
                    self._emit("tool_call", workspace, step=step,
                               tool=spec.name, ok=False, **ref)
                    trace.append({"step": step, **err_payload})
                    messages.append(assistant_call_msg)
                    messages.append({
                        "role": "user",
                        "content": "[TOOL_RESULT] " + json.dumps(
                            err_payload, ensure_ascii=False)})
                    continue

            if type(precheck_result) is dict:
                if precheck_result.get("ok") is False:
                    raw_code = precheck_result.get("code")
                    code = (raw_code if type(raw_code) is str
                            and raw_code.strip() else "rejected")
                    raw_error = precheck_result.get("error")
                    safe_err, _ = redact_credentials(
                        raw_error if type(raw_error) is str and raw_error.strip()
                        else code)
                    err_payload = {
                        "ok": False, "tool": spec.name,
                        "code": code, "error": safe_err[:300]}
                    self._emit("tool_call", workspace, step=step,
                               tool=spec.name, ok=False, **ref)
                    trace.append({"step": step, **err_payload})
                    messages.append(assistant_call_msg)
                    messages.append({
                        "role": "user",
                        "content": "[TOOL_RESULT] " + json.dumps(
                            err_payload, ensure_ascii=False)})
                    continue
                if type(precheck_result.get("requires_approval")) is bool:
                    needs_approval_override = precheck_result[
                        "requires_approval"]

            needs_approval = (spec.requires_approval
                              if needs_approval_override is None
                              else needs_approval_override)

            # System-layer mandatory approval gate & options card pause
            if needs_approval or spec.name == "create_options_card":
                _check_cancelled(cancel_event)
                if spec.name == "create_options_card":
                    try:
                        card = self.store.create_options_card(
                            workspace,
                            bot_id,
                            resolved_args.get("title"),
                            resolved_args.get("options"),
                            detail=resolved_args.get("detail", ""),
                            turn_id=turn_id,
                        )
                    except ValueError as exc:
                        err_payload = {"ok": False, "tool": spec.name, "error": str(exc)}
                        self._emit("tool_call", workspace, step=step, tool=spec.name, ok=False, **ref)
                        trace.append({"step": step, **err_payload})
                        messages.append(assistant_call_msg)
                        messages.append({"role": "user", "content": f"[TOOL_RESULT] {json.dumps(err_payload, ensure_ascii=False)}"})
                        continue
                    approval_id = card["approvalId"]
                else:
                    apr = self.store.create_tool_approval(
                        workspace, bot_id, turn_id, spec.name, resolved_args
                    )
                    approval_id = apr["approvalId"]

                _check_cancelled(cancel_event)
                messages.append(assistant_call_msg)
                trace.append({
                    "step": step,
                    "tool": spec.name,
                    "status": "awaiting_approval",
                    "approvalId": approval_id,
                })
                self.store.save_turn(
                    turn_id=turn_id,
                    workspace=workspace,
                    bot_id=bot_id,
                    status="awaiting_approval",
                    step_count=step,
                    max_steps=max_steps,
                    messages=messages,
                    tool_trace=trace,
                    pending_approval_id=approval_id,
                    pending_tool=spec.name,
                    pending_args=resolved_args,
                    tool_executed=False,
                    thread_id=thread_id,
                )
                self._emit("awaiting_input", workspace, step=step, tool=spec.name,
                           approval_id=approval_id, **ref)
                return {
                    "status": "awaiting_approval",
                    "turnId": turn_id,
                    "approvalId": approval_id,
                    "tool": spec.name,
                    "steps": step,
                }

            # Safe tool execution (requires_approval=False)
            out_payload, res_id = self._execute_allowed_tool(
                workspace=workspace,
                bot_id=bot_id,
                turn_id=turn_id,
                spec=spec,
                args=resolved_args,
                cancel_event=cancel_event,
            )
            self._emit("tool_call", workspace, step=step, tool=spec.name,
                       ok=out_payload.get("ok") is True, **ref)
            trace.append({"step": step, **out_payload})
            messages.append(assistant_call_msg)
            messages.append({"role": "user", "content": f"[TOOL_RESULT] {json.dumps(out_payload, ensure_ascii=False)}"})

        _check_cancelled(cancel_event)
        self.store.save_turn(
            turn_id=turn_id,
            workspace=workspace,
            bot_id=bot_id,
            status="max_steps_exceeded",
            step_count=max_steps,
            max_steps=max_steps,
            messages=messages,
            tool_trace=trace,
            tool_executed=tool_executed,
            tool_result_id=tool_result_id,
            tool_output=tool_output,
            thread_id=thread_id,
        )
        self._emit("completed", workspace, step=max_steps, status="max_steps_exceeded", **ref)
        return {
            "status": "max_steps_exceeded",
            "turnId": turn_id,
            "steps": max_steps,
            "toolTrace": list(trace),
        }

    def run_turn(
        self,
        workspace,
        bot_id,
        user_message,
        *,
        model_fn,
        system_prompt="",
        history=None,
        max_steps=DEFAULT_MAX_STEPS,
        cancel_event=None,
        thread_id=None,
    ):
        """``thread_id``: optional; labels Step 132 turn events and is stored
        on the turn so an approval pause/resume keeps the same thread."""
        _check_cancelled(cancel_event)
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        thread = None if thread_id is None else _req_str(thread_id, "thread_id", max_len=100)
        msg = _req_text_keep_edges(user_message, "user_message", max_len=32000)
        if not callable(model_fn):
            raise ValueError("model_fn must be callable")
        steps_cap = _req_nonneg_int(max_steps, "max_steps", minimum=1, maximum=64)

        messages = [self._build_system_message(system_prompt)]
        if history is not None:
            if type(history) is not list:
                raise ValueError("history must be a list")
            for item in history:
                if type(item) is not dict or item.get("role") not in ("user", "assistant"):
                    raise ValueError("invalid history entry")
                c = _req_text_keep_edges(item.get("content"), "history.content", max_len=32000)
                messages.append({"role": item["role"], "content": c})
        messages.append({"role": "user", "content": msg})

        turn_id = "turn-" + uuid.uuid4().hex[:16]
        state = {"step": 1, "messages": messages, "trace": []}
        try:
            return self._run_loop(
                turn_id=turn_id,
                workspace=ws,
                bot_id=bot,
                messages=state["messages"],
                trace=state["trace"],
                start_step=1,
                max_steps=steps_cap,
                model_fn=model_fn,
                cancel_event=cancel_event,
                thread_id=thread,
                state=state,
            )
        except CancelledError:
            self._emit("completed", ws, step=state["step"], status="cancelled",
                       turn_id=turn_id, bot_id=bot, thread_id=thread)
            raise
        except Exception:
            try:
                self.store.save_turn(
                    turn_id=turn_id,
                    workspace=ws,
                    bot_id=bot,
                    status="failed",
                    step_count=state["step"],
                    max_steps=steps_cap,
                    messages=state["messages"],
                    tool_trace=state["trace"],
                    thread_id=thread,
                )
            except Exception:
                pass
            self._emit("completed", ws, step=state["step"], status="failed",
                       turn_id=turn_id, bot_id=bot, thread_id=thread)
            raise

    def resume_turn(self, workspace, turn_id, *, model_fn, cancel_event=None, thread_id=None):
        _check_cancelled(cancel_event)
        ws = _req_str(workspace, "workspace")
        tid = _req_str(turn_id, "turn_id")
        thread = None if thread_id is None else _req_str(thread_id, "thread_id", max_len=100)
        if not callable(model_fn):
            raise ValueError("model_fn must be callable")

        turn = self.store.get_turn(ws, tid)
        if turn is None:
            raise ValueError("turn not found")
        stored_thread = turn.get("threadId")
        if thread is not None and thread != stored_thread:
            raise ValueError("thread_id mismatch")
        thread = stored_thread

        if turn["status"] in ("completed", "denied"):
            return {
                "status": turn["status"],
                "turnId": tid,
                "reply": turn["finalReply"],
                "steps": turn["stepCount"],
                "toolTrace": list(turn["toolTrace"]),
                "toolExecuted": bool(turn["toolExecuted"]),
                "idempotent": True,
            }

        if turn["status"] != "awaiting_approval":
            raise ValueError(f"turn cannot be resumed from status: {turn['status']}")

        approval_id = turn["pendingApprovalId"]
        approval = self.store.get_approval(ws, approval_id)
        if approval is None:
            raise ValueError("linked approval not found")
        if approval["status"] == "pending":
            raise ValueError("approval is still pending")

        messages = self._refresh_system_time(turn["messages"])
        trace = list(turn["toolTrace"])
        bot_id = turn["botId"]
        pending_tool = turn["pendingTool"]
        pending_args = turn["pendingArgs"] if turn["pendingArgs"] is not None else {}
        max_steps = max(turn["maxSteps"], turn["stepCount"] + 1)
        state = {
            "step": turn["stepCount"],
            "messages": messages,
            "trace": trace,
            "tool_executed": turn["toolExecuted"],
            "tool_result_id": turn["toolResultId"],
            "tool_output": turn["toolOutput"],
        }
        try:
            if approval["status"] == "denied":
                # Never execute handler when denied.
                denial_payload = {
                    "ok": False,
                    "status": "denied",
                    "approvalId": approval_id,
                    "tool": pending_tool,
                    "error": "human denied approval",
                    "note": approval.get("note"),
                }
                trace.append({"step": turn["stepCount"], **denial_payload})
                messages.append({
                    "role": "user",
                    "content": f"[HUMAN_DECISION] {json.dumps(denial_payload, ensure_ascii=False)}",
                })
                return self._run_loop(
                    turn_id=tid,
                    workspace=ws,
                    bot_id=bot_id,
                    messages=messages,
                    trace=trace,
                    start_step=turn["stepCount"] + 1,
                    max_steps=max_steps,
                    model_fn=model_fn,
                    cancel_event=cancel_event,
                    approval_status="denied",
                    tool_executed=False,
                    thread_id=thread,
                    state=state,
                )

            # approval["status"] == "approved"
            res_id = state["tool_result_id"]
            out_payload = state["tool_output"]
            executed_flag = state["tool_executed"]

            if pending_tool == "create_options_card":
                out_payload = {
                    "ok": True,
                    "status": "approved",
                    "approvalId": approval_id,
                    "selectedOption": approval.get("selectedOption"),
                    "note": approval.get("note"),
                }
                if not executed_flag:
                    self.store.claim_approved_tool_execution(ws, tid)
                    self.store.record_executed_tool_output(ws, tid, result_id=None, tool_output=out_payload)
                    executed_flag = True
            else:
                if not executed_flag:
                    claimed = self.store.claim_approved_tool_execution(ws, tid)
                    if not claimed:
                        # Re-read in case of concurrent resume
                        latest = self.store.get_turn(ws, tid)
                        if latest["status"] in ("completed", "denied"):
                            return {
                                "status": latest["status"],
                                "turnId": tid,
                                "reply": latest["finalReply"],
                                "steps": latest["stepCount"],
                                "toolTrace": list(latest["toolTrace"]),
                                "toolExecuted": bool(latest["toolExecuted"]),
                                "idempotent": True,
                            }
                        out_payload = latest["toolOutput"]
                        res_id = latest["toolResultId"]
                        executed_flag = True
                    else:
                        spec = self.catalog.get(pending_tool)
                        if spec is None or spec.handler is None:
                            out_payload = {"ok": False, "tool": pending_tool, "error": "approved tool handler unavailable"}
                            res_id = None
                        else:
                            out_payload, res_id = self._execute_allowed_tool(
                                workspace=ws,
                                bot_id=bot_id,
                                turn_id=tid,
                                spec=spec,
                                args=pending_args,
                                cancel_event=cancel_event,
                            )
                        self.store.record_executed_tool_output(ws, tid, result_id=res_id, tool_output=out_payload)
                        executed_flag = True
                        self._emit("tool_call", ws, step=turn["stepCount"], tool=pending_tool,
                                   ok=type(out_payload) is dict and out_payload.get("ok") is True,
                                   turn_id=tid, bot_id=bot_id, thread_id=thread)

            state["tool_executed"] = bool(executed_flag)
            state["tool_result_id"] = res_id
            state["tool_output"] = out_payload
            trace.append({"step": turn["stepCount"], "approved": True, **(out_payload or {})})
            messages.append({
                "role": "user",
                "content": f"[APPROVED_TOOL_RESULT] {json.dumps(out_payload, ensure_ascii=False)}",
            })
            return self._run_loop(
                turn_id=tid,
                workspace=ws,
                bot_id=bot_id,
                messages=messages,
                trace=trace,
                start_step=turn["stepCount"] + 1,
                max_steps=max_steps,
                model_fn=model_fn,
                cancel_event=cancel_event,
                approval_status="approved",
                tool_executed=executed_flag,
                tool_result_id=res_id,
                tool_output=out_payload,
                thread_id=thread,
                state=state,
            )
        except CancelledError:
            self._emit("interrupted", ws, step=state["step"], status="cancelled",
                       turn_id=tid, bot_id=bot_id, thread_id=thread)
            raise
        except Exception:
            try:
                self.store.save_turn(
                    turn_id=tid,
                    workspace=ws,
                    bot_id=bot_id,
                    status="failed",
                    step_count=state["step"],
                    max_steps=max_steps,
                    messages=state["messages"],
                    tool_trace=state["trace"],
                    tool_executed=state.get("tool_executed", False),
                    tool_result_id=state.get("tool_result_id"),
                    tool_output=state.get("tool_output"),
                    thread_id=thread,
                )
            except Exception:
                pass
            self._emit("completed", ws, step=state["step"], status="failed",
                       turn_id=tid, bot_id=bot_id, thread_id=thread)
            raise
