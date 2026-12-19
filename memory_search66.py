"""Offline persistent memory, team memory, and isolated session search store (Step 66)."""

from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import time
import unicodedata
import uuid

_MEM_ACTIONS = frozenset({"append", "replace", "remove", "supersede", "forget", "prefer"})
_MEM_SCOPES = frozenset({"thread", "everywhere"})
_TEAM_KINDS = frozenset({"person", "place", "decision", "term"})
_TEAM_ACTIONS = frozenset({"save", "forget"})
_SEARCH_SCOPES = frozenset({"all", "conversations", "memory", "team", "threads"})
_CHANNEL_KINDS = frozenset({"direct", "thread", "room"})

_UNTIL_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")
_REL_TIME_RE = re.compile(r"^(\d+)([mhdw])$", re.IGNORECASE)

# Unicode dash/hyphen variants mapped to ASCII '-' before secret scanning.
_DASH_TRANS = str.maketrans({
    "\u2010": "-",
    "\u2011": "-",
    "\u2012": "-",
    "\u2013": "-",
    "\u2014": "-",
    "\u2015": "-",
    "\u2212": "-",
    "\ufe58": "-",
    "\ufe63": "-",
    "\uff0d": "-",
})

_ZERO_WIDTH_EXTRA = frozenset({
    "\u00ad",
    "\u034f",
    "\u061c",
    "\u180e",
    "\u200b",
    "\u200c",
    "\u200d",
    "\u200e",
    "\u200f",
    "\u2060",
    "\u2061",
    "\u2062",
    "\u2063",
    "\u2064",
    "\ufeff",
})

_PRIVATE_KEY_RE = re.compile(
    r"-----\s*BEGIN\s+[A-Z0-9 ]*PRIVATE\s+KEY(?:\s+BLOCK)?\s*-----",
    re.IGNORECASE,
)

# High-confidence prefixed tokens/keys: (regex, allow_example_word_in_body)
_PREFIX_SECRET_PATTERNS = (
    (re.compile(r"(?<![A-Za-z0-9_])sk_(?:live|test)_([A-Za-z0-9_-]{6,})"), False),
    (re.compile(r"(?<![A-Za-z0-9_])sk-([A-Za-z0-9_-]{6,})"), False),
    (re.compile(r"(?<![A-Za-z0-9_])(?:gh[pousr]_|github_pat_)([A-Za-z0-9_]{6,})"), False),
    (re.compile(r"(?<![A-Za-z0-9_])glpat-([A-Za-z0-9_-]{6,})"), False),
    (re.compile(r"(?<![A-Za-z0-9_])npm_([A-Za-z0-9_-]{6,})"), False),
    (re.compile(r"(?<![A-Za-z0-9_])hf_([A-Za-z0-9_-]{6,})"), False),
    (re.compile(r"(?<![A-Za-z0-9_])SG\.([A-Za-z0-9_.-]{8,})"), False),
    (re.compile(r"(?<![A-Za-z0-9_])ya29\.([A-Za-z0-9._-]{8,})"), False),
    (re.compile(r"(?<![A-Za-z0-9_])AIza([0-9A-Za-z_-]{12,})"), False),
    (re.compile(r"(?<![A-Za-z0-9_])(?:AKIA|ASIA)([0-9A-Z]{12,})"), False),
)

_AUTH_HEADER_RE = re.compile(
    r"(?i)\b(?:bearer|basic)\s+(\$\{[^}]+\}|<[^>]+>|\[[^\]]+\]|\{[^}]+\}|[^\s,;\"'`\)\]\}]+)"
)

_URI_CRED_RE = re.compile(
    r"(?i)\b(?:postgres(?:ql)?|mysql|mariadb|mongodb(?:\+srv)?|redis|rediss|amqp|amqps|mssql|http|https|ftp)://"
    r"[^/\s:@]+:([^/\s@]+)@"
)

_EN_KV_SECRET_RE = re.compile(
    r"(?i)\b(?:password|passwd|pwd|api[_-]?key|access[_-]?token|auth[_-]?token|"
    r"refresh[_-]?token|client[_-]?secret|private[_-]?key|secret[_-]?key|db[_-]?pass(?:word)?|"
    r"secret|token)\s*[:=]\s*"
    r"(?:\"([^\"]+)\"|'([^']+)'|(\$\{[^}]+\}|<[^>]+>|\[[^\]]+\]|\{[^}]+\}|[^\s,;\)\]\}]+))"
)

_ZH_KV_SECRET_RE = re.compile(
    r"(?:密碼|金鑰|密鑰|口令)\s*[:=]\s*"
    r"(?:\"([^\"]+)\"|'([^']+)'|(\$\{[^}]+\}|<[^>]+>|\[[^\]]+\]|\{[^}]+\}|[^\s,;\)\]\}，。；、]+))"
)

_EXACT_PLACEHOLDER_WORDS = frozenset({
    "placeholder",
    "redacted",
    "masked",
    "hidden",
    "dummy",
    "sample",
    "changeme",
    "change_me",
    "change-me",
    "replace_me",
    "replace-me",
    "your_key",
    "your-key",
    "your_api_key",
    "your-api-key",
    "your_key_here",
    "your-key-here",
    "your_token",
    "your-token",
    "your_token_here",
    "your-token-here",
    "your_password",
    "your-password",
    "your_pass",
    "your-pass",
    "your_secret",
    "your-secret",
    "password",
    "passwd",
    "pass",
    "token",
    "secret",
    "api_key",
    "apikey",
    "key",
    "env",
    "from_env",
    "from-env",
    "environment",
    "none",
    "null",
    "n/a",
    "na",
    "todo",
    "tbd",
    "empty",
    "unset",
})

_ZH_SAFE_HINTS = (
    "環境變數",
    "環境變量",
    "佔位",
    "占位",
    "留空",
    "未設定",
    "不填",
    "已隱藏",
    "已遮罩",
    "不要寫",
    "勿寫",
    "不存",
    "請見",
    "請放",
    "從環境",
    "範例",
    "示例",
    "測試佔位",
    "免密碼",
    "無",
)


def _db_path(path):
    if not isinstance(path, (str, os.PathLike)):
        raise ValueError("persistent memory database required")
    raw = os.fspath(path)
    if type(raw) is not str or "\x00" in raw:
        raise ValueError("persistent memory database required")
    stripped = raw.strip()
    if not stripped or stripped.lower() == ":memory:" or stripped.lower().startswith("file:"):
        raise ValueError("persistent memory database required")
    return Path(raw).absolute()


def _req_str(value, field, *, max_len=None):
    if type(value) is not str or not value.strip():
        raise ValueError(field)
    if max_len is not None and len(value) > max_len:
        raise ValueError(field)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(field) from exc
    return value


def _opt_str(value, field, *, max_len=None):
    if value is None:
        return None
    if type(value) is not str or not value.strip():
        raise ValueError(field)
    if max_len is not None and len(value) > max_len:
        raise ValueError(field)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(field) from exc
    return value


def _req_bool(value, field):
    if type(value) is not bool:
        raise ValueError(field)
    return value


def _parse_until_date(value):
    if value is None:
        return None
    if type(value) is not str:
        raise ValueError("until")
    m = _UNTIL_RE.fullmatch(value)
    if not m:
        raise ValueError("until")
    try:
        date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except ValueError as exc:
        raise ValueError("until") from exc
    return value


def _normalize_text(text):
    nfkc = unicodedata.normalize("NFKC", text).translate(_DASH_TRANS)
    return "".join(
        ch for ch in nfkc
        if ch not in _ZERO_WIDTH_EXTRA and unicodedata.category(ch) != "Cf"
    )


def _is_placeholder_value(val, *, is_prefix_body=False):
    v = val.strip().strip("\"'")
    if not v:
        return True
    # Bracketed or env-var placeholder forms: <...>, [...], {...}, ${...}, $VAR, %VAR%
    if (
        (v.startswith("<") and v.endswith(">"))
        or (v.startswith("[") and v.endswith("]"))
        or (v.startswith("{") and v.endswith("}"))
        or (v.startswith("${") and v.endswith("}"))
        or (v.startswith("%") and v.endswith("%") and len(v) >= 3)
        or re.fullmatch(r"\$[A-Z_][A-Z0-9_]*", v)
    ):
        return True

    low = v.lower()
    if low in _EXACT_PLACEHOLDER_WORDS:
        return True

    # Repeated mask characters: xxxx, ****, ...., 0000, ----, ____
    stripped_mask = low.replace("-", "").replace("_", "").replace(".", "")
    if not stripped_mask:
        return True
    if len(set(stripped_mask)) == 1 and stripped_mask[0] in {"x", "*", "0", "#"}:
        return True

    if any(hint in v for hint in _ZH_SAFE_HINTS):
        return True

    # Explicit placeholder phrases inside prefix body or kv value (e.g. your-key-here, dummy_placeholder)
    if re.fullmatch(
        r"(?:your|my|dummy|fake|sample|test|mock|redact(?:ed)?|placeholder|example)[_-]?"
        r"(?:api[_-]?)?(?:key|token|secret|pass(?:word)?|here|placeholder|value|xxx+)(?:[_-]?here)?",
        low,
    ):
        return True

    if not is_prefix_body:
        # Pure uppercase env-var reference like OPENAI_API_KEY or DB_PASSWORD
        if re.fullmatch(r"[A-Z][A-Z0-9_]{2,}", v) and ("_" in v):
            if any(tok in v for tok in ("ENV", "KEY", "TOKEN", "PASS", "SECRET", "VAR", "PLACEHOLDER")):
                return True

    return False


def _check_no_secrets(text, field="text"):
    """Reject secret/credential patterns after NFKC + zero-width normalization.

    Never echoes the offending input in error messages.
    """
    norm = _normalize_text(text)

    if _PRIVATE_KEY_RE.search(norm):
        raise ValueError(f"credential rejected in {field}")

    for pat, _ in _PREFIX_SECRET_PATTERNS:
        for m in pat.finditer(norm):
            body = m.group(1)
            if not _is_placeholder_value(body, is_prefix_body=True):
                raise ValueError(f"credential rejected in {field}")

    for m in _AUTH_HEADER_RE.finditer(norm):
        val = m.group(1)
        if _is_placeholder_value(val, is_prefix_body=False):
            continue
        # Require an ASCII token-like body (>= 6 ASCII token chars) to avoid false positives on prose
        if re.fullmatch(r"[A-Za-z0-9._~+/=-]{6,}", val):
            raise ValueError(f"credential rejected in {field}")

    for m in _URI_CRED_RE.finditer(norm):
        pwd = m.group(1)
        if not _is_placeholder_value(pwd, is_prefix_body=False):
            raise ValueError(f"credential rejected in {field}")

    for m in _EN_KV_SECRET_RE.finditer(norm):
        val = m.group(1) or m.group(2) or m.group(3) or ""
        if not _is_placeholder_value(val, is_prefix_body=False):
            raise ValueError(f"credential rejected in {field}")

    for m in _ZH_KV_SECRET_RE.finditer(norm):
        val = m.group(1) or m.group(2) or m.group(3) or ""
        if not _is_placeholder_value(val, is_prefix_body=False):
            raise ValueError(f"credential rejected in {field}")


def _utc_dt(dt_val):
    if type(dt_val) is not datetime:
        raise ValueError("clock must return an aware datetime")
    try:
        if dt_val.utcoffset() is not None:
            return dt_val.astimezone(timezone.utc)
    except (OverflowError, ValueError) as exc:
        raise ValueError("datetime outside UTC range") from exc
    raise ValueError("clock must return an aware datetime")


def _ts(utc_dt):
    return utc_dt.isoformat(timespec="microseconds")


def _parse_iso_dt(value, field, *, end_of_day=False):
    if type(value) is not str or not value.strip():
        raise ValueError(field)
    s = value.strip()
    m_date = _UNTIL_RE.fullmatch(s)
    if m_date:
        try:
            d = date(int(m_date.group(1)), int(m_date.group(2)), int(m_date.group(3)))
        except ValueError as exc:
            raise ValueError(field) from exc
        if end_of_day:
            return datetime(d.year, d.month, d.day, 23, 59, 59, 999999, tzinfo=timezone.utc)
        return datetime(d.year, d.month, d.day, 0, 0, 0, 0, tzinfo=timezone.utc)
    iso_s = s[:-1] + "+00:00" if s.endswith(("Z", "z")) else s
    try:
        dt = datetime.fromisoformat(iso_s)
    except ValueError as exc:
        raise ValueError(field) from exc
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _parse_time_bound(value, field, *, now_utc, is_until=False):
    if value is None:
        return None
    if type(value) is not str or not value.strip():
        raise ValueError(field)
    s = value.strip()
    low = s.lower()
    if low == "today":
        base = datetime(now_utc.year, now_utc.month, now_utc.day, tzinfo=timezone.utc)
        if is_until:
            return base + timedelta(days=1) - timedelta(microseconds=1)
        return base
    if low == "yesterday":
        base = datetime(now_utc.year, now_utc.month, now_utc.day, tzinfo=timezone.utc) - timedelta(days=1)
        if is_until:
            return base + timedelta(days=1) - timedelta(microseconds=1)
        return base
    m_rel = _REL_TIME_RE.fullmatch(low)
    if m_rel:
        amount = int(m_rel.group(1))
        unit = m_rel.group(2)
        if amount <= 0:
            raise ValueError(field)
        if unit == "m":
            return now_utc - timedelta(minutes=amount)
        if unit == "h":
            return now_utc - timedelta(hours=amount)
        if unit == "d":
            return now_utc - timedelta(days=amount)
        if unit == "w":
            return now_utc - timedelta(weeks=amount)
    return _parse_iso_dt(s, field, end_of_day=is_until)


def _norm_match_key(text):
    return _normalize_text(text).strip().casefold()


def _query_matches(query, *fields):
    if query is None:
        return True
    haystack = " ".join(_normalize_text(f) for f in fields if f).casefold()
    norm_q = _normalize_text(query).strip().casefold()
    if not norm_q:
        return True
    if norm_q in haystack:
        return True
    tokens = [tok for tok in norm_q.split() if tok]
    return bool(tokens) and all(tok in haystack for tok in tokens)


class MemorySearchStore:
    """Offline SQLite PERSIST store for memory, team memory, logs, and isolated search."""

    def __init__(self, path, clock=None):
        self._path = _db_path(path)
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
                raise RuntimeError(f"SQLite journal_mode must be PERSIST, got {mode!r}")
            db.execute("PRAGMA busy_timeout=30000")
            db.execute("PRAGMA foreign_keys=ON")
        except BaseException:
            db.close()
            raise
        return db

    def _begin_immediate(self, db):
        deadline = time.monotonic() + 25.0
        while True:
            try:
                db.execute("BEGIN IMMEDIATE")
                return
            except sqlite3.OperationalError as exc:
                msg = str(exc).lower()
                if ("locked" in msg or "busy" in msg) and time.monotonic() < deadline:
                    time.sleep(0.01)
                    continue
                raise

    def _rollback_safe(self, db):
        if db.in_transaction:
            db.execute("ROLLBACK")

    def _init_schema(self):
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                db.execute("""CREATE TABLE IF NOT EXISTS fish_seq66(
                    name TEXT PRIMARY KEY,
                    val INTEGER NOT NULL
                )""")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_mem_entries66(
                    workspace TEXT NOT NULL,
                    entry_id TEXT NOT NULL,
                    bot_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    scope TEXT NOT NULL,
                    text TEXT NOT NULL,
                    until_date TEXT,
                    active INTEGER NOT NULL DEFAULT 1,
                    created_by TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    PRIMARY KEY(workspace, entry_id)
                )""")
                db.execute("""CREATE INDEX IF NOT EXISTS fish_mem_entries66_lookup
                    ON fish_mem_entries66(workspace, kind, bot_id, active, seq DESC)""")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_mem_tombstones66(
                    workspace TEXT NOT NULL,
                    tombstone_id TEXT NOT NULL,
                    bot_id TEXT NOT NULL,
                    pattern TEXT NOT NULL,
                    raw_pattern TEXT NOT NULL,
                    active INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    PRIMARY KEY(workspace, tombstone_id)
                )""")
                db.execute("""CREATE INDEX IF NOT EXISTS fish_mem_tombstones66_lookup
                    ON fish_mem_tombstones66(workspace, active, bot_id)""")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_mem_revisions66(
                    workspace TEXT NOT NULL,
                    revision_id TEXT NOT NULL,
                    bot_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    snapshot_json TEXT NOT NULL,
                    undone INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    PRIMARY KEY(workspace, revision_id)
                )""")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_mem_logs66(
                    workspace TEXT NOT NULL,
                    log_id TEXT NOT NULL,
                    bot_id TEXT NOT NULL,
                    log_date TEXT NOT NULL,
                    text TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    PRIMARY KEY(workspace, log_id)
                )""")
                db.execute("""CREATE INDEX IF NOT EXISTS fish_mem_logs66_lookup
                    ON fish_mem_logs66(workspace, bot_id, created_at DESC, seq DESC)""")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_team_mem66(
                    workspace TEXT NOT NULL,
                    entry_key TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    name TEXT NOT NULL,
                    detail TEXT NOT NULL,
                    aliases_json TEXT NOT NULL,
                    active INTEGER NOT NULL DEFAULT 1,
                    created_by TEXT NOT NULL,
                    updated_by TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    PRIMARY KEY(workspace, entry_key)
                )""")
                db.execute("""CREATE INDEX IF NOT EXISTS fish_team_mem66_lookup
                    ON fish_team_mem66(workspace, active, updated_at DESC, seq DESC)""")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_team_mem_revisions66(
                    workspace TEXT NOT NULL,
                    revision_id TEXT NOT NULL,
                    bot_id TEXT NOT NULL,
                    entry_key TEXT NOT NULL,
                    action TEXT NOT NULL,
                    before_json TEXT,
                    after_json TEXT NOT NULL,
                    undone INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    PRIMARY KEY(workspace, revision_id)
                )""")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_conversations66(
                    workspace TEXT NOT NULL,
                    message_id TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    channel_kind TEXT NOT NULL,
                    owner_bot_id TEXT NOT NULL,
                    member_bot_ids_json TEXT NOT NULL,
                    is_public INTEGER NOT NULL DEFAULT 0,
                    title TEXT,
                    sender TEXT NOT NULL,
                    text TEXT NOT NULL,
                    external_source INTEGER NOT NULL DEFAULT 0,
                    untrusted INTEGER NOT NULL DEFAULT 0,
                    source_label TEXT,
                    created_at TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    PRIMARY KEY(workspace, message_id)
                )""")
                db.execute("""CREATE INDEX IF NOT EXISTS fish_conversations66_lookup
                    ON fish_conversations66(workspace, created_at DESC, seq DESC)""")
                db.execute("""CREATE INDEX IF NOT EXISTS fish_conversations66_thread
                    ON fish_conversations66(workspace, thread_id, created_at DESC)""")
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise

    def _next_seq(self, db, name):
        row = db.execute("SELECT val FROM fish_seq66 WHERE name=?", (name,)).fetchone()
        if row is None:
            db.execute("INSERT INTO fish_seq66(name, val) VALUES(?, 1)", (name,))
            return 1
        nxt = row[0] + 1
        db.execute("UPDATE fish_seq66 SET val=? WHERE name=?", (nxt, name))
        return nxt

    # --- Row serialization helpers ---

    def _entry_row_to_dict(self, row):
        (ws, eid, bot_id, kind, scope, text, until_date, active, created_by, created_at, updated_at, seq) = row
        return {
            "entryId": eid,
            "workspace": ws,
            "botId": bot_id if kind == "personal" else None,
            "kind": kind,
            "scope": scope,
            "text": text,
            "until": until_date,
            "active": bool(active),
            "createdBy": created_by,
            "createdAt": created_at,
            "updatedAt": updated_at,
            "seq": seq,
        }

    def _entry_row_to_snapshot(self, row):
        return {
            "entry_id": row[1],
            "bot_id": row[2],
            "kind": row[3],
            "scope": row[4],
            "text": row[5],
            "until_date": row[6],
            "active": row[7],
            "created_by": row[8],
            "created_at": row[9],
            "updated_at": row[10],
            "seq": row[11],
        }

    def _team_row_to_dict(self, row):
        (ws, key, kind, name, detail, aliases_json, active, created_by, updated_by, created_at, updated_at, seq) = row
        return {
            "key": key,
            "workspace": ws,
            "kind": kind,
            "name": name,
            "detail": detail,
            "aliases": json.loads(aliases_json),
            "active": bool(active),
            "createdBy": created_by,
            "updatedBy": updated_by,
            "createdAt": created_at,
            "updatedAt": updated_at,
            "seq": seq,
        }

    def _team_row_to_snapshot(self, row):
        return {
            "entry_key": row[1],
            "kind": row[2],
            "name": row[3],
            "detail": row[4],
            "aliases_json": row[5],
            "active": row[6],
            "created_by": row[7],
            "updated_by": row[8],
            "created_at": row[9],
            "updated_at": row[10],
            "seq": row[11],
        }

    def _conv_row_to_dict(self, row):
        (ws, mid, tid, ch_kind, owner_bot, members_json, is_pub, title, sender,
         text, ext_src, untrusted, src_label, created_at, seq) = row
        eff_ext = bool(ext_src)
        eff_untrusted = True if eff_ext else bool(untrusted)
        return {
            "messageId": mid,
            "threadId": tid,
            "workspace": ws,
            "channelKind": ch_kind,
            "ownerBotId": owner_bot,
            "memberBotIds": json.loads(members_json),
            "isPublic": bool(is_pub),
            "title": title,
            "sender": sender,
            "text": text,
            "externalSource": eff_ext,
            "untrusted": eff_untrusted,
            "sourceLabel": src_label,
            "createdAt": created_at,
            "seq": seq,
        }

    def _check_tombstones(self, db, ws, bot, text, *, is_prefer=False):
        norm_text = _norm_match_key(text)
        if is_prefer:
            rows = db.execute(
                "SELECT pattern FROM fish_mem_tombstones66 WHERE workspace=? AND active=1",
                (ws,),
            ).fetchall()
        else:
            rows = db.execute(
                "SELECT pattern FROM fish_mem_tombstones66 WHERE workspace=? AND bot_id=? AND active=1",
                (ws, bot),
            ).fetchall()
        for (pat,) in rows:
            if pat and pat in norm_text:
                raise ValueError("memory write blocked by forget tombstone")

    def _find_matching_entries(self, db, ws, *, kind, bot_id, target, today_str):
        rows = db.execute(
            """SELECT * FROM fish_mem_entries66
            WHERE workspace=? AND kind=? AND bot_id=? AND active=1
            ORDER BY seq DESC""",
            (ws, kind, bot_id),
        ).fetchall()
        visible = [r for r in rows if r[6] is None or r[6] >= today_str]
        exact = [r for r in visible if r[5] == target]
        if exact:
            return exact
        norm_t = _norm_match_key(target)
        return [r for r in visible if norm_t in _norm_match_key(r[5])]

    # --- Tool 1: memory_update + host undo_memory / read_memory ---

    def memory_update(
        self,
        *,
        workspace,
        bot_id,
        action,
        text=None,
        old_text=None,
        scope=None,
        until=None,
        include_about_me=True,
    ):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        if type(action) is not str or action not in _MEM_ACTIONS:
            raise ValueError("action")
        if scope is not None and (type(scope) is not str or scope not in _MEM_SCOPES):
            raise ValueError("scope")
        until_s = _parse_until_date(until)
        text_s = _opt_str(text, "text")
        old_s = _opt_str(old_text, "old_text")

        if action in ("append", "prefer") and text_s is None:
            raise ValueError("text")
        if action in ("replace", "supersede") and (text_s is None or old_s is None):
            raise ValueError("text and old_text required")
        if action in ("remove", "forget") and text_s is None and old_s is None:
            raise ValueError("target text required")

        if text_s is not None:
            _check_no_secrets(text_s, "text")
        if old_s is not None:
            _check_no_secrets(old_s, "old_text")

        now_utc = self._now()
        now_s = _ts(now_utc)
        today_s = now_utc.date().isoformat()
        rev_id = "mrev_" + uuid.uuid4().hex

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                before_entries = []
                created_entry_ids = []
                created_tombstone_ids = []

                if action == "append":
                    self._check_tombstones(db, ws, bot, text_s, is_prefer=False)
                    eid = "mem_" + uuid.uuid4().hex
                    seq = self._next_seq(db, "mem")
                    eff_scope = scope if scope is not None else "thread"
                    db.execute(
                        """INSERT INTO fish_mem_entries66(
                            workspace, entry_id, bot_id, kind, scope, text, until_date,
                            active, created_by, created_at, updated_at, seq
                        ) VALUES(?,?,?,'personal',?,?,?,1,?,?,?,?)""",
                        (ws, eid, bot, eff_scope, text_s, until_s, bot, now_s, now_s, seq),
                    )
                    created_entry_ids.append(eid)
                    row = db.execute(
                        "SELECT * FROM fish_mem_entries66 WHERE workspace=? AND entry_id=?",
                        (ws, eid),
                    ).fetchone()
                    payload = {
                        "revisionId": rev_id,
                        "workspace": ws,
                        "botId": bot,
                        "action": action,
                        "entry": self._entry_row_to_dict(row),
                    }

                elif action == "prefer":
                    self._check_tombstones(db, ws, bot, text_s, is_prefer=True)
                    eid = "pref_" + uuid.uuid4().hex
                    seq = self._next_seq(db, "mem")
                    db.execute(
                        """INSERT INTO fish_mem_entries66(
                            workspace, entry_id, bot_id, kind, scope, text, until_date,
                            active, created_by, created_at, updated_at, seq
                        ) VALUES(?,?,'','about_me','everywhere',?,?,1,?,?,?,?)""",
                        (ws, eid, text_s, until_s, bot, now_s, now_s, seq),
                    )
                    created_entry_ids.append(eid)
                    row = db.execute(
                        "SELECT * FROM fish_mem_entries66 WHERE workspace=? AND entry_id=?",
                        (ws, eid),
                    ).fetchone()
                    payload = {
                        "revisionId": rev_id,
                        "workspace": ws,
                        "botId": bot,
                        "action": action,
                        "entry": self._entry_row_to_dict(row),
                    }

                elif action == "replace":
                    self._check_tombstones(db, ws, bot, text_s, is_prefer=False)
                    matches = self._find_matching_entries(
                        db, ws, kind="personal", bot_id=bot, target=old_s, today_str=today_s
                    )
                    if not matches:
                        raise ValueError("target memory entry not found")
                    target_row = matches[0]
                    before_entries.append(self._entry_row_to_snapshot(target_row))
                    eff_scope = scope if scope is not None else target_row[4]
                    eff_until = until_s if until is not None else target_row[6]
                    seq = self._next_seq(db, "mem")
                    db.execute(
                        """UPDATE fish_mem_entries66
                        SET scope=?, text=?, until_date=?, updated_at=?, seq=?
                        WHERE workspace=? AND entry_id=?""",
                        (eff_scope, text_s, eff_until, now_s, seq, ws, target_row[1]),
                    )
                    updated = db.execute(
                        "SELECT * FROM fish_mem_entries66 WHERE workspace=? AND entry_id=?",
                        (ws, target_row[1]),
                    ).fetchone()
                    payload = {
                        "revisionId": rev_id,
                        "workspace": ws,
                        "botId": bot,
                        "action": action,
                        "entry": self._entry_row_to_dict(updated),
                    }

                elif action == "supersede":
                    self._check_tombstones(db, ws, bot, text_s, is_prefer=False)
                    matches = self._find_matching_entries(
                        db, ws, kind="personal", bot_id=bot, target=old_s, today_str=today_s
                    )
                    if not matches:
                        raise ValueError("target memory entry not found")
                    target_row = matches[0]
                    before_entries.append(self._entry_row_to_snapshot(target_row))
                    seq_old = self._next_seq(db, "mem")
                    db.execute(
                        """UPDATE fish_mem_entries66
                        SET active=0, updated_at=?, seq=?
                        WHERE workspace=? AND entry_id=?""",
                        (now_s, seq_old, ws, target_row[1]),
                    )
                    eid = "mem_" + uuid.uuid4().hex
                    eff_scope = scope if scope is not None else target_row[4]
                    seq_new = self._next_seq(db, "mem")
                    db.execute(
                        """INSERT INTO fish_mem_entries66(
                            workspace, entry_id, bot_id, kind, scope, text, until_date,
                            active, created_by, created_at, updated_at, seq
                        ) VALUES(?,?,?,'personal',?,?,?,1,?,?,?,?)""",
                        (ws, eid, bot, eff_scope, text_s, until_s, bot, now_s, now_s, seq_new),
                    )
                    created_entry_ids.append(eid)
                    inserted = db.execute(
                        "SELECT * FROM fish_mem_entries66 WHERE workspace=? AND entry_id=?",
                        (ws, eid),
                    ).fetchone()
                    payload = {
                        "revisionId": rev_id,
                        "workspace": ws,
                        "botId": bot,
                        "action": action,
                        "supersededEntryId": target_row[1],
                        "entry": self._entry_row_to_dict(inserted),
                    }

                elif action == "remove":
                    target_text = old_s if old_s is not None else text_s
                    matches = self._find_matching_entries(
                        db, ws, kind="personal", bot_id=bot, target=target_text, today_str=today_s
                    )
                    if not matches:
                        raise ValueError("target memory entry not found")
                    removed_ids = []
                    for row in matches:
                        before_entries.append(self._entry_row_to_snapshot(row))
                        seq = self._next_seq(db, "mem")
                        db.execute(
                            """UPDATE fish_mem_entries66
                            SET active=0, updated_at=?, seq=?
                            WHERE workspace=? AND entry_id=?""",
                            (now_s, seq, ws, row[1]),
                        )
                        removed_ids.append(row[1])
                    payload = {
                        "revisionId": rev_id,
                        "workspace": ws,
                        "botId": bot,
                        "action": action,
                        "removedCount": len(removed_ids),
                        "removedEntryIds": removed_ids,
                    }

                else:  # action == "forget"
                    target_text = text_s if text_s is not None else old_s
                    # For forget, search ALL active rows (even if expired) in personal & shared About me
                    norm_t = _norm_match_key(target_text)
                    p_rows = db.execute(
                        """SELECT * FROM fish_mem_entries66
                        WHERE workspace=? AND kind='personal' AND bot_id=? AND active=1
                        ORDER BY seq DESC""",
                        (ws, bot),
                    ).fetchall()
                    p_matches = [
                        r for r in p_rows
                        if r[5] == target_text or norm_t in _norm_match_key(r[5])
                    ]
                    a_rows = db.execute(
                        """SELECT * FROM fish_mem_entries66
                        WHERE workspace=? AND kind='about_me' AND bot_id='' AND active=1
                        ORDER BY seq DESC""",
                        (ws,),
                    ).fetchall() if include_about_me else []
                    a_matches = [
                        r for r in a_rows
                        if r[5] == target_text or norm_t in _norm_match_key(r[5])
                    ]

                    removed_personal = []
                    for row in p_matches:
                        before_entries.append(self._entry_row_to_snapshot(row))
                        seq = self._next_seq(db, "mem")
                        db.execute(
                            """UPDATE fish_mem_entries66
                            SET active=0, updated_at=?, seq=?
                            WHERE workspace=? AND entry_id=?""",
                            (now_s, seq, ws, row[1]),
                        )
                        removed_personal.append(row[1])

                    removed_about = []
                    for row in a_matches:
                        before_entries.append(self._entry_row_to_snapshot(row))
                        seq = self._next_seq(db, "mem")
                        db.execute(
                            """UPDATE fish_mem_entries66
                            SET active=0, updated_at=?, seq=?
                            WHERE workspace=? AND entry_id=?""",
                            (now_s, seq, ws, row[1]),
                        )
                        removed_about.append(row[1])

                    tomb_id = "tomb_" + uuid.uuid4().hex
                    t_seq = self._next_seq(db, "tombstone")
                    db.execute(
                        """INSERT INTO fish_mem_tombstones66(
                            workspace, tombstone_id, bot_id, pattern, raw_pattern, active, created_at, seq
                        ) VALUES(?,?,?,?,?,1,?,?)""",
                        (ws, tomb_id, bot, norm_t, target_text, now_s, t_seq),
                    )
                    created_tombstone_ids.append(tomb_id)
                    payload = {
                        "revisionId": rev_id,
                        "workspace": ws,
                        "botId": bot,
                        "action": action,
                        "removedPersonalCount": len(removed_personal),
                        "removedAboutMeCount": len(removed_about),
                        "removedEntryIds": removed_personal + removed_about,
                        "tombstoneId": tomb_id,
                    }

                rev_seq = self._next_seq(db, "mem_rev")
                snapshot = {
                    "before_entries": before_entries,
                    "created_entry_ids": created_entry_ids,
                    "created_tombstone_ids": created_tombstone_ids,
                }
                db.execute(
                    """INSERT INTO fish_mem_revisions66(
                        workspace, revision_id, bot_id, action, snapshot_json, undone, created_at, seq
                    ) VALUES(?,?,?,?,?,0,?,?)""",
                    (ws, rev_id, bot, action, json.dumps(snapshot, ensure_ascii=False), now_s, rev_seq),
                )
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise
        return payload

    def undo_memory(self, workspace, caller_bot, revision_id):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(caller_bot, "caller_bot")
        rev_id = _req_str(revision_id, "revision_id")
        now_s = _ts(self._now())

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                row = db.execute(
                    """SELECT bot_id, action, snapshot_json, undone
                    FROM fish_mem_revisions66 WHERE workspace=? AND revision_id=?""",
                    (ws, rev_id),
                ).fetchone()
                if row is None:
                    raise ValueError("revision not found")
                rev_bot, action, snap_s, undone = row
                if rev_bot != bot:
                    raise PermissionError("cannot undo another bot's memory revision")
                if undone:
                    raise ValueError("revision already undone")

                snap = json.loads(snap_s)
                restored_ids = []
                for item in snap.get("before_entries", []):
                    db.execute(
                        """UPDATE fish_mem_entries66
                        SET scope=?, text=?, until_date=?, active=?, updated_at=?, seq=?
                        WHERE workspace=? AND entry_id=?""",
                        (
                            item["scope"],
                            item["text"],
                            item["until_date"],
                            item["active"],
                            item["updated_at"],
                            item["seq"],
                            ws,
                            item["entry_id"],
                        ),
                    )
                    restored_ids.append(item["entry_id"])

                deactivated_ids = []
                for eid in snap.get("created_entry_ids", []):
                    seq = self._next_seq(db, "mem")
                    db.execute(
                        """UPDATE fish_mem_entries66
                        SET active=0, updated_at=?, seq=?
                        WHERE workspace=? AND entry_id=?""",
                        (now_s, seq, ws, eid),
                    )
                    deactivated_ids.append(eid)

                deactivated_tombs = []
                for tid in snap.get("created_tombstone_ids", []):
                    db.execute(
                        """UPDATE fish_mem_tombstones66 SET active=0
                        WHERE workspace=? AND tombstone_id=?""",
                        (ws, tid),
                    )
                    deactivated_tombs.append(tid)

                db.execute(
                    "UPDATE fish_mem_revisions66 SET undone=1 WHERE workspace=? AND revision_id=?",
                    (ws, rev_id),
                )
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise

        return {
            "revisionId": rev_id,
            "workspace": ws,
            "botId": bot,
            "action": action,
            "undone": True,
            "restoredEntryIds": restored_ids,
            "deactivatedEntryIds": deactivated_ids,
            "deactivatedTombstoneIds": deactivated_tombs,
        }

    def read_memory(
        self,
        workspace,
        caller_bot,
        *,
        include_expired=False,
        include_about_me=True,
        include_logs=False,
        scope=None,
    ):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(caller_bot, "caller_bot")
        inc_exp = _req_bool(include_expired, "include_expired")
        inc_about = _req_bool(include_about_me, "include_about_me")
        inc_logs = _req_bool(include_logs, "include_logs")
        if scope is not None and (type(scope) is not str or scope not in _MEM_SCOPES):
            raise ValueError("scope")

        today_s = self._now().date().isoformat()
        with closing(self._connect()) as db:
            p_rows = db.execute(
                """SELECT * FROM fish_mem_entries66
                WHERE workspace=? AND kind='personal' AND bot_id=? AND active=1
                ORDER BY seq ASC""",
                (ws, bot),
            ).fetchall()
            entries = []
            for r in p_rows:
                if not inc_exp and r[6] is not None and r[6] < today_s:
                    continue
                if scope is not None and r[4] != scope:
                    continue
                entries.append(self._entry_row_to_dict(r))

            about_me = []
            if inc_about:
                a_rows = db.execute(
                    """SELECT * FROM fish_mem_entries66
                    WHERE workspace=? AND kind='about_me' AND bot_id='' AND active=1
                    ORDER BY seq ASC""",
                    (ws,),
                ).fetchall()
                for r in a_rows:
                    if not inc_exp and r[6] is not None and r[6] < today_s:
                        continue
                    about_me.append(self._entry_row_to_dict(r))

            logs = []
            if inc_logs:
                l_rows = db.execute(
                    """SELECT log_id, workspace, bot_id, log_date, text, created_at, seq
                    FROM fish_mem_logs66
                    WHERE workspace=? AND bot_id=?
                    ORDER BY seq ASC""",
                    (ws, bot),
                ).fetchall()
                logs = [
                    {
                        "logId": r[0],
                        "workspace": r[1],
                        "botId": r[2],
                        "date": r[3],
                        "text": r[4],
                        "createdAt": r[5],
                        "seq": r[6],
                    }
                    for r in l_rows
                ]

        return {
            "workspace": ws,
            "botId": bot,
            "asOf": today_s,
            "entries": entries,
            "aboutMe": about_me,
            "logs": logs,
        }

    # --- Tool 2: memory_log ---

    def memory_log(self, *, workspace, bot_id, text):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        txt = _req_str(text, "text")
        if "\n" in txt or "\r" in txt:
            raise ValueError("memory_log requires single line")
        _check_no_secrets(txt, "text")

        now_utc = self._now()
        now_s = _ts(now_utc)
        log_date = now_utc.date().isoformat()
        log_id = "mlog_" + uuid.uuid4().hex

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                seq = self._next_seq(db, "mem_log")
                db.execute(
                    """INSERT INTO fish_mem_logs66(
                        workspace, log_id, bot_id, log_date, text, created_at, seq
                    ) VALUES(?,?,?,?,?,?,?)""",
                    (ws, log_id, bot, log_date, txt, now_s, seq),
                )
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise

        return {
            "logId": log_id,
            "workspace": ws,
            "botId": bot,
            "date": log_date,
            "text": txt,
            "createdAt": now_s,
            "seq": seq,
        }

    # --- Tool 3: propose_team_memory + host undo_team_memory ---

    def propose_team_memory(
        self,
        *,
        workspace,
        bot_id,
        action="save",
        kind,
        name,
        detail,
        aliases=None,
        key=None,
    ):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        if type(action) is not str or action not in _TEAM_ACTIONS:
            raise ValueError("action")
        if type(kind) is not str or kind not in _TEAM_KINDS:
            raise ValueError("kind")
        name_s = _req_str(name, "name", max_len=120)
        detail_s = _req_str(detail, "detail")
        key_s = _opt_str(key, "key", max_len=120)

        alias_list = []
        if aliases is not None:
            if type(aliases) is not list or len(aliases) > 8:
                raise ValueError("aliases")
            seen = set()
            for a in aliases:
                a_s = _req_str(a, "aliases", max_len=120)
                _check_no_secrets(a_s, "aliases")
                if a_s not in seen:
                    seen.add(a_s)
                    alias_list.append(a_s)

        _check_no_secrets(name_s, "name")
        _check_no_secrets(detail_s, "detail")
        if key_s is not None:
            _check_no_secrets(key_s, "key")

        entry_key = key_s.strip() if key_s is not None else f"{kind}:{_norm_match_key(name_s)}"
        now_s = _ts(self._now())
        rev_id = "trev_" + uuid.uuid4().hex
        aliases_json = json.dumps(alias_list, ensure_ascii=False)

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                existing = db.execute(
                    "SELECT * FROM fish_team_mem66 WHERE workspace=? AND entry_key=?",
                    (ws, entry_key),
                ).fetchone()

                if action == "save":
                    before_snap = self._team_row_to_snapshot(existing) if existing else None
                    seq = self._next_seq(db, "team_mem")
                    if existing is None:
                        db.execute(
                            """INSERT INTO fish_team_mem66(
                                workspace, entry_key, kind, name, detail, aliases_json,
                                active, created_by, updated_by, created_at, updated_at, seq
                            ) VALUES(?,?,?,?,?,?,1,?,?,?,?,?)""",
                            (ws, entry_key, kind, name_s, detail_s, aliases_json, bot, bot, now_s, now_s, seq),
                        )
                    else:
                        db.execute(
                            """UPDATE fish_team_mem66
                            SET kind=?, name=?, detail=?, aliases_json=?, active=1,
                                updated_by=?, updated_at=?, seq=?
                            WHERE workspace=? AND entry_key=?""",
                            (kind, name_s, detail_s, aliases_json, bot, now_s, seq, ws, entry_key),
                        )
                    after_row = db.execute(
                        "SELECT * FROM fish_team_mem66 WHERE workspace=? AND entry_key=?",
                        (ws, entry_key),
                    ).fetchone()
                    after_snap = self._team_row_to_snapshot(after_row)
                    rev_seq = self._next_seq(db, "team_mem_rev")
                    db.execute(
                        """INSERT INTO fish_team_mem_revisions66(
                            workspace, revision_id, bot_id, entry_key, action,
                            before_json, after_json, undone, created_at, seq
                        ) VALUES(?,?,?,?,?,?,?,0,?,?)""",
                        (
                            ws,
                            rev_id,
                            bot,
                            entry_key,
                            "save",
                            json.dumps(before_snap, ensure_ascii=False) if before_snap else None,
                            json.dumps(after_snap, ensure_ascii=False),
                            now_s,
                            rev_seq,
                        ),
                    )
                    out = self._team_row_to_dict(after_row)
                    out["revisionId"] = rev_id
                    out["action"] = "save"

                else:  # action == "forget"
                    target_row = existing
                    if target_row is None:
                        # Fallback match by kind + normalized name within workspace
                        candidates = db.execute(
                            "SELECT * FROM fish_team_mem66 WHERE workspace=? AND kind=? AND active=1",
                            (ws, kind),
                        ).fetchall()
                        norm_name = _norm_match_key(name_s)
                        for cand in candidates:
                            if _norm_match_key(cand[3]) == norm_name:
                                target_row = cand
                                entry_key = cand[1]
                                break
                    if target_row is None or not target_row[6]:
                        raise ValueError("team memory entry not found")
                    before_snap = self._team_row_to_snapshot(target_row)
                    seq = self._next_seq(db, "team_mem")
                    db.execute(
                        """UPDATE fish_team_mem66
                        SET active=0, updated_by=?, updated_at=?, seq=?
                        WHERE workspace=? AND entry_key=?""",
                        (bot, now_s, seq, ws, entry_key),
                    )
                    after_row = db.execute(
                        "SELECT * FROM fish_team_mem66 WHERE workspace=? AND entry_key=?",
                        (ws, entry_key),
                    ).fetchone()
                    after_snap = self._team_row_to_snapshot(after_row)
                    rev_seq = self._next_seq(db, "team_mem_rev")
                    db.execute(
                        """INSERT INTO fish_team_mem_revisions66(
                            workspace, revision_id, bot_id, entry_key, action,
                            before_json, after_json, undone, created_at, seq
                        ) VALUES(?,?,?,?,?,?,?,0,?,?)""",
                        (
                            ws,
                            rev_id,
                            bot,
                            entry_key,
                            "forget",
                            json.dumps(before_snap, ensure_ascii=False),
                            json.dumps(after_snap, ensure_ascii=False),
                            now_s,
                            rev_seq,
                        ),
                    )
                    out = self._team_row_to_dict(after_row)
                    out["revisionId"] = rev_id
                    out["action"] = "forget"

                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise

        return out

    def undo_team_memory(self, workspace, caller_bot, revision_id):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(caller_bot, "caller_bot")
        rev_id = _req_str(revision_id, "revision_id")
        now_s = _ts(self._now())

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                row = db.execute(
                    """SELECT bot_id, entry_key, action, before_json, undone
                    FROM fish_team_mem_revisions66 WHERE workspace=? AND revision_id=?""",
                    (ws, rev_id),
                ).fetchone()
                if row is None:
                    raise ValueError("team revision not found")
                _rev_bot, entry_key, action, before_s, undone = row
                if undone:
                    raise ValueError("team revision already undone")

                if before_s is None:
                    seq = self._next_seq(db, "team_mem")
                    db.execute(
                        """UPDATE fish_team_mem66
                        SET active=0, updated_by=?, updated_at=?, seq=?
                        WHERE workspace=? AND entry_key=?""",
                        (bot, now_s, seq, ws, entry_key),
                    )
                else:
                    b = json.loads(before_s)
                    db.execute(
                        """UPDATE fish_team_mem66
                        SET kind=?, name=?, detail=?, aliases_json=?, active=?,
                            updated_by=?, updated_at=?, seq=?
                        WHERE workspace=? AND entry_key=?""",
                        (
                            b["kind"],
                            b["name"],
                            b["detail"],
                            b["aliases_json"],
                            b["active"],
                            b["updated_by"],
                            b["updated_at"],
                            b["seq"],
                            ws,
                            entry_key,
                        ),
                    )

                db.execute(
                    "UPDATE fish_team_mem_revisions66 SET undone=1 WHERE workspace=? AND revision_id=?",
                    (ws, rev_id),
                )
                cur = db.execute(
                    "SELECT * FROM fish_team_mem66 WHERE workspace=? AND entry_key=?",
                    (ws, entry_key),
                ).fetchone()
                entry_dict = self._team_row_to_dict(cur)
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise

        return {
            "revisionId": rev_id,
            "workspace": ws,
            "botId": bot,
            "action": action,
            "undone": True,
            "entry": entry_dict,
        }

    # --- Host entry: record_conversation_message ---

    def record_conversation_message(
        self,
        *,
        workspace,
        thread_id,
        owner_bot_id,
        text,
        sender=None,
        message_id=None,
        channel_kind="direct",
        member_bot_ids=None,
        is_public=None,
        title=None,
        external_source=False,
        untrusted=None,
        source_label=None,
        created_at=None,
    ):
        ws = _req_str(workspace, "workspace")
        tid = _req_str(thread_id, "thread_id")
        owner = _req_str(owner_bot_id, "owner_bot_id")
        txt = _req_str(text, "text")
        if type(channel_kind) is not str or channel_kind not in _CHANNEL_KINDS:
            raise ValueError("channel_kind")
        snd = owner if sender is None else _req_str(sender, "sender")
        mid = ("msg_" + uuid.uuid4().hex) if message_id is None else _req_str(message_id, "message_id")
        ttl = _opt_str(title, "title", max_len=200)
        ext = _req_bool(external_source, "external_source")
        if untrusted is not None and type(untrusted) is not bool:
            raise ValueError("untrusted")
        # External imports ALWAYS retain untrusted=True; never impersonate trusted internal records
        eff_untrusted = True if ext else bool(untrusted)
        src_lbl = _opt_str(source_label, "source_label", max_len=120)

        if is_public is None:
            eff_public = (channel_kind == "room")
        else:
            eff_public = _req_bool(is_public, "is_public")
            if channel_kind != "room" and eff_public:
                raise ValueError("direct/thread conversations cannot be public")

        members = []
        if channel_kind == "room":
            if member_bot_ids is None:
                members = [owner]
            else:
                if type(member_bot_ids) is not list:
                    raise ValueError("member_bot_ids")
                seen = set()
                for m in member_bot_ids:
                    ms = _req_str(m, "member_bot_ids")
                    if ms not in seen:
                        seen.add(ms)
                        members.append(ms)
                if not members:
                    raise ValueError("member_bot_ids")
        else:
            # Direct/thread private chats belong strictly to owner_bot_id
            if member_bot_ids is not None:
                if type(member_bot_ids) is not list:
                    raise ValueError("member_bot_ids")
                for m in member_bot_ids:
                    ms = _req_str(m, "member_bot_ids")
                    if ms != owner:
                        raise ValueError("direct/thread cannot include other bots")
            members = [owner]

        if created_at is None:
            created_s = _ts(self._now())
        elif type(created_at) is datetime:
            created_s = _ts(_utc_dt(created_at))
        elif type(created_at) is str:
            created_s = _ts(_parse_iso_dt(created_at, "created_at"))
        else:
            raise ValueError("created_at")

        members_json = json.dumps(members, ensure_ascii=False)

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                existing = db.execute(
                    "SELECT 1 FROM fish_conversations66 WHERE workspace=? AND message_id=?",
                    (ws, mid),
                ).fetchone()
                if existing is not None:
                    raise ValueError("duplicate message_id")
                seq = self._next_seq(db, "conv")
                db.execute(
                    """INSERT INTO fish_conversations66(
                        workspace, message_id, thread_id, channel_kind, owner_bot_id,
                        member_bot_ids_json, is_public, title, sender, text,
                        external_source, untrusted, source_label, created_at, seq
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        ws, mid, tid, channel_kind, owner,
                        members_json, int(eff_public), ttl, snd, txt,
                        int(ext), int(eff_untrusted), src_lbl, created_s, seq,
                    ),
                )
                row = db.execute(
                    "SELECT * FROM fish_conversations66 WHERE workspace=? AND message_id=?",
                    (ws, mid),
                ).fetchone()
                out = self._conv_row_to_dict(row)
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise

        return out

    # --- Tool 4: session_search (strict cross-member privacy isolation) ---

    def _conv_visible_to_bot(self, row, bot):
        ch_kind = row[3]
        owner_bot = row[4]
        is_pub = bool(row[6])
        if ch_kind in ("direct", "thread"):
            return owner_bot == bot
        if ch_kind == "room":
            if not is_pub:
                return False
            members = json.loads(row[5])
            return bot in members
        return False

    def session_search(
        self,
        *,
        workspace,
        bot_id,
        query=None,
        scope="all",
        since=None,
        until=None,
        thread_id=None,
        message_id=None,
        limit=20,
    ):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        if type(scope) is not str or scope not in _SEARCH_SCOPES:
            raise ValueError("scope")
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("limit")
        q = _opt_str(query, "query")
        tid_filter = _opt_str(thread_id, "thread_id")
        mid_filter = _opt_str(message_id, "message_id")

        now_utc = self._now()
        today_s = now_utc.date().isoformat()
        since_dt = _parse_time_bound(since, "since", now_utc=now_utc, is_until=False)
        until_dt = _parse_time_bound(until, "until", now_utc=now_utc, is_until=True)

        def in_time_range(ts_str):
            dt = _parse_iso_dt(ts_str, "timestamp")
            if since_dt is not None and dt < since_dt:
                return False
            if until_dt is not None and dt > until_dt:
                return False
            return True

        items = []

        with closing(self._connect()) as db:
            # 1. Conversations / Threads / Public Rooms
            if scope in ("all", "conversations", "threads"):
                sql = "SELECT * FROM fish_conversations66 WHERE workspace=?"
                params = [ws]
                if scope == "threads":
                    sql += " AND channel_kind IN ('thread', 'direct') AND owner_bot_id=?"
                    params.append(bot)
                else:
                    # SQL-level privacy fence: never even select other bots' private direct/thread rows
                    sql += " AND ((channel_kind IN ('direct', 'thread') AND owner_bot_id=?) OR (channel_kind='room' AND is_public=1))"
                    params.append(bot)
                if tid_filter is not None:
                    sql += " AND thread_id=?"
                    params.append(tid_filter)
                if mid_filter is not None:
                    sql += " AND message_id=?"
                    params.append(mid_filter)
                sql += " ORDER BY created_at DESC, seq DESC"

                for row in db.execute(sql, params).fetchall():
                    if not self._conv_visible_to_bot(row, bot):
                        continue
                    if not in_time_range(row[13]):
                        continue
                    if not _query_matches(q, row[9], row[7], row[8], row[2], row[1]):
                        continue
                    eff_ext = bool(row[10])
                    eff_untrusted = True if eff_ext else bool(row[11])
                    src_name = "room" if row[3] == "room" else ("thread" if row[3] == "thread" else "conversation")
                    items.append({
                        "source": src_name,
                        "id": row[1],
                        "messageId": row[1],
                        "threadId": row[2],
                        "channelKind": row[3],
                        "title": row[7],
                        "sender": row[8],
                        "text": row[9],
                        "externalSource": eff_ext,
                        "untrusted": eff_untrusted,
                        "sourceLabel": row[12],
                        "workspace": ws,
                        "timestamp": row[13],
                        "_seq": row[14],
                    })

            # If thread_id or message_id filter is specified, non-conversation stores cannot match
            has_conv_id_filter = (tid_filter is not None) or (mid_filter is not None)

            # 2. Personal memory, workspace About me, and personal memory logs
            if scope in ("all", "memory") and not has_conv_id_filter:
                p_rows = db.execute(
                    """SELECT * FROM fish_mem_entries66
                    WHERE workspace=? AND kind='personal' AND bot_id=? AND active=1
                    ORDER BY updated_at DESC, seq DESC""",
                    (ws, bot),
                ).fetchall()
                for row in p_rows:
                    if row[6] is not None and row[6] < today_s:
                        continue
                    if not in_time_range(row[10]):
                        continue
                    if not _query_matches(q, row[5]):
                        continue
                    items.append({
                        "source": "memory",
                        "id": row[1],
                        "scope": row[4],
                        "text": row[5],
                        "until": row[6],
                        "externalSource": False,
                        "untrusted": False,
                        "workspace": ws,
                        "timestamp": row[10],
                        "_seq": row[11],
                    })

                a_rows = db.execute(
                    """SELECT * FROM fish_mem_entries66
                    WHERE workspace=? AND kind='about_me' AND bot_id='' AND active=1
                    ORDER BY updated_at DESC, seq DESC""",
                    (ws,),
                ).fetchall()
                for row in a_rows:
                    if row[6] is not None and row[6] < today_s:
                        continue
                    if not in_time_range(row[10]):
                        continue
                    if not _query_matches(q, row[5]):
                        continue
                    items.append({
                        "source": "about_me",
                        "id": row[1],
                        "scope": row[4],
                        "text": row[5],
                        "until": row[6],
                        "externalSource": False,
                        "untrusted": False,
                        "workspace": ws,
                        "timestamp": row[10],
                        "_seq": row[11],
                    })

                l_rows = db.execute(
                    """SELECT log_id, workspace, bot_id, log_date, text, created_at, seq
                    FROM fish_mem_logs66
                    WHERE workspace=? AND bot_id=?
                    ORDER BY created_at DESC, seq DESC""",
                    (ws, bot),
                ).fetchall()
                for row in l_rows:
                    if not in_time_range(row[5]):
                        continue
                    if not _query_matches(q, row[4], row[3]):
                        continue
                    items.append({
                        "source": "memory_log",
                        "id": row[0],
                        "date": row[3],
                        "text": row[4],
                        "externalSource": False,
                        "untrusted": False,
                        "workspace": ws,
                        "timestamp": row[5],
                        "_seq": row[6],
                    })

            # 3. Workspace shared team memory
            if scope in ("all", "team") and not has_conv_id_filter:
                t_rows = db.execute(
                    """SELECT * FROM fish_team_mem66
                    WHERE workspace=? AND active=1
                    ORDER BY updated_at DESC, seq DESC""",
                    (ws,),
                ).fetchall()
                for row in t_rows:
                    if not in_time_range(row[10]):
                        continue
                    aliases = json.loads(row[5])
                    if not _query_matches(q, row[3], row[4], row[2], row[1], *aliases):
                        continue
                    items.append({
                        "source": "team_memory",
                        "id": row[1],
                        "key": row[1],
                        "kind": row[2],
                        "name": row[3],
                        "detail": row[4],
                        "aliases": aliases,
                        "text": f"{row[3]}: {row[4]}",
                        "externalSource": False,
                        "untrusted": False,
                        "workspace": ws,
                        "timestamp": row[10],
                        "_seq": row[11],
                    })

        items.sort(key=lambda x: (x["timestamp"], x["_seq"]), reverse=True)
        total = len(items)
        sliced = items[:limit]
        for item in sliced:
            item.pop("_seq", None)

        return {
            "workspace": ws,
            "botId": bot,
            "scope": scope,
            "query": q,
            "total": total,
            "returned": len(sliced),
            "results": sliced,
        }
