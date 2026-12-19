"""Offline headless team, bot, model, and app-settings governance store (Step 67).

Pure Python stdlib + SQLite (PRAGMA journal_mode=PERSIST, strict DB path checks).
No Home UI, no tkinter, no admin HTTP endpoints, no plaintext credentials.
"""

from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import time
import unicodedata
from urllib.parse import unquote
import uuid

_AVAILABLE_ENGINE_STATES = frozenset({"ready", "connected", "available", "ok", "active"})
_MODEL_SELECTION_KEYS = frozenset({"instanceId", "model", "effort"})
_PROFILE_MUTABLE_KEYS = frozenset(
    {
        "browserProfile",
        "cwd",
        "description",
        "name",
        "notifications",
        "picture",
        "soul",
        "speakReplies",
        "title",
    }
)
_TEAM_UPDATE_BOT_KEYS = _PROFILE_MUTABLE_KEYS | frozenset({"role", "instructions", "section"})
_TEAM_CREATE_BOT_KEYS = _TEAM_UPDATE_BOT_KEYS | frozenset({"id", "bot_id", "modelSelection", "model_selection", "copy_from_bot_id"})
_TEAM_SET_MODEL_KEYS = frozenset({"op", "bot_id", "modelSelection", "model_selection"})
_TEAM_ASSIGN_SECTION_KEYS = frozenset({"op", "bot_id", "section"})
_APP_ACTIONS = frozenset(
    {
        "find",
        "get",
        "set",
        "show_card",
        "places",
        "about",
        "doctor",
        "theme",
        "set_theme",
        "add_theme_asset",
        "theme_history",
        "undo_theme",
    }
)
_CARDS = frozenset({"other-computers", "ai-sign-in"})

_ENV_REF_RE = re.compile(r"^env:[A-Z_][A-Z0-9_]*$")
_URI_OR_DRIVE_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*:")

_DASH_TRANS = str.maketrans(
    {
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
    }
)

_ZERO_WIDTH_EXTRA = frozenset(
    {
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
    }
)

_PRIVATE_KEY_RE = re.compile(
    r"-----\s*BEGIN\s+[A-Z0-9 ]*PRIVATE\s+KEY(?:\s+BLOCK)?\s*-----",
    re.IGNORECASE,
)

_PREFIX_SECRET_PATTERNS = (
    re.compile(r"(?<![A-Za-z0-9_])sk_(?:live|test)_([A-Za-z0-9_-]{6,})"),
    re.compile(r"(?<![A-Za-z0-9_])sk-([A-Za-z0-9_-]{6,})"),
    re.compile(r"(?<![A-Za-z0-9_])(?:gh[pousr]_|github_pat_)([A-Za-z0-9_]{6,})"),
    re.compile(r"(?<![A-Za-z0-9_])xox[a-zA-Z]?-([A-Za-z0-9_-]{4,})"),
    re.compile(r"(?<![A-Za-z0-9_])xox[baprs]([A-Za-z0-9_-]{5,})"),
    re.compile(r"(?<![A-Za-z0-9_])glpat-([A-Za-z0-9_-]{6,})"),
    re.compile(r"(?<![A-Za-z0-9_])npm_([A-Za-z0-9_-]{6,})"),
    re.compile(r"(?<![A-Za-z0-9_])hf_([A-Za-z0-9_-]{6,})"),
    re.compile(r"(?<![A-Za-z0-9_])SG\.([A-Za-z0-9_.-]{8,})"),
    re.compile(r"(?<![A-Za-z0-9_])ya29\.([A-Za-z0-9._-]{8,})"),
    re.compile(r"(?<![A-Za-z0-9_])AIza([0-9A-Za-z_-]{8,})"),
    re.compile(r"(?<![A-Za-z0-9_])(?:AKIA|ASIA)([0-9A-Z]{12,})"),
)

_AUTH_HEADER_RE = re.compile(
    r"(?i)\b(?:bearer|basic)\s+(\$\{[^}]+\}|<[^>]+>|\[[^\]]+\]|\{[^}]+\}|[^\s,;\"'`\)\]\}]+)"
)

_URI_CRED_RE = re.compile(
    r"(?i)\b(?:postgres(?:ql)?|mysql|mariadb|mongodb(?:\+srv)?|redis|rediss|amqp|amqps|mssql|http|https|ftp)://"
    r"[^/\s:@]+:([^/\s@]+)@"
)

_EN_KV_SECRET_RE = re.compile(
    r"(?i)\b(?:password|passwd|pwd|api[_-]?key|apikey|access[_-]?token|auth[_-]?token|"
    r"refresh[_-]?token|client[_-]?secret|private[_-]?key|secret[_-]?key|db[_-]?pass(?:word)?|"
    r"secret|token)\s*[:=]\s*"
    r"(?:\"([^\"]+)\"|'([^']+)'|(\$\{[^}]+\}|<[^>]+>|\[[^\]]+\]|\{[^}]+\}|[^\s,;\)\]\}]+))"
)

_ZH_KV_SECRET_RE = re.compile(
    r"(?:密碼|金鑰|密鑰|口令)\s*[:=]\s*"
    r"(?:\"([^\"]+)\"|'([^']+)'|(\$\{[^}]+\}|<[^>]+>|\[[^\]]+\]|\{[^}]+\}|[^\s,;\)\]\}，。；、]+))"
)

_SECRET_KEY_NAME_RE = re.compile(
    r"(?i)(?:^|[._-])(?:api[_-]?key|apikey|secret|token|password|passwd|pwd|credential|"
    r"private[_-]?key|client[_-]?secret|access[_-]?key|auth[_-]?key|auth[_-]?token|cookie|signing[_-]?key)(?:$|[._-])"
)

_EXACT_PLACEHOLDER_WORDS = frozenset(
    {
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
    }
)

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

_DEFAULT_TEAM_TEMPLATES = (
    {
        "id": "engineering-core",
        "name": "Engineering Core",
        "description": "Offline backend engineering and QA verification squad.",
        "teams": ["Engineering", "QA"],
        "roles": [
            {"name": "Backend Builder", "role": "Backend Engineer", "section": "Engineering"},
            {"name": "Regression Auditor", "role": "QA Engineer", "section": "QA"},
        ],
    },
    {
        "id": "research-duo",
        "name": "Research Duo",
        "description": "Offline research analyst and synthesis writer pair.",
        "teams": ["Research"],
        "roles": [
            {"name": "Signal Analyst", "role": "Researcher", "section": "Research"},
            {"name": "Brief Writer", "role": "Editor", "section": "Research"},
        ],
    },
    {
        "id": "ops-triage",
        "name": "Ops Triage",
        "description": "Headless incident triage and runbook coordination team.",
        "teams": ["Operations"],
        "roles": [
            {"name": "Triage Lead", "role": "Operations Lead", "section": "Operations"},
            {"name": "Runbook Keeper", "role": "SRE", "section": "Operations"},
        ],
    },
)


def validate_db_path(path):
    """Strictly validate a persistent SQLite database path."""
    if not isinstance(path, (str, os.PathLike)):
        raise ValueError("persistent governance database required")
    raw = os.fspath(path)
    if type(raw) is not str or "\x00" in raw:
        raise ValueError("persistent governance database required")
    stripped = raw.strip()
    low = stripped.lower()
    if not stripped or low == ":memory:" or low.startswith("file:"):
        raise ValueError("persistent governance database required")
    p = Path(raw)
    if ".." in p.parts:
        raise ValueError("persistent governance database path must not contain traversal")
    abs_p = p.absolute()
    if abs_p.exists() and abs_p.is_dir():
        raise ValueError("persistent governance database path must not be a directory")
    return abs_p


def _normalize_text(text):
    nfkc = unicodedata.normalize("NFKC", text).translate(_DASH_TRANS)
    return "".join(
        ch for ch in nfkc if ch not in _ZERO_WIDTH_EXTRA and unicodedata.category(ch) != "Cf"
    )


def _is_env_ref(text):
    if type(text) is not str:
        return False
    return bool(_ENV_REF_RE.fullmatch(text.strip()))


def _is_secret_key_name(setting_id):
    if type(setting_id) is not str:
        return False
    norm = _normalize_text(setting_id).strip()
    return bool(_SECRET_KEY_NAME_RE.search(norm))


def _is_placeholder_value(val, *, is_prefix_body=False):
    v = val.strip().strip("\"'")
    if not v:
        return True
    if _is_env_ref(v):
        return True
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

    stripped_mask = low.replace("-", "").replace("_", "").replace(".", "")
    if not stripped_mask:
        return True
    if len(set(stripped_mask)) == 1 and stripped_mask[0] in {"x", "*", "0", "#"}:
        return True

    if any(hint in v for hint in _ZH_SAFE_HINTS):
        return True

    if re.fullmatch(
        r"(?:your|my|dummy|fake|sample|test|mock|redact(?:ed)?|placeholder|example)[_-]?"
        r"(?:api[_-]?)?(?:key|token|secret|pass(?:word)?|here|placeholder|value|xxx+)(?:[_-]?here)?",
        low,
    ):
        return True

    if not is_prefix_body:
        if re.fullmatch(r"[A-Z][A-Z0-9_]{2,}", v) and ("_" in v):
            if any(tok in v for tok in ("ENV", "KEY", "TOKEN", "PASS", "SECRET", "VAR", "PLACEHOLDER")):
                return True

    return False


def contains_secret(text):
    """Return True if text appears to contain a plaintext credential or secret."""
    if type(text) is not str or not text:
        return False
    norm = _normalize_text(text)

    if _PRIVATE_KEY_RE.search(norm):
        return True

    for pat in _PREFIX_SECRET_PATTERNS:
        for m in pat.finditer(norm):
            body = m.group(1)
            if not _is_placeholder_value(body, is_prefix_body=True):
                return True

    for m in _AUTH_HEADER_RE.finditer(norm):
        val = m.group(1)
        if _is_placeholder_value(val, is_prefix_body=False):
            continue
        if re.fullmatch(r"[A-Za-z0-9._~+/=-]{6,}", val):
            return True

    for m in _URI_CRED_RE.finditer(norm):
        pwd = m.group(1)
        if not _is_placeholder_value(pwd, is_prefix_body=False):
            return True

    for m in _EN_KV_SECRET_RE.finditer(norm):
        val = m.group(1) or m.group(2) or m.group(3) or ""
        if not _is_placeholder_value(val, is_prefix_body=False):
            return True

    for m in _ZH_KV_SECRET_RE.finditer(norm):
        val = m.group(1) or m.group(2) or m.group(3) or ""
        if not _is_placeholder_value(val, is_prefix_body=False):
            return True

    return False


def _check_no_secrets(text, field="text"):
    """Reject plaintext credential patterns without echoing offending input."""
    if contains_secret(text):
        raise ValueError(f"credential rejected in {field}")


def _req_str(value, field, *, max_len=None):
    if type(value) is not str or not value.strip():
        raise ValueError(field)
    if "\x00" in value:
        raise ValueError(field)
    if max_len is not None and len(value) > max_len:
        raise ValueError(field)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(field) from exc
    _check_no_secrets(value, field)
    return value


def _opt_str(value, field, *, max_len=None):
    if value is None:
        return None
    return _req_str(value, field, max_len=max_len)


def _req_bool(value, field):
    if type(value) is not bool:
        raise ValueError(field)
    return value


def _opt_host_perm(is_chief, is_person):
    _req_bool(is_chief, "is_chief")
    _req_bool(is_person, "is_person")
    return is_chief or is_person


def _validate_model_selection(sel, *, field="model_selection"):
    if type(sel) is not dict:
        raise ValueError(field)
    if any(type(k) is not str for k in sel) or sel.keys() - _MODEL_SELECTION_KEYS:
        raise ValueError(field + " keys")
    inst = _req_str(sel.get("instanceId"), f"{field}.instanceId")
    model = _req_str(sel.get("model"), f"{field}.model")
    effort = _opt_str(sel.get("effort"), f"{field}.effort")
    _check_no_secrets(inst, f"{field}.instanceId")
    _check_no_secrets(model, f"{field}.model")
    if effort is not None:
        _check_no_secrets(effort, f"{field}.effort")
    out = {"instanceId": inst, "model": model}
    if effort is not None:
        out["effort"] = effort
    return out


def _validate_theme_asset_path(raw_path):
    s = _req_str(raw_path, "path", max_len=260)
    _check_no_secrets(s, "path")
    if any(ord(ch) < 32 for ch in s):
        raise ValueError("invalid theme asset path")
    for candidate in (s, _normalize_text(s), unquote(s), _normalize_text(unquote(s))):
        if "\x00" in candidate:
            raise ValueError("invalid theme asset path")
        stripped = candidate.strip()
        low = stripped.lower()
        if "file:" in low or _URI_OR_DRIVE_RE.match(stripped):
            raise ValueError("invalid theme asset path")
        if stripped.startswith(("/", "\\")):
            raise ValueError("invalid theme asset path")
        parts = re.split(r"[/\\]+", stripped)
        if any(part == ".." for part in parts):
            raise ValueError("path traversal rejected in theme asset path")
    parts = [p for p in re.split(r"[/\\]+", s.strip()) if p and p != "."]
    if not parts:
        raise ValueError("invalid theme asset path")
    return "/".join(parts)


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


def _norm_name(text):
    return _normalize_text(text).strip().casefold()


def _mask_setting_value(setting_id, value, is_secret):
    if contains_secret(value):
        return "[REDACTED]", True
    secret_key = bool(is_secret) or _is_secret_key_name(setting_id)
    if secret_key and not _is_env_ref(value):
        return "[REDACTED]", True
    return value, False


class TeamGovStore:
    """Offline persistent SQLite PERSIST store for Step 67 team/bot/model/settings governance."""

    def __init__(self, path, clock=None):
        self._path = validate_db_path(path)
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
        now_s = _ts(self._now())
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                db.execute(
                    """CREATE TABLE IF NOT EXISTS fish_seq67(
                        name TEXT PRIMARY KEY,
                        val INTEGER NOT NULL
                    )"""
                )
                db.execute(
                    """CREATE TABLE IF NOT EXISTS fish_engines67(
                        instance_id TEXT PRIMARY KEY,
                        name TEXT NOT NULL,
                        driver_kind TEXT NOT NULL,
                        state TEXT NOT NULL,
                        models_json TEXT NOT NULL,
                        effort_levels_json TEXT NOT NULL,
                        seq INTEGER NOT NULL,
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL
                    )"""
                )
                db.execute(
                    """CREATE TABLE IF NOT EXISTS fish_teams67(
                        name TEXT PRIMARY KEY,
                        name_norm TEXT NOT NULL UNIQUE,
                        seq INTEGER NOT NULL,
                        created_at TEXT NOT NULL
                    )"""
                )
                db.execute(
                    """CREATE TABLE IF NOT EXISTS fish_bots67(
                        id TEXT PRIMARY KEY,
                        name TEXT NOT NULL,
                        name_norm TEXT NOT NULL,
                        role TEXT,
                        title TEXT,
                        description TEXT,
                        instructions TEXT,
                        soul TEXT,
                        cwd TEXT,
                        picture TEXT,
                        browser_profile TEXT,
                        notifications INTEGER NOT NULL DEFAULT 1,
                        speak_replies INTEGER NOT NULL DEFAULT 0,
                        model_selection_json TEXT,
                        section TEXT,
                        chief_of_staff INTEGER NOT NULL DEFAULT 0,
                        deleted INTEGER NOT NULL DEFAULT 0,
                        deleted_at TEXT,
                        deleted_reason TEXT,
                        seq INTEGER NOT NULL,
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL
                    )"""
                )
                db.execute(
                    """CREATE UNIQUE INDEX IF NOT EXISTS fish_bots67_active_name
                        ON fish_bots67(name_norm) WHERE deleted = 0"""
                )
                db.execute(
                    """CREATE TABLE IF NOT EXISTS fish_proposals67(
                        proposal_id TEXT PRIMARY KEY,
                        kind TEXT NOT NULL,
                        status TEXT NOT NULL,
                        caller_bot TEXT NOT NULL,
                        target_bot_id TEXT,
                        reason TEXT NOT NULL,
                        payload_json TEXT NOT NULL,
                        before_snapshot_json TEXT,
                        after_snapshot_json TEXT,
                        undone INTEGER NOT NULL DEFAULT 0,
                        created_at TEXT NOT NULL,
                        applied_at TEXT,
                        undone_at TEXT,
                        seq INTEGER NOT NULL
                    )"""
                )
                db.execute(
                    """CREATE TABLE IF NOT EXISTS fish_templates67(
                        template_id TEXT PRIMARY KEY,
                        name TEXT NOT NULL,
                        description TEXT NOT NULL,
                        spec_json TEXT NOT NULL,
                        seq INTEGER NOT NULL
                    )"""
                )
                db.execute(
                    """CREATE TABLE IF NOT EXISTS fish_settings67(
                        setting_id TEXT PRIMARY KEY,
                        value TEXT NOT NULL,
                        is_secret INTEGER NOT NULL DEFAULT 0,
                        description TEXT,
                        updated_by TEXT,
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL,
                        seq INTEGER NOT NULL
                    )"""
                )
                db.execute(
                    """CREATE TABLE IF NOT EXISTS fish_setting_history67(
                        history_id TEXT PRIMARY KEY,
                        setting_id TEXT NOT NULL,
                        previous_value TEXT,
                        new_value TEXT NOT NULL,
                        caller_bot TEXT,
                        reason TEXT,
                        created_at TEXT NOT NULL,
                        seq INTEGER NOT NULL
                    )"""
                )
                db.execute(
                    """CREATE TABLE IF NOT EXISTS fish_card_events67(
                        event_id TEXT PRIMARY KEY,
                        card TEXT NOT NULL,
                        caller_bot TEXT,
                        reason TEXT,
                        descriptor_json TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        seq INTEGER NOT NULL
                    )"""
                )
                db.execute(
                    """CREATE TABLE IF NOT EXISTS fish_theme_state67(
                        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                        theme TEXT NOT NULL,
                        current_idx INTEGER NOT NULL,
                        updated_at TEXT NOT NULL
                    )"""
                )
                db.execute(
                    """CREATE TABLE IF NOT EXISTS fish_theme_assets67(
                        asset_id TEXT PRIMARY KEY,
                        path TEXT NOT NULL UNIQUE,
                        active INTEGER NOT NULL DEFAULT 1,
                        created_by TEXT,
                        reason TEXT,
                        created_at TEXT NOT NULL,
                        seq INTEGER NOT NULL
                    )"""
                )
                db.execute(
                    """CREATE TABLE IF NOT EXISTS fish_theme_history67(
                        revision_id TEXT PRIMARY KEY,
                        idx INTEGER NOT NULL UNIQUE,
                        action TEXT NOT NULL,
                        theme TEXT NOT NULL,
                        assets_json TEXT NOT NULL,
                        caller_bot TEXT,
                        reason TEXT,
                        created_at TEXT NOT NULL,
                        seq INTEGER NOT NULL
                    )"""
                )

                # Seed default theme state & initial history revision once.
                if db.execute("SELECT 1 FROM fish_theme_state67 WHERE singleton=1").fetchone() is None:
                    seq = self._next_seq(db, "theme_hist")
                    db.execute(
                        "INSERT INTO fish_theme_state67(singleton, theme, current_idx, updated_at) VALUES(1, 'default', 0, ?)",
                        (now_s,),
                    )
                    db.execute(
                        """INSERT INTO fish_theme_history67(
                            revision_id, idx, action, theme, assets_json, caller_bot, reason, created_at, seq
                        ) VALUES(?, 0, 'init', 'default', '[]', NULL, 'initial theme', ?, ?)""",
                        ("threv_init", now_s, seq),
                    )

                # Seed built-in offline team templates if none exist yet.
                if db.execute("SELECT COUNT(*) FROM fish_templates67").fetchone()[0] == 0:
                    for tpl in _DEFAULT_TEAM_TEMPLATES:
                        tseq = self._next_seq(db, "template")
                        db.execute(
                            """INSERT INTO fish_templates67(template_id, name, description, spec_json, seq)
                            VALUES(?, ?, ?, ?, ?)""",
                            (
                                tpl["id"],
                                tpl["name"],
                                tpl["description"],
                                json.dumps(tpl, ensure_ascii=False),
                                tseq,
                            ),
                        )

                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise

    def _next_seq(self, db, name):
        row = db.execute("SELECT val FROM fish_seq67 WHERE name=?", (name,)).fetchone()
        if row is None:
            db.execute("INSERT INTO fish_seq67(name, val) VALUES(?, 1)", (name,))
            return 1
        nxt = row[0] + 1
        db.execute("UPDATE fish_seq67 SET val=? WHERE name=?", (nxt, name))
        return nxt

    # --- Serialization helpers ---

    def _engine_row_to_dict(self, row):
        instance_id, name, driver_kind, state, models_json, effort_json, _seq, _cat, _uat = row
        return {
            "instanceId": instance_id,
            "name": name,
            "driverKind": driver_kind,
            "state": state,
            "models": json.loads(models_json),
            "effortLevels": json.loads(effort_json),
        }

    def _bot_row_to_dict(self, row):
        (
            bid,
            name,
            _name_norm,
            role,
            title,
            description,
            instructions,
            soul,
            cwd,
            picture,
            browser_profile,
            notifications,
            speak_replies,
            model_sel_json,
            section,
            chief,
            deleted,
            deleted_at,
            deleted_reason,
            seq,
            created_at,
            updated_at,
        ) = row
        return {
            "id": bid,
            "name": name,
            "role": role,
            "title": title,
            "description": description,
            "instructions": instructions,
            "soul": soul,
            "cwd": cwd,
            "picture": picture,
            "browserProfile": browser_profile,
            "notifications": bool(notifications),
            "speakReplies": bool(speak_replies),
            "modelSelection": json.loads(model_sel_json) if model_sel_json else None,
            "section": section,
            "chiefOfStaff": bool(chief),
            "deleted": bool(deleted),
            "deletedAt": deleted_at,
            "deletedReason": deleted_reason,
            "seq": seq,
            "createdAt": created_at,
            "updatedAt": updated_at,
        }

    def _bot_row_to_snapshot(self, row):
        return {
            "id": row[0],
            "name": row[1],
            "name_norm": row[2],
            "role": row[3],
            "title": row[4],
            "description": row[5],
            "instructions": row[6],
            "soul": row[7],
            "cwd": row[8],
            "picture": row[9],
            "browser_profile": row[10],
            "notifications": row[11],
            "speak_replies": row[12],
            "model_selection_json": row[13],
            "section": row[14],
            "chief_of_staff": row[15],
            "deleted": row[16],
            "deleted_at": row[17],
            "deleted_reason": row[18],
            "seq": row[19],
            "created_at": row[20],
            "updated_at": row[21],
        }

    def _restore_bot_snapshot(self, db, snap):
        if snap["deleted"] == 0:
            self._check_person_id(db, snap["id"])
        db.execute(
            """UPDATE fish_bots67 SET
                name=?, name_norm=?, role=?, title=?, description=?, instructions=?,
                soul=?, cwd=?, picture=?, browser_profile=?, notifications=?, speak_replies=?,
                model_selection_json=?, section=?, chief_of_staff=?, deleted=?,
                deleted_at=?, deleted_reason=?, updated_at=?
            WHERE id=?""",
            (
                snap["name"],
                snap["name_norm"],
                snap["role"],
                snap["title"],
                snap["description"],
                snap["instructions"],
                snap["soul"],
                snap["cwd"],
                snap["picture"],
                snap["browser_profile"],
                snap["notifications"],
                snap["speak_replies"],
                snap["model_selection_json"],
                snap["section"],
                snap["chief_of_staff"],
                snap["deleted"],
                snap["deleted_at"],
                snap["deleted_reason"],
                snap["updated_at"],
                snap["id"],
            ),
        )

    def _assert_engine_model_valid(self, db, sel):
        row = db.execute(
            "SELECT * FROM fish_engines67 WHERE instance_id=?",
            (sel["instanceId"],),
        ).fetchone()
        if row is None:
            raise ValueError("unknown engine instance")
        state = str(row[3]).strip().lower()
        if state not in _AVAILABLE_ENGINE_STATES:
            raise ValueError("engine instance unavailable")
        models = json.loads(row[4])
        if models and sel["model"] not in models:
            raise ValueError("model not declared on engine")
        effort_levels = json.loads(row[5])
        if "effort" in sel and effort_levels and sel["effort"] not in effort_levels:
            raise ValueError("effort not declared on engine")

    @staticmethod
    def _check_person_id(db, bot_id):
        if db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fish_people125'"
        ).fetchone() and db.execute(
            "SELECT 1 FROM fish_people125 WHERE id=? AND deleted=0", (bot_id,)
        ).fetchone():
            raise ValueError("bot id used by a person")

    def _check_unique_active_bot_name(self, db, name, *, exclude_bot_id=None):
        norm = _norm_name(name)
        if exclude_bot_id is None:
            row = db.execute(
                "SELECT id FROM fish_bots67 WHERE name_norm=? AND deleted=0",
                (norm,),
            ).fetchone()
        else:
            row = db.execute(
                "SELECT id FROM fish_bots67 WHERE name_norm=? AND deleted=0 AND id!=?",
                (norm, exclude_bot_id),
            ).fetchone()
        if row is not None:
            raise ValueError("duplicate bot name")

    # --- Host registration / seed helpers (offline & non-secret) ---

    def register_engine(
        self,
        *,
        instance_id,
        name,
        driver_kind="api",
        state="ready",
        models=None,
        effort_levels=None,
    ):
        iid = _req_str(instance_id, "instance_id")
        ename = _req_str(name, "name")
        dkind = _req_str(driver_kind, "driver_kind")
        st = _req_str(state, "state")
        _check_no_secrets(iid, "instance_id")
        _check_no_secrets(ename, "name")
        _check_no_secrets(dkind, "driver_kind")
        _check_no_secrets(st, "state")

        mlist = []
        if models is not None:
            if type(models) is not list:
                raise ValueError("models")
            for m in models:
                ms = _req_str(m, "models")
                _check_no_secrets(ms, "models")
                if ms not in mlist:
                    mlist.append(ms)

        elist = []
        if effort_levels is not None:
            if type(effort_levels) is not list:
                raise ValueError("effort_levels")
            for e in effort_levels:
                es = _req_str(e, "effort_levels")
                _check_no_secrets(es, "effort_levels")
                if es not in elist:
                    elist.append(es)

        now_s = _ts(self._now())
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                existing = db.execute(
                    "SELECT seq, created_at FROM fish_engines67 WHERE instance_id=?",
                    (iid,),
                ).fetchone()
                if existing is None:
                    seq = self._next_seq(db, "engine")
                    db.execute(
                        """INSERT INTO fish_engines67(
                            instance_id, name, driver_kind, state, models_json, effort_levels_json,
                            seq, created_at, updated_at
                        ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                        (iid, ename, dkind, st, json.dumps(mlist), json.dumps(elist), seq, now_s, now_s),
                    )
                else:
                    db.execute(
                        """UPDATE fish_engines67 SET
                            name=?, driver_kind=?, state=?, models_json=?, effort_levels_json=?, updated_at=?
                        WHERE instance_id=?""",
                        (ename, dkind, st, json.dumps(mlist), json.dumps(elist), now_s, iid),
                    )
                row = db.execute(
                    "SELECT * FROM fish_engines67 WHERE instance_id=?",
                    (iid,),
                ).fetchone()
                db.execute("COMMIT")
                return self._engine_row_to_dict(row)
            except BaseException:
                self._rollback_safe(db)
                raise

    def register_bot(
        self,
        *,
        bot_id=None,
        name,
        role=None,
        title=None,
        description=None,
        instructions=None,
        soul=None,
        cwd=None,
        picture=None,
        browser_profile=None,
        notifications=True,
        speak_replies=False,
        model_selection=None,
        section=None,
        chief_of_staff=False,
    ):
        """Host bootstrap helper to register an initial bot (e.g., chiefOfStaff)."""
        bid = _opt_str(bot_id, "bot_id") or ("bot_" + uuid.uuid4().hex[:12])
        bname = _req_str(name, "name", max_len=100)
        brole = _opt_str(role, "role")
        btitle = _opt_str(title, "title")
        bdesc = _opt_str(description, "description")
        binstr = _opt_str(instructions, "instructions")
        bsoul = _opt_str(soul, "soul")
        bcwd = _opt_str(cwd, "cwd")
        bpic = _opt_str(picture, "picture")
        bbp = _opt_str(browser_profile, "browser_profile", max_len=100)
        bnotif = _req_bool(notifications, "notifications")
        bspeak = _req_bool(speak_replies, "speak_replies")
        bchief = _req_bool(chief_of_staff, "chief_of_staff")
        bsec = _opt_str(section, "section", max_len=60)
        ms = _validate_model_selection(model_selection) if model_selection is not None else None

        for fld, val in (
            ("bot_id", bid),
            ("name", bname),
            ("role", brole),
            ("title", btitle),
            ("description", bdesc),
            ("instructions", binstr),
            ("soul", bsoul),
            ("cwd", bcwd),
            ("picture", bpic),
            ("browser_profile", bbp),
            ("section", bsec),
        ):
            if val is not None:
                _check_no_secrets(val, fld)

        now_s = _ts(self._now())
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                if db.execute("SELECT 1 FROM fish_bots67 WHERE id=?", (bid,)).fetchone() is not None:
                    raise ValueError("duplicate bot_id")
                self._check_person_id(db, bid)
                self._check_unique_active_bot_name(db, bname)
                if ms is not None:
                    self._assert_engine_model_valid(db, ms)
                if bsec is not None:
                    self._ensure_team_exists(db, bsec, now_s, auto_create=True)
                seq = self._next_seq(db, "bot")
                db.execute(
                    """INSERT INTO fish_bots67(
                        id, name, name_norm, role, title, description, instructions, soul,
                        cwd, picture, browser_profile, notifications, speak_replies,
                        model_selection_json, section, chief_of_staff, deleted,
                        deleted_at, deleted_reason, seq, created_at, updated_at
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,NULL,NULL,?,?,?)""",
                    (
                        bid,
                        bname,
                        _norm_name(bname),
                        brole,
                        btitle,
                        bdesc,
                        binstr,
                        bsoul,
                        bcwd,
                        bpic,
                        bbp,
                        1 if bnotif else 0,
                        1 if bspeak else 0,
                        json.dumps(ms) if ms is not None else None,
                        bsec,
                        1 if bchief else 0,
                        seq,
                        now_s,
                        now_s,
                    ),
                )
                row = db.execute("SELECT * FROM fish_bots67 WHERE id=?", (bid,)).fetchone()
                db.execute("COMMIT")
                return self._bot_row_to_dict(row)
            except BaseException:
                self._rollback_safe(db)
                raise

    def get_bot(self, bot_id, *, include_deleted=False):
        bid = _req_str(bot_id, "bot_id")
        _req_bool(include_deleted, "include_deleted")
        with closing(self._connect()) as db:
            if include_deleted:
                row = db.execute("SELECT * FROM fish_bots67 WHERE id=?", (bid,)).fetchone()
            else:
                row = db.execute("SELECT * FROM fish_bots67 WHERE id=? AND deleted=0", (bid,)).fetchone()
        if row is None:
            return None
        return self._bot_row_to_dict(row)

    def get_proposal(self, proposal_id):
        pid = _req_str(proposal_id, "proposal_id")
        with closing(self._connect()) as db:
            row = db.execute("SELECT * FROM fish_proposals67 WHERE proposal_id=?", (pid,)).fetchone()
        if row is None:
            return None
        return {
            "proposalId": row[0],
            "kind": row[1],
            "status": row[2],
            "callerBot": row[3],
            "targetBotId": row[4],
            "reason": row[5],
            "payload": json.loads(row[6]),
            "undone": bool(row[9]),
            "createdAt": row[10],
            "appliedAt": row[11],
            "undoneAt": row[12],
            "seq": row[13],
        }

    def register_template(self, *, template_id, name, description, teams=None, roles=None):
        tid = _req_str(template_id, "template_id")
        tname = _req_str(name, "name")
        tdesc = _req_str(description, "description")
        _check_no_secrets(tid, "template_id")
        _check_no_secrets(tname, "name")
        _check_no_secrets(tdesc, "description")
        spec = {
            "id": tid,
            "name": tname,
            "description": tdesc,
            "teams": list(teams or []),
            "roles": list(roles or []),
        }
        spec_json = json.dumps(spec, ensure_ascii=False)
        _check_no_secrets(spec_json, "template")
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                existing = db.execute(
                    "SELECT seq FROM fish_templates67 WHERE template_id=?",
                    (tid,),
                ).fetchone()
                if existing is None:
                    seq = self._next_seq(db, "template")
                    db.execute(
                        "INSERT INTO fish_templates67(template_id, name, description, spec_json, seq) VALUES(?,?,?,?,?)",
                        (tid, tname, tdesc, spec_json, seq),
                    )
                else:
                    db.execute(
                        "UPDATE fish_templates67 SET name=?, description=?, spec_json=? WHERE template_id=?",
                        (tname, tdesc, spec_json, tid),
                    )
                db.execute("COMMIT")
                return spec
            except BaseException:
                self._rollback_safe(db)
                raise

    def _ensure_team_exists(self, db, team_name, now_s, *, auto_create=False):
        tname = _req_str(team_name, "section", max_len=60)
        _check_no_secrets(tname, "section")
        tnorm = _norm_name(tname)
        row = db.execute("SELECT name FROM fish_teams67 WHERE name_norm=?", (tnorm,)).fetchone()
        if row is not None:
            return row[0], False
        if not auto_create:
            raise ValueError("unknown team section")
        seq = self._next_seq(db, "team")
        db.execute(
            "INSERT INTO fish_teams67(name, name_norm, seq, created_at) VALUES(?, ?, ?, ?)",
            (tname, tnorm, seq, now_s),
        )
        return tname, True

    # --- 1. Model directory & switching ---

    def list_models(self, *, caller_bot=None, search=None):
        caller = _opt_str(caller_bot, "caller_bot")
        q = _opt_str(search, "search")
        q_cf = q.strip().casefold() if q is not None else None

        with closing(self._connect()) as db:
            current = None
            if caller is not None:
                crow = db.execute(
                    "SELECT model_selection_json FROM fish_bots67 WHERE id=? AND deleted=0",
                    (caller,),
                ).fetchone()
                if crow is not None and crow[0]:
                    current = json.loads(crow[0])

            rows = db.execute(
                "SELECT * FROM fish_engines67 ORDER BY seq ASC, instance_id ASC"
            ).fetchall()

        engines = []
        for row in rows:
            item = self._engine_row_to_dict(row)
            if q_cf is None:
                engines.append(item)
                continue
            id_hit = q_cf in item["instanceId"].casefold()
            name_hit = q_cf in item["name"].casefold()
            matched_models = [m for m in item["models"] if q_cf in m.casefold()]
            if id_hit or name_hit:
                engines.append(item)
            elif matched_models:
                filtered = dict(item)
                filtered["models"] = matched_models
                engines.append(filtered)

        return {"current": current, "engines": engines}

    def propose_model(
        self,
        *,
        caller_bot,
        for_bot_id=None,
        model_selection,
        reason,
        require_approval=False,
        is_chief=False,
        is_person=False,
    ):
        caller = _req_str(caller_bot, "caller_bot")
        target = _opt_str(for_bot_id, "for_bot_id") or caller
        _req_bool(require_approval, "require_approval")
        perm = _opt_host_perm(is_chief, is_person)
        if target != caller and not perm:
            raise PermissionError("only chief or person can propose model for another bot")

        sel = _validate_model_selection(model_selection)
        reason_s = _req_str(reason, "reason")
        _check_no_secrets(reason_s, "reason")

        now_s = _ts(self._now())
        pid = "prop_" + uuid.uuid4().hex

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                brow = db.execute(
                    "SELECT * FROM fish_bots67 WHERE id=? AND deleted=0",
                    (target,),
                ).fetchone()
                if brow is None:
                    raise ValueError("target bot not found")
                self._assert_engine_model_valid(db, sel)

                prev_sel = json.loads(brow[13]) if brow[13] else None
                before_snap = {"bot": self._bot_row_to_snapshot(brow)}
                payload = {"for_bot_id": target, "model_selection": sel}
                seq = self._next_seq(db, "proposal")

                if require_approval:
                    db.execute(
                        """INSERT INTO fish_proposals67(
                            proposal_id, kind, status, caller_bot, target_bot_id, reason,
                            payload_json, before_snapshot_json, after_snapshot_json,
                            undone, created_at, applied_at, undone_at, seq
                        ) VALUES(?, 'model', 'pending', ?, ?, ?, ?, NULL, NULL, 0, ?, NULL, NULL, ?)""",
                        (pid, caller, target, reason_s, json.dumps(payload), now_s, seq),
                    )
                    db.execute("COMMIT")
                    return {
                        "proposalId": pid,
                        "status": "pending",
                        "forBotId": target,
                        "modelSelection": sel,
                        "previousModelSelection": prev_sel,
                        "reason": reason_s,
                    }

                db.execute(
                    "UPDATE fish_bots67 SET model_selection_json=?, updated_at=? WHERE id=?",
                    (json.dumps(sel), now_s, target),
                )
                after_row = db.execute("SELECT * FROM fish_bots67 WHERE id=?", (target,)).fetchone()
                after_snap = {"bot": self._bot_row_to_snapshot(after_row)}
                db.execute(
                    """INSERT INTO fish_proposals67(
                        proposal_id, kind, status, caller_bot, target_bot_id, reason,
                        payload_json, before_snapshot_json, after_snapshot_json,
                        undone, created_at, applied_at, undone_at, seq
                    ) VALUES(?, 'model', 'applied', ?, ?, ?, ?, ?, ?, 0, ?, ?, NULL, ?)""",
                    (
                        pid,
                        caller,
                        target,
                        reason_s,
                        json.dumps(payload),
                        json.dumps(before_snap),
                        json.dumps(after_snap),
                        now_s,
                        now_s,
                        seq,
                    ),
                )
                db.execute("COMMIT")
                return {
                    "proposalId": pid,
                    "status": "applied",
                    "forBotId": target,
                    "modelSelection": sel,
                    "previousModelSelection": prev_sel,
                    "reason": reason_s,
                }
            except BaseException:
                self._rollback_safe(db)
                raise

    # --- 2. Bot listing, creation, profile & soft deletion ---

    def list_bots(self, *, caller_bot=None):
        caller = _opt_str(caller_bot, "caller_bot")
        with closing(self._connect()) as db:
            if caller is None:
                rows = db.execute(
                    "SELECT * FROM fish_bots67 WHERE deleted=0 ORDER BY seq ASC, id ASC"
                ).fetchall()
            else:
                rows = db.execute(
                    "SELECT * FROM fish_bots67 WHERE deleted=0 AND id!=? ORDER BY seq ASC, id ASC",
                    (caller,),
                ).fetchall()
        return {"bots": [self._bot_row_to_dict(r) for r in rows]}

    def create_bot(
        self,
        *,
        caller_bot,
        name,
        role=None,
        instructions=None,
        cwd=None,
        model_selection=None,
        copy_from_bot_id=None,
        is_chief=False,
        is_person=False,
    ):
        _req_str(caller_bot, "caller_bot")
        perm = _opt_host_perm(is_chief, is_person)
        if not perm:
            raise PermissionError("chief of staff or person required")

        bname = _req_str(name, "name", max_len=100)
        brole = _opt_str(role, "role")
        binstr = _opt_str(instructions, "instructions")
        bcwd = _opt_str(cwd, "cwd")
        copy_from = _opt_str(copy_from_bot_id, "copy_from_bot_id")
        ms = _validate_model_selection(model_selection) if model_selection is not None else None

        for fld, val in (
            ("name", bname),
            ("role", brole),
            ("instructions", binstr),
            ("cwd", bcwd),
        ):
            if val is not None:
                _check_no_secrets(val, fld)

        now_s = _ts(self._now())
        bid = "bot_" + uuid.uuid4().hex[:12]

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                self._check_person_id(db, bid)
                self._check_unique_active_bot_name(db, bname)

                copied_role = None
                copied_title = None
                copied_desc = None
                copied_instr = None
                copied_soul = None
                copied_cwd = None
                copied_pic = None
                copied_bp = None
                copied_notif = 1
                copied_speak = 0
                copied_ms = None
                copied_section = None

                if copy_from is not None:
                    src = db.execute(
                        "SELECT * FROM fish_bots67 WHERE id=? AND deleted=0",
                        (copy_from,),
                    ).fetchone()
                    if src is None:
                        raise ValueError("copy_from_bot_id not found")
                    # Copy non-secret fields only; NEVER copy chief_of_staff or identity fields.
                    copied_role = src[3]
                    copied_title = src[4]
                    copied_desc = src[5]
                    copied_instr = src[6]
                    copied_soul = src[7]
                    copied_cwd = src[8]
                    copied_pic = src[9]
                    copied_bp = src[10]
                    copied_notif = src[11]
                    copied_speak = src[12]
                    copied_ms = json.loads(src[13]) if src[13] else None
                    copied_section = src[14]
                    for val in (copied_role, copied_title, copied_desc, copied_instr, copied_soul, copied_cwd, copied_pic, copied_bp, copied_section):
                        if val is not None:
                            _check_no_secrets(val, "copy_from_bot_id")

                eff_role = brole if brole is not None else copied_role
                eff_instr = binstr if binstr is not None else copied_instr
                eff_cwd = bcwd if bcwd is not None else copied_cwd
                eff_ms = ms if ms is not None else copied_ms

                if eff_ms is not None:
                    self._assert_engine_model_valid(db, eff_ms)

                seq = self._next_seq(db, "bot")
                db.execute(
                    """INSERT INTO fish_bots67(
                        id, name, name_norm, role, title, description, instructions, soul,
                        cwd, picture, browser_profile, notifications, speak_replies,
                        model_selection_json, section, chief_of_staff, deleted,
                        deleted_at, deleted_reason, seq, created_at, updated_at
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,0,NULL,NULL,?,?,?)""",
                    (
                        bid,
                        bname,
                        _norm_name(bname),
                        eff_role,
                        copied_title,
                        copied_desc,
                        eff_instr,
                        copied_soul,
                        eff_cwd,
                        copied_pic,
                        copied_bp,
                        copied_notif,
                        copied_speak,
                        json.dumps(eff_ms) if eff_ms is not None else None,
                        copied_section,
                        seq,
                        now_s,
                        now_s,
                    ),
                )
                row = db.execute("SELECT * FROM fish_bots67 WHERE id=?", (bid,)).fetchone()
                db.execute("COMMIT")
                return {"botId": bid, "bot": self._bot_row_to_dict(row)}
            except BaseException:
                self._rollback_safe(db)
                raise

    def _validate_profile_updates(self, updates, *, allowed_keys=_PROFILE_MUTABLE_KEYS):
        if type(updates) is not dict or not updates:
            raise ValueError("at least one profile field is required")
        if any(type(k) is not str for k in updates):
            raise ValueError("updates keys")
        if "chiefOfStaff" in updates or "chief_of_staff" in updates:
            raise ValueError("cannot elevate or modify chiefOfStaff")
        extra = updates.keys() - allowed_keys
        if extra:
            raise ValueError("unsupported profile fields")

        clean = {}
        for k, v in updates.items():
            if k in ("notifications", "speakReplies"):
                clean[k] = _req_bool(v, k)
            elif k in ("name", "browserProfile"):
                s = _req_str(v, k, max_len=100)
                _check_no_secrets(s, k)
                clean[k] = s
            elif k == "section":
                s = _req_str(v, k, max_len=60)
                _check_no_secrets(s, k)
                clean[k] = s
            else:
                s = _req_str(v, k)
                _check_no_secrets(s, k)
                clean[k] = s
        return clean

    def _apply_profile_updates_in_tx(self, db, bot_id, clean_updates, now_s):
        if "name" in clean_updates:
            self._check_unique_active_bot_name(db, clean_updates["name"], exclude_bot_id=bot_id)
        if "section" in clean_updates:
            self._ensure_team_exists(db, clean_updates["section"], now_s, auto_create=False)

        col_map = {
            "name": "name",
            "role": "role",
            "title": "title",
            "description": "description",
            "instructions": "instructions",
            "soul": "soul",
            "cwd": "cwd",
            "picture": "picture",
            "browserProfile": "browser_profile",
            "notifications": "notifications",
            "speakReplies": "speak_replies",
            "section": "section",
        }
        sets = []
        params = []
        for k, v in clean_updates.items():
            col = col_map[k]
            if k in ("notifications", "speakReplies"):
                sets.append(f"{col}=?")
                params.append(1 if v else 0)
            else:
                sets.append(f"{col}=?")
                params.append(v)
            if k == "name":
                sets.append("name_norm=?")
                params.append(_norm_name(v))
        sets.append("updated_at=?")
        params.append(now_s)
        params.append(bot_id)
        db.execute(f"UPDATE fish_bots67 SET {', '.join(sets)} WHERE id=?", params)

    def propose_profile(
        self,
        *,
        caller_bot,
        for_bot_id=None,
        updates,
        reason,
        require_approval=False,
        is_chief=False,
        is_person=False,
    ):
        caller = _req_str(caller_bot, "caller_bot")
        target = _opt_str(for_bot_id, "for_bot_id") or caller
        _req_bool(require_approval, "require_approval")
        perm = _opt_host_perm(is_chief, is_person)
        if target != caller and not perm:
            raise PermissionError("only chief or person can update another bot profile")

        reason_s = _req_str(reason, "reason")
        _check_no_secrets(reason_s, "reason")
        clean_updates = self._validate_profile_updates(updates, allowed_keys=_PROFILE_MUTABLE_KEYS)

        now_s = _ts(self._now())
        pid = "prop_" + uuid.uuid4().hex

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                brow = db.execute(
                    "SELECT * FROM fish_bots67 WHERE id=? AND deleted=0",
                    (target,),
                ).fetchone()
                if brow is None:
                    raise ValueError("target bot not found")
                if "name" in clean_updates:
                    self._check_unique_active_bot_name(db, clean_updates["name"], exclude_bot_id=target)

                before_snap = {"bot": self._bot_row_to_snapshot(brow)}
                payload = {"for_bot_id": target, "updates": clean_updates}
                seq = self._next_seq(db, "proposal")

                if require_approval:
                    db.execute(
                        """INSERT INTO fish_proposals67(
                            proposal_id, kind, status, caller_bot, target_bot_id, reason,
                            payload_json, before_snapshot_json, after_snapshot_json,
                            undone, created_at, applied_at, undone_at, seq
                        ) VALUES(?, 'profile', 'pending', ?, ?, ?, ?, NULL, NULL, 0, ?, NULL, NULL, ?)""",
                        (pid, caller, target, reason_s, json.dumps(payload), now_s, seq),
                    )
                    db.execute("COMMIT")
                    return {
                        "proposalId": pid,
                        "status": "pending",
                        "forBotId": target,
                        "updates": clean_updates,
                        "reason": reason_s,
                    }

                self._apply_profile_updates_in_tx(db, target, clean_updates, now_s)
                after_row = db.execute("SELECT * FROM fish_bots67 WHERE id=?", (target,)).fetchone()
                after_snap = {"bot": self._bot_row_to_snapshot(after_row)}
                db.execute(
                    """INSERT INTO fish_proposals67(
                        proposal_id, kind, status, caller_bot, target_bot_id, reason,
                        payload_json, before_snapshot_json, after_snapshot_json,
                        undone, created_at, applied_at, undone_at, seq
                    ) VALUES(?, 'profile', 'applied', ?, ?, ?, ?, ?, ?, 0, ?, ?, NULL, ?)""",
                    (
                        pid,
                        caller,
                        target,
                        reason_s,
                        json.dumps(payload),
                        json.dumps(before_snap),
                        json.dumps(after_snap),
                        now_s,
                        now_s,
                        seq,
                    ),
                )
                db.execute("COMMIT")
                return {
                    "proposalId": pid,
                    "status": "applied",
                    "forBotId": target,
                    "updates": clean_updates,
                    "bot": self._bot_row_to_dict(after_row),
                    "reason": reason_s,
                }
            except BaseException:
                self._rollback_safe(db)
                raise

    def propose_bot_deletion(
        self,
        *,
        caller_bot,
        bot_id,
        reason,
        require_approval=False,
        is_chief=False,
        is_person=False,
    ):
        caller = _req_str(caller_bot, "caller_bot")
        target = _req_str(bot_id, "bot_id")
        reason_s = _req_str(reason, "reason")
        _check_no_secrets(reason_s, "reason")
        _req_bool(require_approval, "require_approval")
        perm = _opt_host_perm(is_chief, is_person)
        if not perm:
            raise PermissionError("chief of staff or person required")
        if target == caller:
            raise ValueError("cannot delete self")

        now_s = _ts(self._now())
        pid = "prop_" + uuid.uuid4().hex

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                brow = db.execute(
                    "SELECT * FROM fish_bots67 WHERE id=? AND deleted=0",
                    (target,),
                ).fetchone()
                if brow is None:
                    raise ValueError("target bot not found")
                if bool(brow[15]):
                    raise ValueError("cannot delete chiefOfStaff")

                before_snap = {"bot": self._bot_row_to_snapshot(brow)}
                payload = {"bot_id": target, "reason": reason_s}
                seq = self._next_seq(db, "proposal")

                if require_approval:
                    db.execute(
                        """INSERT INTO fish_proposals67(
                            proposal_id, kind, status, caller_bot, target_bot_id, reason,
                            payload_json, before_snapshot_json, after_snapshot_json,
                            undone, created_at, applied_at, undone_at, seq
                        ) VALUES(?, 'bot_deletion', 'pending', ?, ?, ?, ?, NULL, NULL, 0, ?, NULL, NULL, ?)""",
                        (pid, caller, target, reason_s, json.dumps(payload), now_s, seq),
                    )
                    db.execute("COMMIT")
                    return {
                        "proposalId": pid,
                        "status": "pending",
                        "botId": target,
                        "deleted": False,
                        "reason": reason_s,
                    }

                db.execute(
                    "UPDATE fish_bots67 SET deleted=1, deleted_at=?, deleted_reason=?, updated_at=? WHERE id=?",
                    (now_s, reason_s, now_s, target),
                )
                after_row = db.execute("SELECT * FROM fish_bots67 WHERE id=?", (target,)).fetchone()
                after_snap = {"bot": self._bot_row_to_snapshot(after_row)}
                db.execute(
                    """INSERT INTO fish_proposals67(
                        proposal_id, kind, status, caller_bot, target_bot_id, reason,
                        payload_json, before_snapshot_json, after_snapshot_json,
                        undone, created_at, applied_at, undone_at, seq
                    ) VALUES(?, 'bot_deletion', 'applied', ?, ?, ?, ?, ?, ?, 0, ?, ?, NULL, ?)""",
                    (
                        pid,
                        caller,
                        target,
                        reason_s,
                        json.dumps(payload),
                        json.dumps(before_snap),
                        json.dumps(after_snap),
                        now_s,
                        now_s,
                        seq,
                    ),
                )
                db.execute("COMMIT")
                return {
                    "proposalId": pid,
                    "status": "applied",
                    "botId": target,
                    "deleted": True,
                    "reason": reason_s,
                }
            except BaseException:
                self._rollback_safe(db)
                raise

    # --- 3. Team setup & template library ---

    def list_team_setup(self, *, is_chief=False, is_person=False):
        perm = _opt_host_perm(is_chief, is_person)
        if not perm:
            raise PermissionError("chief of staff or person required")
        with closing(self._connect()) as db:
            trows = db.execute(
                "SELECT name, seq, created_at FROM fish_teams67 ORDER BY seq ASC, name ASC"
            ).fetchall()
            brows = db.execute(
                "SELECT * FROM fish_bots67 WHERE deleted=0 ORDER BY seq ASC, id ASC"
            ).fetchall()
            erows = db.execute(
                "SELECT * FROM fish_engines67 ORDER BY seq ASC, instance_id ASC"
            ).fetchall()
        return {
            "teams": [{"name": r[0], "seq": r[1], "createdAt": r[2]} for r in trows],
            "bots": [self._bot_row_to_dict(r) for r in brows],
            "instances": [self._engine_row_to_dict(r) for r in erows],
        }

    def list_team_library(self, *, is_chief=False, is_person=False):
        perm = _opt_host_perm(is_chief, is_person)
        if not perm:
            raise PermissionError("chief of staff or person required")
        with closing(self._connect()) as db:
            rows = db.execute(
                "SELECT spec_json FROM fish_templates67 ORDER BY seq ASC, template_id ASC"
            ).fetchall()
        return {"templates": [json.loads(r[0]) for r in rows]}

    def _execute_team_setup_in_tx(self, db, *, new_teams, operations, now_s):
        created_teams = []
        created_bot_ids = []
        before_bots = {}
        results = []

        for t in new_teams:
            tname, created = self._ensure_team_exists(db, t, now_s, auto_create=True)
            if created:
                created_teams.append(tname)

        for idx, op in enumerate(operations):
            if type(op) is not dict:
                raise ValueError(f"operation[{idx}] must be dict")
            op_kind = op.get("op")
            if type(op_kind) is not str:
                raise ValueError(f"operation[{idx}].op")

            if op_kind == "create_bot":
                if "chiefOfStaff" in op or "chief_of_staff" in op:
                    raise ValueError("cannot set chiefOfStaff in team setup")
                extra = op.keys() - (_TEAM_CREATE_BOT_KEYS | {"op"})
                if extra:
                    raise ValueError(f"unsupported create_bot keys in operation[{idx}]")
                bid = _opt_str(op.get("id") or op.get("bot_id"), "bot_id") or ("bot_" + uuid.uuid4().hex[:12])
                if db.execute("SELECT 1 FROM fish_bots67 WHERE id=?", (bid,)).fetchone() is not None:
                    raise ValueError("duplicate bot_id")
                self._check_person_id(db, bid)
                bname = _req_str(op.get("name"), "name", max_len=100)
                _check_no_secrets(bname, "name")
                self._check_unique_active_bot_name(db, bname)

                copied_fields = {}
                copy_from = _opt_str(op.get("copy_from_bot_id"), "copy_from_bot_id")
                if copy_from is not None:
                    src = db.execute(
                        "SELECT * FROM fish_bots67 WHERE id=? AND deleted=0",
                        (copy_from,),
                    ).fetchone()
                    if src is None:
                        raise ValueError("copy_from_bot_id not found")
                    copied_fields = {
                        "role": src[3],
                        "title": src[4],
                        "description": src[5],
                        "instructions": src[6],
                        "soul": src[7],
                        "cwd": src[8],
                        "picture": src[9],
                        "browserProfile": src[10],
                        "notifications": bool(src[11]),
                        "speakReplies": bool(src[12]),
                        "modelSelection": json.loads(src[13]) if src[13] else None,
                        "section": src[14],
                    }

                role = _opt_str(op.get("role"), "role") if "role" in op else copied_fields.get("role")
                title = _opt_str(op.get("title"), "title") if "title" in op else copied_fields.get("title")
                desc = _opt_str(op.get("description"), "description") if "description" in op else copied_fields.get("description")
                instr = _opt_str(op.get("instructions"), "instructions") if "instructions" in op else copied_fields.get("instructions")
                soul = _opt_str(op.get("soul"), "soul") if "soul" in op else copied_fields.get("soul")
                cwd = _opt_str(op.get("cwd"), "cwd") if "cwd" in op else copied_fields.get("cwd")
                pic = _opt_str(op.get("picture"), "picture") if "picture" in op else copied_fields.get("picture")
                bp = _opt_str(op.get("browserProfile"), "browserProfile", max_len=100) if "browserProfile" in op else copied_fields.get("browserProfile")
                notif = _req_bool(op["notifications"], "notifications") if "notifications" in op else copied_fields.get("notifications", True)
                speak = _req_bool(op["speakReplies"], "speakReplies") if "speakReplies" in op else copied_fields.get("speakReplies", False)
                section = _opt_str(op.get("section"), "section", max_len=60) if "section" in op else copied_fields.get("section")

                ms_raw = op.get("modelSelection") if "modelSelection" in op else op.get("model_selection")
                if ms_raw is not None:
                    ms = _validate_model_selection(ms_raw)
                else:
                    ms = copied_fields.get("modelSelection")

                for fld, val in (
                    ("bot_id", bid),
                    ("role", role),
                    ("title", title),
                    ("description", desc),
                    ("instructions", instr),
                    ("soul", soul),
                    ("cwd", cwd),
                    ("picture", pic),
                    ("browserProfile", bp),
                    ("section", section),
                ):
                    if val is not None:
                        _check_no_secrets(val, fld)

                if ms is not None:
                    self._assert_engine_model_valid(db, ms)
                if section is not None:
                    section, _ = self._ensure_team_exists(db, section, now_s, auto_create=False)

                seq = self._next_seq(db, "bot")
                db.execute(
                    """INSERT INTO fish_bots67(
                        id, name, name_norm, role, title, description, instructions, soul,
                        cwd, picture, browser_profile, notifications, speak_replies,
                        model_selection_json, section, chief_of_staff, deleted,
                        deleted_at, deleted_reason, seq, created_at, updated_at
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,0,NULL,NULL,?,?,?)""",
                    (
                        bid,
                        bname,
                        _norm_name(bname),
                        role,
                        title,
                        desc,
                        instr,
                        soul,
                        cwd,
                        pic,
                        bp,
                        1 if notif else 0,
                        1 if speak else 0,
                        json.dumps(ms) if ms is not None else None,
                        section,
                        seq,
                        now_s,
                        now_s,
                    ),
                )
                created_bot_ids.append(bid)
                results.append({"op": "create_bot", "botId": bid, "name": bname})

            elif op_kind == "update_bot":
                bid = _req_str(op.get("bot_id"), "bot_id")
                upd = {k: v for k, v in op.items() if k not in ("op", "bot_id")}
                clean = self._validate_profile_updates(upd, allowed_keys=_TEAM_UPDATE_BOT_KEYS)
                brow = db.execute("SELECT * FROM fish_bots67 WHERE id=? AND deleted=0", (bid,)).fetchone()
                if brow is None:
                    raise ValueError("target bot not found")
                if bid not in created_bot_ids and bid not in before_bots:
                    before_bots[bid] = self._bot_row_to_snapshot(brow)
                self._apply_profile_updates_in_tx(db, bid, clean, now_s)
                results.append({"op": "update_bot", "botId": bid, "updatedFields": sorted(clean.keys())})

            elif op_kind == "set_model":
                extra = op.keys() - _TEAM_SET_MODEL_KEYS
                if extra:
                    raise ValueError(f"unsupported set_model keys in operation[{idx}]")
                bid = _req_str(op.get("bot_id"), "bot_id")
                ms_raw = op["modelSelection"] if "modelSelection" in op else op.get("model_selection")
                sel = _validate_model_selection(ms_raw)
                brow = db.execute("SELECT * FROM fish_bots67 WHERE id=? AND deleted=0", (bid,)).fetchone()
                if brow is None:
                    raise ValueError("target bot not found")
                self._assert_engine_model_valid(db, sel)
                if bid not in created_bot_ids and bid not in before_bots:
                    before_bots[bid] = self._bot_row_to_snapshot(brow)
                db.execute(
                    "UPDATE fish_bots67 SET model_selection_json=?, updated_at=? WHERE id=?",
                    (json.dumps(sel), now_s, bid),
                )
                results.append({"op": "set_model", "botId": bid, "modelSelection": sel})

            elif op_kind == "assign_section":
                extra = op.keys() - _TEAM_ASSIGN_SECTION_KEYS
                if extra:
                    raise ValueError(f"unsupported assign_section keys in operation[{idx}]")
                bid = _req_str(op.get("bot_id"), "bot_id")
                sec = _req_str(op.get("section"), "section", max_len=60)
                _check_no_secrets(sec, "section")
                brow = db.execute("SELECT * FROM fish_bots67 WHERE id=? AND deleted=0", (bid,)).fetchone()
                if brow is None:
                    raise ValueError("target bot not found")
                canonical_sec, _ = self._ensure_team_exists(db, sec, now_s, auto_create=False)
                if bid not in created_bot_ids and bid not in before_bots:
                    before_bots[bid] = self._bot_row_to_snapshot(brow)
                db.execute(
                    "UPDATE fish_bots67 SET section=?, updated_at=? WHERE id=?",
                    (canonical_sec, now_s, bid),
                )
                results.append({"op": "assign_section", "botId": bid, "section": canonical_sec})

            else:
                raise ValueError("unsupported team setup op")

        before_snap = {
            "created_teams": created_teams,
            "created_bot_ids": created_bot_ids,
            "before_bots": before_bots,
        }
        return before_snap, results

    def propose_team_setup(
        self,
        *,
        caller_bot,
        operations,
        new_teams=None,
        reason,
        require_approval=False,
        is_chief=False,
        is_person=False,
    ):
        caller = _req_str(caller_bot, "caller_bot")
        _req_bool(require_approval, "require_approval")
        perm = _opt_host_perm(is_chief, is_person)
        if not perm:
            raise PermissionError("chief of staff or person required")

        reason_s = _req_str(reason, "reason")
        _check_no_secrets(reason_s, "reason")

        if type(operations) is not list or not operations or any(type(op) is not dict for op in operations):
            raise ValueError("operations")

        teams_list = []
        if new_teams is not None:
            if type(new_teams) is not list:
                raise ValueError("newTeams")
            for t in new_teams:
                ts_val = _req_str(t, "newTeams", max_len=60)
                _check_no_secrets(ts_val, "newTeams")
                teams_list.append(ts_val)

        now_s = _ts(self._now())
        pid = "prop_" + uuid.uuid4().hex
        payload = {"newTeams": teams_list, "operations": operations}

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                seq = self._next_seq(db, "proposal")
                if require_approval:
                    # Dry-run inside SAVEPOINT to validate all operations cleanly with zero residue.
                    db.execute("SAVEPOINT team_setup_dryrun")
                    try:
                        self._execute_team_setup_in_tx(
                            db,
                            new_teams=teams_list,
                            operations=operations,
                            now_s=now_s,
                        )
                    finally:
                        db.execute("ROLLBACK TO SAVEPOINT team_setup_dryrun")
                        db.execute("RELEASE SAVEPOINT team_setup_dryrun")

                    db.execute(
                        """INSERT INTO fish_proposals67(
                            proposal_id, kind, status, caller_bot, target_bot_id, reason,
                            payload_json, before_snapshot_json, after_snapshot_json,
                            undone, created_at, applied_at, undone_at, seq
                        ) VALUES(?, 'team_setup', 'pending', ?, NULL, ?, ?, NULL, NULL, 0, ?, NULL, NULL, ?)""",
                        (pid, caller, reason_s, json.dumps(payload), now_s, seq),
                    )
                    db.execute("COMMIT")
                    return {
                        "proposalId": pid,
                        "status": "pending",
                        "newTeams": teams_list,
                        "operationCount": len(operations),
                        "reason": reason_s,
                    }

                before_snap, results = self._execute_team_setup_in_tx(
                    db,
                    new_teams=teams_list,
                    operations=operations,
                    now_s=now_s,
                )
                db.execute(
                    """INSERT INTO fish_proposals67(
                        proposal_id, kind, status, caller_bot, target_bot_id, reason,
                        payload_json, before_snapshot_json, after_snapshot_json,
                        undone, created_at, applied_at, undone_at, seq
                    ) VALUES(?, 'team_setup', 'applied', ?, NULL, ?, ?, ?, ?, 0, ?, ?, NULL, ?)""",
                    (
                        pid,
                        caller,
                        reason_s,
                        json.dumps(payload),
                        json.dumps(before_snap),
                        json.dumps({"results": results}),
                        now_s,
                        now_s,
                        seq,
                    ),
                )
                db.execute("COMMIT")
                return {
                    "proposalId": pid,
                    "status": "applied",
                    "createdTeams": before_snap["created_teams"],
                    "createdBotIds": before_snap["created_bot_ids"],
                    "results": results,
                    "reason": reason_s,
                }
            except BaseException:
                self._rollback_safe(db)
                raise

    # --- Proposal approval / rejection / undo ---

    def approve_proposal(self, proposal_id):
        pid = _req_str(proposal_id, "proposal_id")
        now_s = _ts(self._now())
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                prow = db.execute(
                    "SELECT * FROM fish_proposals67 WHERE proposal_id=?",
                    (pid,),
                ).fetchone()
                if prow is None:
                    raise ValueError("proposal not found")
                if prow[2] != "pending":
                    raise ValueError("proposal is not pending")
                kind = prow[1]
                payload = json.loads(prow[6])

                if kind == "model":
                    target = payload["for_bot_id"]
                    sel = _validate_model_selection(payload["model_selection"])
                    brow = db.execute("SELECT * FROM fish_bots67 WHERE id=? AND deleted=0", (target,)).fetchone()
                    if brow is None:
                        raise ValueError("target bot not found")
                    self._assert_engine_model_valid(db, sel)
                    before_snap = {"bot": self._bot_row_to_snapshot(brow)}
                    db.execute(
                        "UPDATE fish_bots67 SET model_selection_json=?, updated_at=? WHERE id=?",
                        (json.dumps(sel), now_s, target),
                    )
                    after_row = db.execute("SELECT * FROM fish_bots67 WHERE id=?", (target,)).fetchone()
                    after_snap = {"bot": self._bot_row_to_snapshot(after_row)}

                elif kind == "profile":
                    target = payload["for_bot_id"]
                    clean = self._validate_profile_updates(payload["updates"], allowed_keys=_PROFILE_MUTABLE_KEYS)
                    brow = db.execute("SELECT * FROM fish_bots67 WHERE id=? AND deleted=0", (target,)).fetchone()
                    if brow is None:
                        raise ValueError("target bot not found")
                    before_snap = {"bot": self._bot_row_to_snapshot(brow)}
                    self._apply_profile_updates_in_tx(db, target, clean, now_s)
                    after_row = db.execute("SELECT * FROM fish_bots67 WHERE id=?", (target,)).fetchone()
                    after_snap = {"bot": self._bot_row_to_snapshot(after_row)}

                elif kind == "bot_deletion":
                    target = payload["bot_id"]
                    brow = db.execute("SELECT * FROM fish_bots67 WHERE id=? AND deleted=0", (target,)).fetchone()
                    if brow is None:
                        raise ValueError("target bot not found")
                    if bool(brow[15]):
                        raise ValueError("cannot delete chiefOfStaff")
                    before_snap = {"bot": self._bot_row_to_snapshot(brow)}
                    db.execute(
                        "UPDATE fish_bots67 SET deleted=1, deleted_at=?, deleted_reason=?, updated_at=? WHERE id=?",
                        (now_s, payload["reason"], now_s, target),
                    )
                    after_row = db.execute("SELECT * FROM fish_bots67 WHERE id=?", (target,)).fetchone()
                    after_snap = {"bot": self._bot_row_to_snapshot(after_row)}

                elif kind == "team_setup":
                    before_snap, results = self._execute_team_setup_in_tx(
                        db,
                        new_teams=payload.get("newTeams", []),
                        operations=payload["operations"],
                        now_s=now_s,
                    )
                    after_snap = {"results": results}

                else:
                    raise ValueError("unsupported proposal kind")

                db.execute(
                    """UPDATE fish_proposals67 SET
                        status='applied', before_snapshot_json=?, after_snapshot_json=?, applied_at=?
                    WHERE proposal_id=?""",
                    (json.dumps(before_snap), json.dumps(after_snap), now_s, pid),
                )
                db.execute("COMMIT")
                return {"proposalId": pid, "kind": kind, "status": "applied", "appliedAt": now_s}
            except BaseException:
                self._rollback_safe(db)
                raise

    def undo_proposal(self, proposal_id):
        """Atomically revert an applied proposal (or cancel a pending proposal)."""
        pid = _req_str(proposal_id, "proposal_id")
        now_s = _ts(self._now())
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                prow = db.execute(
                    "SELECT * FROM fish_proposals67 WHERE proposal_id=?",
                    (pid,),
                ).fetchone()
                if prow is None:
                    raise ValueError("proposal not found")
                kind = prow[1]
                status = prow[2]
                if status == "undone" or bool(prow[9]):
                    raise ValueError("proposal already undone")

                if status == "pending":
                    db.execute(
                        "UPDATE fish_proposals67 SET status='undone', undone=1, undone_at=? WHERE proposal_id=?",
                        (now_s, pid),
                    )
                    db.execute("COMMIT")
                    return {
                        "proposalId": pid,
                        "kind": kind,
                        "status": "undone",
                        "undone": True,
                        "wasPending": True,
                    }

                if status != "applied":
                    raise ValueError("proposal cannot be undone from status")

                before_snap = json.loads(prow[7]) if prow[7] else {}

                if kind in ("model", "profile", "bot_deletion"):
                    snap = before_snap["bot"]
                    if snap["deleted"] == 0:
                        self._check_unique_active_bot_name(db, snap["name"], exclude_bot_id=snap["id"])
                    self._restore_bot_snapshot(db, snap)

                elif kind == "team_setup":
                    for bid in before_snap.get("created_bot_ids", []):
                        db.execute("DELETE FROM fish_bots67 WHERE id=?", (bid,))
                    for bid, snap in before_snap.get("before_bots", {}).items():
                        if snap["deleted"] == 0:
                            self._check_unique_active_bot_name(db, snap["name"], exclude_bot_id=bid)
                        self._restore_bot_snapshot(db, snap)
                    for tname in before_snap.get("created_teams", []):
                        in_use = db.execute(
                            "SELECT 1 FROM fish_bots67 WHERE deleted=0 AND section=?",
                            (tname,),
                        ).fetchone()
                        if in_use is None:
                            db.execute("DELETE FROM fish_teams67 WHERE name=?", (tname,))
                else:
                    raise ValueError("unsupported proposal kind")

                db.execute(
                    "UPDATE fish_proposals67 SET status='undone', undone=1, undone_at=? WHERE proposal_id=?",
                    (now_s, pid),
                )
                db.execute("COMMIT")
                return {
                    "proposalId": pid,
                    "kind": kind,
                    "status": "undone",
                    "undone": True,
                    "wasPending": False,
                }
            except BaseException:
                self._rollback_safe(db)
                raise

    # --- 4. Headless app_settings & diagnostics ---

    def _sync_theme_assets_in_tx(self, db, target_paths, now_s):
        db.execute("UPDATE fish_theme_assets67 SET active=0")
        for p in target_paths:
            row = db.execute("SELECT asset_id FROM fish_theme_assets67 WHERE path=?", (p,)).fetchone()
            if row is not None:
                db.execute("UPDATE fish_theme_assets67 SET active=1 WHERE path=?", (p,))
            else:
                seq = self._next_seq(db, "theme_asset")
                db.execute(
                    """INSERT INTO fish_theme_assets67(asset_id, path, active, created_by, reason, created_at, seq)
                    VALUES(?, ?, 1, NULL, 'restored', ?, ?)""",
                    ("tasset_" + uuid.uuid4().hex[:12], p, now_s, seq),
                )

    def _active_theme_assets(self, db):
        rows = db.execute(
            "SELECT path FROM fish_theme_assets67 WHERE active=1 ORDER BY seq ASC, path ASC"
        ).fetchall()
        return [r[0] for r in rows]

    def app_settings(
        self,
        *,
        action,
        caller_bot=None,
        setting_id=None,
        query=None,
        value=None,
        reason=None,
        theme=None,
        path=None,
        card=None,
        index=None,
        steps=None,
        is_chief=False,
        is_person=False,
    ):
        if type(action) is not str or action not in _APP_ACTIONS:
            raise ValueError("action")
        caller = _opt_str(caller_bot, "caller_bot")
        sid = _opt_str(setting_id, "id", max_len=80)
        q = _opt_str(query, "query")
        val = _opt_str(value, "value") if value is not None else None
        reason_s = _opt_str(reason, "reason")
        theme_s = _opt_str(theme, "theme")
        path_s = _opt_str(path, "path")
        if card is not None and (type(card) is not str or card not in _CARDS):
            raise ValueError("card")
        if index is not None and (type(index) is not int or index < 0):
            raise ValueError("index")
        if steps is not None and (type(steps) is not int or steps <= 0):
            raise ValueError("steps")

        perm = _opt_host_perm(is_chief, is_person)
        if action in ("set", "set_theme", "add_theme_asset", "undo_theme") and not perm:
            raise PermissionError("chief of staff or person required")

        if reason_s is not None:
            _check_no_secrets(reason_s, "reason")

        if action == "find":
            q_cf = q.strip().casefold() if q is not None else None
            with closing(self._connect()) as db:
                rows = db.execute(
                    "SELECT setting_id, value, is_secret, description, updated_at FROM fish_settings67 ORDER BY setting_id ASC"
                ).fetchall()
            items = []
            for r_id, r_val, r_sec, r_desc, r_uat in rows:
                disp, masked = _mask_setting_value(r_id, r_val, bool(r_sec))
                if q_cf is not None:
                    # Match ONLY against id, description, and masked display value (never unmasked secret).
                    hay = " ".join(x for x in (r_id, r_desc or "", disp) if x).casefold()
                    if q_cf not in hay:
                        continue
                items.append(
                    {
                        "id": r_id,
                        "value": disp,
                        "masked": masked,
                        "isSecret": bool(r_sec) or _is_secret_key_name(r_id) or masked,
                        "description": r_desc,
                        "updatedAt": r_uat,
                    }
                )
            return {"action": "find", "items": items}

        if action == "get":
            if sid is None:
                raise ValueError("id")
            with closing(self._connect()) as db:
                row = db.execute(
                    "SELECT setting_id, value, is_secret, description, updated_at FROM fish_settings67 WHERE setting_id=?",
                    (sid,),
                ).fetchone()
            if row is None:
                return {"action": "get", "id": sid, "found": False, "value": None, "masked": False}
            r_id, r_val, r_sec, r_desc, r_uat = row
            disp, masked = _mask_setting_value(r_id, r_val, bool(r_sec))
            return {
                "action": "get",
                "id": r_id,
                "found": True,
                "value": disp,
                "masked": masked,
                "isSecret": bool(r_sec) or _is_secret_key_name(r_id) or masked,
                "description": r_desc,
                "updatedAt": r_uat,
            }

        if action == "set":
            if sid is None or val is None:
                raise ValueError("id and value")
            _check_no_secrets(sid, "id")
            is_sec_key = _is_secret_key_name(sid)
            if _is_env_ref(val):
                pass
            else:
                _check_no_secrets(val, "value")
                if is_sec_key:
                    raise ValueError("credential rejected in value: secret setting requires env:VAR_NAME")

            now_s = _ts(self._now())
            hid = "shist_" + uuid.uuid4().hex
            with closing(self._connect()) as db:
                self._begin_immediate(db)
                try:
                    existing = db.execute(
                        "SELECT value, is_secret FROM fish_settings67 WHERE setting_id=?",
                        (sid,),
                    ).fetchone()
                    prev_raw = existing[0] if existing is not None else None
                    prev_sec = bool(existing[1]) if existing is not None else is_sec_key
                    if existing is None:
                        seq = self._next_seq(db, "setting")
                        db.execute(
                            """INSERT INTO fish_settings67(
                                setting_id, value, is_secret, description, updated_by, created_at, updated_at, seq
                            ) VALUES(?, ?, ?, NULL, ?, ?, ?, ?)""",
                            (sid, val, 1 if is_sec_key else 0, caller, now_s, now_s, seq),
                        )
                    else:
                        db.execute(
                            """UPDATE fish_settings67 SET value=?, is_secret=?, updated_by=?, updated_at=?
                            WHERE setting_id=?""",
                            (val, 1 if (prev_sec or is_sec_key) else 0, caller, now_s, sid),
                        )

                    # Store masked previous value in history if pre-existing row contained a secret.
                    prev_for_hist = (
                        _mask_setting_value(sid, prev_raw, prev_sec)[0] if prev_raw is not None else None
                    )
                    hseq = self._next_seq(db, "setting_hist")
                    db.execute(
                        """INSERT INTO fish_setting_history67(
                            history_id, setting_id, previous_value, new_value, caller_bot, reason, created_at, seq
                        ) VALUES(?, ?, ?, ?, ?, ?, ?, ?)""",
                        (hid, sid, prev_for_hist, val, caller, reason_s, now_s, hseq),
                    )
                    db.execute("COMMIT")
                    disp, masked = _mask_setting_value(sid, val, is_sec_key)
                    return {
                        "action": "set",
                        "id": sid,
                        "value": disp,
                        "masked": masked,
                        "previousValue": prev_for_hist,
                        "historyId": hid,
                    }
                except BaseException:
                    self._rollback_safe(db)
                    raise

        if action == "show_card":
            if card is None:
                raise ValueError("card")
            now_s = _ts(self._now())
            eid = "card_" + uuid.uuid4().hex
            descriptor = {
                "kind": "settings_card",
                "card": card,
                "headless": True,
                "callerBot": caller,
                "reason": reason_s,
                "createdAt": now_s,
            }
            with closing(self._connect()) as db:
                self._begin_immediate(db)
                try:
                    seq = self._next_seq(db, "card_event")
                    db.execute(
                        """INSERT INTO fish_card_events67(
                            event_id, card, caller_bot, reason, descriptor_json, created_at, seq
                        ) VALUES(?, ?, ?, ?, ?, ?, ?)""",
                        (eid, card, caller, reason_s, json.dumps(descriptor), now_s, seq),
                    )
                    db.execute("COMMIT")
                except BaseException:
                    self._rollback_safe(db)
                    raise
            return {"action": "show_card", "headless": True, "eventId": eid, "descriptor": descriptor}

        if action == "places":
            return {
                "action": "places",
                "headless": True,
                "places": [
                    {"id": "database", "path": str(self._path), "journalMode": "PERSIST"},
                    {"id": "mode", "value": "headless-offline"},
                ],
            }

        if action == "about":
            topics = {
                "governance": "Offline SQLite PERSIST governance backend for teams, bots, models, and settings.",
                "security": "Strict bool flags, secret pattern blocking, masked settings reads, traversal rejection.",
                "headless": "No Home UI, no tkinter, no admin HTTP endpoints; show_card writes event descriptors.",
            }
            if q is not None:
                q_cf = q.strip().casefold()
                matched = {k: v for k, v in topics.items() if q_cf in k or q_cf in v.casefold()}
            else:
                matched = topics
            return {
                "action": "about",
                "module": "team_gov67",
                "headless": True,
                "journalMode": "PERSIST",
                "supportedActions": sorted(_APP_ACTIONS),
                "topics": matched,
            }

        if action == "doctor":
            with closing(self._connect()) as db:
                jmode = str(db.execute("PRAGMA journal_mode").fetchone()[0]).lower()
                integrity = str(db.execute("PRAGMA integrity_check").fetchone()[0]).lower()
                fk = int(db.execute("PRAGMA foreign_keys").fetchone()[0])
                counts = {
                    "engines": db.execute("SELECT COUNT(*) FROM fish_engines67").fetchone()[0],
                    "teams": db.execute("SELECT COUNT(*) FROM fish_teams67").fetchone()[0],
                    "botsActive": db.execute("SELECT COUNT(*) FROM fish_bots67 WHERE deleted=0").fetchone()[0],
                    "botsDeleted": db.execute("SELECT COUNT(*) FROM fish_bots67 WHERE deleted=1").fetchone()[0],
                    "proposals": db.execute("SELECT COUNT(*) FROM fish_proposals67").fetchone()[0],
                    "settings": db.execute("SELECT COUNT(*) FROM fish_settings67").fetchone()[0],
                    "settingHistory": db.execute("SELECT COUNT(*) FROM fish_setting_history67").fetchone()[0],
                    "cardEvents": db.execute("SELECT COUNT(*) FROM fish_card_events67").fetchone()[0],
                    "themeAssets": db.execute("SELECT COUNT(*) FROM fish_theme_assets67 WHERE active=1").fetchone()[0],
                }
                srows = db.execute("SELECT setting_id, value, is_secret FROM fish_settings67").fetchall()
                masked_count = sum(1 for r_id, r_val, r_sec in srows if _mask_setting_value(r_id, r_val, bool(r_sec))[1])
            ok = jmode == "persist" and integrity == "ok" and fk == 1
            return {
                "action": "doctor",
                "ok": ok,
                "headless": True,
                "journalMode": jmode,
                "integrity": integrity,
                "foreignKeys": bool(fk),
                "maskedSettingsCount": masked_count,
                "counts": counts,
            }

        if action == "theme":
            with closing(self._connect()) as db:
                trow = db.execute(
                    "SELECT theme, current_idx, updated_at FROM fish_theme_state67 WHERE singleton=1"
                ).fetchone()
                assets = self._active_theme_assets(db)
                hcount = db.execute("SELECT COUNT(*) FROM fish_theme_history67").fetchone()[0]
            return {
                "action": "theme",
                "theme": trow[0],
                "currentIndex": trow[1],
                "assets": assets,
                "historyCount": hcount,
                "updatedAt": trow[2],
            }

        if action == "set_theme":
            if theme_s is None:
                raise ValueError("theme")
            _check_no_secrets(theme_s, "theme")
            now_s = _ts(self._now())
            rev_id = "threv_" + uuid.uuid4().hex
            with closing(self._connect()) as db:
                self._begin_immediate(db)
                try:
                    trow = db.execute(
                        "SELECT theme, current_idx FROM fish_theme_state67 WHERE singleton=1"
                    ).fetchone()
                    prev_theme = trow[0]
                    assets = self._active_theme_assets(db)
                    max_idx = db.execute("SELECT COALESCE(MAX(idx), -1) FROM fish_theme_history67").fetchone()[0]
                    new_idx = max_idx + 1
                    seq = self._next_seq(db, "theme_hist")
                    db.execute(
                        """INSERT INTO fish_theme_history67(
                            revision_id, idx, action, theme, assets_json, caller_bot, reason, created_at, seq
                        ) VALUES(?, ?, 'set_theme', ?, ?, ?, ?, ?, ?)""",
                        (rev_id, new_idx, theme_s, json.dumps(assets), caller, reason_s, now_s, seq),
                    )
                    db.execute(
                        "UPDATE fish_theme_state67 SET theme=?, current_idx=?, updated_at=? WHERE singleton=1",
                        (theme_s, new_idx, now_s),
                    )
                    db.execute("COMMIT")
                    return {
                        "action": "set_theme",
                        "theme": theme_s,
                        "previousTheme": prev_theme,
                        "currentIndex": new_idx,
                        "revisionId": rev_id,
                    }
                except BaseException:
                    self._rollback_safe(db)
                    raise

        if action == "add_theme_asset":
            if path_s is None:
                raise ValueError("path")
            norm_path = _validate_theme_asset_path(path_s)
            now_s = _ts(self._now())
            rev_id = "threv_" + uuid.uuid4().hex
            with closing(self._connect()) as db:
                self._begin_immediate(db)
                try:
                    existing = db.execute(
                        "SELECT asset_id FROM fish_theme_assets67 WHERE path=?",
                        (norm_path,),
                    ).fetchone()
                    if existing is None:
                        aid = "tasset_" + uuid.uuid4().hex[:12]
                        aseq = self._next_seq(db, "theme_asset")
                        db.execute(
                            """INSERT INTO fish_theme_assets67(
                                asset_id, path, active, created_by, reason, created_at, seq
                            ) VALUES(?, ?, 1, ?, ?, ?, ?)""",
                            (aid, norm_path, caller, reason_s, now_s, aseq),
                        )
                    else:
                        aid = existing[0]
                        db.execute(
                            "UPDATE fish_theme_assets67 SET active=1, created_by=?, reason=? WHERE asset_id=?",
                            (caller, reason_s, aid),
                        )

                    cur_theme = db.execute("SELECT theme FROM fish_theme_state67 WHERE singleton=1").fetchone()[0]
                    assets = self._active_theme_assets(db)
                    max_idx = db.execute("SELECT COALESCE(MAX(idx), -1) FROM fish_theme_history67").fetchone()[0]
                    new_idx = max_idx + 1
                    seq = self._next_seq(db, "theme_hist")
                    db.execute(
                        """INSERT INTO fish_theme_history67(
                            revision_id, idx, action, theme, assets_json, caller_bot, reason, created_at, seq
                        ) VALUES(?, ?, 'add_theme_asset', ?, ?, ?, ?, ?, ?)""",
                        (rev_id, new_idx, cur_theme, json.dumps(assets), caller, reason_s, now_s, seq),
                    )
                    db.execute(
                        "UPDATE fish_theme_state67 SET current_idx=?, updated_at=? WHERE singleton=1",
                        (new_idx, now_s),
                    )
                    db.execute("COMMIT")
                    return {
                        "action": "add_theme_asset",
                        "assetId": aid,
                        "path": norm_path,
                        "assets": assets,
                        "currentIndex": new_idx,
                        "revisionId": rev_id,
                    }
                except BaseException:
                    self._rollback_safe(db)
                    raise

        if action == "theme_history":
            with closing(self._connect()) as db:
                cur_idx = db.execute("SELECT current_idx FROM fish_theme_state67 WHERE singleton=1").fetchone()[0]
                rows = db.execute(
                    """SELECT revision_id, idx, action, theme, assets_json, caller_bot, reason, created_at
                    FROM fish_theme_history67 ORDER BY idx ASC"""
                ).fetchall()
            history = [
                {
                    "revisionId": r[0],
                    "index": r[1],
                    "action": r[2],
                    "theme": r[3],
                    "assets": json.loads(r[4]),
                    "callerBot": r[5],
                    "reason": r[6],
                    "createdAt": r[7],
                }
                for r in rows
            ]
            return {"action": "theme_history", "currentIndex": cur_idx, "history": history}

        if action == "undo_theme":
            if index is not None and steps is not None:
                raise ValueError("specify either index or steps, not both")
            now_s = _ts(self._now())
            with closing(self._connect()) as db:
                self._begin_immediate(db)
                try:
                    trow = db.execute(
                        "SELECT theme, current_idx FROM fish_theme_state67 WHERE singleton=1"
                    ).fetchone()
                    prev_theme, cur_idx = trow[0], trow[1]
                    if index is not None:
                        target_idx = index
                    else:
                        step_count = steps if steps is not None else 1
                        target_idx = cur_idx - step_count
                    if target_idx < 0:
                        raise ValueError("cannot undo theme beyond initial revision")
                    target_row = db.execute(
                        "SELECT theme, assets_json FROM fish_theme_history67 WHERE idx=?",
                        (target_idx,),
                    ).fetchone()
                    if target_row is None:
                        raise ValueError("theme history index out of range")
                    target_theme = target_row[0]
                    target_assets = json.loads(target_row[1])
                    self._sync_theme_assets_in_tx(db, target_assets, now_s)
                    db.execute(
                        "UPDATE fish_theme_state67 SET theme=?, current_idx=?, updated_at=? WHERE singleton=1",
                        (target_theme, target_idx, now_s),
                    )
                    db.execute("COMMIT")
                    return {
                        "action": "undo_theme",
                        "theme": target_theme,
                        "assets": target_assets,
                        "currentIndex": target_idx,
                        "revertedFrom": prev_theme,
                    }
                except BaseException:
                    self._rollback_safe(db)
                    raise

        raise ValueError("action")

    def list_setting_history(self, setting_id=None):
        sid = _opt_str(setting_id, "setting_id", max_len=80)
        with closing(self._connect()) as db:
            if sid is None:
                rows = db.execute(
                    """SELECT history_id, setting_id, previous_value, new_value, caller_bot, reason, created_at
                    FROM fish_setting_history67 ORDER BY seq ASC"""
                ).fetchall()
            else:
                rows = db.execute(
                    """SELECT history_id, setting_id, previous_value, new_value, caller_bot, reason, created_at
                    FROM fish_setting_history67 WHERE setting_id=? ORDER BY seq ASC""",
                    (sid,),
                ).fetchall()
        out = []
        for hid, r_sid, prev_v, new_v, cbot, rsn, cat in rows:
            m_prev = _mask_setting_value(r_sid, prev_v, False)[0] if prev_v is not None else None
            m_new = _mask_setting_value(r_sid, new_v, False)[0]
            out.append(
                {
                    "historyId": hid,
                    "id": r_sid,
                    "previousValue": m_prev,
                    "newValue": m_new,
                    "callerBot": cbot,
                    "reason": rsn,
                    "createdAt": cat,
                }
            )
        return out

    def list_card_events(self):
        with closing(self._connect()) as db:
            rows = db.execute(
                "SELECT event_id, card, descriptor_json FROM fish_card_events67 ORDER BY seq ASC"
            ).fetchall()
        return [{"eventId": r[0], "card": r[1], "descriptor": json.loads(r[2])} for r in rows]
