"""Offline SQLite PERSIST backend for Step 68: cross-member assignments and burst proposals.

No Home UI, no tkinter, no admin HTTP endpoints, no model/network execution.
"""

from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import unicodedata
import uuid

_ZERO_WIDTH_EXTRA = {"\u200b", "\u200c", "\u200d", "\u2060", "\ufeff"}
_WS_RE = re.compile(r"\s+")

_SECRET_PATTERNS = [
    re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    re.compile(r"\b(?:sk|sk_live|sk_test|ghp|glpat|npm|hf)[-_][A-Za-z0-9_-]{6,}\b", re.I),
    re.compile(r"\bSG\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\b"),
    re.compile(r"\bya29\.[A-Za-z0-9_-]{8,}\b"),
    re.compile(r"\bAIza[0-9A-Za-z_-]{10,}\b"),
    re.compile(r"\bAKIA[0-9A-Z]{12,}\b"),
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{8,}\b"),
    re.compile(r"\bBearer\s+([A-Za-z0-9._~+/=-]{8,})", re.I),
    re.compile(r"\bBasic\s+([A-Za-z0-9+/=]{8,})", re.I),
    re.compile(r"postgres(?:ql)?://[^:/@\s]+:([^@\s]+)@", re.I),
]
_KV_SECRET_RE = re.compile(
    r"(?i)(?:password|passwd|pwd|api[_-]?key|secret|token|access[_-]?key)\s*[=:]\s*[\"']?([^\s\"';,]{4,})"
)
_ZH_SECRET_RE = re.compile(r"(?:密碼|金鑰|權杖|通行碼)\s*[：:=]\s*([^\s，。；;]{4,})")
_PLACEHOLDER_RE = re.compile(
    r"env:[A-Za-z_][A-Za-z0-9_]*|<YOUR_(?:API_KEY|KEY|TOKEN|PASSWORD|SECRET)>|"
    r"\$\{[A-Z_][A-Z0-9_]*\}|\*{3,}|\[REDACTED\]"
)


class MutableClock:
    def __init__(self, current):
        self.current = current

    def __call__(self):
        return self.current


def _normalize_text(text):
    norm = unicodedata.normalize("NFKC", text)
    return "".join(ch for ch in norm if ch not in _ZERO_WIDTH_EXTRA and unicodedata.category(ch) != "Cf")


def _is_placeholder(value):
    v = value.strip().strip("\"'")
    return _PLACEHOLDER_RE.fullmatch(v) is not None


def contains_secret(text):
    if type(text) is not str or not text:
        return False
    norm = _normalize_text(text)
    for pat in _SECRET_PATTERNS:
        for m in pat.finditer(norm):
            val = m.group(1) if pat.groups else m.group(0)
            if pat is _SECRET_PATTERNS[0]:
                return True
            if not _is_placeholder(val):
                return True
    for regex in (_KV_SECRET_RE, _ZH_SECRET_RE):
        for m in regex.finditer(norm):
            if not _is_placeholder(m.group(1)):
                return True
    return False


def _check_no_secrets(text, field):
    if type(text) is str and contains_secret(text):
        raise ValueError(f"credential rejected in {field}")


def validate_db_path(path):
    if not isinstance(path, (str, os.PathLike)):
        raise ValueError("persistent collaboration database required")
    raw = os.fspath(path)
    if type(raw) is not str or "\x00" in raw:
        raise ValueError("persistent collaboration database required")
    stripped = raw.strip()
    low = stripped.lower()
    if not stripped or low == ":memory:" or low.startswith("file:"):
        raise ValueError("persistent collaboration database required")
    p = Path(raw)
    if ".." in p.parts:
        raise ValueError("persistent collaboration database path must not contain traversal")
    abs_p = p.absolute()
    if abs_p.exists() and abs_p.is_dir():
        raise ValueError("persistent collaboration database path must not be a directory")
    return abs_p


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
    if is_chief is not None:
        _req_bool(is_chief, "is_chief")
    if is_person is not None:
        _req_bool(is_person, "is_person")
    if is_chief is None and is_person is None:
        return None
    return bool(is_chief) or bool(is_person)


def _ts(utc_dt):
    return utc_dt.isoformat(timespec="microseconds")


class CollabStore:
    """Persistent SQLite store for offline cross-member coordination."""

    def __init__(self, path, clock=None):
        self._path = validate_db_path(path)
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable")
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._init_schema()

    def _now(self):
        dt = self._clock()
        if type(dt) is not datetime or dt.utcoffset() is None:
            raise ValueError("clock must return an aware datetime")
        return dt.astimezone(timezone.utc)

    def _connect(self):
        db = sqlite3.connect(str(self._path), isolation_level=None, timeout=15.0)
        try:
            mode = db.execute("PRAGMA journal_mode=PERSIST").fetchone()[0]
            if str(mode).lower() != "persist":
                raise RuntimeError(f"SQLite journal_mode must be PERSIST, got {mode!r}")
            db.execute("PRAGMA busy_timeout=10000")
            db.execute("PRAGMA foreign_keys=ON")
        except BaseException:
            db.close()
            raise
        return db

    def _begin_immediate(self, db):
        db.execute("BEGIN IMMEDIATE")

    def _rollback_safe(self, db):
        try:
            db.execute("ROLLBACK")
        except Exception:
            pass

    def _init_schema(self):
        with closing(self._connect()) as db:
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS collab_meta68(
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS collab_bots68(
                    bot_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    department TEXT NOT NULL DEFAULT 'General',
                    chief_of_staff INTEGER NOT NULL DEFAULT 0,
                    archived INTEGER NOT NULL DEFAULT 0,
                    reachable INTEGER NOT NULL DEFAULT 1,
                    seq INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS collab_threads68(
                    thread_id TEXT PRIMARY KEY,
                    bot_id TEXT NOT NULL,
                    title TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    seq INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS collab_assignments68(
                    assignment_id TEXT PRIMARY KEY,
                    seq INTEGER NOT NULL UNIQUE,
                    caller_bot_id TEXT NOT NULL,
                    target_bot_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    message TEXT NOT NULL,
                    reason TEXT,
                    title TEXT,
                    reply TEXT NOT NULL,
                    consult INTEGER NOT NULL,
                    rework INTEGER NOT NULL,
                    done_when TEXT,
                    files_json TEXT NOT NULL,
                    group_id TEXT,
                    in_my_folder INTEGER NOT NULL,
                    answers TEXT,
                    dedup_key TEXT,
                    rework_of TEXT,
                    status TEXT NOT NULL,
                    summary TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    completed_at TEXT
                );
                CREATE TABLE IF NOT EXISTS collab_dedup68(
                    caller_bot_id TEXT NOT NULL,
                    dedup_key TEXT NOT NULL,
                    request_hash TEXT NOT NULL,
                    assignment_ids_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY(caller_bot_id, dedup_key)
                );
                CREATE TABLE IF NOT EXISTS collab_bursts68(
                    burst_id TEXT PRIMARY KEY,
                    seq INTEGER NOT NULL UNIQUE,
                    caller_bot_id TEXT NOT NULL,
                    task TEXT NOT NULL,
                    instructions TEXT NOT NULL,
                    items_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    decided_at TEXT,
                    decided_by TEXT
                );
                CREATE TABLE IF NOT EXISTS collab_outbox68(
                    event_id TEXT PRIMARY KEY,
                    seq INTEGER NOT NULL UNIQUE,
                    event_type TEXT NOT NULL,
                    assignment_id TEXT,
                    burst_id TEXT,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS collab_counters68(
                    name TEXT PRIMARY KEY,
                    value INTEGER NOT NULL
                );
                """
            )
            db.execute("INSERT OR IGNORE INTO collab_meta68(key, value) VALUES('schema_version','1')")

    def _next_seq(self, db, name):
        row = db.execute("SELECT value FROM collab_counters68 WHERE name=?", (name,)).fetchone()
        if row is None:
            db.execute("INSERT INTO collab_counters68(name, value) VALUES(?, 1)", (name,))
            return 1
        nxt = int(row[0]) + 1
        db.execute("UPDATE collab_counters68 SET value=? WHERE name=?", (nxt, name))
        return nxt

    # --- host registration ---

    def register_bot(
        self,
        *,
        bot_id,
        name,
        department="General",
        chief_of_staff=False,
        archived=False,
        reachable=True,
    ):
        bid = _req_str(bot_id, "bot_id", max_len=100)
        nm = _req_str(name, "name", max_len=200)
        dept = _req_str(department, "department", max_len=100)
        cos = _req_bool(chief_of_staff, "chief_of_staff")
        arc = _req_bool(archived, "archived")
        rch = _req_bool(reachable, "reachable")
        _check_no_secrets(nm, "name")
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                existing = db.execute("SELECT seq FROM collab_bots68 WHERE bot_id=?", (bid,)).fetchone()
                if existing is None:
                    seq = self._next_seq(db, "bot")
                    db.execute(
                        """INSERT INTO collab_bots68(bot_id, name, department, chief_of_staff, archived, reachable, seq)
                        VALUES(?, ?, ?, ?, ?, ?, ?)""",
                        (bid, nm, dept, 1 if cos else 0, 1 if arc else 0, 1 if rch else 0, seq),
                    )
                else:
                    db.execute(
                        """UPDATE collab_bots68 SET name=?, department=?, chief_of_staff=?, archived=?, reachable=?
                        WHERE bot_id=?""",
                        (nm, dept, 1 if cos else 0, 1 if arc else 0, 1 if rch else 0, bid),
                    )
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise
        return {"botId": bid, "name": nm, "department": dept, "chiefOfStaff": cos, "archived": arc, "reachable": rch}

    # --- row helpers ---

    @staticmethod
    def _assignment_row_to_dict(row):
        cols = (
            "assignment_id", "seq", "caller_bot_id", "target_bot_id", "kind", "thread_id",
            "message", "reason", "title", "reply", "consult", "rework", "done_when",
            "files_json", "group_id", "in_my_folder", "answers", "dedup_key", "rework_of",
            "status", "summary", "created_at", "updated_at", "completed_at",
        )
        d = dict(zip(cols, row))
        out = {
            "assignmentId": d["assignment_id"],
            "callerBotId": d["caller_bot_id"],
            "targetBotId": d["target_bot_id"],
            "kind": d["kind"],
            "threadId": d["thread_id"],
            "message": d["message"],
            "reason": d["reason"],
            "title": d["title"],
            "replyRequested": d["reply"],
            "consult": bool(d["consult"]),
            "rework": bool(d["rework"]),
            "doneWhen": d["done_when"],
            "files": json.loads(d["files_json"]),
            "groupId": d["group_id"],
            "inMyFolder": bool(d["in_my_folder"]),
            "answers": d["answers"],
            "dedupKey": d["dedup_key"],
            "reworkOf": d["rework_of"],
            "status": d["status"],
            "summary": d["summary"],
            "createdAt": d["created_at"],
            "updatedAt": d["updated_at"],
            "completedAt": d["completed_at"],
        }
        return out

    def _fetch_assignment(self, db, assignment_id):
        row = db.execute(
            """SELECT assignment_id, seq, caller_bot_id, target_bot_id, kind, thread_id,
            message, reason, title, reply, consult, rework, done_when, files_json, group_id,
            in_my_folder, answers, dedup_key, rework_of, status, summary, created_at, updated_at,
            completed_at FROM collab_assignments68 WHERE assignment_id=?""",
            (assignment_id,),
        ).fetchone()
        return None if row is None else self._assignment_row_to_dict(row)

    def _insert_assignment(self, db, **kw):
        aid = "asg_" + uuid.uuid4().hex
        seq = self._next_seq(db, "assignment")
        db.execute(
            """INSERT INTO collab_assignments68(
                assignment_id, seq, caller_bot_id, target_bot_id, kind, thread_id, message, reason,
                title, reply, consult, rework, done_when, files_json, group_id, in_my_folder,
                answers, dedup_key, rework_of, status, summary, created_at, updated_at, completed_at
            ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', NULL, ?, ?, NULL)""",
            (
                aid, seq, kw["caller_bot_id"], kw["target_bot_id"], kw["kind"], kw["thread_id"],
                kw["message"], kw["reason"], kw["title"], kw["reply"], 1 if kw["consult"] else 0,
                1 if kw["rework"] else 0, kw["done_when"], json.dumps(kw["files"]), kw["group_id"],
                1 if kw["in_my_folder"] else 0, kw["answers"], kw["dedup_key"], kw["rework_of"],
                kw["now_s"], kw["now_s"],
            ),
        )
        ev_id = "evt_" + uuid.uuid4().hex
        ev_seq = self._next_seq(db, "outbox")
        payload = {
            "assignmentId": aid,
            "callerBotId": kw["caller_bot_id"],
            "targetBotId": kw["target_bot_id"],
            "kind": kw["kind"],
            "threadId": kw["thread_id"],
            "reply": kw["reply"],
        }
        db.execute(
            """INSERT INTO collab_outbox68(event_id, seq, event_type, assignment_id, burst_id, payload_json, created_at)
            VALUES(?, ?, 'assignment.queued', ?, NULL, ?, ?)""",
            (ev_id, ev_seq, aid, json.dumps(payload), kw["now_s"]),
        )
        return self._fetch_assignment(db, aid)

    # --- 1. coordinate_bots ---

    def coordinate_bots(
        self,
        *,
        caller_bot,
        bot_ids,
        message,
        reason=None,
        thread="standing",
        title=None,
        reply="resume",
        consult=False,
        rework=False,
        done_when=None,
        files=None,
        group_id=None,
        in_my_folder=True,
        answers=None,
        dedup_key=None,
        is_chief=None,
        is_person=None,
    ):
        caller = _req_str(caller_bot, "caller_bot", max_len=100)
        perm = _opt_host_perm(is_chief, is_person)
        if type(bot_ids) is not list or not (1 <= len(bot_ids) <= 4):
            raise ValueError("bot_ids")
        targets = []
        for b in bot_ids:
            bid = _req_str(b, "bot_ids", max_len=100)
            if bid in targets:
                raise ValueError("bot_ids duplicate")
            if bid == caller:
                raise ValueError("cannot coordinate self")
            targets.append(bid)
        msg = _req_str(message, "message", max_len=12000)
        reason_s = _opt_str(reason, "reason", max_len=200)
        thread_s = _opt_str(thread, "thread", max_len=120)
        if thread_s is None:
            thread_s = "standing"
        title_s = _opt_str(title, "title", max_len=80)
        if title_s is not None:
            _check_no_secrets(title_s, "title")
        if thread_s == "new" and title_s is None:
            raise ValueError("title is required for a new thread")
        reply_s = _req_str(reply, "reply")
        if reply_s not in ("resume", "none"):
            raise ValueError("reply")
        consult_b = _req_bool(consult, "consult")
        rework_b = _req_bool(rework, "rework")
        if consult_b and rework_b:
            raise ValueError("consult and rework are mutually exclusive")
        done_when_s = _opt_str(done_when, "done_when", max_len=1000)
        files_s = []
        if files is not None:
            if type(files) is not list or len(files) > 5:
                raise ValueError("files")
            for f in files:
                s = _req_str(f, "files", max_len=260)
                if "\\" in s or ":" in s or s.startswith("/"):
                    raise ValueError("files")
                parts = s.split("/")
                if any(part in ("", ".", "..") for part in parts):
                    raise ValueError("files")
                _check_no_secrets(s, "files")
                files_s.append(s)
        group_id_s = _opt_str(group_id, "group_id", max_len=100)
        in_my_folder_b = _req_bool(in_my_folder, "in_my_folder")
        answers_s = _opt_str(answers, "answers", max_len=12000)
        dedup_key_s = _opt_str(dedup_key, "dedup_key", max_len=100)

        for field, val in (
            ("message", msg), ("reason", reason_s), ("done_when", done_when_s),
            ("answers", answers_s), ("group_id", group_id_s), ("dedup_key", dedup_key_s),
        ):
            if val is not None:
                _check_no_secrets(val, field)

        request_hash = hashlib.sha256(
            json.dumps(
                {
                    "bot_ids": targets,
                    "message": msg,
                    "reason": reason_s,
                    "thread": thread_s,
                    "title": title_s,
                    "reply": reply_s,
                    "consult": consult_b,
                    "rework": rework_b,
                    "done_when": done_when_s,
                    "files": files_s,
                    "group_id": group_id_s,
                    "in_my_folder": in_my_folder_b,
                    "answers": answers_s,
                },
                sort_keys=True,
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()

        now_s = _ts(self._now())
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                if dedup_key_s is not None:
                    drow = db.execute(
                        "SELECT request_hash, assignment_ids_json FROM collab_dedup68 WHERE caller_bot_id=? AND dedup_key=?",
                        (caller, dedup_key_s),
                    ).fetchone()
                    if drow is not None:
                        if drow[0] != request_hash:
                            raise ValueError("dedup_key already used for a different request")
                        existing = [self._fetch_assignment(db, aid) for aid in json.loads(drow[1])]
                        db.execute("COMMIT")
                        return {"assignments": existing, "reused": True}

                created = []
                for target in targets:
                    brow = db.execute(
                        "SELECT chief_of_staff, archived, reachable FROM collab_bots68 WHERE bot_id=?",
                        (target,),
                    ).fetchone()
                    if brow is None:
                        raise ValueError("target bot not found")
                    if bool(brow[1]):
                        raise ValueError("target bot archived")
                    if not bool(brow[2]):
                        raise ValueError("target bot not reachable")
                    if bool(brow[0]) and not bool(perm):
                        raise PermissionError("only chief or person can coordinate a chief of staff bot")

                    rework_of = None
                    if rework_b:
                        last = db.execute(
                            """SELECT assignment_id, status FROM collab_assignments68
                            WHERE caller_bot_id=? AND target_bot_id=? ORDER BY seq DESC LIMIT 1""",
                            (caller, target),
                        ).fetchone()
                        if last is None or last[1] not in ("completed", "failed"):
                            raise ValueError("rework requires a previous completed or failed assignment")
                        rework_of = last[0]

                    if thread_s == "new":
                        thread_id = "thr_" + uuid.uuid4().hex[:16]
                        tseq = self._next_seq(db, "thread")
                        db.execute(
                            """INSERT INTO collab_threads68(thread_id, bot_id, title, kind, created_at, seq)
                            VALUES(?, ?, ?, 'new', ?, ?)""",
                            (thread_id, target, title_s, now_s, tseq),
                        )
                    elif thread_s == "standing":
                        thread_id = "standing"
                    else:
                        trow = db.execute(
                            "SELECT bot_id FROM collab_threads68 WHERE thread_id=?", (thread_s,)
                        ).fetchone()
                        if trow is None or trow[0] != target:
                            raise ValueError("thread does not belong to target bot")
                        thread_id = thread_s

                    kind = "consult" if consult_b else ("rework" if rework_b else "work")
                    rec = self._insert_assignment(
                        db,
                        caller_bot_id=caller,
                        target_bot_id=target,
                        kind=kind,
                        thread_id=thread_id,
                        message=msg,
                        reason=reason_s,
                        title=title_s,
                        reply=reply_s,
                        consult=consult_b,
                        rework=rework_b,
                        done_when=done_when_s,
                        files=files_s,
                        group_id=group_id_s,
                        in_my_folder=in_my_folder_b,
                        answers=answers_s,
                        dedup_key=dedup_key_s,
                        rework_of=rework_of,
                        now_s=now_s,
                    )
                    created.append(rec)
                if dedup_key_s is not None:
                    db.execute(
                        """INSERT INTO collab_dedup68(caller_bot_id, dedup_key, request_hash, assignment_ids_json, created_at)
                        VALUES(?, ?, ?, ?, ?)""",
                        (caller, dedup_key_s, request_hash, json.dumps([c["assignmentId"] for c in created]), now_s),
                    )
                db.execute("COMMIT")
                return {"assignments": created, "reused": False}
            except BaseException:
                self._rollback_safe(db)
                raise

    # --- 2. burst ---

    def burst(self, *, caller_bot, task, instructions, items, is_chief=None, is_person=None):
        caller = _req_str(caller_bot, "caller_bot", max_len=100)
        _opt_host_perm(is_chief, is_person)
        task_s = _req_str(task, "task", max_len=4000)
        instr_s = _req_str(instructions, "instructions", max_len=4000)
        if type(items) is not list or not (2 <= len(items) <= 32):
            raise ValueError("items")
        clean_items = [_req_str(it, "items", max_len=2000) for it in items]
        _check_no_secrets(task_s, "task")
        _check_no_secrets(instr_s, "instructions")
        for it in clean_items:
            _check_no_secrets(it, "items")
        now_s = _ts(self._now())
        bid = "brst_" + uuid.uuid4().hex[:16]
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                seq = self._next_seq(db, "burst")
                db.execute(
                    """INSERT INTO collab_bursts68(burst_id, seq, caller_bot_id, task, instructions, items_json, status, created_at, updated_at)
                    VALUES(?, ?, ?, ?, ?, ?, 'pending', ?, ?)""",
                    (bid, seq, caller, task_s, instr_s, json.dumps(clean_items), now_s, now_s),
                )
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise
        return {
            "burstId": bid,
            "status": "pending",
            "partCount": len(clean_items),
            "card": {"kind": "burst_plan", "parts": len(clean_items), "approve": "person_only"},
        }

    # --- 3. approve / decline burst ---

    def _burst_assignments(self, db, burst_id):
        # Only burst jobs are self-addressed. Ordinary jobs cannot target their caller.
        owner, raw = db.execute(
            "SELECT caller_bot_id, items_json FROM collab_bursts68 WHERE burst_id=?",
            (burst_id,),
        ).fetchone()
        keys = [f"burst:{burst_id}:{i}" for i in range(len(json.loads(raw)))]
        rows = db.execute(
            "SELECT assignment_id, dedup_key FROM collab_assignments68 "
            "WHERE caller_bot_id=? AND target_bot_id=? AND reason=? ORDER BY seq",
            (owner, owner, f"burst:{burst_id}"),
        ).fetchall()
        if [row[1] for row in rows] != keys:
            raise ValueError("inconsistent burst assignments")
        return [self._fetch_assignment(db, row[0]) for row in rows]

    def approve_burst(self, *, burst_id, caller_bot):
        bid = _req_str(burst_id, "burst_id", max_len=100)
        caller = _req_str(caller_bot, "caller_bot", max_len=100)
        now_s = _ts(self._now())
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                brow = db.execute(
                    "SELECT burst_id, caller_bot_id, instructions, items_json, status FROM collab_bursts68 WHERE burst_id=?",
                    (bid,),
                ).fetchone()
                if brow is None:
                    raise ValueError("burst not found")
                if brow[4] == "declined":
                    raise ValueError("burst was declined")
                if brow[4] == "approved":
                    existing = self._burst_assignments(db, bid)
                    db.execute("COMMIT")
                    return {"burstId": bid, "status": "approved", "assignments": existing, "alreadyApproved": True}
                if brow[4] != "pending":
                    raise ValueError("burst cannot be approved from status")
                owner = brow[1]
                instr = brow[2]
                items = json.loads(brow[3])
                db.execute(
                    "UPDATE collab_bursts68 SET status='approved', decided_at=?, decided_by=?, updated_at=? WHERE burst_id=?",
                    (now_s, caller, now_s, bid),
                )
                created = []
                for idx, item in enumerate(items):
                    rec = self._insert_assignment(
                        db,
                        caller_bot_id=owner,
                        target_bot_id=owner,
                        kind="work",
                        thread_id="standing",
                        message=instr,
                        reason=f"burst:{bid}",
                        title=None,
                        reply="resume",
                        consult=False,
                        rework=False,
                        done_when=None,
                        files=[],
                        group_id=None,
                        in_my_folder=True,
                        answers=item,
                        dedup_key=f"burst:{bid}:{idx}",
                        rework_of=None,
                        now_s=now_s,
                    )
                    created.append(rec)
                ev_id = "evt_" + uuid.uuid4().hex
                ev_seq = self._next_seq(db, "outbox")
                db.execute(
                    """INSERT INTO collab_outbox68(event_id, seq, event_type, assignment_id, burst_id, payload_json, created_at)
                    VALUES(?, ?, 'burst.approved', NULL, ?, ?, ?)""",
                    (ev_id, ev_seq, bid, json.dumps({"burstId": bid, "parts": len(created)}), now_s),
                )
                db.execute("COMMIT")
                return {"burstId": bid, "status": "approved", "assignments": created, "alreadyApproved": False}
            except BaseException:
                self._rollback_safe(db)
                raise

    def decline_burst(self, *, burst_id, caller_bot):
        bid = _req_str(burst_id, "burst_id", max_len=100)
        caller = _req_str(caller_bot, "caller_bot", max_len=100)
        now_s = _ts(self._now())
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                brow = db.execute("SELECT status FROM collab_bursts68 WHERE burst_id=?", (bid,)).fetchone()
                if brow is None:
                    raise ValueError("burst not found")
                if brow[0] != "pending":
                    raise ValueError("burst cannot be declined from status")
                db.execute(
                    "UPDATE collab_bursts68 SET status='declined', decided_at=?, decided_by=?, updated_at=? WHERE burst_id=?",
                    (now_s, caller, now_s, bid),
                )
                db.execute("COMMIT")
                return {"burstId": bid, "status": "declined"}
            except BaseException:
                self._rollback_safe(db)
                raise

    # --- 4. queries & completion ---

    def list_assignments(self, *, viewer_bot, status=None):
        viewer = _req_str(viewer_bot, "viewer_bot", max_len=100)
        if status is not None and status not in ("queued", "completed", "failed"):
            raise ValueError("status")
        cols = """assignment_id, seq, caller_bot_id, target_bot_id, kind, thread_id, message, reason,
            title, reply, consult, rework, done_when, files_json, group_id, in_my_folder, answers,
            dedup_key, rework_of, status, summary, created_at, updated_at, completed_at"""
        with closing(self._connect()) as db:
            if status is None:
                rows = db.execute(
                    f"SELECT {cols} FROM collab_assignments68 WHERE caller_bot_id=? OR target_bot_id=? ORDER BY seq ASC",
                    (viewer, viewer),
                ).fetchall()
            else:
                rows = db.execute(
                    f"SELECT {cols} FROM collab_assignments68 WHERE (caller_bot_id=? OR target_bot_id=?) AND status=? ORDER BY seq ASC",
                    (viewer, viewer, status),
                ).fetchall()
        return {"assignments": [self._assignment_row_to_dict(r) for r in rows]}

    def get_assignment(self, *, assignment_id, viewer_bot):
        aid = _req_str(assignment_id, "assignment_id", max_len=100)
        viewer = _req_str(viewer_bot, "viewer_bot", max_len=100)
        with closing(self._connect()) as db:
            rec = self._fetch_assignment(db, aid)
        if rec is None:
            raise ValueError("assignment not found")
        if viewer not in (rec["callerBotId"], rec["targetBotId"]):
            raise PermissionError("assignment not accessible to viewer")
        return rec

    def complete_assignment(self, *, assignment_id, caller_bot, status, summary):
        aid = _req_str(assignment_id, "assignment_id", max_len=100)
        caller = _req_str(caller_bot, "caller_bot", max_len=100)
        if status not in ("completed", "failed"):
            raise ValueError("status")
        summary_s = _req_str(summary, "summary", max_len=2000)
        _check_no_secrets(summary_s, "summary")
        now_s = _ts(self._now())
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                rec = self._fetch_assignment(db, aid)
                if rec is None:
                    raise ValueError("assignment not found")
                if rec["targetBotId"] != caller:
                    raise PermissionError("only the target bot can complete an assignment")
                if rec["status"] != "queued":
                    raise ValueError("assignment already finished")
                db.execute(
                    "UPDATE collab_assignments68 SET status=?, summary=?, updated_at=?, completed_at=? WHERE assignment_id=?",
                    (status, summary_s, now_s, now_s, aid),
                )
                ev_id = "evt_" + uuid.uuid4().hex
                ev_seq = self._next_seq(db, "outbox")
                db.execute(
                    """INSERT INTO collab_outbox68(event_id, seq, event_type, assignment_id, burst_id, payload_json, created_at)
                    VALUES(?, ?, 'assignment.finished', ?, NULL, ?, ?)""",
                    (ev_id, ev_seq, aid, json.dumps({"assignmentId": aid, "status": status}), now_s),
                )
                updated = self._fetch_assignment(db, aid)
                db.execute("COMMIT")
                return updated
            except BaseException:
                self._rollback_safe(db)
                raise

    def outbox_events(self):
        with closing(self._connect()) as db:
            rows = db.execute(
                "SELECT event_id, seq, event_type, assignment_id, burst_id, payload_json, created_at FROM collab_outbox68 ORDER BY seq ASC"
            ).fetchall()
        return [
            {
                "eventId": r[0], "seq": r[1], "type": r[2], "assignmentId": r[3],
                "burstId": r[4], "payload": json.loads(r[5]), "createdAt": r[6],
            }
            for r in rows
        ]
