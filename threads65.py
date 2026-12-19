"""Persistent SQLite threads, chat folders, and shared rooms store (Step 65)."""

from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import time
import uuid

from identity125 import BOT, PERSON, migrate_messages, sender_id, sender_kind
from idle_backoff156 import notify_wake

_OWNER_KINDS = frozenset({"bot", "person"})
_THREAD_STATUSES = frozenset({"idle", "running", "closed"})
_ROOM_ACTIONS = frozenset(
    {"create", "add_members", "remove_members", "set_members", "rename", "set_bulletin", "new_thread", "archive"}
)
_MODEL_SEL_KEYS = frozenset({"instanceId", "model", "effort"})
_TMSG_COLS = ("workspace, thread_id, message_id, sender_bot_id, message, delivery_id, "
              "wake, created_at, seq, sender_kind, sender_id")
_RMSG_COLS = ("workspace, room_id, room_thread_id, message_id, sender_bot_id, message, "
              "mention_ids_json, attach_voice_note, woke_targets_json, created_at, seq, "
              "sender_kind, sender_id")


def _db_path(path):
    if not isinstance(path, (str, os.PathLike)):
        raise ValueError("persistent thread/room database required")
    raw = os.fspath(path)
    if type(raw) is not str or "\x00" in raw:
        raise ValueError("persistent thread/room database required")
    stripped = raw.strip()
    if not stripped or stripped.lower() == ":memory:" or stripped.lower().startswith("file:"):
        raise ValueError("persistent thread/room database required")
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


def _opt_str(value, field, *, max_len=None, allow_empty=False):
    if value is None:
        return None
    if type(value) is not str:
        raise ValueError(field)
    if not allow_empty and not value.strip():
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


def _opt_id_list(value, field):
    if value is None:
        return None
    if type(value) is not list:
        raise ValueError(field)
    out = []
    seen = set()
    for item in value:
        s = _req_str(item, field)
        if s not in seen:
            seen.add(s)
            out.append(s)
    return out


def _validate_model_selection(value):
    if value is None:
        return None
    if type(value) is not dict:
        raise ValueError("model_selection")
    if any(type(k) is not str for k in value) or value.keys() - _MODEL_SEL_KEYS:
        raise ValueError("model_selection keys")
    out = {
        "instanceId": _req_str(value.get("instanceId"), "model_selection.instanceId"),
        "model": _req_str(value.get("model"), "model_selection.model"),
    }
    if "effort" in value:
        out["effort"] = _req_str(value["effort"], "model_selection.effort")
    return out


def _utc_now(clock_val=None):
    dt = datetime.now(timezone.utc) if clock_val is None else clock_val
    if type(dt) is not datetime:
        raise ValueError("clock must return an aware datetime")
    try:
        if dt.utcoffset() is not None:
            return dt.astimezone(timezone.utc)
    except (OverflowError, ValueError) as exc:
        raise ValueError("datetime outside UTC range") from exc
    raise ValueError("clock must return an aware datetime")


def _row_sender(kind, sid, legacy):
    """(kind, id) of a stored row; rows from before Step 125 are bot rows."""
    if kind not in (BOT, PERSON):
        kind = BOT
    if type(sid) is not str or not sid:
        sid = legacy
    return kind, sid


def _parse_attachments144(raw):
    if type(raw) is not str or not raw:
        return None
    try:
        data = json.loads(raw)
    except Exception:
        return None
    if type(data) is not list or not 1 <= len(data) <= 8:
        return None
    required = {"id", "name", "size", "sha256", "kind", "mime", "label"}
    out = []
    for item in data:
        if type(item) is not dict or set(item) != required:
            return None
        if any(type(item.get(k)) is not str or not item.get(k)
               or len(item.get(k)) > limit
               for k, limit in (("id", 64), ("name", 180), ("sha256", 64),
                                ("kind", 32), ("mime", 128), ("label", 100))):
            return None
        size = item.get("size")
        if (type(size) is not int or isinstance(size, bool)
                or not 0 <= size <= 100 * 1024 * 1024):
            return None
        if len(item["sha256"]) != 64 or any(
                ch not in "0123456789abcdef" for ch in item["sha256"]):
            return None
        out.append({k: item[k] for k in
                    ("id", "name", "size", "sha256", "kind", "mime", "label")})
    return out


def _same_attachments144(raw, clean):
    parsed = _parse_attachments144(raw)
    return parsed is not None and parsed == clean


def _sender(sender_kind_value, sender_is_owner):
    kind = sender_kind(sender_kind_value)
    if type(sender_is_owner) is not bool:
        raise ValueError("sender_is_owner")
    if sender_is_owner and kind != PERSON:
        raise ValueError("sender_is_owner")
    return kind


def _ts(utc_dt):
    return utc_dt.isoformat(timespec="microseconds")


class ThreadRoomStore:
    """Offline SQLite PERSIST store for threads, folders, members, and rooms."""

    def __init__(self, path):
        self._path = _db_path(path)
        self._init_schema()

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
                db.execute("""CREATE TABLE IF NOT EXISTS fish_members65(
                    workspace TEXT NOT NULL,
                    bot_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    title TEXT NOT NULL,
                    is_chief INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    seq INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY(workspace, bot_id)
                )""")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_folders65(
                    workspace TEXT NOT NULL,
                    bot_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    emoji TEXT,
                    created_at TEXT NOT NULL,
                    seq INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY(workspace, bot_id, name)
                )""")
                for tbl in ("fish_members65", "fish_folders65"):
                    cols = {r[1] for r in db.execute(f"PRAGMA table_info({tbl})").fetchall()}
                    if "seq" not in cols:
                        db.execute(f"ALTER TABLE {tbl} ADD COLUMN seq INTEGER NOT NULL DEFAULT 0")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_threads65(
                    workspace TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    bot_id TEXT NOT NULL,
                    opened_by TEXT NOT NULL,
                    owner_kind TEXT NOT NULL,
                    title TEXT NOT NULL,
                    status TEXT NOT NULL,
                    archived INTEGER NOT NULL DEFAULT 0,
                    is_main INTEGER NOT NULL DEFAULT 0,
                    folder TEXT,
                    helper INTEGER NOT NULL DEFAULT 0,
                    report_back INTEGER NOT NULL DEFAULT 0,
                    parent_thread TEXT,
                    model_selection_json TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    PRIMARY KEY(workspace, thread_id)
                )""")
                db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS fish_threads65_one_main
                    ON fish_threads65(workspace, bot_id) WHERE is_main = 1""")
                db.execute("""CREATE INDEX IF NOT EXISTS fish_threads65_owner_order
                    ON fish_threads65(workspace, bot_id, updated_at DESC, seq DESC)""")
                db.execute("""CREATE INDEX IF NOT EXISTS fish_threads65_opened_order
                    ON fish_threads65(workspace, opened_by, updated_at DESC, seq DESC)""")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_thread_messages65(
                    workspace TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    message_id TEXT NOT NULL,
                    sender_bot_id TEXT NOT NULL,
                    message TEXT NOT NULL,
                    delivery_id TEXT,
                    wake INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    PRIMARY KEY(workspace, thread_id, message_id)
                )""")
                msg_cols = {r[1] for r in db.execute(
                    "PRAGMA table_info(fish_thread_messages65)").fetchall()}
                if "bridge_json" not in msg_cols:
                    db.execute(
                        "ALTER TABLE fish_thread_messages65 ADD COLUMN bridge_json TEXT")
                if "attachments_json" not in msg_cols:
                    db.execute(
                        "ALTER TABLE fish_thread_messages65 ADD COLUMN attachments_json TEXT")
                db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS fish_thread_messages65_dedup
                    ON fish_thread_messages65(workspace, thread_id, delivery_id)
                    WHERE delivery_id IS NOT NULL""")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_rooms65(
                    workspace TEXT NOT NULL,
                    room_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    bulletin TEXT NOT NULL DEFAULT '',
                    current_thread_id TEXT NOT NULL,
                    created_by TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    archived INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY(workspace, room_id)
                )""")
                room_cols = {r[1] for r in db.execute("PRAGMA table_info(fish_rooms65)").fetchall()}
                if "archived" not in room_cols:
                    db.execute("ALTER TABLE fish_rooms65 ADD COLUMN archived INTEGER NOT NULL DEFAULT 0")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_room_members65(
                    workspace TEXT NOT NULL,
                    room_id TEXT NOT NULL,
                    bot_id TEXT NOT NULL,
                    position INTEGER NOT NULL,
                    added_at TEXT NOT NULL,
                    PRIMARY KEY(workspace, room_id, bot_id)
                )""")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_room_messages65(
                    workspace TEXT NOT NULL,
                    room_id TEXT NOT NULL,
                    room_thread_id TEXT NOT NULL,
                    message_id TEXT NOT NULL,
                    sender_bot_id TEXT NOT NULL,
                    message TEXT NOT NULL,
                    mention_ids_json TEXT NOT NULL,
                    attach_voice_note INTEGER NOT NULL DEFAULT 0,
                    woke_targets_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    PRIMARY KEY(workspace, room_id, message_id)
                )""")
                db.execute("""CREATE INDEX IF NOT EXISTS fish_room_messages65_latest
                    ON fish_room_messages65(workspace, room_id, room_thread_id, seq DESC)""")
                room_msg_cols = {r[1] for r in db.execute(
                    "PRAGMA table_info(fish_room_messages65)").fetchall()}
                if "delivery_id" not in room_msg_cols:
                    db.execute(
                        "ALTER TABLE fish_room_messages65 ADD COLUMN delivery_id TEXT")
                db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS fish_room_messages65_dedup143
                    ON fish_room_messages65(workspace, room_id, delivery_id)
                    WHERE delivery_id IS NOT NULL""")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_seq65(
                    name TEXT PRIMARY KEY,
                    val INTEGER NOT NULL
                )""")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_thread_reply_queue133(
                    workspace TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    trigger_message_id TEXT NOT NULL,
                    owner_id TEXT NOT NULL,
                    bot_id TEXT,
                    status TEXT NOT NULL CHECK(status IN (
                        'pending', 'running', 'cancelled', 'interrupted',
                        'failed', 'paused', 'done'
                    )),
                    turn_id TEXT,
                    model_status TEXT,
                    delivery_status TEXT NOT NULL DEFAULT 'not_attempted',
                    event_status TEXT NOT NULL DEFAULT 'not_attempted',
                    failure_reason TEXT,
                    reply_message_id TEXT,
                    event_seq INTEGER,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (workspace, thread_id, trigger_message_id)
                )""")
                db.execute("""CREATE INDEX IF NOT EXISTS fish_thread_reply_queue133_status
                    ON fish_thread_reply_queue133(workspace, owner_id, status, created_at)""")
                queue_cols = {row[1] for row in db.execute(
                    "PRAGMA table_info(fish_thread_reply_queue133)").fetchall()}
                for column, ddl in (
                    ("model_status", "TEXT"),
                    ("delivery_status", "TEXT NOT NULL DEFAULT 'not_attempted'"),
                    ("event_status", "TEXT NOT NULL DEFAULT 'not_attempted'"),
                    ("failure_reason", "TEXT"),
                    ("reply_message_id", "TEXT"),
                    ("event_seq", "INTEGER"),
                ):
                    if column not in queue_cols:
                        db.execute(
                            "ALTER TABLE fish_thread_reply_queue133 ADD COLUMN "
                            + column + " " + ddl)
                migrate_messages(db, "fish_thread_messages65")
                migrate_messages(db, "fish_room_messages65")
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise

    def _next_seq(self, db, name):
        row = db.execute("SELECT val FROM fish_seq65 WHERE name=?", (name,)).fetchone()
        if row is None:
            db.execute("INSERT INTO fish_seq65(name, val) VALUES(?, 1)", (name,))
            return 1
        nxt = row[0] + 1
        db.execute("UPDATE fish_seq65 SET val=? WHERE name=?", (nxt, name))
        return nxt

    def _thread_row_to_dict(self, db, row, *, initial_message=None):
        (ws, tid, bot, opened_by, owner_kind, title, status, archived, is_main,
         folder, helper, report_back, parent_thread, ms_json, created_at, updated_at, _seq) = row
        cnt = db.execute(
            "SELECT COUNT(*) FROM fish_thread_messages65 WHERE workspace=? AND thread_id=?",
            (ws, tid),
        ).fetchone()[0]
        item = {
            "threadId": tid,
            "workspace": ws,
            "botId": bot,
            "openedBy": opened_by,
            "ownerKind": owner_kind,
            "title": title,
            "status": status,
            "archived": bool(archived),
            "isMain": bool(is_main),
            "folder": folder,
            "helper": bool(helper),
            "reportBack": bool(report_back),
            "parentThread": parent_thread,
            "modelSelection": json.loads(ms_json) if ms_json else None,
            "messageCount": cnt,
            "createdAt": created_at,
            "updatedAt": updated_at,
        }
        if initial_message is not None:
            item["initialMessage"] = initial_message
        return item

    def _msg_row_to_dict(self, row, *, deduped=None):
        ws, tid, mid, sender, msg, delivery_id, wake, created_at, _seq, kind, sid = row
        kind, sid = _row_sender(kind, sid, sender)
        out = {
            "messageId": mid,
            "threadId": tid,
            "workspace": ws,
            "senderKind": kind,
            "senderId": sid,
            "senderBotId": sid if kind == BOT else None,
            "message": msg,
            "deliveryId": delivery_id,
            "wake": bool(wake),
            "createdAt": created_at,
        }
        if deduped is not None:
            out["deduped"] = deduped
        return out

    def _room_msg_row_to_dict(self, row):
        (ws, rid, rtid, mid, sender, msg, mentions_s, voice, woke_s, created_at, _seq,
         kind, sid) = row
        kind, sid = _row_sender(kind, sid, sender)
        return {
            "messageId": mid,
            "roomId": rid,
            "roomThreadId": rtid,
            "workspace": ws,
            "senderKind": kind,
            "senderId": sid,
            "senderBotId": sid if kind == BOT else None,
            "message": msg,
            "mentionIds": json.loads(mentions_s),
            "attachVoiceNote": bool(voice),
            "wokeTargets": json.loads(woke_s),
            "createdAt": created_at,
        }

    def _room_row_to_dict(self, db, row, *, previous_thread_id=None):
        ws, rid, name, bulletin, cur_tid, created_by, created_at, updated_at, _seq, archived = row
        members = [
            r[0] for r in db.execute(
                """SELECT bot_id FROM fish_room_members65
                WHERE workspace=? AND room_id=? ORDER BY position ASC, bot_id ASC""",
                (ws, rid),
            ).fetchall()
        ]
        latest_row = db.execute(
            """SELECT """ + _RMSG_COLS + """ FROM fish_room_messages65
            WHERE workspace=? AND room_id=? AND room_thread_id=?
            ORDER BY seq DESC LIMIT 1""",
            (ws, rid, cur_tid),
        ).fetchone()
        out = {
            "roomId": rid,
            "workspace": ws,
            "name": name,
            "bulletin": bulletin,
            "memberBotIds": members,
            "currentThreadId": cur_tid,
            "createdBy": created_by,
            "latestMessage": self._room_msg_row_to_dict(latest_row) if latest_row else None,
            "archived": bool(archived),
            "createdAt": created_at,
            "updatedAt": updated_at,
        }
        if previous_thread_id is not None:
            out["previousThreadId"] = previous_thread_id
        return out

    # --- Trusted-host member & thread status helpers ---

    def register_member(self, workspace, bot_id, name, title="", is_chief=False, *, now=None):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        m_name = _req_str(name, "name", max_len=120)
        m_title = _opt_str(title, "title", max_len=120, allow_empty=True)
        if m_title is None:
            m_title = ""
        chief = _req_bool(is_chief, "is_chief")
        now_s = _ts(_utc_now(now))
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                existing = db.execute(
                    "SELECT created_at FROM fish_members65 WHERE workspace=? AND bot_id=?",
                    (ws, bot),
                ).fetchone()
                created_at = existing[0] if existing else now_s
                if existing:
                    db.execute(
                        """UPDATE fish_members65 SET name=?, title=?, is_chief=?, updated_at=?
                        WHERE workspace=? AND bot_id=?""",
                        (m_name, m_title, int(chief), now_s, ws, bot),
                    )
                else:
                    seq = self._next_seq(db, "member")
                    db.execute(
                        """INSERT INTO fish_members65(workspace, bot_id, name, title, is_chief, created_at, updated_at, seq)
                        VALUES(?,?,?,?,?,?,?,?)""",
                        (ws, bot, m_name, m_title, int(chief), created_at, now_s, seq),
                    )
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise
        return {
            "workspace": ws,
            "botId": bot,
            "name": m_name,
            "title": m_title,
            "isChief": chief,
            "createdAt": created_at,
            "updatedAt": now_s,
        }

    def set_thread_status(self, workspace, thread_id, status, *, bot_id=None, now=None):
        ws = _req_str(workspace, "workspace")
        tid = _req_str(thread_id, "thread_id")
        st = _req_str(status, "status")
        if st not in _THREAD_STATUSES:
            raise ValueError("status")
        bot = _opt_str(bot_id, "bot_id")
        now_s = _ts(_utc_now(now))
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                row = db.execute(
                    "SELECT * FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, tid),
                ).fetchone()
                if row is None:
                    raise ValueError("thread not found")
                if bot is not None and row[2] != bot and row[3] != bot:
                    raise PermissionError("thread access denied")
                if row[6] == "closed" and st == "running":
                    raise ValueError("cannot set closed thread to running")
                seq = self._next_seq(db, "thread")
                new_is_main = 0 if st == "closed" else row[8]
                db.execute(
                    """UPDATE fish_threads65 SET status=?, is_main=?, updated_at=?, seq=?
                    WHERE workspace=? AND thread_id=?""",
                    (st, new_is_main, now_s, seq, ws, tid),
                )
                updated = db.execute(
                    "SELECT * FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, tid),
                ).fetchone()
                out = self._thread_row_to_dict(db, updated)
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise
        return out

    # --- Thread operations ---

    def start_thread(
        self,
        *,
        workspace,
        bot_id,
        title,
        message,
        folder=None,
        helper=False,
        model_selection=None,
        report_back=False,
        parent_thread=None,
        owner_kind="bot",
        opened_by=None,
        now=None,
        opener_kind=BOT,
        reply_owner_id=None,
        reply_bot_id=None,
        delivery_id=None,
    ):
        """Step 131: ``opener_kind="person"`` stores the first message as the
        person's (sender_kind person, sender_id ``opened_by``); it needs
        ``owner_kind="person"`` and an explicit ``opened_by``."""
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        opener = sender_kind(opener_kind)
        t_title = _req_str(title, "title", max_len=120)
        t_msg = _req_str(message, "message")
        t_folder = _opt_str(folder, "folder", max_len=60)
        t_helper = _req_bool(helper, "helper")
        t_report = _req_bool(report_back, "report_back")
        t_parent = _opt_str(parent_thread, "parent_thread")
        t_ms = _validate_model_selection(model_selection)
        d_id = _opt_str(delivery_id, "delivery_id", max_len=100)
        if type(owner_kind) is not str or owner_kind not in _OWNER_KINDS:
            raise ValueError("owner_kind")
        t_opened_by = bot if opened_by is None else _req_str(opened_by, "opened_by")
        if opener == PERSON:
            if owner_kind != PERSON or opened_by is None:
                raise ValueError("opener_kind")
            t_opened_by = sender_id(t_opened_by)
        reply_owner = None if reply_owner_id is None else sender_id(reply_owner_id)
        reply_bot = None if reply_bot_id is None else sender_id(reply_bot_id)
        first_bot = bot if opener == BOT else ""
        first_id = bot if opener == BOT else t_opened_by
        now_s = _ts(_utc_now(now))
        tid = "thr_" + uuid.uuid4().hex
        mid = "msg_" + uuid.uuid4().hex
        ms_json = json.dumps(t_ms, sort_keys=True, ensure_ascii=False) if t_ms is not None else None

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                if t_folder is not None:
                    f_row = db.execute(
                        "SELECT 1 FROM fish_folders65 WHERE workspace=? AND bot_id=? AND name=?",
                        (ws, bot, t_folder),
                    ).fetchone()
                    if f_row is None:
                        raise ValueError("folder not found")
                t_seq = self._next_seq(db, "thread")
                m_seq = self._next_seq(db, "thread_msg")
                db.execute(
                    """INSERT INTO fish_threads65(
                        workspace, thread_id, bot_id, opened_by, owner_kind, title, status,
                        archived, is_main, folder, helper, report_back, parent_thread,
                        model_selection_json, created_at, updated_at, seq
                    ) VALUES(?,?,?,?,?,?,'idle',0,0,?,?,?,?,?,?,?,?)""",
                    (ws, tid, bot, t_opened_by, owner_kind, t_title, t_folder,
                     int(t_helper), int(t_report), t_parent, ms_json, now_s, now_s, t_seq),
                )
                db.execute(
                    """INSERT INTO fish_thread_messages65(
                        workspace, thread_id, message_id, sender_bot_id, message,
                        delivery_id, wake, created_at, seq, sender_kind, sender_id
                    ) VALUES(?,?,?,?,?,?,0,?,?,?,?)""",
                    (ws, tid, mid, first_bot, t_msg, d_id, now_s, m_seq, opener, first_id),
                )
                if (reply_owner is not None and opener == PERSON and first_id == reply_owner
                        and (reply_bot is None or bot == reply_bot)):
                    db.execute(
                        """INSERT INTO fish_thread_reply_queue133(
                            workspace, thread_id, trigger_message_id, owner_id, bot_id,
                            status, turn_id, created_at, updated_at
                        ) VALUES(?,?,?,?,?,'pending',NULL,?,?)
                        ON CONFLICT(workspace, thread_id, trigger_message_id) DO NOTHING""",
                        (ws, tid, mid, first_id, bot, now_s, now_s),
                    )
                t_row = db.execute(
                    "SELECT * FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, tid),
                ).fetchone()
                m_row = db.execute(
                    "SELECT " + _TMSG_COLS + " FROM fish_thread_messages65 WHERE workspace=? AND thread_id=? AND message_id=?",
                    (ws, tid, mid),
                ).fetchone()
                out = self._thread_row_to_dict(
                    db, t_row, initial_message=self._msg_row_to_dict(m_row)
                )
                db.execute("COMMIT")
                notify_wake()
            except BaseException:
                self._rollback_safe(db)
                raise
        return out

    def list_threads(self, *, workspace, bot_id, page=1, page_size=100):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        if type(page) is not int or page < 1:
            raise ValueError("page")
        if type(page_size) is not int or not 1 <= page_size <= 100:
            raise ValueError("page_size")
        offset = (page - 1) * page_size
        with closing(self._connect()) as db:
            total = db.execute(
                "SELECT COUNT(*) FROM fish_threads65 WHERE workspace=? AND (bot_id=? OR opened_by=?)",
                (ws, bot, bot),
            ).fetchone()[0]
            rows = db.execute(
                """SELECT * FROM fish_threads65
                WHERE workspace=? AND (bot_id=? OR opened_by=?)
                ORDER BY updated_at DESC, seq DESC
                LIMIT ? OFFSET ?""",
                (ws, bot, bot, page_size, offset),
            ).fetchall()
            items = [self._thread_row_to_dict(db, r) for r in rows]
        return {
            "workspace": ws,
            "botId": bot,
            "page": page,
            "pageSize": page_size,
            "total": total,
            "hasMore": (offset + len(items)) < total,
            "threads": items,
        }

    def close_thread(self, *, workspace, bot_id, thread_id, archive=False, is_person=False,
                     now=None, is_owner=False):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        tid = _req_str(thread_id, "thread_id")
        arch = _req_bool(archive, "archive")
        person = _req_bool(is_person, "is_person")
        owner = _req_bool(is_owner, "is_owner")
        now_s = _ts(_utc_now(now))

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                row = db.execute(
                    "SELECT * FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, tid),
                ).fetchone()
                if row is None:
                    raise ValueError("thread not found")
                if not owner and row[2] != bot and row[3] != bot:
                    raise PermissionError("thread access denied")
                if not owner and row[4] == "person" and not person:
                    raise PermissionError("person-owned thread cannot be closed by a bot")
                if row[6] == "running":
                    raise ValueError("running thread cannot be closed")
                new_arch = 1 if (arch or bool(row[7])) else 0
                seq = self._next_seq(db, "thread")
                db.execute(
                    """UPDATE fish_threads65
                    SET status='closed', archived=?, is_main=0, updated_at=?, seq=?
                    WHERE workspace=? AND thread_id=?""",
                    (new_arch, now_s, seq, ws, tid),
                )
                updated = db.execute(
                    "SELECT * FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, tid),
                ).fetchone()
                out = self._thread_row_to_dict(db, updated)
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise
        return out

    def rename_thread(self, *, workspace, bot_id, thread_id, title, now=None,
                      is_owner=False):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        tid = _req_str(thread_id, "thread_id")
        new_title = _req_str(title, "title", max_len=120)
        owner = _req_bool(is_owner, "is_owner")
        now_s = _ts(_utc_now(now))

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                row = db.execute(
                    "SELECT * FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, tid),
                ).fetchone()
                if row is None:
                    raise ValueError("thread not found")
                if not owner and row[2] != bot and row[3] != bot:
                    raise PermissionError("thread access denied")
                if row[6] == "closed":
                    raise ValueError("cannot rename closed thread")
                seq = self._next_seq(db, "thread")
                db.execute(
                    """UPDATE fish_threads65 SET title=?, updated_at=?, seq=?
                    WHERE workspace=? AND thread_id=?""",
                    (new_title, now_s, seq, ws, tid),
                )
                updated = db.execute(
                    "SELECT * FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, tid),
                ).fetchone()
                out = self._thread_row_to_dict(db, updated)
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise
        return out

    def set_main_thread(self, *, workspace, bot_id, thread_id=None, now=None,
                        is_owner=False):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        tid = _opt_str(thread_id, "thread_id")
        owner = _req_bool(is_owner, "is_owner")
        now_s = _ts(_utc_now(now))

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                if tid is None:
                    db.execute(
                        """UPDATE fish_threads65 SET is_main=0, updated_at=?
                        WHERE workspace=? AND bot_id=? AND is_main=1""",
                        (now_s, ws, bot),
                    )
                    db.execute("COMMIT")
                    return {"workspace": ws, "botId": bot, "mainThreadId": None}

                row = db.execute(
                    "SELECT * FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, tid),
                ).fetchone()
                if row is None:
                    raise ValueError("thread not found")
                if not owner and row[2] != bot:
                    raise PermissionError("cannot set another bot's thread as main")
                if row[6] == "closed":
                    raise ValueError("cannot set closed thread as main")
                target_bot = row[2] if owner else bot

                db.execute(
                    """UPDATE fish_threads65 SET is_main=0
                    WHERE workspace=? AND bot_id=? AND is_main=1 AND thread_id!=?""",
                    (ws, target_bot, tid),
                )
                seq = self._next_seq(db, "thread")
                db.execute(
                    """UPDATE fish_threads65 SET is_main=1, updated_at=?, seq=?
                    WHERE workspace=? AND thread_id=?""",
                    (now_s, seq, ws, tid),
                )
                updated = db.execute(
                    "SELECT * FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, tid),
                ).fetchone()
                t_dict = self._thread_row_to_dict(db, updated)
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise
        return {"workspace": ws, "botId": target_bot if tid is not None else bot,
                "mainThreadId": tid, "thread": t_dict}

    def post_to_thread(
        self,
        *,
        workspace,
        bot_id,
        thread_id,
        message,
        delivery_id=None,
        wake=False,
        sender_kind=BOT,
        sender_is_owner=False,
        now=None,
        reply_owner_id=None,
        reply_bot_id=None,
    ):
        """Post as ``bot_id``. ``sender_kind`` comes from the verified credential.

        A person (sender_kind="person", bot_id is the person id) may post to
        any open thread of the workspace when the host vouches that the person
        is the owner; any other person only to a person-owned thread they
        opened. Bots keep the Step 65 rule.
        """
        ws = _req_str(workspace, "workspace")
        kind = _sender(sender_kind, sender_is_owner)
        bot = sender_id(_req_str(bot_id, "bot_id")) if kind == PERSON else _req_str(bot_id, "bot_id")
        tid = _req_str(thread_id, "thread_id")
        msg = _req_str(message, "message")
        did = _opt_str(delivery_id, "delivery_id", max_len=100)
        wk = _req_bool(wake, "wake")
        reply_owner = None if reply_owner_id is None else sender_id(reply_owner_id)
        reply_bot = None if reply_bot_id is None else sender_id(reply_bot_id)
        now_s = _ts(_utc_now(now))

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                t_row = db.execute(
                    "SELECT * FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, tid),
                ).fetchone()
                if t_row is None:
                    if kind == PERSON and not sender_is_owner:
                        raise PermissionError("thread access denied")
                    raise ValueError("thread not found")
                if kind == BOT:
                    if t_row[2] != bot and t_row[3] != bot:
                        raise PermissionError("thread access denied")
                elif not sender_is_owner and not (t_row[4] == PERSON and t_row[3] == bot):
                    raise PermissionError("thread access denied")
                if t_row[6] == "closed":
                    raise ValueError("cannot post to closed thread")

                if did is not None:
                    existing = db.execute(
                        """SELECT """ + _TMSG_COLS + """ FROM fish_thread_messages65
                        WHERE workspace=? AND thread_id=? AND delivery_id=?""",
                        (ws, tid, did),
                    ).fetchone()
                    if existing is not None:
                        if (existing[4] != msg
                                or _row_sender(existing[9], existing[10], existing[3]) != (kind, bot)):
                            raise ValueError("delivery_id conflict with different message")
                        out = self._msg_row_to_dict(existing, deduped=True)
                        db.execute("COMMIT")
                        return out

                mid = "msg_" + uuid.uuid4().hex
                m_seq = self._next_seq(db, "thread_msg")
                t_seq = self._next_seq(db, "thread")
                db.execute(
                    """INSERT INTO fish_thread_messages65(
                        workspace, thread_id, message_id, sender_bot_id, message,
                        delivery_id, wake, created_at, seq, sender_kind, sender_id
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                    (ws, tid, mid, bot if kind == BOT else "", msg, did, int(wk), now_s,
                     m_seq, kind, bot),
                )
                if (reply_owner is not None and kind == PERSON and bot == reply_owner
                        and (reply_bot is None or t_row[2] == reply_bot)):
                    db.execute(
                        """INSERT INTO fish_thread_reply_queue133(
                            workspace, thread_id, trigger_message_id, owner_id, bot_id,
                            status, turn_id, created_at, updated_at
                        ) VALUES(?,?,?,?,?,'pending',NULL,?,?)
                        ON CONFLICT(workspace, thread_id, trigger_message_id) DO NOTHING""",
                        (ws, tid, mid, reply_owner, t_row[2], now_s, now_s),
                    )
                db.execute(
                    """UPDATE fish_threads65 SET updated_at=?, seq=?
                    WHERE workspace=? AND thread_id=?""",
                    (now_s, t_seq, ws, tid),
                )
                inserted = db.execute(
                    """SELECT """ + _TMSG_COLS + """ FROM fish_thread_messages65
                    WHERE workspace=? AND thread_id=? AND message_id=?""",
                    (ws, tid, mid),
                ).fetchone()
                out = self._msg_row_to_dict(inserted, deduped=False)
                db.execute("COMMIT")
                notify_wake()
            except BaseException:
                self._rollback_safe(db)
                raise
        return out

    def post_host_bridge_message(
        self,
        *,
        workspace,
        thread_id,
        sender_bot_id,
        message,
        delivery_id=None,
        metadata=None,
    ):
        """Trusted host only: append a bot-attributed cross-thread bridge result.

        The sender is the real result bot, never the source thread's bot or
        owner. No reply queue row is created, so this cannot auto-trigger a
        reply or self-loop. Source thread must be an open owner-opened thread.
        """
        ws = _req_str(workspace, "workspace")
        tid = _req_str(thread_id, "thread_id")
        bot = sender_id(_req_str(sender_bot_id, "sender_bot_id", max_len=100))
        msg = _req_str(message, "message", max_len=32000)
        did = _opt_str(delivery_id, "delivery_id", max_len=100)
        meta_json = None
        meta = None
        if metadata is not None:
            if type(metadata) is not dict:
                raise ValueError("invalid bridge metadata")
            allowed = {"dispatchId", "sourceThreadId", "workThreadId",
                       "fromBot", "deliveredBy", "status", "failureReason"}
            required = {"dispatchId", "sourceThreadId", "workThreadId",
                        "fromBot", "deliveredBy", "status"}
            if not required <= set(metadata) <= allowed:
                raise ValueError("invalid bridge metadata")
            clean_meta = {}
            for key in required | (set(metadata) & {"failureReason"}):
                value = metadata.get(key)
                if (type(value) is not str or not value or len(value) > 500
                        or "\x00" in value):
                    raise ValueError("invalid bridge metadata")
                clean_meta[key] = value
            meta = clean_meta
            meta_json = json.dumps(clean_meta, ensure_ascii=False,
                                   sort_keys=True, separators=(",", ":"))
            if len(meta_json) > 4096:
                raise ValueError("invalid bridge metadata")
        now_s = _ts(_utc_now(None))
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                t_row = db.execute(
                    "SELECT * FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, tid),
                ).fetchone()
                if t_row is None:
                    raise ValueError("source thread not found")
                if t_row[6] == "closed":
                    raise ValueError("source thread closed")
                if t_row[4] != PERSON:
                    raise ValueError("source thread unavailable")
                if bot == t_row[3]:
                    raise ValueError("invalid bridge sender")
                if did is not None:
                    existing = db.execute(
                        """SELECT """ + _TMSG_COLS + """ FROM fish_thread_messages65
                           WHERE workspace=? AND thread_id=? AND delivery_id=?""",
                        (ws, tid, did),
                    ).fetchone()
                    if existing is not None:
                        if (existing[4] != msg
                                or _row_sender(existing[9], existing[10],
                                               existing[3]) != (BOT, bot)):
                            raise ValueError(
                                "delivery_id conflict with different message")
                        out = self._msg_row_to_dict(existing, deduped=True)
                        existing_meta = db.execute(
                            "SELECT bridge_json FROM fish_thread_messages65 "
                            "WHERE workspace=? AND thread_id=? AND message_id=?",
                            (ws, tid, existing[2])).fetchone()[0]
                        if existing_meta is not None:
                            try:
                                parsed = json.loads(existing_meta)
                            except Exception:
                                parsed = None
                            if type(parsed) is not dict:
                                raise ValueError("invalid bridge metadata")
                            if meta is not None and parsed != meta:
                                raise ValueError(
                                    "delivery_id conflict with different message")
                            out["bridge"] = parsed
                        elif meta is not None:
                            out["bridge"] = meta
                        db.execute("COMMIT")
                        return out
                mid = "msg_" + uuid.uuid4().hex
                m_seq = self._next_seq(db, "thread_msg")
                t_seq = self._next_seq(db, "thread")
                db.execute(
                    """INSERT INTO fish_thread_messages65(
                        workspace, thread_id, message_id, sender_bot_id, message,
                        delivery_id, wake, created_at, seq, sender_kind, sender_id,
                        bridge_json
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (ws, tid, mid, bot, msg, did, 0, now_s, m_seq, BOT, bot,
                     meta_json),
                )
                db.execute(
                    """UPDATE fish_threads65 SET updated_at=?, seq=?
                       WHERE workspace=? AND thread_id=?""",
                    (now_s, t_seq, ws, tid),
                )
                inserted = db.execute(
                    """SELECT """ + _TMSG_COLS + """ FROM fish_thread_messages65
                       WHERE workspace=? AND thread_id=? AND message_id=?""",
                    (ws, tid, mid),
                ).fetchone()
                out = self._msg_row_to_dict(inserted, deduped=False)
                if meta is not None:
                    out["bridge"] = meta
                db.execute("COMMIT")
                notify_wake()
            except BaseException:
                self._rollback_safe(db)
                raise
        return out

    def post_host_attachment_message(
        self, *, workspace, thread_id, sender_bot_id, message,
        delivery_id=None, attachments=None,
    ):
        """Trusted host only: append a bot-authored attachment message to the
        bot's own open owner-opened private thread. No reply queue row is
        created. Attachment metadata contains no host paths and is deduped by
        delivery_id."""
        ws = _req_str(workspace, "workspace")
        tid = _req_str(thread_id, "thread_id")
        bot = sender_id(_req_str(sender_bot_id, "sender_bot_id", max_len=100))
        msg = _req_str(message, "message", max_len=32000)
        did = _opt_str(delivery_id, "delivery_id", max_len=100)
        if type(attachments) is not list or not 1 <= len(attachments) <= 8:
            raise ValueError("invalid attachment metadata")
        required = {"id", "name", "size", "sha256", "kind", "mime", "label"}
        clean = []
        for item in attachments:
            if type(item) is not dict or set(item) != required:
                raise ValueError("invalid attachment metadata")
            aid = _req_str(item.get("id"), "attachment id", max_len=64)
            name = _req_str(item.get("name"), "attachment name", max_len=180)
            if any(ord(ch) < 32 for ch in name):
                raise ValueError("invalid attachment metadata")
            size = item.get("size")
            if (type(size) is not int or isinstance(size, bool)
                    or not 0 <= size <= 100 * 1024 * 1024):
                raise ValueError("invalid attachment metadata")
            sha = item.get("sha256")
            if (type(sha) is not str or len(sha) != 64
                    or any(ch not in "0123456789abcdef" for ch in sha)):
                raise ValueError("invalid attachment metadata")
            entry = {"id": aid, "name": name, "size": size, "sha256": sha}
            for key, limit in (("kind", 32), ("mime", 128), ("label", 100)):
                value = _req_str(item.get(key), "attachment " + key,
                                 max_len=limit)
                if any(ord(ch) < 32 for ch in value):
                    raise ValueError("invalid attachment metadata")
                entry[key] = value
            clean.append(entry)
        meta_json = json.dumps(clean, ensure_ascii=False, sort_keys=True,
                               separators=(",", ":"))
        if len(meta_json) > 16000:
            raise ValueError("invalid attachment metadata")
        now_s = _ts(_utc_now(None))
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                t_row = db.execute(
                    "SELECT * FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, tid)).fetchone()
                if t_row is None:
                    raise ValueError("thread not found")
                if t_row[6] == "closed":
                    raise ValueError("cannot post to closed thread")
                if t_row[2] != bot or t_row[4] != PERSON:
                    raise PermissionError("thread access denied")
                if did is not None:
                    existing = db.execute(
                        """SELECT """ + _TMSG_COLS + """, attachments_json
                           FROM fish_thread_messages65
                           WHERE workspace=? AND thread_id=? AND delivery_id=?""",
                        (ws, tid, did)).fetchone()
                    if existing is not None:
                        if (existing[4] != msg
                                or _row_sender(existing[9], existing[10],
                                               existing[3]) != (BOT, bot)
                                or not _same_attachments144(existing[11], clean)):
                            raise ValueError(
                                "delivery_id conflict with different message")
                        out = self._msg_row_to_dict(existing[:11], deduped=True)
                        out["attachments"] = clean
                        db.execute("COMMIT")
                        return out
                mid = "msg_" + uuid.uuid4().hex
                m_seq = self._next_seq(db, "thread_msg")
                t_seq = self._next_seq(db, "thread")
                db.execute(
                    """INSERT INTO fish_thread_messages65(
                        workspace, thread_id, message_id, sender_bot_id, message,
                        delivery_id, wake, created_at, seq, sender_kind, sender_id,
                        attachments_json
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (ws, tid, mid, bot, msg, did, 0, now_s, m_seq, BOT, bot,
                     meta_json))
                db.execute(
                    """UPDATE fish_threads65 SET updated_at=?, seq=?
                       WHERE workspace=? AND thread_id=?""",
                    (now_s, t_seq, ws, tid))
                inserted = db.execute(
                    """SELECT """ + _TMSG_COLS + """ FROM fish_thread_messages65
                       WHERE workspace=? AND thread_id=? AND message_id=?""",
                    (ws, tid, mid)).fetchone()
                out = self._msg_row_to_dict(inserted, deduped=False)
                out["attachments"] = clean
                db.execute("COMMIT")
                notify_wake()
            except BaseException:
                self._rollback_safe(db)
                raise
        return out

    def get_thread_message_by_delivery(self, *, workspace, thread_id,
                                       delivery_id):
        """Trusted host readback for bridge delivery verification."""
        ws = _req_str(workspace, "workspace")
        tid = _req_str(thread_id, "thread_id")
        did = _req_str(delivery_id, "delivery_id", max_len=100)
        with closing(self._connect()) as db:
            row = db.execute(
                """SELECT """ + _TMSG_COLS + """, bridge_json, attachments_json
                   FROM fish_thread_messages65
                   WHERE workspace=? AND thread_id=? AND delivery_id=?""",
                (ws, tid, did)).fetchone()
        if row is None:
            return None
        out = self._msg_row_to_dict(row[:11])
        if row[11]:
            try:
                meta = json.loads(row[11])
            except Exception:
                meta = None
            if type(meta) is dict:
                out["bridge"] = meta
        attachments = _parse_attachments144(row[12] if len(row) > 12 else None)
        if attachments is not None:
            out["attachments"] = attachments
        return out

    def get_thread_messages(self, *, workspace, bot_id, thread_id):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        tid = _req_str(thread_id, "thread_id")
        with closing(self._connect()) as db:
            t_row = db.execute(
                "SELECT bot_id, opened_by FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                (ws, tid),
            ).fetchone()
            if t_row is None:
                raise ValueError("thread not found")
            if t_row[0] != bot and t_row[1] != bot:
                raise PermissionError("thread access denied")
            rows = db.execute(
                """SELECT """ + _TMSG_COLS + """, bridge_json, attachments_json
                   FROM fish_thread_messages65
                   WHERE workspace=? AND thread_id=? ORDER BY seq ASC""",
                (ws, tid),
            ).fetchall()
        out = []
        for row in rows:
            item = self._msg_row_to_dict(row[:11])
            if row[11]:
                try:
                    meta = json.loads(row[11])
                except Exception:
                    meta = None
                if type(meta) is dict:
                    item["bridge"] = meta
            attachments = _parse_attachments144(
                row[12] if len(row) > 12 else None)
            if attachments is not None:
                item["attachments"] = attachments
            out.append(item)
        return out

    # --- Chat folders (per workspace + bot_id) ---

    def list_folders(self, *, workspace, bot_id):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        with closing(self._connect()) as db:
            rows = db.execute(
                """SELECT name, emoji, created_at FROM fish_folders65
                WHERE workspace=? AND bot_id=? ORDER BY created_at ASC, seq ASC, name ASC""",
                (ws, bot),
            ).fetchall()
            out = []
            for name, emoji, created_at in rows:
                cnt = db.execute(
                    """SELECT COUNT(*) FROM fish_threads65
                    WHERE workspace=? AND bot_id=? AND folder=?""",
                    (ws, bot, name),
                ).fetchone()[0]
                out.append({
                    "workspace": ws,
                    "botId": bot,
                    "name": name,
                    "emoji": emoji,
                    "threadCount": cnt,
                    "createdAt": created_at,
                })
        return out

    def create_folder(self, *, workspace, bot_id, name, emoji=None, now=None):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        fname = _req_str(name, "name", max_len=60)
        femoji = _opt_str(emoji, "emoji", max_len=16)
        now_s = _ts(_utc_now(now))

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                existing = db.execute(
                    "SELECT 1 FROM fish_folders65 WHERE workspace=? AND bot_id=? AND name=?",
                    (ws, bot, fname),
                ).fetchone()
                if existing is not None:
                    raise ValueError("folder already exists")
                seq = self._next_seq(db, "folder")
                db.execute(
                    """INSERT INTO fish_folders65(workspace, bot_id, name, emoji, created_at, seq)
                    VALUES(?,?,?,?,?,?)""",
                    (ws, bot, fname, femoji, now_s, seq),
                )
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise
        return {
            "workspace": ws,
            "botId": bot,
            "name": fname,
            "emoji": femoji,
            "threadCount": 0,
            "createdAt": now_s,
        }

    def move_thread_folder(self, *, workspace, bot_id, thread_id, folder=None,
                           now=None, is_owner=False):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        tid = _req_str(thread_id, "thread_id")
        raw_folder = _opt_str(folder, "folder", max_len=60, allow_empty=True)
        target_folder = (raw_folder.strip() or None) if raw_folder is not None else None
        owner = _req_bool(is_owner, "is_owner")
        now_s = _ts(_utc_now(now))

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                row = db.execute(
                    "SELECT * FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, tid),
                ).fetchone()
                if row is None:
                    raise ValueError("thread not found")
                if not owner and row[2] != bot:
                    raise PermissionError("thread access denied")
                folder_bot = row[2] if owner else bot
                if target_folder is not None:
                    f_row = db.execute(
                        "SELECT 1 FROM fish_folders65 WHERE workspace=? AND bot_id=? AND name=?",
                        (ws, folder_bot, target_folder),
                    ).fetchone()
                    if f_row is None:
                        raise ValueError("folder not found")
                seq = self._next_seq(db, "thread")
                db.execute(
                    """UPDATE fish_threads65 SET folder=?, updated_at=?, seq=?
                    WHERE workspace=? AND thread_id=?""",
                    (target_folder, now_s, seq, ws, tid),
                )
                updated = db.execute(
                    "SELECT * FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, tid),
                ).fetchone()
                out = self._thread_row_to_dict(db, updated)
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise
        return out

    # --- Shared rooms ---

    def list_room_targets(self, *, workspace, bot_id):
        ws = _req_str(workspace, "workspace")
        _req_str(bot_id, "bot_id")
        with closing(self._connect()) as db:
            rows = db.execute(
                """SELECT workspace, bot_id, name, title, is_chief, created_at, updated_at
                FROM fish_members65 WHERE workspace=? ORDER BY created_at ASC, seq ASC, bot_id ASC""",
                (ws,),
            ).fetchall()
        return [
            {
                "workspace": r[0],
                "botId": r[1],
                "name": r[2],
                "title": r[3],
                "isChief": bool(r[4]),
                "createdAt": r[5],
                "updatedAt": r[6],
            }
            for r in rows
        ]

    def list_rooms(self, *, workspace, bot_id, is_chief=False):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        chief = _req_bool(is_chief, "is_chief")
        with closing(self._connect()) as db:
            if chief:
                rows = db.execute(
                    "SELECT * FROM fish_rooms65 WHERE workspace=? ORDER BY updated_at DESC, seq DESC",
                    (ws,),
                ).fetchall()
            else:
                rows = db.execute(
                    """SELECT r.* FROM fish_rooms65 r
                    INNER JOIN fish_room_members65 m
                        ON m.workspace = r.workspace AND m.room_id = r.room_id
                    WHERE r.workspace=? AND m.bot_id=?
                    ORDER BY r.updated_at DESC, r.seq DESC""",
                    (ws, bot),
                ).fetchall()
            out = [self._room_row_to_dict(db, r) for r in rows]
        return out

    def post_to_room(
        self,
        *,
        workspace,
        bot_id,
        room_id,
        message,
        mention_ids=None,
        attach_voice_note=False,
        sender_kind=BOT,
        sender_is_owner=False,
        delivery_id=None,
        now=None,
    ):
        """Post as ``bot_id``; a person needs the host's owner vouch for rooms."""
        ws = _req_str(workspace, "workspace")
        kind = _sender(sender_kind, sender_is_owner)
        bot = sender_id(_req_str(bot_id, "bot_id")) if kind == PERSON else _req_str(bot_id, "bot_id")
        rid = _req_str(room_id, "room_id")
        msg = _req_str(message, "message")
        mentions = _opt_id_list(mention_ids, "mention_ids")
        if mentions is None:
            mentions = []
        voice = _req_bool(attach_voice_note, "attach_voice_note")
        did = _opt_str(delivery_id, "delivery_id", max_len=100)
        now_s = _ts(_utc_now(now))

        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                if kind == PERSON and not sender_is_owner:
                    # Guests get the same denial for missing, archived and
                    # existing private rooms.
                    raise PermissionError("caller is not a member of this room")
                room_row = db.execute(
                    "SELECT * FROM fish_rooms65 WHERE workspace=? AND room_id=?",
                    (ws, rid),
                ).fetchone()
                if room_row is None:
                    raise ValueError("room not found")
                if bool(room_row[9]):
                    raise ValueError("room archived")
                room_members = {
                    r[0] for r in db.execute(
                        "SELECT bot_id FROM fish_room_members65 WHERE workspace=? AND room_id=?",
                        (ws, rid),
                    ).fetchall()
                }
                if kind == BOT and bot not in room_members:
                    raise PermissionError("caller is not a member of this room")
                ws_members = {
                    r[0] for r in db.execute(
                        "SELECT bot_id FROM fish_members65 WHERE workspace=?",
                        (ws,),
                    ).fetchall()
                }
                for mid_target in mentions:
                    if mid_target not in ws_members or mid_target not in room_members:
                        raise PermissionError("cannot mention non-member or cross-workspace bot")

                cur_tid = room_row[4]
                if did is not None:
                    existing = db.execute(
                        """SELECT """ + _RMSG_COLS + """ FROM fish_room_messages65
                           WHERE workspace=? AND room_id=? AND delivery_id=?""",
                        (ws, rid, did),
                    ).fetchone()
                    if existing is not None:
                        out = self._room_msg_row_to_dict(existing)
                        out["deduped"] = True
                        db.execute("COMMIT")
                        return out
                msg_id = "rmsg_" + uuid.uuid4().hex
                m_seq = self._next_seq(db, "room_msg")
                r_seq = self._next_seq(db, "room")
                db.execute(
                    """INSERT INTO fish_room_messages65(
                        workspace, room_id, room_thread_id, message_id, sender_bot_id,
                        message, mention_ids_json, attach_voice_note, woke_targets_json,
                        created_at, seq, sender_kind, sender_id, delivery_id
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        ws, rid, cur_tid, msg_id, bot if kind == BOT else "", msg,
                        json.dumps(mentions, ensure_ascii=False),
                        int(voice),
                        "[]",
                        now_s, m_seq, kind, bot, did,
                    ),
                )
                db.execute(
                    "UPDATE fish_rooms65 SET updated_at=?, seq=? WHERE workspace=? AND room_id=?",
                    (now_s, r_seq, ws, rid),
                )
                inserted = db.execute(
                    """SELECT """ + _RMSG_COLS + """ FROM fish_room_messages65
                    WHERE workspace=? AND room_id=? AND message_id=?""",
                    (ws, rid, msg_id),
                ).fetchone()
                out = self._room_msg_row_to_dict(inserted)
                if did is not None:
                    out["deliveryId"] = did
                db.execute("COMMIT")
                notify_wake()
            except BaseException:
                self._rollback_safe(db)
                raise
        return out

    def get_room_messages(self, *, workspace, bot_id, room_id, room_thread_id=None, is_chief=False):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        rid = _req_str(room_id, "room_id")
        chief = _req_bool(is_chief, "is_chief")
        rtid = _opt_str(room_thread_id, "room_thread_id")
        with closing(self._connect()) as db:
            room_row = db.execute(
                "SELECT current_thread_id FROM fish_rooms65 WHERE workspace=? AND room_id=?",
                (ws, rid),
            ).fetchone()
            if room_row is None:
                raise ValueError("room not found")
            if not chief:
                is_mem = db.execute(
                    "SELECT 1 FROM fish_room_members65 WHERE workspace=? AND room_id=? AND bot_id=?",
                    (ws, rid, bot),
                ).fetchone()
                if is_mem is None:
                    raise PermissionError("caller is not a member of this room")
            target_tid = rtid if rtid is not None else room_row[0]
            rows = db.execute(
                """SELECT """ + _RMSG_COLS + """ FROM fish_room_messages65
                WHERE workspace=? AND room_id=? AND room_thread_id=?
                ORDER BY seq ASC""",
                (ws, rid, target_tid),
            ).fetchall()
        return [self._room_msg_row_to_dict(r) for r in rows]

    def _verify_workspace_members(self, db, ws, member_ids):
        if not member_ids:
            return
        ws_members = {
            r[0] for r in db.execute(
                "SELECT bot_id FROM fish_members65 WHERE workspace=?",
                (ws,),
            ).fetchall()
        }
        missing = [m for m in member_ids if m not in ws_members]
        if missing:
            raise ValueError("members not registered in workspace: " + ", ".join(missing))

    def manage_room(
        self,
        *,
        workspace,
        bot_id,
        action,
        room_id=None,
        name=None,
        member_bot_ids=None,
        bulletin=None,
        is_chief=None,
        is_owner=False,
        now=None,
    ):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        owner = _req_bool(is_owner, "is_owner")
        if is_chief is not None:
            if not _req_bool(is_chief, "is_chief") and not owner:
                raise PermissionError("manage_room requires chief permission")
        if type(action) is not str or action not in _ROOM_ACTIONS:
            raise ValueError("action")
        now_s = _ts(_utc_now(now))

        if action == "create":
            r_name = _req_str(name, "name", max_len=100)
            members = _opt_id_list(member_bot_ids, "member_bot_ids")
            if members is None:
                members = []
            r_bulletin = _opt_str(bulletin, "bulletin", allow_empty=True)
            if r_bulletin is None:
                r_bulletin = ""
            rid = "room_" + uuid.uuid4().hex
            cur_tid = "rthr_" + uuid.uuid4().hex
            with closing(self._connect()) as db:
                self._begin_immediate(db)
                try:
                    self._verify_workspace_members(db, ws, members)
                    r_seq = self._next_seq(db, "room")
                    db.execute(
                        """INSERT INTO fish_rooms65(
                            workspace, room_id, name, bulletin, current_thread_id,
                            created_by, created_at, updated_at, seq
                        ) VALUES(?,?,?,?,?,?,?,?,?)""",
                        (ws, rid, r_name, r_bulletin, cur_tid, bot, now_s, now_s, r_seq),
                    )
                    for pos, mb in enumerate(members):
                        db.execute(
                            """INSERT INTO fish_room_members65(workspace, room_id, bot_id, position, added_at)
                            VALUES(?,?,?,?,?)""",
                            (ws, rid, mb, pos, now_s),
                        )
                    room_row = db.execute(
                        "SELECT * FROM fish_rooms65 WHERE workspace=? AND room_id=?",
                        (ws, rid),
                    ).fetchone()
                    out = self._room_row_to_dict(db, room_row)
                    db.execute("COMMIT")
                except BaseException:
                    self._rollback_safe(db)
                    raise
            return out

        rid = _req_str(room_id, "room_id")
        with closing(self._connect()) as db:
            self._begin_immediate(db)
            try:
                room_row = db.execute(
                    "SELECT * FROM fish_rooms65 WHERE workspace=? AND room_id=?",
                    (ws, rid),
                ).fetchone()
                if room_row is None:
                    raise ValueError("room not found")
                if bool(room_row[9]) and action != "archive":
                    raise ValueError("room archived")
                prev_tid = None

                if action == "add_members":
                    members = _opt_id_list(member_bot_ids, "member_bot_ids")
                    if not members:
                        raise ValueError("member_bot_ids")
                    self._verify_workspace_members(db, ws, members)
                    max_pos = db.execute(
                        "SELECT COALESCE(MAX(position), -1) FROM fish_room_members65 WHERE workspace=? AND room_id=?",
                        (ws, rid),
                    ).fetchone()[0]
                    for mb in members:
                        exists = db.execute(
                            "SELECT 1 FROM fish_room_members65 WHERE workspace=? AND room_id=? AND bot_id=?",
                            (ws, rid, mb),
                        ).fetchone()
                        if exists is None:
                            max_pos += 1
                            db.execute(
                                """INSERT INTO fish_room_members65(workspace, room_id, bot_id, position, added_at)
                                VALUES(?,?,?,?,?)""",
                                (ws, rid, mb, max_pos, now_s),
                            )
                elif action == "remove_members":
                    members = _opt_id_list(member_bot_ids, "member_bot_ids")
                    if not members:
                        raise ValueError("member_bot_ids")
                    for mb in members:
                        db.execute(
                            "DELETE FROM fish_room_members65 WHERE workspace=? AND room_id=? AND bot_id=?",
                            (ws, rid, mb),
                        )
                elif action == "set_members":
                    if member_bot_ids is None:
                        raise ValueError("member_bot_ids")
                    members = _opt_id_list(member_bot_ids, "member_bot_ids")
                    self._verify_workspace_members(db, ws, members)
                    db.execute(
                        "DELETE FROM fish_room_members65 WHERE workspace=? AND room_id=?",
                        (ws, rid),
                    )
                    for pos, mb in enumerate(members):
                        db.execute(
                            """INSERT INTO fish_room_members65(workspace, room_id, bot_id, position, added_at)
                            VALUES(?,?,?,?,?)""",
                            (ws, rid, mb, pos, now_s),
                        )
                elif action == "rename":
                    new_name = _req_str(name, "name", max_len=100)
                    db.execute(
                        "UPDATE fish_rooms65 SET name=? WHERE workspace=? AND room_id=?",
                        (new_name, ws, rid),
                    )
                elif action == "set_bulletin":
                    if bulletin is None:
                        raise ValueError("bulletin")
                    new_bulletin = _opt_str(bulletin, "bulletin", allow_empty=True)
                    db.execute(
                        "UPDATE fish_rooms65 SET bulletin=? WHERE workspace=? AND room_id=?",
                        (new_bulletin, ws, rid),
                    )
                elif action == "new_thread":
                    prev_tid = room_row[4]
                    new_tid = "rthr_" + uuid.uuid4().hex
                    db.execute(
                        "UPDATE fish_rooms65 SET current_thread_id=? WHERE workspace=? AND room_id=?",
                        (new_tid, ws, rid),
                    )
                elif action == "archive":
                    db.execute(
                        "UPDATE fish_rooms65 SET archived=1 WHERE workspace=? AND room_id=?",
                        (ws, rid),
                    )

                r_seq = self._next_seq(db, "room")
                db.execute(
                    "UPDATE fish_rooms65 SET updated_at=?, seq=? WHERE workspace=? AND room_id=?",
                    (now_s, r_seq, ws, rid),
                )
                updated = db.execute(
                    "SELECT * FROM fish_rooms65 WHERE workspace=? AND room_id=?",
                    (ws, rid),
                ).fetchone()
                out = self._room_row_to_dict(db, updated, previous_thread_id=prev_tid)
                db.execute("COMMIT")
            except BaseException:
                self._rollback_safe(db)
                raise
        return out
