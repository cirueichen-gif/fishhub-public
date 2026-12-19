"""Read-only cursor pagination for room and thread messages (Step 97).

Long conversations are fetched by monotonic message seq (seq > after, ascending
order) with bounded pages, redacted text, optional member names and explicit
hasMore/nextCursor. No writes and no database creation; missing stores or
schemas are refused with fixed ValueError messages.

Pass the verified principal for delegated reads. A missing principal is
reserved for trusted host reads.
"""
from contextlib import closing
import json
import sqlite3

from identity125 import BOT, PERSON, message_columns, sender_fields
from live_model74 import _safe_redact
from messagewrite102 import MAX_MESSAGE_CHARS
from usage_host82 import _identity
from usage_ledger63 import _db_path

MAX_LIMIT = 200


def _text(value, limit=500):
    if type(value) is not str:
        return ""
    text = _safe_redact(value)
    if any(ord(ch) < 32 for ch in text):
        text = "".join(ch if ord(ch) >= 32 else " " for ch in text)
    return text[:limit]


def _message_text(value, limit=MAX_MESSAGE_CHARS):
    if type(value) is not str:
        return ""
    text = _safe_redact(value)
    if any(ord(ch) < 32 and ch not in "\n\r\t" for ch in text):
        text = "".join(ch if (ord(ch) >= 32 or ch in "\n\r\t") else " " for ch in text)
    return text[:limit]


def _tables(db):
    return {row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}


def _open(path):
    path = _db_path(path)
    if not path.is_file():
        raise ValueError("store missing")
    try:
        return path, sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
    except sqlite3.Error:
        raise ValueError("store unreadable") from None


def _check(*, workspace, target, after, limit):
    ws = _identity(workspace)
    target = _identity(target)
    if type(after) is not int or after < 0:
        raise ValueError("invalid cursor")
    if type(limit) is not int or not 1 <= limit <= MAX_LIMIT:
        raise ValueError("invalid limit")
    return ws, target


def _names(db, tables, ws):
    names = {}
    if "fish_members65" in tables:
        for bot_id, name in db.execute(
                "SELECT bot_id,name FROM fish_members65 WHERE workspace=?",
                (ws,)).fetchall():
            names[bot_id] = _text(name, 120)
    return names


def _mentions(raw):
    try:
        values = json.loads(raw or "[]")
    except ValueError:
        return []
    if type(values) is not list:
        return []
    return [_text(item, 100) for item in values[:50] if type(item) is str]


def room_messages_page(*, path, workspace, room_id, after=0, limit=50, principal=None):
    ws, rid = _check(workspace=workspace, target=room_id, after=after, limit=limit)
    path, db = _open(path)
    try:
        with closing(db):
            db.execute("BEGIN")
            tables = _tables(db)
            if not {"fish_rooms65", "fish_room_messages65"}.issubset(tables):
                raise ValueError("schema incomplete")
            if (principal is not None and principal.kind == PERSON
                    and not principal.is_owner):
                # A guest must not learn whether a room exists: deny before
                # looking up the room row, so missing and private rooms match.
                raise PermissionError("room access denied")
            if db.execute("SELECT 1 FROM fish_rooms65 WHERE workspace=? AND room_id=?",
                          (ws, rid)).fetchone() is None:
                raise ValueError("room not found")
            if principal is not None and principal.kind == BOT:
                member = "fish_room_members65" in tables and db.execute(
                    """SELECT 1 FROM fish_room_members65
                       WHERE workspace=? AND room_id=? AND bot_id=?""",
                    (ws, rid, principal.id)).fetchone()
                chief = "fish_members65" in tables and db.execute(
                    """SELECT 1 FROM fish_members65
                       WHERE workspace=? AND bot_id=? AND is_chief=1""",
                    (ws, principal.id)).fetchone()
                allowed = member or chief
                if not allowed:
                    raise PermissionError("room access denied")
            names = _names(db, tables, ws)
            total = db.execute("""SELECT COUNT(*) FROM fish_room_messages65
                WHERE workspace=? AND room_id=?""", (ws, rid)).fetchone()[0]
            kind_col, id_col = message_columns(db, "fish_room_messages65")
            rows = db.execute("""SELECT message_id,room_thread_id,""" + id_col + """,
                message,mention_ids_json,attach_voice_note,created_at,seq,""" + kind_col + """
                FROM fish_room_messages65 WHERE workspace=? AND room_id=? AND seq>?
                ORDER BY seq ASC LIMIT ?""",
                (ws, rid, after, limit + 1)).fetchall()
    except sqlite3.Error:
        raise ValueError("store unreadable") from None
    has_more = len(rows) > limit
    messages = [{
        "messageId": _text(row[0], 100),
        "roomThreadId": _text(row[1], 100),
        **sender_fields(row[8], row[2], names=names, text=_text),
        "message": _message_text(row[3]),
        "mentionIds": _mentions(row[4]),
        "attachVoiceNote": bool(row[5]) if row[5] in (0, 1) else None,
        "createdAt": _text(row[6], 64),
        "seq": row[7] if type(row[7]) is int else None,
    } for row in rows[:limit]]
    return {
        "apiVersion": 1,
        "workspace": ws,
        "roomId": rid,
        "after": after,
        "limit": limit,
        "total": total,
        "hasMore": has_more,
        "nextCursor": messages[-1]["seq"] if messages and messages[-1]["seq"] is not None else after,
        "messages": messages,
    }


def thread_messages_page(*, path, workspace, thread_id, after=0, limit=50, principal=None):
    ws, tid = _check(workspace=workspace, target=thread_id, after=after, limit=limit)
    path, db = _open(path)
    try:
        with closing(db):
            db.execute("BEGIN")
            tables = _tables(db)
            if not {"fish_threads65", "fish_thread_messages65"}.issubset(tables):
                raise ValueError("schema incomplete")
            thread = db.execute(
                """SELECT bot_id, opened_by, owner_kind FROM fish_threads65
                   WHERE workspace=? AND thread_id=?""", (ws, tid)).fetchone()
            if thread is None:
                if (principal is not None and principal.kind == PERSON
                        and not principal.is_owner):
                    raise PermissionError("thread access denied")
                raise ValueError("thread not found")
            if principal is not None:
                bot_id, opener, owner_kind = thread
                is_opener = owner_kind == principal.kind and opener == principal.id
                if principal.kind == PERSON:
                    allowed = principal.is_owner or is_opener
                else:
                    allowed = bot_id == principal.id or is_opener
                if not allowed:
                    raise PermissionError("thread access denied")
            names = _names(db, tables, ws)
            total = db.execute("""SELECT COUNT(*) FROM fish_thread_messages65
                WHERE workspace=? AND thread_id=?""", (ws, tid)).fetchone()[0]
            kind_col, id_col = message_columns(db, "fish_thread_messages65")
            msg_cols = {r[1] for r in db.execute(
                "PRAGMA table_info(fish_thread_messages65)").fetchall()}
            bridge_col = "bridge_json" if "bridge_json" in msg_cols else "NULL"
            att_col = ("attachments_json"
                       if "attachments_json" in msg_cols else "NULL")
            rows = db.execute("""SELECT message_id,""" + id_col + """,message,wake,
                created_at,seq,""" + kind_col + """,""" + bridge_col + """,""" + att_col + """
                FROM fish_thread_messages65
                WHERE workspace=? AND thread_id=? AND seq>?
                ORDER BY seq ASC LIMIT ?""",
                (ws, tid, after, limit + 1)).fetchall()
    except sqlite3.Error:
        raise ValueError("store unreadable") from None
    has_more = len(rows) > limit
    messages = []
    for row in rows[:limit]:
        item = {
            "messageId": _text(row[0], 100),
            **sender_fields(row[6], row[1], names=names, text=_text),
            "message": _message_text(row[2]),
            "wake": bool(row[3]) if row[3] in (0, 1) else None,
            "createdAt": _text(row[4], 64),
            "seq": row[5] if type(row[5]) is int else None,
        }
        if len(row) > 7 and type(row[7]) is str and row[7]:
            try:
                meta = json.loads(row[7])
            except Exception:
                meta = None
            if type(meta) is dict:
                item["bridge"] = meta
                for key in ("dispatchId", "sourceThreadId", "workThreadId",
                            "fromBot", "deliveredBy"):
                    if type(meta.get(key)) is str:
                        item[key] = meta[key]
                if type(meta.get("status")) is str:
                    item["bridgeStatus"] = meta["status"]
                if type(meta.get("failureReason")) is str:
                    item["bridgeFailureReason"] = meta["failureReason"]
        if len(row) > 8 and type(row[8]) is str and row[8]:
            try:
                att = json.loads(row[8])
            except Exception:
                att = None
            if type(att) is list:
                clean = []
                required = {"id", "name", "size", "sha256", "kind", "mime", "label"}
                for entry in att:
                    if type(entry) is not dict or set(entry) != required:
                        clean = None
                        break
                    clean.append({k: entry[k] for k in
                                  ("id", "name", "size", "sha256",
                                   "kind", "mime", "label")})
                if clean:
                    item["attachments"] = clean
        messages.append(item)
    return {
        "apiVersion": 1,
        "workspace": ws,
        "threadId": tid,
        "after": after,
        "limit": limit,
        "total": total,
        "hasMore": has_more,
        "nextCursor": messages[-1]["seq"] if messages and messages[-1]["seq"] is not None else after,
        "messages": messages,
    }
