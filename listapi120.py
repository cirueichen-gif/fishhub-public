"""Validated read-only listing wrappers around ThreadRoomStore schema (Step 120/121)."""
from contextlib import closing
import sqlite3

from messagewrite102 import _prepared, _text
from usage_host82 import _identity

_TABLES = ("fish_members65", "fish_folders65", "fish_threads65",
           "fish_thread_messages65", "fish_rooms65", "fish_room_members65",
           "fish_room_messages65", "fish_seq65")


def _read_only(path):
    return sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)


def _member_flags(path, workspace, bot_id):
    try:
        ws = _identity(workspace)
        bot = _identity(bot_id)
    except Exception:
        raise ValueError("invalid message") from None
    try:
        with closing(_read_only(path)) as db:
            row = db.execute(
                "SELECT is_chief FROM fish_members65 WHERE workspace=? AND bot_id=?",
                (ws, bot)).fetchone()
    except sqlite3.Error:
        raise ValueError("store unreadable") from None
    if row is None:
        raise PermissionError("forbidden")
    return bool(row[0])


def _thread_item(t):
    return {
        "threadId": _text(t.get("threadId"), 100),
        "workspace": _text(t.get("workspace"), 128),
        "botId": _text(t.get("botId"), 128),
        "openedBy": _text(t.get("openedBy"), 128),
        "ownerKind": _text(t.get("ownerKind"), 32),
        "title": _text(t.get("title"), 120),
        "status": _text(t.get("status"), 32),
        "archived": bool(t.get("archived")),
        "isMain": bool(t.get("isMain")),
        "folder": _text(t.get("folder"), 60) or None,
        "helper": bool(t.get("helper")),
        "reportBack": bool(t.get("reportBack")),
        "parentThread": _text(t.get("parentThread"), 100) or None,
        "messageCount": t.get("messageCount") if type(t.get("messageCount")) is int else 0,
        "createdAt": _text(t.get("createdAt"), 64),
        "updatedAt": _text(t.get("updatedAt"), 64),
    }


def _thread_row_item(row, count):
    (ws, tid, bot, opened_by, owner_kind, title, status, archived, is_main,
     folder, helper, report_back, parent_thread, _ms, created_at, updated_at,
     _seq) = row
    return _thread_item({
        "threadId": tid, "workspace": ws, "botId": bot, "openedBy": opened_by,
        "ownerKind": owner_kind, "title": title, "status": status,
        "archived": bool(archived), "isMain": bool(is_main), "folder": folder,
        "helper": bool(helper), "reportBack": bool(report_back),
        "parentThread": parent_thread, "messageCount": count,
        "createdAt": created_at, "updatedAt": updated_at,
    })


def _room_item(r):
    members = r.get("memberBotIds")
    if type(members) is not list:
        members = []
    return {
        "roomId": _text(r.get("roomId"), 100),
        "workspace": _text(r.get("workspace"), 128),
        "name": _text(r.get("name"), 120),
        "bulletin": _text(r.get("bulletin"), 500),
        "memberBotIds": [_text(x, 128) for x in members[:100] if type(x) is str],
        "currentThreadId": _text(r.get("currentThreadId"), 100),
        "createdBy": _text(r.get("createdBy"), 128),
        "archived": bool(r.get("archived")),
        "createdAt": _text(r.get("createdAt"), 64),
        "updatedAt": _text(r.get("updatedAt"), 64),
    }


def list_threads_page(*, path, workspace, bot_id, page=1, page_size=50):
    if type(page) is not int or page < 1:
        raise ValueError("invalid query")
    if type(page_size) is not int or not 1 <= page_size <= 100:
        raise ValueError("invalid query")
    path = _prepared(path, _TABLES)
    _member_flags(path, workspace, bot_id)
    ws = _identity(workspace)
    bot = _identity(bot_id)
    offset = (page - 1) * page_size
    try:
        with closing(_read_only(path)) as db:
            total = db.execute(
                """SELECT COUNT(*) FROM fish_threads65
                WHERE workspace=? AND (bot_id=? OR opened_by=?)""",
                (ws, bot, bot)).fetchone()[0]
            rows = db.execute(
                """SELECT * FROM fish_threads65
                WHERE workspace=? AND (bot_id=? OR opened_by=?)
                ORDER BY updated_at DESC, seq DESC LIMIT ? OFFSET ?""",
                (ws, bot, bot, page_size, offset)).fetchall()
            items = []
            for row in rows:
                count = db.execute(
                    """SELECT COUNT(*) FROM fish_thread_messages65
                    WHERE workspace=? AND thread_id=?""",
                    (ws, row[1])).fetchone()[0]
                items.append(_thread_row_item(row, count))
    except sqlite3.Error:
        raise ValueError("store unreadable") from None
    return {
        "apiVersion": 1,
        "workspace": _text(ws, 128),
        "botId": _text(bot, 128),
        "page": page,
        "pageSize": page_size,
        "total": total,
        "hasMore": (offset + len(items)) < total,
        "threads": items,
    }


def list_rooms_page(*, path, workspace, bot_id):
    path = _prepared(path, _TABLES)
    chief = _member_flags(path, workspace, bot_id)
    ws = _identity(workspace)
    bot = _identity(bot_id)
    try:
        with closing(_read_only(path)) as db:
            if chief:
                rows = db.execute(
                    """SELECT * FROM fish_rooms65 WHERE workspace=?
                    ORDER BY updated_at DESC, seq DESC""",
                    (ws,)).fetchall()
            else:
                rows = db.execute(
                    """SELECT r.* FROM fish_rooms65 r
                    INNER JOIN fish_room_members65 m
                        ON m.workspace = r.workspace AND m.room_id = r.room_id
                    WHERE r.workspace=? AND m.bot_id=?
                    ORDER BY r.updated_at DESC, r.seq DESC""",
                    (ws, bot)).fetchall()
            rooms = []
            for row in rows:
                (rws, rid, name, bulletin, cur_tid, created_by, created_at,
                 updated_at, _seq, archived) = row
                members = [r[0] for r in db.execute(
                    """SELECT bot_id FROM fish_room_members65
                    WHERE workspace=? AND room_id=? ORDER BY position ASC, bot_id ASC""",
                    (rws, rid)).fetchall()]
                rooms.append(_room_item({
                    "roomId": rid, "workspace": rws, "name": name,
                    "bulletin": bulletin, "memberBotIds": members,
                    "currentThreadId": cur_tid, "createdBy": created_by,
                    "archived": bool(archived), "createdAt": created_at,
                    "updatedAt": updated_at,
                }))
    except sqlite3.Error:
        raise ValueError("store unreadable") from None
    return {
        "apiVersion": 1,
        "workspace": _text(ws, 128),
        "botId": _text(bot, 128),
        "total": len(rooms),
        "truncated": len(rooms) > 100,
        "rooms": rooms[:100],
    }


def list_folders_page(*, path, workspace, bot_id):
    path = _prepared(path, _TABLES)
    _member_flags(path, workspace, bot_id)
    ws = _identity(workspace)
    bot = _identity(bot_id)
    try:
        with closing(_read_only(path)) as db:
            rows = db.execute(
                """SELECT name, emoji, created_at FROM fish_folders65
                WHERE workspace=? AND bot_id=?
                ORDER BY created_at ASC, seq ASC, name ASC""",
                (ws, bot)).fetchall()
            items = []
            for name, emoji, created_at in rows:
                count = db.execute(
                    """SELECT COUNT(*) FROM fish_threads65
                    WHERE workspace=? AND bot_id=? AND folder=?""",
                    (ws, bot, name)).fetchone()[0]
                items.append({
                    "name": _text(name, 60),
                    "emoji": _text(emoji, 16) or None,
                    "threadCount": count,
                    "createdAt": _text(created_at, 64),
                })
    except sqlite3.Error:
        raise ValueError("store unreadable") from None
    return {
        "apiVersion": 1,
        "workspace": _text(ws, 128),
        "botId": _text(bot, 128),
        "total": len(items),
        "folders": items,
    }
