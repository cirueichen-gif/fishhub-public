"""Owner person reads the workspace lists and opens conversations (Step 131, G2).

The owner's person credential (Step 125/130) may read every room and thread
of the workspace, the host state, and open a new thread with a member bot.
The first message of such a thread is stored as the owner's own message.

This is the default for #41 Home. The other option (the Home server keeps a
read-only bot credential and reads the lists as that bot) stays possible:
EventApi93/SessionDaemon112 take ``owner_reads=False``, and then a person is
back on the message routes only, as in Step 125.
"""
from contextlib import closing
import sqlite3

from identity125 import PERSON, sender_id
from listapi120 import _TABLES, _read_only, _room_item, _thread_row_item
from messagewrite102 import _prepared, _text
from threadcreate105 import _verify_refs, created_thread_result
from threads65 import ThreadRoomStore
from usage_host82 import _identity


def _owner(workspace, person_id):
    try:
        ws = _identity(workspace)
        who = sender_id(person_id)
    except Exception:
        raise ValueError("invalid message") from None
    return ws, who


def owner_threads_page(*, path, workspace, person_id, page=1, page_size=50):
    if type(page) is not int or page < 1:
        raise ValueError("invalid query")
    if type(page_size) is not int or not 1 <= page_size <= 100:
        raise ValueError("invalid query")
    path = _prepared(path, _TABLES)
    ws, who = _owner(workspace, person_id)
    offset = (page - 1) * page_size
    try:
        with closing(_read_only(path)) as db:
            total = db.execute(
                "SELECT COUNT(*) FROM fish_threads65 WHERE workspace=?",
                (ws,)).fetchone()[0]
            rows = db.execute(
                """SELECT * FROM fish_threads65 WHERE workspace=?
                ORDER BY updated_at DESC, seq DESC LIMIT ? OFFSET ?""",
                (ws, page_size, offset)).fetchall()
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
        "personId": _text(who, 128),
        "page": page,
        "pageSize": page_size,
        "total": total,
        "hasMore": (offset + len(items)) < total,
        "threads": items,
    }


def owner_rooms_page(*, path, workspace, person_id):
    path = _prepared(path, _TABLES)
    ws, who = _owner(workspace, person_id)
    try:
        with closing(_read_only(path)) as db:
            rows = db.execute(
                """SELECT * FROM fish_rooms65 WHERE workspace=?
                ORDER BY updated_at DESC, seq DESC""", (ws,)).fetchall()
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
        "personId": _text(who, 128),
        "total": len(rooms),
        "truncated": len(rooms) > 100,
        "rooms": rooms[:100],
    }


def owner_create_thread(*, path, workspace, person_id, bot_id, title, message,
                        folder=None, helper=False, report_back=False,
                        parent_thread=None, now=None, reply_owner_id=None,
                        reply_bot_id=None):
    """Open a thread with member bot ``bot_id``; the owner writes its first message."""
    path = _prepared(path, ("fish_members65", "fish_folders65",
                            "fish_threads65", "fish_thread_messages65",
                            "fish_seq65"))
    _, who = _owner(workspace, person_id)
    if type(bot_id) is not str:
        raise ValueError("invalid message")
    _verify_refs(path, workspace, bot_id, parent_thread)
    try:
        out = ThreadRoomStore(path).start_thread(
            workspace=workspace, bot_id=bot_id, title=title, message=message,
            folder=folder, helper=helper, report_back=report_back,
            parent_thread=parent_thread, owner_kind=PERSON, opened_by=who,
            opener_kind=PERSON, now=now, reply_owner_id=reply_owner_id,
            reply_bot_id=reply_bot_id)
    except PermissionError:
        raise PermissionError("forbidden") from None
    except ValueError as exc:
        if str(exc) == "folder not found":
            raise ValueError("folder not found") from None
        raise ValueError("invalid message") from None
    except sqlite3.Error:
        raise ValueError("store unreadable") from None
    return created_thread_result(out)
