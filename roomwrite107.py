"""Validated room creation wrapper with chief check (Step 107/161)."""
from contextlib import closing
import sqlite3

from messagewrite102 import _prepared, _text
from threads65 import ThreadRoomStore
from usage_host82 import _identity


def _require_chief(path, workspace, bot_id, is_owner=False):
    if type(is_owner) is not bool:
        raise ValueError("invalid message")
    try:
        ws = _identity(workspace)
        bot = _identity(bot_id)
    except Exception:
        raise ValueError("invalid message") from None
    if is_owner:
        return
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            row = db.execute(
                "SELECT is_chief FROM fish_members65 WHERE workspace=? AND bot_id=?",
                (ws, bot)).fetchone()
    except sqlite3.Error:
        raise ValueError("store unreadable") from None
    if row is None or row[0] != 1:
        raise PermissionError("forbidden")


def create_room(*, path, workspace, bot_id, name, member_bot_ids=None,
                bulletin=None, now=None, is_owner=False):
    if type(is_owner) is not bool:
        raise ValueError("invalid message")
    path = _prepared(path, ("fish_members65", "fish_rooms65",
                            "fish_room_members65", "fish_room_messages65",
                            "fish_seq65"))
    _require_chief(path, workspace, bot_id, is_owner=is_owner)
    try:
        store = ThreadRoomStore(path)
        out = store.manage_room(
            workspace=workspace, bot_id=bot_id, action="create", name=name,
            member_bot_ids=member_bot_ids, bulletin=bulletin,
            is_chief=not is_owner, is_owner=is_owner, now=now)
    except PermissionError:
        raise PermissionError("forbidden") from None
    except ValueError:
        raise ValueError("invalid message") from None
    except sqlite3.Error:
        raise ValueError("store unreadable") from None
    members = out.get("memberBotIds")
    if type(members) is not list:
        members = []
    return {
        "apiVersion": 1,
        "workspace": _text(out.get("workspace"), 128),
        "roomId": _text(out.get("roomId"), 100),
        "name": _text(out.get("name"), 120),
        "bulletin": _text(out.get("bulletin"), 500),
        "memberBotIds": [_text(x, 128) for x in members[:100] if type(x) is str],
        "currentThreadId": _text(out.get("currentThreadId"), 100),
        "createdBy": _text(out.get("createdBy"), 128),
        "createdAt": _text(out.get("createdAt"), 64),
        "updatedAt": _text(out.get("updatedAt"), 64),
    }
