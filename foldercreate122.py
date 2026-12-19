"""Validated chat-folder creation wrapper (Step 122)."""
import sqlite3

from listapi120 import _TABLES, _member_flags
from messagewrite102 import _prepared, _text
from threads65 import ThreadRoomStore


def create_folder_api(*, path, workspace, bot_id, name, emoji=None, now=None):
    path = _prepared(path, _TABLES)
    _member_flags(path, workspace, bot_id)
    try:
        store = ThreadRoomStore(path)
        out = store.create_folder(workspace=workspace, bot_id=bot_id,
                                  name=name, emoji=emoji, now=now)
    except ValueError as exc:
        if str(exc) == "folder already exists":
            raise ValueError("folder already exists") from None
        raise ValueError("invalid message") from None
    except sqlite3.Error:
        raise ValueError("store unreadable") from None
    return {
        "apiVersion": 1,
        "workspace": _text(out.get("workspace"), 128),
        "botId": _text(out.get("botId"), 128),
        "name": _text(out.get("name"), 60),
        "emoji": _text(out.get("emoji"), 16) or None,
        "threadCount": out.get("threadCount") if type(out.get("threadCount")) is int else 0,
        "createdAt": _text(out.get("createdAt"), 64),
    }
