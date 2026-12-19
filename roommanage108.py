"""Chief/member room management actions with verified owner support (Step 108/161)."""
import sqlite3

from messagewrite102 import _prepared, _text
from roomwrite107 import _require_chief
from threads65 import ThreadRoomStore

_ACTIONS = frozenset({"add_members", "remove_members", "set_members",
                      "rename", "set_bulletin", "new_thread", "archive"})


def manage_room(*, path, workspace, bot_id, room_id, action,
                member_bot_ids=None, name=None, bulletin=None, now=None,
                is_owner=False):
    if type(is_owner) is not bool:
        raise ValueError("invalid message")
    if type(action) is not str or action not in _ACTIONS:
        raise ValueError("invalid message")
    if action in ("add_members", "remove_members", "set_members"):
        if member_bot_ids is None or name is not None or bulletin is not None:
            raise ValueError("invalid message")
    elif action == "rename":
        if name is None or member_bot_ids is not None or bulletin is not None:
            raise ValueError("invalid message")
    elif action == "set_bulletin":
        if bulletin is None or name is not None or member_bot_ids is not None:
            raise ValueError("invalid message")
    else:
        if name is not None or member_bot_ids is not None or bulletin is not None:
            raise ValueError("invalid message")
    path = _prepared(path, ("fish_members65", "fish_rooms65",
                            "fish_room_members65", "fish_room_messages65",
                            "fish_seq65"))
    _require_chief(path, workspace, bot_id, is_owner=is_owner)
    try:
        store = ThreadRoomStore(path)
        out = store.manage_room(
            workspace=workspace, bot_id=bot_id, action=action, room_id=room_id,
            name=name, member_bot_ids=member_bot_ids, bulletin=bulletin,
            is_chief=not is_owner, is_owner=is_owner, now=now)
    except PermissionError:
        raise PermissionError("forbidden") from None
    except ValueError as exc:
        if str(exc) in ("room not found", "room archived"):
            raise ValueError(str(exc)) from None
        raise ValueError("invalid message") from None
    except sqlite3.Error:
        raise ValueError("store unreadable") from None
    members = out.get("memberBotIds")
    if type(members) is not list:
        members = []
    result = {
        "apiVersion": 1,
        "workspace": _text(out.get("workspace"), 128),
        "roomId": _text(out.get("roomId"), 100),
        "name": _text(out.get("name"), 120),
        "bulletin": _text(out.get("bulletin"), 500),
        "memberBotIds": [_text(x, 128) for x in members[:100] if type(x) is str],
        "currentThreadId": _text(out.get("currentThreadId"), 100),
        "createdBy": _text(out.get("createdBy"), 128),
        "archived": bool(out.get("archived")),
        "createdAt": _text(out.get("createdAt"), 64),
        "updatedAt": _text(out.get("updatedAt"), 64),
    }
    if out.get("previousThreadId") is not None:
        result["previousThreadId"] = _text(out.get("previousThreadId"), 100)
    return result
