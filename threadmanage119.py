"""Validated thread lifecycle wrappers around ThreadRoomStore (Step 119)."""
import sqlite3

from messagewrite102 import _prepared, _text
from threads65 import ThreadRoomStore

_ACTIONS = frozenset({"close", "rename", "set_main", "move_folder"})
_CONFLICTS = frozenset({"running thread cannot be closed",
                        "cannot rename closed thread",
                        "cannot set closed thread as main"})
_UNSET = object()


def _thread_result(out):
    return {
        "apiVersion": 1,
        "workspace": _text(out.get("workspace"), 128),
        "threadId": _text(out.get("threadId"), 100),
        "botId": _text(out.get("botId"), 128),
        "openedBy": _text(out.get("openedBy"), 128),
        "ownerKind": _text(out.get("ownerKind"), 32),
        "title": _text(out.get("title"), 120),
        "status": _text(out.get("status"), 32),
        "archived": bool(out.get("archived")),
        "isMain": bool(out.get("isMain")),
        "folder": _text(out.get("folder"), 60) or None,
        "helper": bool(out.get("helper")),
        "reportBack": bool(out.get("reportBack")),
        "parentThread": _text(out.get("parentThread"), 100) or None,
        "messageCount": out.get("messageCount") if type(out.get("messageCount")) is int else 0,
        "createdAt": _text(out.get("createdAt"), 64),
        "updatedAt": _text(out.get("updatedAt"), 64),
    }


def manage_thread(*, path, workspace, bot_id, thread_id, action,
                  title=_UNSET, folder=_UNSET, now=None, is_owner=False):
    if type(is_owner) is not bool:
        raise ValueError("invalid message")
    if type(action) is not str or action not in _ACTIONS:
        raise ValueError("invalid message")
    if action == "rename":
        if title is _UNSET or folder is not _UNSET:
            raise ValueError("invalid message")
    elif action == "move_folder":
        if title is not _UNSET or folder is _UNSET:
            raise ValueError("invalid message")
        if folder is not None and type(folder) is not str:
            raise ValueError("invalid message")
    else:
        if title is not _UNSET or folder is not _UNSET:
            raise ValueError("invalid message")
    path = _prepared(path, ("fish_members65", "fish_folders65",
                            "fish_threads65", "fish_thread_messages65",
                            "fish_seq65"))
    try:
        store = ThreadRoomStore(path)
        if action == "close":
            out = store.close_thread(workspace=workspace, bot_id=bot_id,
                                     thread_id=thread_id, now=now,
                                     is_owner=is_owner)
            return _thread_result(out)
        if action == "rename":
            out = store.rename_thread(workspace=workspace, bot_id=bot_id,
                                      thread_id=thread_id, title=title, now=now,
                                      is_owner=is_owner)
            return _thread_result(out)
        if action == "set_main":
            out = store.set_main_thread(workspace=workspace, bot_id=bot_id,
                                        thread_id=thread_id, now=now,
                                        is_owner=is_owner)
            result = _thread_result(out.get("thread") or {})
            result["mainThreadId"] = _text(out.get("mainThreadId"), 100)
            return result
        out = store.move_thread_folder(workspace=workspace, bot_id=bot_id,
                                       thread_id=thread_id, folder=folder,
                                       now=now, is_owner=is_owner)
        return _thread_result(out)
    except PermissionError:
        raise PermissionError("forbidden") from None
    except ValueError as exc:
        message = str(exc)
        if message in ("thread not found", "folder not found") or message in _CONFLICTS:
            raise ValueError(message) from None
        raise ValueError("invalid message") from None
    except sqlite3.Error:
        raise ValueError("store unreadable") from None
