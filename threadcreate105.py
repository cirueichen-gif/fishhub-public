"""Validated thread creation wrapper around ThreadRoomStore (Step 105)."""
from contextlib import closing
import sqlite3

from messagewrite102 import _message_text, _prepared, _sender, _text
from threads65 import ThreadRoomStore
from usage_host82 import _identity


def _verify_refs(path, workspace, bot_id, parent_thread):
    try:
        ws = _identity(workspace)
        bot = _identity(bot_id)
    except Exception:
        raise ValueError("invalid message") from None
    parent = None
    if parent_thread is not None:
        if type(parent_thread) is not str or not parent_thread.strip():
            raise ValueError("invalid message")
        try:
            parent = _identity(parent_thread)
        except Exception:
            raise ValueError("invalid message") from None
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            if db.execute(
                    "SELECT 1 FROM fish_members65 WHERE workspace=? AND bot_id=?",
                    (ws, bot)).fetchone() is None:
                raise PermissionError("forbidden")
            if parent is not None and db.execute(
                    "SELECT 1 FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                    (ws, parent)).fetchone() is None:
                raise ValueError("parent thread not found")
    except sqlite3.Error:
        raise ValueError("store unreadable") from None


def create_thread(*, path, workspace, bot_id, title, message, folder=None,
                  helper=False, report_back=False, parent_thread=None, now=None):
    path = _prepared(path, ("fish_members65", "fish_folders65",
                            "fish_threads65", "fish_thread_messages65",
                            "fish_seq65"))
    _verify_refs(path, workspace, bot_id, parent_thread)
    try:
        store = ThreadRoomStore(path)
        out = store.start_thread(
            workspace=workspace, bot_id=bot_id, title=title, message=message,
            folder=folder, helper=helper, report_back=report_back,
            parent_thread=parent_thread, owner_kind="bot", opened_by=bot_id,
            now=now)
    except PermissionError:
        raise PermissionError("forbidden") from None
    except ValueError as exc:
        if str(exc) == "folder not found":
            raise ValueError("folder not found") from None
        raise ValueError("invalid message") from None
    except sqlite3.Error:
        raise ValueError("store unreadable") from None
    return created_thread_result(out)


def created_thread_result(out):
    """Reply shape of a new thread; the first message keeps its stored sender."""
    initial = out.get("initialMessage")
    if type(initial) is not dict:
        initial = {}
    sender = _sender(initial)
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
        "initialMessage": {
            "messageId": _text(initial.get("messageId"), 100),
            "senderKind": sender["senderKind"],
            "senderId": sender["senderId"],
            "senderBotId": sender["senderBotId"],
            "message": _message_text(initial.get("message")),
            "wake": bool(initial.get("wake")),
            "createdAt": _text(initial.get("createdAt"), 64),
        },
    }
