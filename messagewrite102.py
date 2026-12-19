"""Validated write wrappers for room and thread messages (Step 102).

Writes go through the existing ThreadRoomStore permission/membership rules.
Since Step 125 the speaker kind ("bot" or "person") comes from the caller's
verified credential, never from the request body, and every reply carries
senderKind/senderId.
The wrapper refuses missing/broken/missing-table stores without creating files,
returns fixed errors and redacts all text returned to callers.
"""
from contextlib import closing
import sqlite3

from identity125 import BOT, sender_fields
from live_model74 import _safe_redact
from threads65 import ThreadRoomStore
from usage_ledger63 import _db_path

MAX_MESSAGE_CHARS = 32000


def _text(value, limit=500):
    if type(value) is not str:
        return ""
    text = _safe_redact(value)
    if any(ord(ch) < 32 for ch in text):
        text = "".join(ch if ord(ch) >= 32 else " " for ch in text)
    return text[:limit]


def _message_text(value, limit=MAX_MESSAGE_CHARS):
    """Preserve message newlines/tabs and long text up to the message cap."""
    if type(value) is not str:
        return ""
    text = _safe_redact(value)
    if any(ord(ch) < 32 and ch not in "\n\r\t" for ch in text):
        text = "".join(ch if (ord(ch) >= 32 or ch in "\n\r\t") else " " for ch in text)
    return text[:limit]


def _prepared(path, tables):
    path = _db_path(path)
    if not path.is_file():
        raise ValueError("store missing")
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            existing = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
    except sqlite3.Error:
        raise ValueError("store unreadable") from None
    if not set(tables).issubset(existing):
        raise ValueError("schema incomplete")
    return path


def _sender(out):
    fields = sender_fields(out.get("senderKind", BOT),
                           out.get("senderId", out.get("senderBotId")),
                           text=_text)
    fields.pop("senderName")
    if fields["senderBotId"] is not None:
        fields["senderBotId"] = _text(fields["senderBotId"], 128)
    return fields


def _post(call):
    try:
        return call()
    except PermissionError:
        raise PermissionError("forbidden") from None
    except ValueError as exc:
        message = str(exc)
        if message in ("room not found", "thread not found",
                       "cannot post to closed thread",
                       "room archived",
                       "delivery_id conflict with different message"):
            raise ValueError(message) from None
        raise ValueError("invalid message") from None
    except sqlite3.Error:
        raise ValueError("store unreadable") from None


def post_room_message(*, path, workspace, bot_id, room_id, message,
                      mention_ids=None, attach_voice_note=False, now=None,
                      sender_kind=BOT, sender_is_owner=False):
    path = _prepared(path, ("fish_members65", "fish_rooms65",
                            "fish_room_members65", "fish_room_messages65",
                            "fish_seq65"))
    out = _post(lambda: ThreadRoomStore(path).post_to_room(
        workspace=workspace, bot_id=bot_id, room_id=room_id, message=message,
        mention_ids=mention_ids, attach_voice_note=attach_voice_note,
        sender_kind=sender_kind, sender_is_owner=sender_is_owner, now=now))
    mentions = out.get("mentionIds")
    if type(mentions) is not list:
        mentions = []
    return {
        "apiVersion": 1,
        "workspace": _text(out.get("workspace"), 128),
        "roomId": _text(out.get("roomId"), 100),
        "roomThreadId": _text(out.get("roomThreadId"), 100),
        "messageId": _text(out.get("messageId"), 100),
        **_sender(out),
        "message": _message_text(out.get("message")),
        "mentionIds": [_text(x, 100) for x in mentions[:50] if type(x) is str],
        "attachVoiceNote": bool(out.get("attachVoiceNote")),
        "createdAt": _text(out.get("createdAt"), 64),
    }


def post_thread_message(*, path, workspace, bot_id, thread_id, message,
                        wake=False, delivery_id=None, now=None,
                        sender_kind=BOT, sender_is_owner=False,
                        reply_owner_id=None, reply_bot_id=None):
    path = _prepared(path, ("fish_threads65", "fish_thread_messages65",
                            "fish_seq65"))
    out = _post(lambda: ThreadRoomStore(path).post_to_thread(
        workspace=workspace, bot_id=bot_id, thread_id=thread_id, message=message,
        delivery_id=delivery_id, wake=wake, sender_kind=sender_kind,
        sender_is_owner=sender_is_owner, now=now,
        reply_owner_id=reply_owner_id, reply_bot_id=reply_bot_id))
    return {
        "apiVersion": 1,
        "workspace": _text(out.get("workspace"), 128),
        "threadId": _text(out.get("threadId"), 100),
        "messageId": _text(out.get("messageId"), 100),
        **_sender(out),
        "message": _message_text(out.get("message")),
        "wake": bool(out.get("wake")),
        "deduped": bool(out.get("deduped", False)),
        "createdAt": _text(out.get("createdAt"), 64),
    }
