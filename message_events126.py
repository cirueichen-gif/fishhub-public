"""Live message events for the #41 Home stream (Step 126).

Before this step nothing in the product appended to EventLog92, so the SSE
stream at /api/v1/events/stream stayed empty. Every room or thread message
written through the HTTP API (including a new thread's first message) now
appends one "message" event. The event carries references only (scope, ids,
speaker and time), never the message text: Home reads the text through the
authorized message routes with ?after=.

The dedupe key is derived from the message id, so a delivery retry that the
store answers with the same message yields the same event, not a second one.
A failed append never undoes a stored message; the API reports eventSeq null
and the next retry of the same delivery appends it.

Step 129: emit_message() also trims the workspace log to the newest
KEEP_EVENTS events every PRUNE_EVERY seqs, so the log stops growing forever.
Pure standard library.
"""
import hashlib

from identity125 import sender_kind

MESSAGE_KIND = "message"
_SCOPES = ("room", "thread")


def _ref(value, field, limit):
    if type(value) is not str or not value or len(value) > limit:
        raise ValueError("invalid " + field)
    if any(ord(ch) < 32 for ch in value):
        raise ValueError("invalid " + field)
    return value


def message_event(scope, result, reply_id=None):
    """Return (data, dedupe_key) for one written message."""
    if scope not in _SCOPES:
        raise ValueError("invalid scope")
    if type(result) is not dict:
        raise ValueError("message result required")
    message_id = _ref(result.get("messageId"), "messageId", 100)
    kind = sender_kind(result.get("senderKind"))
    data = {
        "type": "message",
        "scope": scope,
        "messageId": message_id,
        "senderKind": kind,
        "senderId": _ref(result.get("senderId"), "senderId", 128),
        "createdAt": _ref(result.get("createdAt"), "createdAt", 64),
    }
    if scope == "room":
        data["roomId"] = _ref(result.get("roomId"), "roomId", 100)
        data["roomThreadId"] = _ref(result.get("roomThreadId"), "roomThreadId", 100)
    else:
        data["threadId"] = _ref(result.get("threadId"), "threadId", 100)
        if reply_id is not None:
            data["replyId"] = _ref(reply_id, "replyId", 128)
    digest = hashlib.sha256(
        "\x00".join((scope, message_id)).encode("utf-8")).hexdigest()[:40]
    return data, "msg:" + digest


# Step 129: every message now adds an event, so the log is trimmed as it grows.
# A client further behind than KEEP_EVENTS gets CursorExpired and reloads state.
KEEP_EVENTS = 5000
PRUNE_EVERY = 256


def emit_event(log, *, workspace, kind, data, key):
    """Append one event; return its seq, or None if the append failed.

    Every PRUNE_EVERY-th seq also trims the workspace's log to the newest
    KEEP_EVENTS events. A failed trim never fails the caller. Step 132 shares
    this with the agent loop's turn events.
    """
    try:
        event = log.append(workspace=workspace, kind=kind, data=data, key=key)
    except Exception:
        return None
    seq = event.get("seq") if type(event) is dict else None
    if type(seq) is not int:
        return None
    if seq % PRUNE_EVERY == 0:
        try:
            log.prune(workspace=workspace, keep=KEEP_EVENTS)
        except Exception:
            pass
    return seq


def emit_message(log, *, workspace, scope, result, reply_id=None):
    """Append the message event; return its seq, or None if the append failed."""
    try:
        data, key = message_event(scope, result, reply_id=reply_id)
    except Exception:
        return None
    return emit_event(log, workspace=workspace, kind=MESSAGE_KIND, data=data, key=key)
