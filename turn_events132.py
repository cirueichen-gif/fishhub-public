"""Turn-state and dispatch message events for the #41 Home stream (Step 132, G3).

Before this step the five turn-state kinds of EventLog92 had no writer, so
Home could not show "thinking" or "using a tool". AgentTurnRunner77 now takes
an optional ``events`` log and writes, per turn:

- ``reasoning``      before each model call (one per step);
- ``tool_call``      after a tool ran, or failed to resolve, with ``ok``;
- ``awaiting_input`` when the turn pauses for a human approval or options card;
- ``interrupted``    when a resume is cancelled and may be retried;
- ``completed``      when the turn ends, with ``status`` completed, denied,
                     max_steps_exceeded, cancelled or failed. A pause is never
                     terminal; cancelled/failed carry references only and never
                     include error text.

Events carry references only (turn id, bot id, optional thread id, step, tool
name, approval id), never the prompt, the model's words, tool arguments or
tool output. The dedupe key comes from (turn id, step, kind), so a resumed or
retried turn does not repeat an event it already wrote. A failed append never
fails the turn.

thread_dispatch65 also announces the messages it writes (post_to_thread,
post_to_room and a new thread's first message) through emit_message, when the
trusted host passes ``events``.
"""
import hashlib
import re

from message_events126 import emit_event, emit_message

TURN_KINDS = ("reasoning", "tool_call", "awaiting_input", "completed", "interrupted")
_TOOL_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_FINAL = ("completed", "denied", "max_steps_exceeded", "cancelled", "failed")


def _ref(value, limit):
    if type(value) is not str or not value or len(value) > limit:
        raise ValueError("invalid reference")
    if any(ord(ch) < 32 for ch in value):
        raise ValueError("invalid reference")
    return value


def turn_event(kind, *, turn_id, bot_id, thread_id=None, step=None, tool=None,
               ok=None, approval_id=None, status=None):
    """Return (data, dedupe_key) for one turn-state event."""
    if kind not in TURN_KINDS:
        raise ValueError("invalid kind")
    data = {
        "type": kind,
        "turnId": _ref(turn_id, 128),
        "botId": _ref(bot_id, 128),
    }
    if thread_id is not None:
        data["threadId"] = _ref(thread_id, 100)
    if kind == "completed":
        if status not in _FINAL:
            raise ValueError("invalid status")
        data["status"] = status
        if type(step) is int and step >= 0:
            data["steps"] = step
        # All final outcomes share the original success key.
        slot = "end"
    elif kind == "interrupted":
        if status != "cancelled" or type(step) is not int or step < 0:
            raise ValueError("invalid interruption")
        data.update(status=status, steps=step)
        slot = str(step)
    else:
        if type(step) is not int or step < 0:
            raise ValueError("invalid step")
        data["step"] = step
        slot = str(step)
    if kind in ("tool_call", "awaiting_input"):
        name = tool if type(tool) is str and _TOOL_RE.fullmatch(tool) else "unknown"
        data["tool"] = name
    if kind == "tool_call":
        data["ok"] = ok is True
    if kind == "awaiting_input":
        data["approvalId"] = _ref(approval_id, 128)
    digest = hashlib.sha256(
        "\x00".join((data["turnId"], slot, kind)).encode("utf-8")).hexdigest()[:40]
    return data, "turn:" + digest


def emit_turn(log, *, workspace, kind, **fields):
    """Append one turn event; return its seq, or None (never raises)."""
    if log is None:
        return None
    try:
        data, key = turn_event(kind, **fields)
    except Exception:
        return None
    return emit_event(log, workspace=workspace, kind=kind, data=data, key=key)


def announce(log, *, workspace, scope, result):
    """Message event for a message written by a dispatch path (never raises)."""
    if log is None or type(result) is not dict:
        return None
    if scope == "thread" and "initialMessage" in result:
        first = result.get("initialMessage")
        if type(first) is not dict:
            return None
        result = dict(first, threadId=result.get("threadId"))
    try:
        return emit_message(log, workspace=workspace, scope=scope, result=result)
    except Exception:
        return None
