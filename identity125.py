"""Speaker identity for conversation records (Step 125).

Every stored message carries who spoke: ``senderKind`` ("bot" or "person")
and ``senderId``. The kind always comes from the credential the host verified,
never from a request body or a tool argument, so:

- a person's words need a person credential;
- a bot credential can never speak as a person;
- nobody can attribute another speaker's words to the owner.

Older records have no kind column; they were all written by bots and read back
as ``("bot", sender_bot_id)``.

``speaker_history`` turns a stored transcript into model history with every
turn labelled by kind and id, so a bot never mistakes another bot's turns for
the owner's (the 2026-12-17 probe case: two 未晞 talked for ten rounds and the
local one later took the whole exchange for a talk with 吸貓).
"""
from collections import namedtuple

BOT = "bot"
PERSON = "person"
SENDER_KINDS = frozenset({BOT, PERSON})
MAX_ID = 128


class Principal125(namedtuple("Principal125", ("kind", "id", "is_owner"))):
    """A verified speaker. Only trusted host code builds one."""

    __slots__ = ()

    def __new__(cls, kind, id, is_owner=False):
        return super().__new__(cls, sender_kind(kind), sender_id(id),
                               _flag(is_owner))

    @property
    def is_person(self):
        return self.kind == PERSON


def _flag(value):
    if type(value) is not bool:
        raise ValueError("is_owner must be boolean")
    return value


def sender_kind(value):
    if type(value) is not str or value not in SENDER_KINDS:
        raise ValueError("sender_kind")
    return value


def sender_id(value):
    if (type(value) is not str or not value.strip() or len(value) > MAX_ID
            or any(ord(ch) < 32 for ch in value)):
        raise ValueError("sender_id")
    return value


def message_columns(db, table):
    """SQL for (kind, id) of a message row; works before and after migration."""
    cols = {row[1] for row in db.execute(f"PRAGMA table_info({table})").fetchall()}
    if {"sender_kind", "sender_id"}.issubset(cols):
        return ("CASE WHEN sender_kind IN ('bot','person') THEN sender_kind ELSE 'bot' END",
                "COALESCE(NULLIF(sender_id,''), sender_bot_id)")
    return "'bot'", "sender_bot_id"


def migrate_messages(db, table):
    """Add the sender columns to an older message table. Rows stay bot rows."""
    cols = {row[1] for row in db.execute(f"PRAGMA table_info({table})").fetchall()}
    if "sender_kind" not in cols:
        db.execute(f"ALTER TABLE {table} ADD COLUMN sender_kind TEXT NOT NULL DEFAULT 'bot'")
    if "sender_id" not in cols:
        db.execute(f"ALTER TABLE {table} ADD COLUMN sender_id TEXT")


def sender_fields(kind, sid, *, names=None, text=None):
    """Public fields for one message. Bot names are never looked up for people."""
    clean = text if text is not None else (lambda v, n: v if type(v) is str else "")
    kind = kind if kind in SENDER_KINDS else BOT
    sid = clean(sid, 128)
    bot = kind == BOT
    return {
        "senderKind": kind,
        "senderId": sid,
        "senderBotId": sid if bot else None,
        "senderName": (names or {}).get(sid) if bot else None,
    }


def _label(kind, sid, names):
    name = (names or {}).get((kind, sid))
    who = "人" if kind == PERSON else "bot"
    return f"[發言者：{who}:{sid}" + (f"（{name}）" if name else "") + "]"


def speaker_history(messages, *, self_kind=BOT, self_id, names=None, max_items=200):
    """Model history for ``self`` from stored messages, every turn labelled.

    Only the reader's own turns become ``assistant``. Everyone else is a
    ``user`` turn whose first line names the speaker's kind and id, so another
    bot's words never read as the owner's. ``names`` maps (kind, id) to a
    display name. Messages without senderKind are legacy bot messages.
    """
    me = (sender_kind(self_kind), sender_id(self_id))
    if type(messages) is not list:
        raise ValueError("messages must be a list")
    if type(max_items) is not int or not 1 <= max_items <= 1000:
        raise ValueError("max_items")
    out = []
    for item in messages[-max_items:]:
        if type(item) is not dict or type(item.get("message")) is not str:
            raise ValueError("invalid message entry")
        kind = item.get("senderKind", BOT)
        sid = item.get("senderId", item.get("senderBotId"))
        sender_kind(kind)
        sender_id(sid)
        if (kind, sid) == me:
            out.append({"role": "assistant", "content": item["message"]})
        else:
            out.append({"role": "user",
                        "content": _label(kind, sid, names) + "\n" + item["message"]})
    return out
