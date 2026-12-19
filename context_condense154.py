"""Step 154: long-conversation automatic condensation (standalone, stdlib only).

This module conforms to the stand-alone portion of MOUNT_CONTRACT_V1.1:
* Compression is not a tool, so there is no Mount class / register_tools.
* The constructor accepts only explicit keyword arguments; it reads no global
  settings and no environment variables/credentials.
* Every public operation returns either {"ok": True, ...} or
  {"ok": False, "code": "<snake_case>", "error": "..."} and never raises to
  the caller.  Internal failures use code "internal_error" without stack traces
  or paths.
* Every string returned from this module passes providers29.redact_secrets and
  is character-capped.  Stored message content and summaries are redacted and
  capped before they enter the SQLite event log; raw message rows are never
  changed or deleted after append (UPDATE/DELETE triggers reject changes).
* after close(), every operation returns ok:false with code "closed"; close()
  itself is idempotent.

Design concept (not copied): OpenHands' non-destructive Condensation event
(forgotten ids, summary, summary_offset, build_view, keep_first).  Its upstream
LICENSE was not re-verified offline, so this was implemented from scratch in
the Python standard library from the public concept only.

Hook point for agent_loop77 (proposed to the integrator; this module does not
modify agent_loop77): immediately before `_call_model_interruptible(...)` in
`AgentTurnRunner77._run_loop`, call `condenser.prepare_view(list(messages))`.
If the result is `ok: True` and `result["messages"]` is a non-empty list, call
the model with that view; otherwise call it with the original `list(messages)`.
Never overwrite `messages` itself, because it is the original turn record.
"""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import time
import uuid

from providers29 import redact_secrets

SUMMARY_PREFIX = "[先前對話摘要]\n"
DEFAULT_KEEP_FIRST = 2
DEFAULT_KEEP_RECENT = 2
DEFAULT_MAX_SIZE = 12000
DEFAULT_MAX_SUMMARY_CHARS = 12000
DEFAULT_MAX_MESSAGE_CHARS = 32000
DEFAULT_MAX_TRANSCRIPT_CHARS = 28000
MAX_ERROR_CHARS = 300

_ROLES = frozenset({"system", "user", "assistant"})
_TABLE = "fish_context_events154"


class _CodedError(Exception):
    def __init__(self, code, error=None):
        super().__init__(code)
        self.code = code
        self.error = error or code


def _err(code, error):
    try:
        msg = redact_secrets(str(error or code))
    except Exception:
        msg = "internal_error"
    if len(msg) > MAX_ERROR_CHARS:
        msg = msg[:MAX_ERROR_CHARS]
    return {"ok": False, "code": str(code), "error": msg}


def _safe_text(value, limit):
    try:
        out = redact_secrets(str(value or ""))
    except Exception:
        out = "[REDACTED]"
    if len(out) > limit:
        out = out[:limit]
    return out


def _req_int(value, field, minimum=0, maximum=None):
    if (type(value) is not int or isinstance(value, bool) or value < minimum
            or (maximum is not None and value > maximum)):
        raise _CodedError("invalid_argument", "invalid " + field)
    return value


def _req_event_id(value):
    if (type(value) is not str or not value or "\x00" in value
            or len(value) > 200):
        raise _CodedError("invalid_argument", "invalid event_id")
    clean = _safe_text(value, 200)
    if not clean:
        raise _CodedError("invalid_argument", "invalid event_id")
    return clean


def _validate_events(events, max_message_chars=DEFAULT_MAX_MESSAGE_CHARS,
                     max_summary_chars=DEFAULT_MAX_SUMMARY_CHARS):
    if type(events) not in (list, tuple):
        raise _CodedError("invalid_events", "invalid events")
    seen = set()
    for event in events:
        if type(event) is not dict:
            raise _CodedError("invalid_events", "invalid events")
        event_id = event.get("event_id")
        if type(event_id) is not str or not event_id or len(event_id) > 200:
            raise _CodedError("invalid_events", "invalid event_id")
        if event_id in seen:
            raise _CodedError("invalid_events", "duplicate event_id")
        seen.add(event_id)
        kind = event.get("kind")
        if kind == "message":
            if event.get("role") not in _ROLES:
                raise _CodedError("invalid_events", "invalid message role")
            content = event.get("content")
            if (type(content) is not str or not content.strip()
                    or "\x00" in content or len(content) > max_message_chars):
                raise _CodedError("invalid_events", "invalid message content")
        elif kind == "condensation":
            ids = event.get("forgotten_event_ids")
            if type(ids) not in (list, tuple, set, frozenset):
                raise _CodedError("invalid_events", "invalid forgotten_event_ids")
            for item in ids:
                if type(item) is not str or not item or len(item) > 200:
                    raise _CodedError("invalid_events", "invalid forgotten_event_ids")
            summary = event.get("summary")
            if (type(summary) is not str or not summary.strip()
                    or "\x00" in summary or len(summary) > max_summary_chars):
                raise _CodedError("invalid_events", "invalid summary")
            offset = event.get("summary_offset")
            if type(offset) is not int or isinstance(offset, bool) or offset < 0:
                raise _CodedError("invalid_events", "invalid summary_offset")
        else:
            raise _CodedError("invalid_events", "invalid event kind")


def _build_view(events, max_message_chars=DEFAULT_MAX_MESSAGE_CHARS,
                max_summary_chars=DEFAULT_MAX_SUMMARY_CHARS):
    _validate_events(events, max_message_chars=max_message_chars,
                     max_summary_chars=max_summary_chars)
    messages = []
    forgotten = set()
    latest = None
    for event in events:
        if event["kind"] == "message":
            messages.append(event)
        else:
            forgotten.update(event.get("forgotten_event_ids") or ())
            latest = event
    surviving = [event for event in messages if event["event_id"] not in forgotten]
    if latest is None:
        return [{"role": event["role"], "content": event["content"]}
                for event in surviving]
    offset = latest["summary_offset"]
    if offset > len(surviving):
        raise _CodedError("invalid_offset", "summary_offset out of range")
    view = [{"role": event["role"], "content": event["content"]}
            for event in surviving[:offset]]
    view.append({"role": "user",
                 "content": SUMMARY_PREFIX + latest["summary"]})
    view.extend({"role": event["role"], "content": event["content"]}
                for event in surviving[offset:])
    return view


def _safe_messages(messages, max_message_chars):
    return [{"role": item["role"],
             "content": _safe_text(item["content"], max_message_chars)}
            for item in messages]


def build_view(events):
    """Public pure builder: return {ok:true, messages:[...]} or error result."""
    try:
        raw = _build_view(events)
        return {"ok": True,
                "messages": _safe_messages(raw, DEFAULT_MAX_MESSAGE_CHARS)}
    except _CodedError as exc:
        return _err(exc.code, exc.error)
    except Exception:
        return _err("internal_error", "內部錯誤")


def _view_size(view):
    return sum(len(item["content"]) for item in view)


def _truncate_middle(text, limit):
    if len(text) <= limit:
        return text
    marker = "\n...[中段過長已截斷]...\n"
    keep = max(0, limit - len(marker))
    head = keep // 2
    tail = keep - head
    return text[:head] + marker + (text[-tail:] if tail else "")


def _summary_prompt(middle_events, previous_summary, *, max_message_chars,
                    max_summary_chars, max_transcript_chars):
    system = (
        "你是對話摘要器。請用繁體中文產出精簡、可供後續模型延續工作的摘要，"
        "保留：目標、已修改檔案、關鍵決策、待辦事項與重要常數。"
        "不要捏造未出現的內容，也不要在摘要中重複任何密碼、金鑰或權杖。"
    )
    chunks = []
    if previous_summary:
        chunks.append("先前摘要：\n"
                      + _safe_text(previous_summary, max_summary_chars))
    lines = []
    for event in middle_events:
        content = _safe_text(event["content"], max_message_chars)
        lines.append(f"[{event['event_id']}] {event['role']}:\n{content}")
    transcript = _truncate_middle("\n\n".join(lines), max_transcript_chars)
    chunks.append("待摘要的對話中段：\n" + transcript)
    user = _safe_text("\n\n".join(chunks), max_message_chars)
    sys_msg = _safe_text(system, max_message_chars)
    if not sys_msg.strip() or not user.strip():
        raise _CodedError("invalid_argument", "invalid summary prompt")
    return [{"role": "system", "content": sys_msg},
            {"role": "user", "content": user}]


class ContextCondenser154:
    """Standalone append-only condenser with standardized result dicts."""

    def __init__(self, *, db_path, model_fn, stream_key="default",
                 keep_first=DEFAULT_KEEP_FIRST,
                 keep_recent=DEFAULT_KEEP_RECENT,
                 max_size=DEFAULT_MAX_SIZE,
                 max_summary_chars=DEFAULT_MAX_SUMMARY_CHARS,
                 max_message_chars=DEFAULT_MAX_MESSAGE_CHARS,
                 max_transcript_chars=DEFAULT_MAX_TRANSCRIPT_CHARS):
        self._closed = False
        self._init_error = None
        try:
            if (type(db_path) is not str
                    and not hasattr(db_path, "__fspath__")):
                raise _CodedError("invalid_argument", "invalid db_path")
            path = str(db_path)
            if not path.strip() or "\x00" in path:
                raise _CodedError("invalid_argument", "invalid db_path")
            if not callable(model_fn):
                raise _CodedError("invalid_argument", "model_fn must be callable")
            if (type(stream_key) is not str or not stream_key.strip()
                    or len(stream_key) > 200 or "\x00" in stream_key):
                raise _CodedError("invalid_argument", "invalid stream_key")
            self._db_path = path
            self.model_fn = model_fn
            self.stream_key = stream_key
            self.keep_first = _req_int(keep_first, "keep_first", 0, 1000)
            self.keep_recent = _req_int(keep_recent, "keep_recent", 0, 1000)
            self.max_size = _req_int(max_size, "max_size", 1, 10_000_000)
            self.max_summary_chars = _req_int(
                max_summary_chars, "max_summary_chars", 1, 32000)
            self.max_message_chars = _req_int(
                max_message_chars, "max_message_chars", 1, 32000)
            self.max_transcript_chars = _req_int(
                max_transcript_chars, "max_transcript_chars", 1, 32000)
        except _CodedError as exc:
            self._init_error = _err(exc.code, exc.error)
            self._db_path = None
            return
        try:
            Path(self._db_path).resolve().parent.mkdir(
                parents=True, exist_ok=True)
            self._init_schema()
        except Exception:
            self._init_error = _err("internal_error", "內部錯誤")

    def _init_schema(self):
        with closing(self._connect()) as db, db:
            db.executescript(
                f"""
                CREATE TABLE IF NOT EXISTS {_TABLE} (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    stream_key TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    kind TEXT NOT NULL CHECK (kind IN ('message', 'condensation')),
                    role TEXT,
                    content TEXT,
                    forgotten_json TEXT,
                    summary TEXT,
                    summary_offset INTEGER,
                    meta_json TEXT,
                    created_at TEXT NOT NULL,
                    UNIQUE (stream_key, event_id)
                );
                CREATE INDEX IF NOT EXISTS idx_{_TABLE}_stream
                    ON {_TABLE} (stream_key, seq);
                CREATE TRIGGER IF NOT EXISTS {_TABLE}_no_update
                BEFORE UPDATE ON {_TABLE}
                BEGIN
                    SELECT RAISE(ABORT, 'context events are append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS {_TABLE}_no_delete
                BEFORE DELETE ON {_TABLE}
                BEGIN
                    SELECT RAISE(ABORT, 'context events are append-only');
                END;
                """
            )

    def _connect(self):
        return sqlite3.connect(self._db_path, timeout=30.0)

    @staticmethod
    def _now():
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    def _check_ready(self):
        if self._init_error is not None:
            return dict(self._init_error)
        if self._closed:
            return _err("closed", "module closed")
        return None

    def _load_events(self):
        with closing(self._connect()) as db:
            rows = db.execute(
                f"""SELECT seq, event_id, kind, role, content, forgotten_json,
                           summary, summary_offset, meta_json
                    FROM {_TABLE} WHERE stream_key=? ORDER BY seq ASC""",
                (self.stream_key,),
            ).fetchall()
        events = []
        for row in rows:
            (seq, event_id, kind, role, content, forgotten_json, summary,
             summary_offset, meta_json) = row
            if kind == "message":
                events.append({"seq": seq, "event_id": event_id,
                               "kind": "message", "role": role,
                               "content": content})
            else:
                event = {
                    "seq": seq,
                    "event_id": event_id,
                    "kind": "condensation",
                    "forgotten_event_ids": json.loads(forgotten_json or "[]"),
                    "summary": summary,
                    "summary_offset": summary_offset,
                }
                if meta_json:
                    try:
                        meta = json.loads(meta_json)
                    except Exception:
                        meta = None
                    if type(meta) is dict:
                        for key in ("keep_first", "keep_recent"):
                            if key in meta:
                                event[key] = meta[key]
                events.append(event)
        return events

    @staticmethod
    def _hash_messages(events):
        rows = [[event["seq"], event["event_id"], event["role"],
                 event["content"]]
                for event in events if event["kind"] == "message"]
        raw = json.dumps(rows, ensure_ascii=False,
                         separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    def _insert_message_raw(self, role, content, event_id):
        try:
            with closing(self._connect()) as db, db:
                cur = db.execute(
                    f"""INSERT INTO {_TABLE}
                        (stream_key, event_id, kind, role, content, created_at)
                        VALUES (?, ?, 'message', ?, ?, ?)""",
                    (self.stream_key, event_id, role, content, self._now()),
                )
                return int(cur.lastrowid)
        except sqlite3.IntegrityError:
            raise _CodedError("duplicate_event_id", "duplicate event_id") from None

    def _insert_condensation_raw(self, ids, summary, offset, event_id):
        meta = json.dumps({"keep_first": self.keep_first,
                           "keep_recent": self.keep_recent},
                          ensure_ascii=False, sort_keys=True)
        try:
            with closing(self._connect()) as db, db:
                cur = db.execute(
                    f"""INSERT INTO {_TABLE}
                        (stream_key, event_id, kind, forgotten_json, summary,
                         summary_offset, meta_json, created_at)
                        VALUES (?, ?, 'condensation', ?, ?, ?, ?, ?)""",
                    (self.stream_key, event_id,
                     json.dumps(ids, ensure_ascii=False), summary, offset,
                     meta, self._now()),
                )
                return int(cur.lastrowid)
        except sqlite3.IntegrityError:
            raise _CodedError("duplicate_event_id", "duplicate event_id") from None

    def close(self):
        self._closed = True
        return {"ok": True, "closed": True}

    def append_message(self, role, content, *, event_id=None):
        bad = self._check_ready()
        if bad:
            return bad
        try:
            if role not in _ROLES:
                raise _CodedError("invalid_role", "invalid message role")
            if type(content) is not str or "\x00" in content:
                raise _CodedError("invalid_content", "invalid message content")
            stored = _safe_text(content, self.max_message_chars)
            if not stored.strip():
                raise _CodedError("invalid_content", "invalid message content")
            if event_id is None:
                event_id = "message-" + uuid.uuid4().hex[:16]
            event_id = _req_event_id(event_id)
            seq = self._insert_message_raw(role, stored, event_id)
            return {"ok": True, "event": {
                "seq": seq, "event_id": event_id, "kind": "message",
                "role": role, "content": stored}}
        except _CodedError as exc:
            return _err(exc.code, exc.error)
        except Exception:
            return _err("internal_error", "內部錯誤")

    def append_condensation(self, *, forgotten_event_ids, summary,
                            summary_offset, event_id=None):
        bad = self._check_ready()
        if bad:
            return bad
        try:
            if type(forgotten_event_ids) not in (list, tuple, set, frozenset):
                raise _CodedError("invalid_argument", "invalid forgotten_event_ids")
            ids = []
            for item in forgotten_event_ids:
                if type(item) is not str or not item or len(item) > 200:
                    raise _CodedError("invalid_argument",
                                      "invalid forgotten_event_ids")
                ids.append(item)
            ids = sorted(set(ids))
            if type(summary) is not str or "\x00" in summary:
                raise _CodedError("invalid_summary", "invalid summary")
            clean_summary = _safe_text(summary, self.max_summary_chars)
            if not clean_summary.strip():
                raise _CodedError("invalid_summary", "invalid summary")
            if (type(summary_offset) is not int
                    or isinstance(summary_offset, bool) or summary_offset < 0):
                raise _CodedError("invalid_offset", "invalid summary_offset")
            if event_id is None:
                event_id = "condensation-" + uuid.uuid4().hex[:16]
            event_id = _req_event_id(event_id)
            events = self._load_events()
            known = {event["event_id"] for event in events}
            if any(item not in known for item in ids):
                raise _CodedError("unknown_forgotten_id",
                                  "unknown forgotten event_id")
            candidate = {
                "seq": 0, "event_id": event_id, "kind": "condensation",
                "forgotten_event_ids": ids, "summary": clean_summary,
                "summary_offset": summary_offset}
            _build_view(events + [candidate],
                        max_message_chars=self.max_message_chars,
                        max_summary_chars=self.max_summary_chars)
            seq = self._insert_condensation_raw(
                ids, clean_summary, summary_offset, event_id)
            return {"ok": True, "event": {
                "seq": seq, "event_id": event_id, "kind": "condensation",
                "forgotten_event_ids": ids, "summary": clean_summary,
                "summary_offset": summary_offset}}
        except _CodedError as exc:
            return _err(exc.code, exc.error)
        except Exception:
            return _err("internal_error", "內部錯誤")

    def original_hash(self):
        bad = self._check_ready()
        if bad:
            return bad
        try:
            return {"ok": True,
                    "sha256": self._hash_messages(self._load_events())}
        except Exception:
            return _err("internal_error", "內部錯誤")

    def stats(self):
        bad = self._check_ready()
        if bad:
            return bad
        try:
            events = self._load_events()
            conds = [e for e in events if e["kind"] == "condensation"]
            forgotten = len(set(conds[-1]["forgotten_event_ids"])) if conds else 0
            return {
                "ok": True,
                "messageCount": sum(1 for e in events if e["kind"] == "message"),
                "condensationCount": len(conds),
                "forgottenCount": forgotten,
                "originalHash": self._hash_messages(events),
            }
        except Exception:
            return _err("internal_error", "內部錯誤")

    def view(self):
        bad = self._check_ready()
        if bad:
            return bad
        try:
            events = self._load_events()
            raw = _build_view(events,
                              max_message_chars=self.max_message_chars,
                              max_summary_chars=self.max_summary_chars)
            return {
                "ok": True,
                "messages": _safe_messages(raw, self.max_message_chars),
                "messageCount": sum(1 for e in events if e["kind"] == "message"),
                "condensationCount": sum(
                    1 for e in events if e["kind"] == "condensation"),
                "originalHash": self._hash_messages(events),
            }
        except _CodedError as exc:
            return _err(exc.code, exc.error)
        except Exception:
            return _err("internal_error", "內部錯誤")

    def _condense_events(self, events):
        forgotten = set()
        latest = None
        messages = []
        for event in events:
            if event["kind"] == "message":
                messages.append(event)
            else:
                forgotten.update(event.get("forgotten_event_ids") or ())
                latest = event
        active = [e for e in messages if e["event_id"] not in forgotten]
        current_view = _build_view(
            events, max_message_chars=self.max_message_chars,
            max_summary_chars=self.max_summary_chars)
        if _view_size(current_view) <= self.max_size:
            return None, "below_threshold"
        if len(active) <= self.keep_first + self.keep_recent:
            return None, "not_enough_middle"
        middle = active[self.keep_first:len(active) - self.keep_recent]
        if not middle:
            return None, "not_enough_middle"
        previous_summary = latest["summary"] if latest is not None else None
        try:
            prompt = _summary_prompt(
                middle, previous_summary,
                max_message_chars=self.max_message_chars,
                max_summary_chars=self.max_summary_chars,
                max_transcript_chars=self.max_transcript_chars)
        except _CodedError as exc:
            return None, exc.code
        try:
            raw = self.model_fn(prompt)
            if type(raw) is dict:
                raw = raw.get("reply", raw.get("content"))
            if type(raw) is not str or not raw.strip():
                return None, "model_failed"
            summary = _safe_text(raw.strip(), self.max_summary_chars)
            if not summary.strip():
                return None, "model_failed"
        except Exception:
            return None, "model_failed"
        new_event = {
            "event_id": "condensation-" + uuid.uuid4().hex[:16],
            "kind": "condensation",
            "forgotten_event_ids": sorted(
                forgotten | {event["event_id"] for event in middle}),
            "summary": summary,
            "summary_offset": self.keep_first,
        }
        try:
            _build_view(events + [new_event],
                        max_message_chars=self.max_message_chars,
                        max_summary_chars=self.max_summary_chars)
        except _CodedError as exc:
            return None, exc.code
        return new_event, "condensed"

    def condense(self):
        """Attempt at most one condensation; return standardized result dict."""
        bad = self._check_ready()
        if bad:
            return bad
        try:
            events = self._load_events()
            new_event, reason = self._condense_events(events)
            if new_event is None:
                if reason == "model_failed":
                    return _err("summary_failed", "摘要模型失敗，保留原對話")
                if reason in ("below_threshold", "not_enough_middle"):
                    return {
                        "ok": True, "condensed": False, "reason": reason,
                        "messages": _safe_messages(
                            _build_view(
                                events,
                                max_message_chars=self.max_message_chars,
                                max_summary_chars=self.max_summary_chars),
                            self.max_message_chars),
                        "messageCount": sum(
                            1 for e in events if e["kind"] == "message"),
                        "condensationCount": sum(
                            1 for e in events if e["kind"] == "condensation"),
                        "originalHash": self._hash_messages(events),
                    }
                return _err("invalid_state", "condensation could not be planned")
            appended = self.append_condensation(
                forgotten_event_ids=new_event["forgotten_event_ids"],
                summary=new_event["summary"],
                summary_offset=new_event["summary_offset"],
                event_id=new_event["event_id"])
            if not appended.get("ok"):
                return appended
            all_events = self._load_events()
            return {
                "ok": True, "condensed": True, "reason": "condensed",
                "event": appended["event"],
                "messages": _safe_messages(
                    _build_view(
                        all_events,
                        max_message_chars=self.max_message_chars,
                        max_summary_chars=self.max_summary_chars),
                    self.max_message_chars),
                "messageCount": sum(
                    1 for e in all_events if e["kind"] == "message"),
                "condensationCount": sum(
                    1 for e in all_events if e["kind"] == "condensation"),
                "originalHash": self._hash_messages(all_events),
            }
        except _CodedError as exc:
            return _err(exc.code, exc.error)
        except Exception:
            return _err("internal_error", "內部錯誤")

    def prepare_view(self, messages):
        """Sync plain role/content messages and return the model-facing view."""
        bad = self._check_ready()
        if bad:
            return bad
        try:
            if type(messages) is not list or not messages:
                raise _CodedError("invalid_messages",
                                  "messages must be a non-empty list")
            normalized = []
            for item in messages:
                if type(item) is not dict or item.get("role") not in _ROLES:
                    raise _CodedError("invalid_messages", "invalid messages")
                content = item.get("content")
                if type(content) is not str or "\x00" in content:
                    raise _CodedError("invalid_messages", "invalid messages")
                clean = _safe_text(content, self.max_message_chars)
                if not clean.strip():
                    raise _CodedError("invalid_messages", "invalid messages")
                normalized.append({"role": item["role"], "content": clean})
            events = self._load_events()
            existing = [e for e in events if e["kind"] == "message"]
            if len(existing) > len(normalized):
                raise _CodedError("history_mismatch",
                                  "message history shorter than recorded log")
            for index, event in enumerate(existing):
                if (normalized[index]["role"] != event["role"]
                        or normalized[index]["content"] != event["content"]):
                    raise _CodedError("history_mismatch",
                                      "message history diverged from recorded log")
            tag = hashlib.sha256(
                self.stream_key.encode("utf-8")).hexdigest()[:12]
            for index in range(len(existing), len(normalized)):
                self._insert_message_raw(
                    normalized[index]["role"], normalized[index]["content"],
                    f"m{index}-{tag}")
            condensed_result = self.condense()
            if not condensed_result.get("ok"):
                return condensed_result
            out = {
                "ok": True,
                "messages": condensed_result["messages"],
                "condensed": bool(condensed_result.get("condensed")),
                "reason": condensed_result.get("reason", ""),
                "messageCount": condensed_result.get("messageCount", 0),
                "condensationCount": condensed_result.get(
                    "condensationCount", 0),
                "originalHash": condensed_result.get("originalHash", ""),
            }
            if "event" in condensed_result:
                out["event"] = condensed_result["event"]
            return out
        except _CodedError as exc:
            return _err(exc.code, exc.error)
        except Exception:
            return _err("internal_error", "內部錯誤")
