"""Step 160: live reply deltas on the #41 Home event stream.

The thread reply worker exposes model streaming fragments as reference-free
``message.delta`` events while the reply is still being generated.  Each
fragment carries the thread, bot, a stable ``replyId`` for that reply and a
1-based fragment sequence number; the last fragment is followed by a
``message.delta.done`` event carrying the same ``replyId`` (and the stored
message id when the formal reply was persisted).  Fragments are never written
to the conversation store; the ordinary ``message`` event still announces the
stored reply and may carry the same ``replyId``.

Writes are throttled: a fragment is appended only after at least 32 pending
characters or 50 ms since the previous append (whichever comes first), and any
remainder is flushed when the model call ends.  At most 4000 characters are
put in one event so a single huge provider chunk cannot exceed the event log's
32 KiB payload limit.

Visibility: delta events inherit the thread read rule used by the message
routes: workspace owner, the thread's bot, the thread opener (bot or person),
or a trusted host with no verified principal.  Other principals never see the
fragment text in the JSON page or the SSE stream.

Pure standard library.
"""
from contextlib import closing
import hashlib
from pathlib import Path
import sqlite3
import threading
import time

from message_events126 import emit_event

DELTA_KIND = "message.delta"
DELTA_DONE_KIND = "message.delta.done"
FLUSH_INTERVAL_SECONDS = 0.05
FLUSH_CHARS = 32
MAX_DELTA_CHARS = 4000
THREAD_EVENT_KINDS = (DELTA_KIND, DELTA_DONE_KIND)


def _ref(value, field, limit=128):
    if (type(value) is not str or not value or len(value) > limit
            or any(ord(ch) < 32 for ch in value)):
        raise ValueError("invalid " + field)
    return value


def _digest(*parts):
    return hashlib.sha256(
        "\x00".join(parts).encode("utf-8")).hexdigest()[:40]


class DeltaStream160:
    """Throttled emitter for one model call's reply fragments."""

    def __init__(self, *, log, workspace, thread_id, bot_id, reply_id,
                 clock=None, flush_interval=FLUSH_INTERVAL_SECONDS,
                 flush_chars=FLUSH_CHARS, max_chars=MAX_DELTA_CHARS):
        self._log = log
        self.workspace = workspace
        self.thread_id = _ref(thread_id, "threadId", 100)
        self.bot_id = _ref(bot_id, "botId", 128)
        self.reply_id = _ref(reply_id, "replyId", 128)
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable")
        if (type(flush_interval) not in (int, float)
                or isinstance(flush_interval, bool)
                or not 0 < flush_interval <= 10):
            raise ValueError("invalid flush interval")
        if (type(flush_chars) is not int or isinstance(flush_chars, bool)
                or not 1 <= flush_chars <= 4000):
            raise ValueError("invalid flush chars")
        if (type(max_chars) is not int or isinstance(max_chars, bool)
                or not 1 <= max_chars <= 8000):
            raise ValueError("invalid max chars")
        self._clock = clock or time.monotonic
        self._flush_interval = float(flush_interval)
        self._flush_chars = flush_chars
        self._max_chars = max_chars
        self._lock = threading.RLock()
        self._buffer = ""
        self._last_flush = self._clock()
        self._chunk_seq = 0
        self._emitted_chars = 0
        self._closed = False
        self._done_status = None
        self._done_message_id = None

    @property
    def has_emitted(self):
        with self._lock:
            return self._chunk_seq > 0

    @property
    def has_content(self):
        with self._lock:
            return self._chunk_seq > 0 or bool(self._buffer)

    @property
    def closed(self):
        with self._lock:
            return self._closed

    @property
    def summary(self):
        with self._lock:
            return {
                "replyId": self.reply_id,
                "chunks": self._chunk_seq,
                "chars": self._emitted_chars,
                "done": self._done_status,
                "messageId": self._done_message_id,
            }

    def feed(self, piece):
        """Accept one provider text fragment; never raises."""
        if type(piece) is not str or not piece:
            return 0
        try:
            with self._lock:
                if self._closed:
                    return 0
                self._buffer += piece
                now = self._clock()
                if (len(self._buffer) >= self._flush_chars
                        or now - self._last_flush >= self._flush_interval):
                    return self._flush_locked()
            return 0
        except Exception:
            return 0

    def _emit_chunk_locked(self, chunk):
        if not chunk:
            return 0
        self._chunk_seq += 1
        seq = self._chunk_seq
        data = {
            "type": DELTA_KIND,
            "threadId": self.thread_id,
            "botId": self.bot_id,
            "replyId": self.reply_id,
            "seq": seq,
            "offset": self._emitted_chars,
            "delta": chunk,
        }
        key = "dl:" + _digest(self.workspace, self.thread_id,
                              self.reply_id, str(seq))
        emit_event(self._log, workspace=self.workspace, kind=DELTA_KIND,
                   data=data, key=key)
        self._emitted_chars += len(chunk)
        return 1

    def _flush_locked(self):
        if not self._buffer:
            return 0
        emitted = 0
        while len(self._buffer) >= self._max_chars:
            chunk = self._buffer[:self._max_chars]
            self._buffer = self._buffer[self._max_chars:]
            emitted += self._emit_chunk_locked(chunk)
        if len(self._buffer) >= self._flush_chars or \
                self._clock() - self._last_flush >= self._flush_interval:
            chunk = self._buffer
            self._buffer = ""
            emitted += self._emit_chunk_locked(chunk)
        self._last_flush = self._clock()
        return emitted

    def finish(self, status="completed", message_id=None):
        """Flush pending text and append the closing event; never raises."""
        if type(status) is not str or not status or len(status) > 32:
            status = "failed"
        if message_id is not None:
            if (type(message_id) is not str or not message_id
                    or len(message_id) > 100
                    or any(ord(ch) < 32 for ch in message_id)):
                message_id = None
        try:
            with self._lock:
                if self._closed:
                    return self.summary
                # Final flush always writes the remainder.
                while self._buffer:
                    chunk = self._buffer[:self._max_chars]
                    self._buffer = self._buffer[self._max_chars:]
                    self._emit_chunk_locked(chunk)
                self._closed = True
                self._done_status = status
                self._done_message_id = message_id
                if self._chunk_seq > 0:
                    data = {
                        "type": DELTA_DONE_KIND,
                        "threadId": self.thread_id,
                        "botId": self.bot_id,
                        "replyId": self.reply_id,
                        "seq": self._chunk_seq,
                        "status": status,
                    }
                    if message_id is not None:
                        data["messageId"] = message_id
                    key = "dd:" + _digest(self.workspace, self.thread_id,
                                          self.reply_id)
                    emit_event(self._log, workspace=self.workspace,
                               kind=DELTA_DONE_KIND, data=data, key=key)
                return self.summary
        except Exception:
            return self.summary

    def flush(self):
        """Write any pending text as delta events without closing."""
        try:
            with self._lock:
                if self._closed:
                    return self.summary
                while self._buffer:
                    chunk = self._buffer[:self._max_chars]
                    self._buffer = self._buffer[self._max_chars:]
                    self._emit_chunk_locked(chunk)
                self._last_flush = self._clock()
                return self.summary
        except Exception:
            return self.summary


class DeltaSession160:
    """Per-turn collection of reply streams; one active model call at a time."""

    def __init__(self, *, log, workspace, thread_id, bot_id, clock=None):
        self._log = log
        self._workspace = workspace
        self._thread_id = _ref(thread_id, "threadId", 100)
        self._bot_id = _ref(bot_id, "botId", 128)
        self._clock = clock
        self._lock = threading.RLock()
        self._sinks = {}
        self._order = []
        self._current = None
        self._last_reply_id = None

    def start_call(self, reply_id):
        with self._lock:
            if self._current is not None and not self._current.closed:
                self._current.finish(status="superseded")
            sink = DeltaStream160(
                log=self._log, workspace=self._workspace,
                thread_id=self._thread_id, bot_id=self._bot_id,
                reply_id=reply_id, clock=self._clock)
            self._sinks[reply_id] = sink
            self._order.append(sink)
            self._current = sink
            self._last_reply_id = reply_id
            return sink

    @property
    def last_reply_id(self):
        with self._lock:
            return self._last_reply_id

    @property
    def last_streamed(self):
        with self._lock:
            return self._current is not None and self._current.has_content

    def finish_reply(self, reply_id, *, status="completed", message_id=None):
        with self._lock:
            sink = self._sinks.get(reply_id)
        if sink is None:
            return None
        return sink.finish(status=status, message_id=message_id)

    def flush_reply(self, reply_id):
        with self._lock:
            sink = self._sinks.get(reply_id)
        if sink is None:
            return None
        return sink.flush()

    def finish_open(self, status="failed"):
        with self._lock:
            sinks = [sink for sink in self._order if not sink.closed]
        for sink in sinks:
            sink.finish(status=status)
        return len(sinks)


def _thread_allowed(rooms_path, workspace, principal_kind, principal_id,
                    is_owner, thread_id):
    """Return True iff the verified principal may read the thread.

    Mirrors messagepage97.thread_messages_page's access rule.  A missing store
    or schema never grants access to a restricted principal.
    """
    if principal_kind == "person" and is_owner:
        return True
    if not rooms_path:
        return False
    try:
        path = Path(rooms_path).resolve().as_uri()
        db = sqlite3.connect(path + "?mode=ro", uri=True, timeout=2)
    except sqlite3.Error:
        return False
    try:
        with closing(db):
            row = db.execute(
                """SELECT bot_id, opened_by, owner_kind FROM fish_threads65
                   WHERE workspace=? AND thread_id=?""",
                (workspace, thread_id)).fetchone()
    except sqlite3.Error:
        return False
    if row is None:
        return False
    bot_id, opener, owner_kind = row
    is_opener = owner_kind == principal_kind and opener == principal_id
    if principal_kind == "person":
        return bool(is_owner or is_opener)
    return bool(bot_id == principal_id or is_opener)


def event_visible_to_principal(event, *, rooms_path, workspace,
                               principal_present, principal_kind,
                               principal_id, is_owner):
    """Apply the thread ACL to thread message and reply-delta events.

    Events without thread scope keep the existing endpoint-level permission
    (owner/authorized workspace reader or trusted host).  A trusted host with
    no verified principal (token-only mode, tests) sees everything.
    """
    if type(event) is not dict:
        return False
    kind = event.get("kind")
    data = event.get("data")
    if type(data) is not dict:
        return False
    if kind in THREAD_EVENT_KINDS:
        thread_scoped = True
    elif kind == "message" and data.get("scope") == "thread":
        thread_scoped = True
    else:
        return True
    if not thread_scoped:
        return True
    if principal_present is not True:
        return True
    thread_id = data.get("threadId")
    if (type(thread_id) is not str or not thread_id
            or len(thread_id) > 100):
        return False
    return _thread_allowed(rooms_path, workspace, principal_kind,
                           principal_id, bool(is_owner), thread_id)
