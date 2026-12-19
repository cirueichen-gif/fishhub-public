"""Standalone room replies (Step 143).

Only an explicit mention by the workspace owner (verified person credential)
of an already-joined configured bot in an existing non-archived room creates
durable room reply jobs. Bot-authored messages never create jobs, so bots
cannot wake one another. Jobs persist in rooms.db, recover pending jobs on
restart, survive paused approvals through the existing OwnerApproval137
decision flow, deliver bot replies with a deterministic message delivery id,
and record queryable approval/result notifications.
"""
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import json
import sqlite3
import threading
import time

from agent_loop77 import CancelledError
from conversation_turn128 import MAX_HISTORY, run_conversation_turn
from daemon_host75 import NotificationStore75
from idle_backoff156 import IdleBackoff156, notify_wake
from identity125 import BOT, PERSON, sender_id
from message_events126 import emit_message
from messagewrite102 import MAX_MESSAGE_CHARS
from threads65 import ThreadRoomStore
from tool_context142 import bind_tool_context
from usage_host82 import _identity

ROOM_QUEUE_TABLE = "fish_room_reply_queue143"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS fish_room_reply_queue143 (
    workspace TEXT NOT NULL,
    room_id TEXT NOT NULL,
    trigger_message_id TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    bot_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN (
        'pending', 'running', 'paused', 'done', 'failed', 'cancelled', 'interrupted'
    )),
    turn_id TEXT,
    model_status TEXT,
    delivery_status TEXT,
    event_status TEXT,
    failure_reason TEXT,
    reply_message_id TEXT,
    event_seq INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY(workspace, room_id, trigger_message_id, bot_id)
);
CREATE INDEX IF NOT EXISTS fish_room_reply_queue143_pending
    ON fish_room_reply_queue143(workspace, status, created_at);
CREATE INDEX IF NOT EXISTS fish_room_reply_queue143_turn
    ON fish_room_reply_queue143(workspace, turn_id);
"""


def _now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _connect_rooms(path):
    db = sqlite3.connect(str(path), timeout=15.0, isolation_level=None)
    db.execute("PRAGMA busy_timeout=10000")
    return db


def init_room_reply_schema143(rooms_path):
    with closing(_connect_rooms(rooms_path)) as db:
        db.executescript(_SCHEMA)
        db.commit()


class RoomReplyWorker143:
    def __init__(self, *, workspace, store, runner, model_fn, owner_id,
                 bot_id=None, bot_ids=None, bot_prompts=None,
                 system_prompt="", owner_name=None, events=None,
                 notification_store=None, notifications_path=None,
                 max_items=MAX_HISTORY, poll_interval=0.05,
                 system_context_fn=None):
        self.workspace = _identity(workspace)
        if isinstance(store, ThreadRoomStore):
            self._store = store
        elif isinstance(store, (str, bytes)) or hasattr(store, "__fspath__"):
            self._store = ThreadRoomStore(store)
        else:
            raise ValueError("store must be a ThreadRoomStore or database path")
        if not callable(getattr(runner, "run_turn", None)):
            raise ValueError("runner must provide run_turn")
        if not callable(getattr(runner, "resume_turn", None)):
            raise ValueError("runner must provide resume_turn")
        if not callable(model_fn):
            raise ValueError("model_fn must be callable")
        self._runner = runner
        self._model_fn = model_fn
        self.owner_id = sender_id(owner_id)
        self._bot_id = None if bot_id is None else sender_id(bot_id)
        self._bot_ids = None
        if bot_ids is not None:
            if isinstance(bot_ids, (str, bytes)):
                raise ValueError("bot_ids must be a sequence")
            try:
                ids = [sender_id(item) for item in bot_ids]
            except Exception:
                raise ValueError("invalid bot_ids") from None
            if not ids or len(ids) > 64 or len(set(ids)) != len(ids):
                raise ValueError("invalid bot_ids")
            self._bot_ids = frozenset(ids)
            if self._bot_id is not None and self._bot_id not in self._bot_ids:
                raise ValueError("bot_id not in bot_ids")
        if self._bot_ids is None and self._bot_id is not None:
            self._bot_ids = frozenset({self._bot_id})
        if not self._bot_ids:
            raise ValueError("bot_ids required")
        self._bot_prompts = {}
        if bot_prompts is not None:
            if type(bot_prompts) is not dict:
                raise ValueError("bot_prompts must be a dict")
            for key, value in bot_prompts.items():
                bid = sender_id(key)
                if type(value) is not str:
                    raise ValueError("invalid bot_prompts")
                self._bot_prompts[bid] = value
        if type(system_prompt) is not str:
            raise ValueError("system_prompt must be a string")
        if system_context_fn is not None and not callable(system_context_fn):
            raise ValueError("system_context_fn must be callable")
        if owner_name is not None and (
                type(owner_name) is not str or not owner_name.strip()
                or len(owner_name) > 80
                or any(ord(ch) < 32 for ch in owner_name)):
            raise ValueError("invalid owner_name")
        if type(max_items) is not int or not 1 <= max_items <= 1000:
            raise ValueError("invalid max_items")
        if (type(poll_interval) not in (int, float)
                or isinstance(poll_interval, bool)
                or not 0.01 <= poll_interval <= 60):
            raise ValueError("invalid poll_interval")
        self._system_prompt = system_prompt
        self._system_context_fn = system_context_fn
        self._owner_name = owner_name
        self._max_items = max_items
        self._poll_interval = float(poll_interval)
        self._events = events
        if self._events is not None and not (
                callable(getattr(events, "append", None))
                and callable(getattr(events, "prune", None))):
            raise ValueError("events must be an EventLog92")
        if notification_store is not None:
            if not isinstance(notification_store, NotificationStore75):
                raise ValueError("NotificationStore75 required")
            self._notifications = notification_store
        elif notifications_path is not None:
            self._notifications = NotificationStore75(notifications_path)
        else:
            self._notifications = None
        init_room_reply_schema143(self._store._path)
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._stop_event = threading.Event()
        self._stop_event.set()
        self._running = False
        self._thread = None
        self._active = 0
        self._errors = []

    def _connect(self):
        return _connect_rooms(self._store._path)

    def _now(self):
        return _now_iso()

    @property
    def errors(self):
        with self._lock:
            return list(self._errors)

    def _record_error(self, code):
        with self._lock:
            if len(self._errors) < 100:
                self._errors.append(code)

    def _accepts_bot(self, bot_id):
        return bot_id in (self._bot_ids or ())

    # -- lifecycle ---------------------------------------------------------

    def start(self):
        with self._lock:
            if self._running:
                return self
            if self._thread is not None and self._thread.is_alive():
                raise RuntimeError("room reply worker still stopping")
            try:
                with closing(self._connect()) as db:
                    now = self._now()
                    db.execute(
                        """UPDATE fish_room_reply_queue143
                           SET status='interrupted', failure_reason='interrupted', updated_at=?
                           WHERE workspace=? AND status='running'""",
                        (now, self.workspace))
            except sqlite3.Error:
                raise
            self._stop_event = threading.Event()
            self._running = True
            thread = threading.Thread(
                target=self._loop, args=(self._stop_event,),
                name="RoomReplyWorker143", daemon=True)
            self._thread = thread
        thread.start()
        return self

    def stop(self, timeout=5.0):
        with self._lock:
            self._running = False
            self._stop_event.set()
            self._cond.notify_all()
            thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)
        alive = thread is not None and thread.is_alive()
        with self._lock:
            if not alive:
                self._thread = None
                self._cond.notify_all()
        return not alive

    def wait_idle(self, timeout=5.0):
        deadline = time.monotonic() + timeout
        while True:
            with self._lock:
                active = self._active
            try:
                with closing(self._connect()) as db:
                    pending = db.execute(
                        "SELECT COUNT(*) FROM fish_room_reply_queue143 "
                        "WHERE workspace=? AND status IN ('pending','running')",
                        (self.workspace,)).fetchone()[0]
            except sqlite3.Error:
                pending = 0
            if active == 0 and pending == 0:
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            time.sleep(min(0.03, remaining))

    # -- intake ------------------------------------------------------------

    def offer_room(self, workspace, result):
        """Hook after a stored room HTTP message; only owner person mentions."""
        if workspace != self.workspace or type(result) is not dict:
            return 0
        if result.get("senderKind") != PERSON or result.get("senderId") != self.owner_id:
            return 0
        if result.get("roomId") in (None, "") or result.get("messageId") in (None, ""):
            return 0
        room_id = result.get("roomId")
        message_id = result.get("messageId")
        mentions = result.get("mentionIds")
        if (type(room_id) is not str or not room_id or len(room_id) > 100
                or type(message_id) is not str or not message_id or len(message_id) > 100
                or type(mentions) is not list):
            return 0
        try:
            with closing(self._connect()) as db:
                room = db.execute(
                    "SELECT archived FROM fish_rooms65 WHERE workspace=? AND room_id=?",
                    (self.workspace, room_id)).fetchone()
                if room is None or bool(room[0]):
                    return 0
                members = {r[0] for r in db.execute(
                    "SELECT bot_id FROM fish_room_members65 "
                    "WHERE workspace=? AND room_id=?",
                    (self.workspace, room_id)).fetchall()}
                msg = db.execute(
                    """SELECT sender_kind, sender_id, mention_ids_json
                       FROM fish_room_messages65
                       WHERE workspace=? AND room_id=? AND message_id=?""",
                    (self.workspace, room_id, message_id)).fetchone()
                if (msg is None or msg[0] != PERSON
                        or msg[1] != self.owner_id):
                    return 0
                try:
                    stored_mentions = json.loads(msg[2])
                except Exception:
                    return 0
                if type(stored_mentions) is not list:
                    return 0
                targets = []
                for item in mentions:
                    if type(item) is not str:
                        continue
                    target = item.strip()
                    if not target or target in targets:
                        continue
                    if target not in stored_mentions:
                        continue
                    if not self._accepts_bot(target):
                        continue
                    if target not in members:
                        continue
                    targets.append(target)
                if not targets:
                    return 0
                now = self._now()
                created = 0
                for target in targets:
                    cur = db.execute(
                        """INSERT INTO fish_room_reply_queue143(
                            workspace, room_id, trigger_message_id, owner_id,
                            bot_id, status, turn_id, model_status,
                            delivery_status, event_status, failure_reason,
                            reply_message_id, event_seq, created_at, updated_at
                        ) VALUES(?,?,?,?,?,'pending',NULL,NULL,NULL,NULL,NULL,NULL,NULL,?,?)
                        ON CONFLICT(workspace, room_id, trigger_message_id, bot_id)
                        DO NOTHING""",
                        (self.workspace, room_id, message_id, self.owner_id,
                         target, now, now))
                    created += cur.rowcount
        except sqlite3.Error:
            self._record_error("room offer failed")
            return 0
        if created:
            with self._cond:
                self._cond.notify_all()
        return created

    # -- jobs / approvals --------------------------------------------------

    @staticmethod
    def _row_to_job(row):
        (ws, room_id, trigger_mid, owner_id, bot_id, status, turn_id,
         model_status, delivery_status, event_status, failure_reason,
         reply_message_id, event_seq, created_at, updated_at) = row
        return {
            "workspace": ws,
            "roomId": room_id,
            "threadId": None,
            "channelKind": "room",
            "triggerMessageId": trigger_mid,
            "messageId": trigger_mid,
            "ownerId": owner_id,
            "botId": bot_id,
            "status": status,
            "turnId": turn_id,
            "modelStatus": model_status,
            "deliveryStatus": delivery_status,
            "eventStatus": event_status,
            "failureReason": failure_reason,
            "replyMessageId": reply_message_id,
            "eventSeq": event_seq,
            "createdAt": created_at,
            "updatedAt": updated_at,
        }

    def list_jobs(self):
        try:
            with closing(self._connect()) as db:
                rows = db.execute(
                    """SELECT workspace, room_id, trigger_message_id, owner_id,
                              bot_id, status, turn_id, model_status,
                              delivery_status, event_status, failure_reason,
                              reply_message_id, event_seq, created_at, updated_at
                       FROM fish_room_reply_queue143
                       WHERE workspace=? AND owner_id=?
                       ORDER BY created_at ASC, rowid ASC""",
                    (self.workspace, self.owner_id)).fetchall()
        except sqlite3.Error:
            return []
        return [self._row_to_job(r) for r in rows]

    def _job_by_turn(self, turn_id):
        try:
            with closing(self._connect()) as db:
                row = db.execute(
                    """SELECT workspace, room_id, trigger_message_id, owner_id,
                              bot_id, status, turn_id, model_status,
                              delivery_status, event_status, failure_reason,
                              reply_message_id, event_seq, created_at, updated_at
                       FROM fish_room_reply_queue143
                       WHERE workspace=? AND turn_id=? LIMIT 1""",
                    (self.workspace, turn_id)).fetchone()
        except sqlite3.Error:
            return None
        return self._row_to_job(row) if row is not None else None

    def _job_by_key(self, room_id, message_id, bot_id):
        try:
            with closing(self._connect()) as db:
                row = db.execute(
                    """SELECT workspace, room_id, trigger_message_id, owner_id,
                              bot_id, status, turn_id, model_status,
                              delivery_status, event_status, failure_reason,
                              reply_message_id, event_seq, created_at, updated_at
                       FROM fish_room_reply_queue143
                       WHERE workspace=? AND room_id=? AND trigger_message_id=?
                         AND bot_id=?""",
                    (self.workspace, room_id, message_id, bot_id)).fetchone()
        except sqlite3.Error:
            return None
        return self._row_to_job(row) if row is not None else None

    def _update_job(self, room_id, message_id, bot_id, **fields):
        allowed = {
            "status", "turn_id", "model_status", "delivery_status",
            "event_status", "failure_reason", "reply_message_id", "event_seq",
        }
        if not set(fields) <= allowed:
            raise ValueError("invalid room job update")
        fields = dict(fields)
        fields["updated_at"] = self._now()
        keys = sorted(fields)
        try:
            with closing(self._connect()) as db:
                db.execute(
                    "UPDATE fish_room_reply_queue143 SET "
                    + ",".join(k + "=?" for k in keys)
                    + " WHERE workspace=? AND room_id=? AND trigger_message_id=?"
                      " AND bot_id=?",
                    tuple(fields[k] for k in keys)
                    + (self.workspace, room_id, message_id, bot_id))
        except sqlite3.Error:
            self._record_error("room job update failed")
        with self._cond:
            self._cond.notify_all()

    def has_turn(self, turn_id):
        return self._job_by_turn(turn_id) is not None

    def wait_turn_ready(self, turn_id, *, timeout=10.0):
        if type(turn_id) is not str or not turn_id.strip():
            raise ValueError("invalid turn_id")
        if (type(timeout) not in (int, float) or isinstance(timeout, bool)
                or not 0 < timeout <= 120):
            raise ValueError("invalid timeout")
        gate = getattr(self._runner, "store", None)
        deadline = time.monotonic() + float(timeout)
        while True:
            row = self._job_by_turn(turn_id)
            if row is not None:
                status = row.get("status")
                if status == "paused":
                    turn = None
                    if gate is not None and callable(getattr(gate, "get_turn", None)):
                        try:
                            turn = gate.get_turn(self.workspace, turn_id)
                        except Exception:
                            turn = None
                    if type(turn) is dict and turn.get("status") == "awaiting_approval":
                        return "paused"
                elif status not in ("pending", "running"):
                    return status
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            with self._cond:
                self._cond.wait(timeout=min(0.05, remaining))

    def fail_paused_turn(self, turn_id, *, failure_reason="resume_failed"):
        if type(turn_id) is not str or not turn_id.strip():
            raise ValueError("invalid turn_id")
        if (type(failure_reason) is not str or not failure_reason.strip()
                or len(failure_reason) > 64
                or any(ord(ch) < 32 for ch in failure_reason)):
            raise ValueError("invalid failure_reason")
        row = self._job_by_turn(turn_id)
        if row is None:
            return False
        if row["status"] not in ("paused", "running", "pending"):
            return False
        self._update_job(
            row["roomId"], row["triggerMessageId"], row["botId"],
            status="failed", model_status="failed",
            delivery_status="not_attempted", event_status="not_attempted",
            failure_reason=failure_reason)
        self._record_error("turn failed")
        self._notify(
            row["botId"], "room143:result:" + turn_id, "room_reply_failed",
            "房間回覆失敗", "房間回覆未完成",
            {"roomId": row["roomId"], "triggerMessageId": row["triggerMessageId"],
             "botId": row["botId"], "turnId": turn_id,
             "status": "failed", "failureReason": failure_reason})
        return True

    def resume_turn(self, turn_id, *, cancel_event=None):
        if type(turn_id) is not str or not turn_id.strip():
            raise ValueError("invalid turn_id")
        if not callable(getattr(self._runner, "resume_turn", None)):
            raise ValueError("runner cannot resume turns")
        row = self._job_by_turn(turn_id)
        if row is None:
            raise ValueError("paused turn not found")
        if row["status"] == "done":
            turn = None
            gate = getattr(self._runner, "store", None)
            if gate is not None and callable(getattr(gate, "get_turn", None)):
                try:
                    turn = gate.get_turn(self.workspace, turn_id)
                except Exception:
                    turn = None
            return {
                "status": (turn.get("status") if type(turn) is dict else "completed"),
                "turnId": turn_id,
                "reply": turn.get("finalReply") if type(turn) is dict else None,
                "idempotent": True,
            }
        if row["status"] != "paused":
            raise ValueError("paused turn not found")
        with self._lock:
            row = self._job_by_turn(turn_id)
            if row is None:
                raise ValueError("paused turn not found")
            if row["status"] == "done":
                turn = None
                gate = getattr(self._runner, "store", None)
                if gate is not None and callable(getattr(gate, "get_turn", None)):
                    try:
                        turn = gate.get_turn(self.workspace, turn_id)
                    except Exception:
                        turn = None
                return {
                    "status": (turn.get("status") if type(turn) is dict else "completed"),
                    "turnId": turn_id,
                    "reply": turn.get("finalReply") if type(turn) is dict else None,
                    "idempotent": True,
                }
            if row["status"] != "paused":
                raise ValueError("paused turn not found")
            reason = self._validate_job(row["roomId"], row["triggerMessageId"],
                                        row["botId"])
            if reason is not None:
                self._fail_job(row, reason)
                raise ValueError(reason)
            self._update_job(
                row["roomId"], row["triggerMessageId"], row["botId"],
                status="running")
            try:
                with bind_tool_context(
                        workspace=self.workspace, bot_id=row["botId"],
                        thread_id=None, room_id=row["roomId"],
                        channel_kind="room",
                        trigger_message_id=row["triggerMessageId"]):
                    result = self._runner.resume_turn(
                        self.workspace, turn_id, model_fn=self._model_fn,
                        cancel_event=(cancel_event if cancel_event is not None
                                      else self._stop_event))
            except CancelledError:
                self._update_job(
                    row["roomId"], row["triggerMessageId"], row["botId"],
                    status="interrupted", failure_reason="interrupted")
                raise
            except Exception:
                self._fail_job(row, "model_failed")
                raise
            self._handle_result(row, result)
            return result

    # -- delivery / notifications -----------------------------------------

    def _notify(self, bot_id, dedup_id, kind, title, body="", payload=None):
        if self._notifications is None:
            return None
        try:
            return self._notifications.record(
                workspace=self.workspace, bot_id=bot_id, dedup_id=dedup_id,
                source="room", kind=kind, title=title,
                body=(body or "")[:32768], payload=payload or {})
        except Exception:
            self._record_error("room notification failed")
            return None

    def _approval_id_for_turn(self, turn_id):
        gate = getattr(self._runner, "store", None)
        if gate is None or not callable(getattr(gate, "get_turn", None)):
            return None
        try:
            turn = gate.get_turn(self.workspace, turn_id)
        except Exception:
            return None
        if type(turn) is dict and type(turn.get("pendingApprovalId")) is str:
            return turn.get("pendingApprovalId")
        if callable(getattr(gate, "list_approvals", None)):
            try:
                approvals = gate.list_approvals(self.workspace)
            except Exception:
                approvals = []
            for item in reversed(approvals):
                if (type(item) is dict
                        and item.get("turnId") == turn_id
                        and type(item.get("approvalId")) is str):
                    return item.get("approvalId")
        return None

    def _validate_job(self, room_id, trigger_message_id, bot_id):
        try:
            with closing(self._connect()) as db:
                room = db.execute(
                    "SELECT archived FROM fish_rooms65 WHERE workspace=? AND room_id=?",
                    (self.workspace, room_id)).fetchone()
                if room is None or bool(room[0]):
                    return "room_unavailable"
                member = db.execute(
                    """SELECT 1 FROM fish_room_members65
                       WHERE workspace=? AND room_id=? AND bot_id=?""",
                    (self.workspace, room_id, bot_id)).fetchone()
                if member is None:
                    return "bot_not_member"
                if not self._accepts_bot(bot_id):
                    return "bot_unavailable"
                msg = db.execute(
                    """SELECT sender_kind, sender_id, mention_ids_json
                       FROM fish_room_messages65
                       WHERE workspace=? AND room_id=? AND message_id=?""",
                    (self.workspace, room_id, trigger_message_id)).fetchone()
                if msg is None:
                    return "trigger_unavailable"
                if msg[0] != PERSON or msg[1] != self.owner_id:
                    return "invalid_trigger"
                try:
                    mentions = json.loads(msg[2])
                except Exception:
                    return "invalid_trigger"
                if type(mentions) is not list or bot_id not in mentions:
                    return "invalid_trigger"
        except sqlite3.Error:
            return "store_unavailable"
        return None

    def _deliver_room_reply(self, row, reply, turn_id):
        if type(reply) is not str or not reply.strip():
            self._record_error("reply failed")
            return {"status": "failed", "delivery_status": "failed",
                    "event_status": "not_attempted", "failure_reason": "empty_reply",
                    "reply_message_id": None, "event_seq": None}
        if len(reply) > MAX_MESSAGE_CHARS:
            self._record_error("reply failed")
            return {"status": "failed", "delivery_status": "failed",
                    "event_status": "not_attempted", "failure_reason": "reply_too_long",
                    "reply_message_id": None, "event_seq": None}
        delivery_id = "room143:reply:" + turn_id
        try:
            posted = self._store.post_to_room(
                workspace=self.workspace, bot_id=row["botId"],
                room_id=row["roomId"], message=reply, sender_kind=BOT,
                sender_is_owner=False, delivery_id=delivery_id)
        except Exception:
            self._record_error("reply failed")
            return {"status": "failed", "delivery_status": "failed",
                    "event_status": "not_attempted", "failure_reason": "store_failed",
                    "reply_message_id": None, "event_seq": None}
        mid = posted.get("messageId") if type(posted) is dict else None
        if type(mid) is not str or not mid:
            self._record_error("reply failed")
            return {"status": "failed", "delivery_status": "failed",
                    "event_status": "not_attempted", "failure_reason": "store_failed",
                    "reply_message_id": None, "event_seq": None}
        try:
            with closing(self._connect()) as db:
                stored = db.execute(
                    """SELECT sender_bot_id, message, sender_kind, sender_id
                       FROM fish_room_messages65
                       WHERE workspace=? AND room_id=? AND message_id=?""",
                    (self.workspace, row["roomId"], mid)).fetchone()
        except sqlite3.Error:
            stored = None
        if (stored is None or stored[0] != row["botId"]
                or stored[1] != reply or stored[2] != BOT
                or stored[3] != row["botId"]):
            self._record_error("reply failed")
            return {"status": "failed", "delivery_status": "failed",
                    "event_status": "not_attempted", "failure_reason": "store_verify_failed",
                    "reply_message_id": None, "event_seq": None}
        if self._events is None:
            return {"status": "done", "delivery_status": "delivered",
                    "event_status": "not_applicable", "failure_reason": None,
                    "reply_message_id": mid, "event_seq": None}
        try:
            seq = emit_message(self._events, workspace=self.workspace,
                               scope="room", result=posted)
        except Exception:
            seq = None
        if type(seq) is int and seq >= 1:
            return {"status": "done", "delivery_status": "delivered",
                    "event_status": "sent", "failure_reason": None,
                    "reply_message_id": mid, "event_seq": seq}
        self._record_error("event failed")
        return {"status": "failed", "delivery_status": "delivered",
                "event_status": "failed", "failure_reason": "event_failed",
                "reply_message_id": mid, "event_seq": None}

    def _fail_job(self, row, reason):
        self._update_job(
            row["roomId"], row["triggerMessageId"], row["botId"],
            status="failed", model_status="failed",
            delivery_status="not_attempted", event_status="not_attempted",
            failure_reason=reason)
        self._record_error("room reply failed")
        self._notify(
            row["botId"],
            "room143:result:" + (row.get("turnId") or row["triggerMessageId"]),
            "room_reply_failed", "房間回覆失敗", "房間回覆未完成",
            {"roomId": row["roomId"], "triggerMessageId": row["triggerMessageId"],
             "botId": row["botId"], "turnId": row.get("turnId"),
             "status": "failed", "failureReason": reason})

    def _handle_result(self, row, result):
        if type(result) is not dict:
            self._fail_job(row, "model_failed")
            return
        status = result.get("status")
        turn_id = result.get("turnId") or row.get("turnId")
        if status == "awaiting_approval":
            self._update_job(
                row["roomId"], row["triggerMessageId"], row["botId"],
                status="paused", turn_id=turn_id,
                model_status="awaiting_approval",
                delivery_status="not_attempted", event_status="not_attempted",
                failure_reason=None)
            self._notify(
                row["botId"],
                "room143:approval:" + str(turn_id) + ":" + str(result.get("approvalId")),
                "room_approval_pending", "房間工作需要主人審批",
                "房間工作需要主人審批",
                {"roomId": row["roomId"],
                 "triggerMessageId": row["triggerMessageId"],
                 "botId": row["botId"], "turnId": turn_id,
                 "approvalId": result.get("approvalId"), "status": "paused"})
            return
        if status in ("completed", "denied"):
            outcome = self._deliver_room_reply(row, result.get("reply"), turn_id)
            self._update_job(
                row["roomId"], row["triggerMessageId"], row["botId"],
                status=outcome["status"], turn_id=turn_id,
                model_status=status,
                delivery_status=outcome["delivery_status"],
                event_status=outcome["event_status"],
                failure_reason=outcome["failure_reason"],
                reply_message_id=outcome["reply_message_id"],
                event_seq=outcome["event_seq"])
            if outcome["status"] == "done":
                approval_id = self._approval_id_for_turn(turn_id)
                title = ("房間回覆已拒絕" if status == "denied"
                         else "房間回覆完成")
                self._notify(
                    row["botId"], "room143:result:" + str(turn_id),
                    "room_reply_result", title,
                    result.get("reply") or "",
                    {"roomId": row["roomId"],
                     "triggerMessageId": row["triggerMessageId"],
                     "botId": row["botId"], "turnId": turn_id,
                     "approvalId": approval_id,
                     "replyMessageId": outcome["reply_message_id"],
                     "status": status, "modelStatus": status,
                     "deliveryStatus": "delivered"})
            else:
                self._record_error("reply failed")
                self._notify(
                    row["botId"], "room143:result:" + str(turn_id),
                    "room_reply_failed", "房間回覆失敗", "房間回覆未完成",
                    {"roomId": row["roomId"],
                     "triggerMessageId": row["triggerMessageId"],
                     "botId": row["botId"], "turnId": turn_id,
                     "status": "failed",
                     "failureReason": outcome["failure_reason"]})
            return
        reason = ("max_steps_exceeded" if status == "max_steps_exceeded"
                  else "model_failed")
        self._update_job(
            row["roomId"], row["triggerMessageId"], row["botId"],
            status="failed", turn_id=turn_id, model_status=status or "failed",
            delivery_status="not_attempted", event_status="not_attempted",
            failure_reason=reason)
        self._record_error("turn failed")
        self._notify(
            row["botId"], "room143:result:" + str(turn_id or row["triggerMessageId"]),
            "room_reply_failed", "房間回覆失敗", "房間回覆未完成",
            {"roomId": row["roomId"], "triggerMessageId": row["triggerMessageId"],
             "botId": row["botId"], "turnId": turn_id, "status": "failed",
             "failureReason": reason})

    # -- worker loop -------------------------------------------------------

    def _process_pending(self, row):
        reason = self._validate_job(
            row["roomId"], row["triggerMessageId"], row["botId"])
        if reason is not None:
            self._fail_job(row, reason)
            return
        with closing(self._connect()) as db:
            cur = db.execute(
                """UPDATE fish_room_reply_queue143 SET status='running', updated_at=?
                   WHERE workspace=? AND room_id=? AND trigger_message_id=?
                     AND bot_id=? AND status='pending'""",
                (self._now(), self.workspace, row["roomId"],
                 row["triggerMessageId"], row["botId"]))
            if cur.rowcount != 1:
                return
        try:
            with bind_tool_context(
                    workspace=self.workspace, bot_id=row["botId"],
                    thread_id=None, room_id=row["roomId"],
                    channel_kind="room",
                    trigger_message_id=row["triggerMessageId"]):
                result = run_conversation_turn(
                    self._runner, self._store, workspace=self.workspace,
                    bot_id=row["botId"], model_fn=self._model_fn,
                    room_id=row["roomId"],
                    system_prompt=self._bot_prompts.get(
                        row["botId"], self._system_prompt),
                    owner_id=self.owner_id, owner_name=self._owner_name,
                    max_items=self._max_items,
                    trigger_message_id=row["triggerMessageId"],
                    cancel_event=self._stop_event,
                    system_context_fn=self._system_context_fn)
        except CancelledError:
            self._update_job(
                row["roomId"], row["triggerMessageId"], row["botId"],
                status="interrupted", failure_reason="interrupted")
            return
        except Exception:
            self._fail_job(row, "model_failed")
            return
        finally:
            notify_wake()
        self._handle_result(row, result)

    def _loop(self, stop_event):
        backoff = IdleBackoff156(self._poll_interval)
        while not stop_event.is_set():
            try:
                with closing(self._connect()) as db:
                    rows = db.execute(
                        """SELECT workspace, room_id, trigger_message_id, owner_id,
                                  bot_id, status, turn_id, model_status,
                                  delivery_status, event_status, failure_reason,
                                  reply_message_id, event_seq, created_at, updated_at
                           FROM fish_room_reply_queue143
                           WHERE workspace=? AND status='pending'
                           ORDER BY created_at ASC, rowid ASC LIMIT 20""",
                        (self.workspace,)).fetchall()
                jobs = [self._row_to_job(r) for r in rows]
            except sqlite3.Error:
                self._record_error("room queue read failed")
                jobs = []
            for job in jobs:
                if stop_event.is_set():
                    break
                with self._lock:
                    self._active += 1
                try:
                    self._process_pending(job)
                except Exception:
                    self._record_error("room reply failed")
                finally:
                    with self._lock:
                        self._active = max(0, self._active - 1)
                        self._cond.notify_all()
            if jobs:
                backoff.reset()
                continue
            with self._cond:
                if not stop_event.is_set():
                    delay = backoff.next_delay(active=False)
                    if self._cond.wait(timeout=delay):
                        backoff.reset()


class CompositeReplyWorker143:
    """Combine thread and room workers for OwnerApproval137 resume/list_jobs."""

    def __init__(self, thread_worker, room_worker):
        ws = getattr(thread_worker, "workspace", None)
        if room_worker is not None and getattr(room_worker, "workspace", None) != ws:
            raise ValueError("worker workspace mismatch")
        self.workspace = ws
        self._thread = thread_worker
        self._room = room_worker

    @property
    def durable_owner_id(self):
        return getattr(self._thread, "durable_owner_id", None)

    @property
    def durable_bot_id(self):
        return getattr(self._thread, "durable_bot_id", None)

    @property
    def errors(self):
        errs = list(getattr(self._thread, "errors", []) or [])
        if self._room is not None:
            errs.extend(getattr(self._room, "errors", []) or [])
        return errs

    def offer(self, workspace, result):
        return self._thread.offer(workspace, result)

    def offer_room(self, workspace, result):
        return self._room.offer_room(workspace, result) if self._room is not None else 0

    def start(self):
        self._thread.start()
        if self._room is not None:
            try:
                self._room.start()
            except BaseException:
                try:
                    self._thread.stop()
                except Exception:
                    pass
                raise
        return self

    def stop(self, timeout=5.0):
        ok_room = True
        if self._room is not None:
            ok_room = self._room.stop(timeout=timeout)
        ok_thread = self._thread.stop(timeout=timeout)
        return bool(ok_room and ok_thread)

    def wait_idle(self, timeout=5.0):
        deadline = time.monotonic() + timeout
        ok_thread = self._thread.wait_idle(timeout)
        remaining = max(0.01, deadline - time.monotonic())
        ok_room = self._room.wait_idle(remaining) if self._room is not None else True
        return bool(ok_thread and ok_room)

    def list_jobs(self):
        jobs = list(self._thread.list_jobs())
        if self._room is not None:
            jobs.extend(self._room.list_jobs())
        return jobs

    def _is_room_turn(self, turn_id):
        return self._room is not None and self._room.has_turn(turn_id)

    def wait_turn_ready(self, turn_id, *, timeout=10.0):
        deadline = time.monotonic() + float(timeout)
        gate = getattr(getattr(self._thread, "_runner", None), "store", None)
        while True:
            remaining = deadline - time.monotonic()
            if self._room is not None and self._room.has_turn(turn_id):
                return self._room.wait_turn_ready(
                    turn_id, timeout=max(0.01, remaining))
            turn = None
            if gate is not None and callable(getattr(gate, "get_turn", None)):
                try:
                    turn = gate.get_turn(self.workspace, turn_id)
                except Exception:
                    turn = None
            if type(turn) is dict and turn.get("threadId") is not None:
                return self._thread.wait_turn_ready(
                    turn_id, timeout=max(0.01, remaining))
            if type(turn) is dict and turn.get("threadId") is None:
                if remaining <= 0:
                    return None
                time.sleep(min(0.02, remaining))
                continue
            jobs = [j for j in self._thread.list_jobs()
                    if j.get("turnId") == turn_id]
            if jobs:
                return self._thread.wait_turn_ready(
                    turn_id, timeout=max(0.01, remaining))
            if remaining <= 0:
                return None
            time.sleep(min(0.02, remaining))

    def resume_turn(self, turn_id, *, cancel_event=None):
        if self._is_room_turn(turn_id):
            return self._room.resume_turn(turn_id, cancel_event=cancel_event)
        return self._thread.resume_turn(turn_id, cancel_event=cancel_event)

    def fail_paused_turn(self, turn_id, *, failure_reason="resume_failed"):
        if self._is_room_turn(turn_id):
            return self._room.fail_paused_turn(
                turn_id, failure_reason=failure_reason)
        return self._thread.fail_paused_turn(
            turn_id, failure_reason=failure_reason)
