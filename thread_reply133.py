"""Trusted-host thread reply pipeline (Step 133, RC4 delivery audit + worker lock).

The default-off pipeline wires the existing Step 128 conversation turn runner
to owner-authored thread messages stored through the loopback HTTP API:

* Only a trusted host constructs this object and injects ``runner``,
  ``model_fn``, ``owner_id`` and (optionally) the event log and bot id.
  Nothing in an HTTP request can choose the model, tools, permissions, owner
  or runner.
* Responses are written as the thread's designated bot (or the configured
  ``bot_id`` only), in the same thread, with a deterministic delivery id tied
  to the turn id and one message SSE event. Turn events come from the same
  injected runner/event log and carry the same threadId.
* Only messages attributed to ``owner_id`` with sender kind ``person`` are
  answered. Bot messages (including this bot's own replies) and guests are
  ignored, so there is no self-reply loop and no guest-triggered model call.
* Durable acceptance (RC3): when enabled, EventApi93 passes
  ``durable_reply_owner``/``durable_reply_bot`` to the store, which inserts a
  pending job row in the same SQLite transaction as the owner's new thread
  message (including a new thread's first message). Accepted-but-not-started
  jobs survive stop/crash and are recovered once by the next start or a new
  worker without relying on a client resend. Jobs already started (running,
  paused, done, cancelled, failed) are never rerun; a leftover running row is
  marked ``interrupted`` after the exclusive worker lock is acquired. Enabling
  the pipeline later never backfills old messages.
* Delivery audit (RC4): model completion, message delivery and event
  notification are separate recorded facts (``modelStatus``,
  ``deliveryStatus``, ``eventStatus``, ``failureReason``, ``replyMessageId``,
  ``eventSeq`` in ``list_jobs()``). A job becomes ``done`` only after the
  reply is verified present in the thread store and its reference-only message
  event is appended (or events are not configured). Closed threads, blank or
  over-long replies, store failures and verification failures leave the job
  ``failed`` with delivery_status=failed; event failure after persistence
  leaves delivery_status=delivered and event_status=failed. Model output is
  never rerun by a delivery retry; the deterministic delivery id and event
  dedupe key keep an already-persisted reply from being written again.
* Exclusive worker lock (RC4): start() acquires a non-blocking OS lock beside
  the rooms database scoped to the workspace (plus an in-process registry), so
  a second live worker on the same database/workspace is refused instead of
  marking the first worker's running job interrupted. stop() releases the
  lock; the next worker can then take over. Recovery only marks leftover
  running rows interrupted after acquiring that exclusive lock.
* A turn that pauses for approval (``awaiting_approval``) posts no reply and
  no terminal event; its queue row is ``paused`` with the turn id and remains
  resumable through ``resume_turn`` even by a new worker. A cancelled resume
  re-raises CancelledError and leaves the row/turn resumable (the runner's
  non-terminal ``interrupted`` contract), while a completed/denied resume is
  delivered and audited exactly like an ordinary reply.

Pure standard library; no background work starts until start() is called.
"""
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import inspect
import os
from pathlib import Path
import sqlite3
import threading
import time

try:
    import msvcrt
except ImportError:  # pragma: no cover - POSIX uses fcntl
    msvcrt = None
try:
    import fcntl
except ImportError:  # pragma: no cover - Windows uses msvcrt
    fcntl = None

from agent_loop77 import CancelledError
from conversation_turn128 import MAX_HISTORY, run_conversation_turn
from idle_backoff156 import notify_wake
from identity125 import BOT, PERSON, message_columns, sender_id
from message_delta160 import DeltaSession160
from message_events126 import emit_message
from messagewrite102 import MAX_MESSAGE_CHARS, post_thread_message
from threads65 import ThreadRoomStore
from usage_host82 import _identity

_REPLY_STATUSES = ("completed", "denied")
MAX_REPLY_CHARS = MAX_MESSAGE_CHARS
_ACTIVE_LOCK = threading.Lock()
_ACTIVE_WORKERS = set()


class ThreadReply133:
    """Default swappable pipeline accepted by SessionDaemon112(thread_reply=...)."""

    def __init__(self, *, workspace, store, runner, model_fn, owner_id,
                 events=None, bot_id=None, bot_ids=None, bot_prompts=None,
                 system_prompt="", owner_name=None, max_items=MAX_HISTORY,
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
        self._bot_prompts = {}
        if bot_prompts is not None:
            if type(bot_prompts) is not dict:
                raise ValueError("bot_prompts must be a dict")
            for key, value in bot_prompts.items():
                try:
                    bid = sender_id(key)
                except Exception:
                    raise ValueError("invalid bot_prompts") from None
                if type(value) is not str:
                    raise ValueError("invalid bot_prompts")
                self._bot_prompts[bid] = value
        if type(system_prompt) is not str:
            raise ValueError("system_prompt must be a string")
        if system_context_fn is not None and not callable(system_context_fn):
            raise ValueError("system_context_fn must be callable")
        if owner_name is not None:
            if (type(owner_name) is not str or not owner_name.strip()
                    or len(owner_name) > 80
                    or any(ord(ch) < 32 for ch in owner_name)):
                raise ValueError("invalid owner_name")
        if type(max_items) is not int or not 1 <= max_items <= 1000:
            raise ValueError("invalid max_items")
        self._system_prompt = system_prompt
        self._system_context_fn = system_context_fn
        self._owner_name = owner_name
        self._max_items = max_items

        if events is None:
            events = getattr(runner, "events", None)
        if events is not None:
            if not (callable(getattr(events, "append", None))
                    and callable(getattr(events, "prune", None))):
                raise ValueError("events must be an EventLog92")
            if hasattr(runner, "events"):
                if runner.events is None:
                    runner.events = events
                elif runner.events is not events:
                    raise ValueError("events must match runner events")
        self._events = events

        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._queue = []
        self._scheduled = set()
        self._active = 0
        self._paused = {}
        self._reply_deltas = {}
        self._thread_locks = {}
        self._errors = []
        self._thread = None
        self._running = False
        self._stop_event = threading.Event()
        self._stop_event.set()
        self._lock_handle = None
        self._lock_key = None
        self._lock_path = None

    # -- public state ------------------------------------------------------

    @property
    def durable_owner_id(self):
        return self.owner_id

    @property
    def durable_bot_id(self):
        return self._bot_id

    def _accepts_bot(self, bot_id):
        if self._bot_ids is not None:
            return bot_id in self._bot_ids
        return self._bot_id is None or bot_id == self._bot_id

    def list_jobs(self):
        """Durable reply jobs of this worker's workspace/owner for audit."""
        try:
            with closing(self._store._connect()) as db:
                rows = db.execute(
                    """SELECT workspace, thread_id, trigger_message_id, owner_id,
                              bot_id, status, turn_id, model_status,
                              delivery_status, event_status, failure_reason,
                              reply_message_id, event_seq, created_at, updated_at
                       FROM fish_thread_reply_queue133
                       WHERE workspace=? AND owner_id=?
                       ORDER BY created_at ASC, rowid ASC""",
                    (self.workspace, self.owner_id)).fetchall()
        except sqlite3.Error:
            return []
        return [{
            "workspace": row[0],
            "threadId": row[1],
            "messageId": row[2],
            "ownerId": row[3],
            "botId": row[4],
            "status": row[5],
            "turnId": row[6],
            "modelStatus": row[7],
            "deliveryStatus": row[8],
            "eventStatus": row[9],
            "failureReason": row[10],
            "replyMessageId": row[11],
            "eventSeq": row[12],
            "createdAt": row[13],
            "updatedAt": row[14],
        } for row in rows]

    # -- lifecycle / exclusive worker lock --------------------------------

    def _acquire_worker_lock(self):
        db_path = os.path.abspath(os.fspath(self._store._path))
        key = (os.path.normcase(db_path), self.workspace)
        digest = hashlib.sha256(self.workspace.encode("utf-8")).hexdigest()[:16]
        lock_path = Path(db_path + ".threadreply133." + digest + ".lock")
        with _ACTIVE_LOCK:
            if key in _ACTIVE_WORKERS:
                raise RuntimeError("reply worker already active for this workspace")
            handle = open(lock_path, "a+b")
            try:
                if msvcrt is not None:
                    handle.seek(0, os.SEEK_END)
                    if handle.tell() == 0:
                        handle.write(b"0")
                        handle.flush()
                    handle.seek(0)
                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                elif fcntl is not None:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                else:
                    raise RuntimeError("worker locking unsupported")
            except OSError:
                handle.close()
                raise RuntimeError("reply worker already active for this workspace") from None
            _ACTIVE_WORKERS.add(key)
            self._lock_key = key
            self._lock_path = lock_path
            self._lock_handle = handle

    def _release_worker_lock(self):
        handle = self._lock_handle
        key = self._lock_key
        if handle is None:
            return
        try:
            if msvcrt is not None:
                try:
                    handle.seek(0)
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            elif fcntl is not None:
                try:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                except OSError:
                    pass
        finally:
            try:
                handle.close()
            except OSError:
                pass
            with _ACTIVE_LOCK:
                if key is not None:
                    _ACTIVE_WORKERS.discard(key)
            self._lock_handle = None
            self._lock_key = None
            self._lock_path = None

    def start(self):
        with self._lock:
            if self._running:
                return self
            if self._thread is not None and self._thread.is_alive():
                raise RuntimeError("reply worker still stopping")
        try:
            self._acquire_worker_lock()
            with self._lock:
                recovered = self._recover_on_start()
                self._queue.clear()
                self._scheduled.clear()
                for workspace, thread_id, message_id in recovered["pending"]:
                    self._schedule_locked(workspace, thread_id, message_id)
                for (workspace, turn_id), context in recovered["paused"].items():
                    self._paused[(workspace, turn_id)] = context
                stop_event = threading.Event()
                self._stop_event = stop_event
                self._running = True
                thread = threading.Thread(
                    target=self._worker_loop, args=(stop_event,),
                    name="ThreadReply133", daemon=True)
                self._thread = thread
            thread.start()
        except BaseException:
            with self._lock:
                self._running = False
            self._release_worker_lock()
            raise
        return self

    def stop(self, timeout=5.0):
        with self._lock:
            self._running = False
            self._stop_event.set()
            self._queue.clear()
            self._scheduled.clear()
            self._cond.notify_all()
            thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)
        alive = thread is not None and thread.is_alive()
        with self._lock:
            if not alive:
                self._thread = None
                self._cond.notify_all()
        if not alive:
            self._release_worker_lock()
        return not alive

    def wait_idle(self, timeout=5.0):
        deadline = time.monotonic() + timeout
        with self._cond:
            while self._active or self._queue:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(timeout=min(0.05, remaining))
            return True

    @property
    def errors(self):
        with self._lock:
            return list(self._errors)

    # -- durable queue helpers --------------------------------------------

    @staticmethod
    def _now():
        return datetime.now(timezone.utc).isoformat(timespec="microseconds")

    def _schedule_locked(self, workspace, thread_id, message_id):
        key = (workspace, thread_id, message_id)
        if key in self._scheduled:
            return
        self._scheduled.add(key)
        self._queue.append(key)
        self._cond.notify_all()

    def _recover_on_start(self):
        """Recover after acquiring the workspace worker lock only."""
        now = self._now()
        pending = []
        paused = {}
        event_failed = []
        with closing(self._store._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute(
                    """UPDATE fish_thread_reply_queue133
                       SET status='interrupted', failure_reason='interrupted', updated_at=?
                       WHERE workspace=? AND owner_id=? AND status='running'""",
                    (now, self.workspace, self.owner_id))
                rows = db.execute(
                    """SELECT thread_id, trigger_message_id, bot_id, status, turn_id,
                              reply_message_id, failure_reason
                       FROM fish_thread_reply_queue133
                       WHERE workspace=? AND owner_id=?
                         AND (status IN ('pending', 'paused')
                              OR (status='failed' AND failure_reason='event_failed'
                                  AND reply_message_id IS NOT NULL))
                       ORDER BY created_at ASC, rowid ASC""",
                    (self.workspace, self.owner_id)).fetchall()
                db.execute("COMMIT")
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise
        for thread_id, message_id, bot_id, status, turn_id, reply_mid, reason in rows:
            if bot_id is not None and not self._accepts_bot(bot_id):
                continue
            if status == "pending":
                pending.append((self.workspace, thread_id, message_id))
            elif status == "paused" and type(turn_id) is str and turn_id:
                paused[(self.workspace, turn_id)] = {
                    "thread_id": thread_id,
                    "bot_id": bot_id,
                }
            elif status == "failed" and reason == "event_failed" and reply_mid:
                event_failed.append((thread_id, message_id, reply_mid))
        for thread_id, message_id, reply_mid in event_failed:
            self._retry_stored_event(thread_id, message_id, reply_mid)
        return {"pending": pending, "paused": paused}

    def _retry_stored_event(self, thread_id, message_id, reply_message_id):
        """Re-append only the SSE event for an already persisted reply."""
        if self._events is None:
            return False
        try:
            with closing(self._store._connect()) as db:
                kind_sql, id_sql = message_columns(db, "fish_thread_messages65")
                row = db.execute(
                    "SELECT message_id, " + kind_sql + ", " + id_sql + ", created_at "
                    "FROM fish_thread_messages65 WHERE workspace=? AND thread_id=? "
                    "AND message_id=?",
                    (self.workspace, thread_id, reply_message_id)).fetchone()
        except sqlite3.Error:
            return False
        if row is None:
            return False
        result = {
            "messageId": row[0],
            "threadId": thread_id,
            "senderKind": row[1],
            "senderId": row[2],
            "createdAt": row[3],
        }
        try:
            seq = emit_message(self._events, workspace=self.workspace,
                               scope="thread", result=result)
        except Exception:
            seq = None
        if type(seq) is not int or seq < 1:
            return False
        now = self._now()
        try:
            with closing(self._store._connect()) as db:
                cur = db.execute(
                    """UPDATE fish_thread_reply_queue133
                       SET status='done', event_status='sent', event_seq=?,
                           failure_reason=NULL, updated_at=?
                       WHERE workspace=? AND owner_id=? AND thread_id=?
                         AND trigger_message_id=? AND status='failed'
                         AND failure_reason='event_failed'""",
                    (seq, now, self.workspace, self.owner_id, thread_id, message_id))
                return cur.rowcount == 1
        except sqlite3.Error:
            return False

    def _claim_pending(self, workspace, thread_id, message_id):
        now = self._now()
        try:
            with closing(self._store._connect()) as db:
                cur = db.execute(
                    """UPDATE fish_thread_reply_queue133
                       SET status='running', updated_at=?
                       WHERE workspace=? AND thread_id=? AND trigger_message_id=?
                         AND owner_id=? AND status='pending'""",
                    (now, workspace, thread_id, message_id, self.owner_id))
                return cur.rowcount == 1
        except sqlite3.Error:
            return False

    def _revert_to_pending(self, workspace, thread_id, message_id):
        now = self._now()
        try:
            with closing(self._store._connect()) as db:
                cur = db.execute(
                    """UPDATE fish_thread_reply_queue133
                       SET status='pending', updated_at=?
                       WHERE workspace=? AND thread_id=? AND trigger_message_id=?
                         AND owner_id=? AND status='running'""",
                    (now, workspace, thread_id, message_id, self.owner_id))
                return cur.rowcount == 1
        except sqlite3.Error:
            return False

    def _record_model_result(self, workspace, thread_id, message_id, turn_id, model_status):
        now = self._now()
        try:
            with closing(self._store._connect()) as db:
                cur = db.execute(
                    """UPDATE fish_thread_reply_queue133
                       SET model_status=?, turn_id=COALESCE(?, turn_id), updated_at=?
                       WHERE workspace=? AND thread_id=? AND trigger_message_id=?
                         AND owner_id=? AND status='running'""",
                    (model_status, turn_id, now, workspace, thread_id, message_id,
                     self.owner_id))
                return cur.rowcount == 1
        except sqlite3.Error:
            return False

    def _finalize_running(self, workspace, thread_id, message_id, *,
                          status, model_status, delivery_status, event_status,
                          failure_reason, reply_message_id, event_seq, turn_id=None):
        now = self._now()
        changed = False
        try:
            with closing(self._store._connect()) as db:
                cur = db.execute(
                    """UPDATE fish_thread_reply_queue133
                       SET status=?, model_status=?, delivery_status=?, event_status=?,
                           failure_reason=?, reply_message_id=?, event_seq=?,
                           turn_id=COALESCE(?, turn_id), updated_at=?
                       WHERE workspace=? AND thread_id=? AND trigger_message_id=?
                         AND owner_id=? AND status='running'""",
                    (status, model_status, delivery_status, event_status,
                     failure_reason, reply_message_id, event_seq, turn_id, now,
                     workspace, thread_id, message_id, self.owner_id))
                changed = cur.rowcount == 1
        except sqlite3.Error:
            changed = False
        self._notify_state()
        return changed

    def _finalize_paused(self, workspace, turn_id, *, status, model_status,
                         delivery_status, event_status, failure_reason,
                         reply_message_id, event_seq):
        now = self._now()
        changed = False
        try:
            with closing(self._store._connect()) as db:
                cur = db.execute(
                    """UPDATE fish_thread_reply_queue133
                       SET status=?, model_status=?, delivery_status=?, event_status=?,
                           failure_reason=?, reply_message_id=?, event_seq=?, updated_at=?
                       WHERE workspace=? AND owner_id=? AND turn_id=?
                         AND (status='paused'
                              OR (status='failed'
                                  AND model_status IN ('completed', 'denied')))""",
                    (status, model_status, delivery_status, event_status,
                     failure_reason, reply_message_id, event_seq, now,
                     workspace, self.owner_id, turn_id))
                changed = cur.rowcount == 1
        except sqlite3.Error:
            changed = False
        self._notify_state()
        return changed

    def _set_resume_paused(self, workspace, turn_id):
        now = self._now()
        try:
            with closing(self._store._connect()) as db:
                db.execute(
                    """UPDATE fish_thread_reply_queue133
                       SET status='paused', model_status='awaiting_approval',
                           delivery_status='not_attempted', event_status='not_attempted',
                           failure_reason=NULL, reply_message_id=NULL, event_seq=NULL,
                           updated_at=?
                       WHERE workspace=? AND owner_id=? AND turn_id=?
                         AND status IN ('paused', 'failed')""",
                    (now, workspace, self.owner_id, turn_id))
        except sqlite3.Error:
            pass
        self._notify_state()

    def _notify_state(self):
        with self._cond:
            self._cond.notify_all()

    def wait_turn_ready(self, turn_id, *, timeout=10.0):
        """Wait until a turn's queue job is paused with resume context ready,
        or has reached a terminal state. Returns the job status or None."""
        if type(turn_id) is not str or not turn_id.strip():
            raise ValueError("invalid turn_id")
        if (type(timeout) not in (int, float) or isinstance(timeout, bool)
                or not 0 < timeout <= 120):
            raise ValueError("invalid timeout")
        deadline = time.monotonic() + float(timeout)
        while True:
            jobs = [job for job in self.list_jobs() if job.get("turnId") == turn_id]
            if jobs:
                status = jobs[-1].get("status")
                if status == "paused":
                    with self._lock:
                        if (self.workspace, turn_id) in self._paused:
                            return status
                elif status not in ("pending", "running"):
                    return status
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            with self._cond:
                self._cond.wait(timeout=min(0.1, remaining))

    # -- intake ------------------------------------------------------------

    @staticmethod
    def _normalize_result(result):
        if type(result) is not dict:
            return None
        if type(result.get("initialMessage")) is dict:
            item = dict(result["initialMessage"])
            item.setdefault("threadId", result.get("threadId"))
            return item
        return result

    def offer(self, workspace, result):
        """Persist/queue one stored HTTP thread-message result (non-blocking)."""
        item = self._normalize_result(result)
        if workspace != self.workspace or item is None:
            return False
        if item.get("deduped") is True:
            return False
        thread_id = item.get("threadId")
        message_id = item.get("messageId")
        if (type(thread_id) is not str or not thread_id or len(thread_id) > 100
                or any(ord(ch) < 32 for ch in thread_id)):
            return False
        if (type(message_id) is not str or not message_id or len(message_id) > 100
                or any(ord(ch) < 32 for ch in message_id)):
            return False
        if item.get("senderKind") != PERSON or item.get("senderId") != self.owner_id:
            return False
        meta = self._thread_meta(self.workspace, thread_id)
        if meta is None:
            return False
        bot_id, status = meta
        if status == "closed":
            return False
        if not self._accepts_bot(bot_id):
            return False
        now = self._now()
        try:
            with closing(self._store._connect()) as db:
                db.execute(
                    """INSERT INTO fish_thread_reply_queue133(
                        workspace, thread_id, trigger_message_id, owner_id, bot_id,
                        status, turn_id, created_at, updated_at
                    ) VALUES(?,?,?,?,?,'pending',NULL,?,?)
                    ON CONFLICT(workspace, thread_id, trigger_message_id) DO NOTHING""",
                    (self.workspace, thread_id, message_id, self.owner_id,
                     bot_id, now, now))
                row = db.execute(
                    """SELECT status FROM fish_thread_reply_queue133
                       WHERE workspace=? AND thread_id=? AND trigger_message_id=?""",
                    (self.workspace, thread_id, message_id)).fetchone()
        except sqlite3.Error:
            return False
        if row is None or row[0] != "pending":
            return False
        with self._lock:
            if self._running:
                self._schedule_locked(self.workspace, thread_id, message_id)
        return True

    # -- worker ------------------------------------------------------------

    def _worker_loop(self, stop_event):
        while True:
            with self._cond:
                while not self._queue and not stop_event.is_set():
                    self._cond.wait(timeout=0.5)
                if stop_event.is_set():
                    self._queue.clear()
                    self._scheduled.clear()
                    self._cond.notify_all()
                    return
                workspace, thread_id, message_id = self._queue.pop(0)
                self._active += 1
                self._cond.notify_all()
            try:
                if not stop_event.is_set():
                    self._process(workspace, thread_id, message_id, stop_event)
            except CancelledError:
                pass
            except Exception:
                self._record_error("reply failed")
            finally:
                with self._cond:
                    self._active = max(0, self._active - 1)
                    self._scheduled.discard((workspace, thread_id, message_id))
                    self._cond.notify_all()
                notify_wake()

    def _record_error(self, code):
        with self._lock:
            if len(self._errors) < 100:
                self._errors.append(code)

    def _thread_lock(self, thread_id):
        with self._lock:
            lock = self._thread_locks.get(thread_id)
            if lock is None:
                lock = self._thread_locks[thread_id] = threading.RLock()
            return lock

    def _thread_meta(self, workspace, thread_id):
        try:
            with closing(self._store._connect()) as db:
                row = db.execute(
                    "SELECT bot_id, status FROM fish_threads65 "
                    "WHERE workspace=? AND thread_id=?",
                    (workspace, thread_id),
                ).fetchone()
        except sqlite3.Error:
            return None
        if row is None:
            return None
        return row[0], row[1]

    def _delta_session(self, workspace, thread_id, bot_id):
        if self._events is None:
            return None
        try:
            return DeltaSession160(
                log=self._events, workspace=workspace, thread_id=thread_id,
                bot_id=bot_id)
        except Exception:
            return None

    def _finish_delta(self, delta, status="failed", reply_id=None,
                      message_id=None):
        if delta is None:
            return None
        try:
            if reply_id is not None:
                return delta.finish_reply(
                    reply_id, status=status, message_id=message_id)
            return delta.finish_open(status=status)
        except Exception:
            return None

    def _wrap_model_fn(self, delta):
        """Pass a per-turn on_delta sink only to model functions accepting it."""
        original = self._model_fn
        params = None
        accepts_kwargs = False
        try:
            params = inspect.signature(original).parameters
            accepts_kwargs = any(
                p.kind == p.VAR_KEYWORD for p in params.values())
        except (TypeError, ValueError):
            params = {}
        supports_delta = bool(params is not None and (
            "on_delta" in params or accepts_kwargs))

        def accepts(name):
            return bool(params is not None and (
                name in params or accepts_kwargs))

        def wrapped(messages, cancel_event=None, call_context=None):
            sink = None
            if delta is not None and supports_delta:
                ctx = call_context if type(call_context) is dict else {}
                turn_id = ctx.get("turnId")
                if type(turn_id) is not str or not turn_id:
                    turn_id = "turn-" + str(time.monotonic_ns())
                step = ctx.get("step")
                reply_id = (turn_id if step in (0, None)
                            else "%s:%s" % (turn_id, step))
                if len(reply_id) > 128:
                    reply_id = reply_id[:128]
                sink = delta.start_call(reply_id)
            kwargs = {}
            if accepts("cancel_event"):
                kwargs["cancel_event"] = cancel_event
            if call_context is not None and accepts("call_context"):
                kwargs["call_context"] = call_context
            if sink is not None:
                kwargs["on_delta"] = sink.feed
            try:
                result = original(messages, **kwargs)
            except BaseException:
                if sink is not None:
                    try:
                        sink.finish(status="failed")
                    except Exception:
                        pass
                raise
            # Flush any throttled remainder before the agent loop emits its
            # terminal "completed" turn event, so every delta precedes both
            # completed and the formal message event.
            if sink is not None:
                try:
                    sink.flush()
                except Exception:
                    pass
            return result

        return wrapped

    def _process(self, workspace, thread_id, message_id, cancel_event):
        with self._thread_lock(thread_id):
            if cancel_event.is_set():
                return
            delta = None
            if not self._claim_pending(workspace, thread_id, message_id):
                return
            try:
                meta = self._thread_meta(workspace, thread_id)
                if meta is None:
                    self._finalize_running(
                        workspace, thread_id, message_id, status="failed",
                        model_status=None, delivery_status="not_attempted",
                        event_status="not_attempted", failure_reason="thread_unavailable",
                        reply_message_id=None, event_seq=None)
                    return
                bot_id, status = meta
                if status == "closed" or not self._accepts_bot(bot_id):
                    self._finalize_running(
                        workspace, thread_id, message_id, status="failed",
                        model_status=None, delivery_status="not_attempted",
                        event_status="not_attempted",
                        failure_reason=("thread_closed" if status == "closed"
                                        else "thread_unavailable"),
                        reply_message_id=None, event_seq=None)
                    return
                try:
                    messages = self._store.get_thread_messages(
                        workspace=workspace, bot_id=bot_id, thread_id=thread_id)
                except (PermissionError, ValueError, sqlite3.Error):
                    self._finalize_running(
                        workspace, thread_id, message_id, status="failed",
                        model_status=None, delivery_status="not_attempted",
                        event_status="not_attempted", failure_reason="thread_unavailable",
                        reply_message_id=None, event_seq=None)
                    return
                trigger = None
                for item in messages:
                    if type(item) is dict and item.get("messageId") == message_id:
                        trigger = item
                        break
                if (trigger is None or trigger.get("senderKind") != PERSON
                        or trigger.get("senderId") != self.owner_id):
                    self._finalize_running(
                        workspace, thread_id, message_id, status="failed",
                        model_status=None, delivery_status="not_attempted",
                        event_status="not_attempted", failure_reason="invalid_trigger",
                        reply_message_id=None, event_seq=None)
                    return
                if cancel_event.is_set():
                    self._revert_to_pending(workspace, thread_id, message_id)
                    return
                delta = self._delta_session(workspace, thread_id, bot_id)
                model_fn = self._wrap_model_fn(delta)
                try:
                    result = run_conversation_turn(
                        self._runner, self._store, workspace=workspace, bot_id=bot_id,
                        model_fn=model_fn, thread_id=thread_id,
                        system_prompt=self._bot_prompts.get(bot_id, self._system_prompt),
                        owner_id=self.owner_id,
                        owner_name=self._owner_name, max_items=self._max_items,
                        trigger_message_id=message_id, cancel_event=cancel_event,
                        system_context_fn=self._system_context_fn)
                except CancelledError:
                    self._finish_delta(delta, "failed")
                    self._finalize_running(
                        workspace, thread_id, message_id, status="cancelled",
                        model_status="cancelled", delivery_status="not_attempted",
                        event_status="not_attempted", failure_reason=None,
                        reply_message_id=None, event_seq=None)
                    return
                except Exception:
                    self._finish_delta(delta, "failed")
                    self._record_error("turn failed")
                    self._finalize_running(
                        workspace, thread_id, message_id, status="failed",
                        model_status="failed", delivery_status="not_attempted",
                        event_status="not_attempted", failure_reason="model_failed",
                        reply_message_id=None, event_seq=None)
                    return
                with self._lock:
                    self._reply_deltas[(workspace, thread_id, message_id)] = delta
                try:
                    self._after_run(
                        workspace, thread_id, bot_id, message_id, result)
                finally:
                    with self._lock:
                        self._reply_deltas.pop(
                            (workspace, thread_id, message_id), None)
            except Exception:
                self._finish_delta(delta, "failed")
                self._record_error("reply failed")
                try:
                    self._finalize_running(
                        workspace, thread_id, message_id, status="failed",
                        model_status=None, delivery_status="not_attempted",
                        event_status="not_attempted", failure_reason="internal_error",
                        reply_message_id=None, event_seq=None)
                except Exception:
                    pass

    def _after_run(self, workspace, thread_id, bot_id, message_id, result):
        with self._lock:
            delta = self._reply_deltas.pop(
                (workspace, thread_id, message_id), None)
        if type(result) is not dict:
            self._finalize_running(
                workspace, thread_id, message_id, status="failed",
                model_status="failed", delivery_status="not_attempted",
                event_status="not_attempted", failure_reason="model_failed",
                reply_message_id=None, event_seq=None)
            return
        status = result.get("status")
        turn_id = result.get("turnId")
        turn_id = turn_id if type(turn_id) is str and turn_id else None
        if status == "awaiting_approval":
            self._finish_delta(delta, "superseded")
            self._finalize_running(
                workspace, thread_id, message_id, status="paused",
                model_status="awaiting_approval", delivery_status="not_attempted",
                event_status="not_attempted", failure_reason=None,
                reply_message_id=None, event_seq=None, turn_id=turn_id)
            if turn_id:
                with self._lock:
                    self._paused[(workspace, turn_id)] = {
                        "thread_id": thread_id,
                        "bot_id": bot_id,
                    }
                    self._cond.notify_all()
            return
        if status in _REPLY_STATUSES:
            self._record_model_result(workspace, thread_id, message_id, turn_id, status)
            reply = result.get("reply")
            reply_id = (delta.last_reply_id
                        if delta is not None and delta.last_streamed else None)
            outcome = self._deliver_reply(
                workspace, thread_id, bot_id,
                reply if type(reply) is str else "", turn_id,
                reply_id=reply_id, delta=delta)
            self._finalize_running(
                workspace, thread_id, message_id, turn_id=turn_id,
                model_status=status, **outcome)
            return
        if status == "max_steps_exceeded":
            self._finish_delta(delta, "failed")
            self._record_model_result(workspace, thread_id, message_id, turn_id, status)
            self._finalize_running(
                workspace, thread_id, message_id, turn_id=turn_id, status="failed",
                model_status="max_steps_exceeded", delivery_status="not_attempted",
                event_status="not_attempted", failure_reason="max_steps_exceeded",
                reply_message_id=None, event_seq=None)
            return
        self._finish_delta(delta, "failed")
        self._finalize_running(
            workspace, thread_id, message_id, turn_id=turn_id, status="failed",
            model_status="failed", delivery_status="not_attempted",
            event_status="not_attempted", failure_reason="model_failed",
            reply_message_id=None, event_seq=None)

    @staticmethod
    def _reply_delivery(turn_id):
        if type(turn_id) is not str or not turn_id:
            return None
        value = "reply:" + turn_id
        if len(value) <= 100:
            return value
        return "reply:" + hashlib.sha256(turn_id.encode("utf-8")).hexdigest()[:32]

    def _thread_open_reason(self, workspace, thread_id, bot_id):
        meta = self._thread_meta(workspace, thread_id)
        if meta is None or meta[0] != bot_id:
            return "thread_unavailable"
        if self._bot_id is not None and bot_id != self._bot_id:
            return "thread_unavailable"
        if meta[1] == "closed":
            return "thread_closed"
        return None

    def _stored_reply_verified(self, workspace, thread_id, message_id,
                               delivery_id, reply, bot_id):
        if type(message_id) is not str or not message_id:
            return False
        try:
            with closing(self._store._connect()) as db:
                kind_sql, id_sql = message_columns(db, "fish_thread_messages65")
                row = db.execute(
                    "SELECT " + kind_sql + ", " + id_sql + ", message, delivery_id "
                    "FROM fish_thread_messages65 WHERE workspace=? AND thread_id=? "
                    "AND message_id=?",
                    (workspace, thread_id, message_id)).fetchone()
        except sqlite3.Error:
            return False
        if row is None:
            return False
        kind, sender, stored_message, stored_delivery = row
        if kind != BOT or sender != bot_id or stored_message != reply:
            return False
        if delivery_id is not None and stored_delivery != delivery_id:
            return False
        return True

    def _deliver_reply(self, workspace, thread_id, bot_id, reply, turn_id,
                       *, reply_id=None, delta=None):
        def _close_delta(status, message_id=None):
            if reply_id is not None:
                self._finish_delta(
                    delta, status, reply_id=reply_id, message_id=message_id)
            else:
                self._finish_delta(delta, status)

        if type(reply) is not str or not reply.strip():
            _close_delta("failed")
            self._record_error("reply failed")
            return {"status": "failed", "delivery_status": "failed",
                    "event_status": "not_attempted", "failure_reason": "empty_reply",
                    "reply_message_id": None, "event_seq": None}
        if len(reply) > MAX_REPLY_CHARS:
            _close_delta("failed")
            self._record_error("reply failed")
            return {"status": "failed", "delivery_status": "failed",
                    "event_status": "not_attempted", "failure_reason": "reply_too_long",
                    "reply_message_id": None, "event_seq": None}
        reason = self._thread_open_reason(workspace, thread_id, bot_id)
        if reason is not None:
            _close_delta("failed")
            self._record_error("reply failed")
            return {"status": "failed", "delivery_status": "failed",
                    "event_status": "not_attempted", "failure_reason": reason,
                    "reply_message_id": None, "event_seq": None}
        delivery_id = self._reply_delivery(turn_id)
        try:
            posted = post_thread_message(
                path=self._store._path, workspace=workspace, bot_id=bot_id,
                thread_id=thread_id, message=reply, delivery_id=delivery_id,
                sender_kind=BOT, sender_is_owner=False)
        except Exception as exc:
            _close_delta("failed")
            self._record_error("reply failed")
            message = str(exc)
            reason = "store_failed"
            if message == "cannot post to closed thread":
                reason = "thread_closed"
            elif message in ("thread not found", "thread access denied"):
                reason = "thread_unavailable"
            return {"status": "failed", "delivery_status": "failed",
                    "event_status": "not_attempted", "failure_reason": reason,
                    "reply_message_id": None, "event_seq": None}
        message_id = posted.get("messageId") if type(posted) is dict else None
        if not self._stored_reply_verified(
                workspace, thread_id, message_id, delivery_id, reply, bot_id):
            _close_delta("failed")
            self._record_error("reply failed")
            return {"status": "failed", "delivery_status": "failed",
                    "event_status": "not_attempted", "failure_reason": "store_verify_failed",
                    "reply_message_id": None, "event_seq": None}
        if self._events is None:
            _close_delta("failed")
            return {"status": "done", "delivery_status": "delivered",
                    "event_status": "not_applicable", "failure_reason": None,
                    "reply_message_id": message_id, "event_seq": None}
        if reply_id is not None and delta is not None:
            try:
                delta.flush_reply(reply_id)
            except Exception:
                pass
        try:
            if reply_id is not None:
                seq = emit_message(
                    self._events, workspace=workspace, scope="thread",
                    result=posted, reply_id=reply_id)
            else:
                seq = emit_message(
                    self._events, workspace=workspace, scope="thread",
                    result=posted)
        except Exception:
            seq = None
        if type(seq) is int and seq >= 1:
            _close_delta("completed", message_id=message_id)
            return {"status": "done", "delivery_status": "delivered",
                    "event_status": "sent", "failure_reason": None,
                    "reply_message_id": message_id, "event_seq": seq}
        _close_delta("failed")
        self._record_error("event failed")
        return {"status": "failed", "delivery_status": "delivered",
                "event_status": "failed", "failure_reason": "event_failed",
                "reply_message_id": message_id, "event_seq": None}

    # -- approval resume ---------------------------------------------------

    def fail_paused_turn(self, turn_id, *, failure_reason="resume_failed"):
        """Close a paused queue job as failed after a non-cancelled resume error."""
        if type(turn_id) is not str or not turn_id.strip():
            raise ValueError("invalid turn_id")
        if (type(failure_reason) is not str or not failure_reason.strip()
                or len(failure_reason) > 64
                or any(ord(ch) < 32 for ch in failure_reason)):
            raise ValueError("invalid failure_reason")
        with self._lock:
            self._paused.pop((self.workspace, turn_id), None)
        changed = self._finalize_paused(
            self.workspace, turn_id, status="failed", model_status="failed",
            delivery_status="not_attempted", event_status="not_attempted",
            failure_reason=failure_reason, reply_message_id=None, event_seq=None)
        if changed:
            self._record_error("turn failed")
        return changed

    def resume_turn(self, turn_id, *, cancel_event=None):
        """Resume a paused turn; only mark done after confirmed delivery."""
        if type(turn_id) is not str or not turn_id.strip():
            raise ValueError("invalid turn_id")
        if not callable(getattr(self._runner, "resume_turn", None)):
            raise ValueError("runner cannot resume turns")
        workspace = self.workspace
        with self._lock:
            context = self._paused.get((workspace, turn_id))
        if context is None:
            store_obj = getattr(self._runner, "store", None)
            get_turn = getattr(store_obj, "get_turn", None)
            if callable(get_turn):
                try:
                    turn = get_turn(workspace, turn_id)
                except Exception:
                    turn = None
                if type(turn) is dict and type(turn.get("threadId")) is str:
                    context = {
                        "thread_id": turn["threadId"],
                        "bot_id": turn.get("botId"),
                    }
        if context is None or type(context.get("thread_id")) is not str:
            raise ValueError("paused turn not found")
        thread_id = context["thread_id"]
        bot_id = context.get("bot_id")
        if bot_id is None:
            meta = self._thread_meta(workspace, thread_id)
            if meta is not None:
                bot_id = meta[0]
        with self._thread_lock(thread_id):
            with self._cond:
                self._active += 1
                self._cond.notify_all()
            try:
                delta = self._delta_session(workspace, thread_id, bot_id)
                kwargs = {
                    "model_fn": self._wrap_model_fn(delta),
                    "cancel_event": (cancel_event if cancel_event is not None
                                     else self._stop_event),
                    "thread_id": thread_id,
                }
                trigger_message_id = None
                try:
                    with closing(self._store._connect()) as db:
                        qrow = db.execute(
                            """SELECT trigger_message_id FROM fish_thread_reply_queue133
                               WHERE workspace=? AND turn_id=? LIMIT 1""",
                            (workspace, turn_id)).fetchone()
                    if qrow is not None and type(qrow[0]) is str:
                        trigger_message_id = qrow[0]
                except Exception:
                    trigger_message_id = None
                from tool_context142 import bind_tool_context
                with bind_tool_context(
                        workspace=workspace, bot_id=bot_id,
                        thread_id=thread_id, room_id=None,
                        channel_kind="thread",
                        trigger_message_id=trigger_message_id):
                    try:
                        result = self._runner.resume_turn(
                            workspace, turn_id, **kwargs)
                    except BaseException:
                        self._finish_delta(delta, "failed")
                        raise
                status = result.get("status") if type(result) is dict else None
                if status == "awaiting_approval":
                    self._finish_delta(delta, "superseded")
                    with self._lock:
                        self._paused[(workspace, turn_id)] = {
                            "thread_id": thread_id,
                            "bot_id": bot_id,
                        }
                    self._set_resume_paused(workspace, turn_id)
                    return result
                if status in _REPLY_STATUSES:
                    reply = result.get("reply")
                    reply_id = (delta.last_reply_id
                                if delta is not None and delta.last_streamed
                                else None)
                    outcome = self._deliver_reply(
                        workspace, thread_id, bot_id,
                        reply if type(reply) is str else "",
                        result.get("turnId") or turn_id,
                        reply_id=reply_id, delta=delta)
                    self._finalize_paused(
                        workspace, turn_id, status=outcome["status"],
                        model_status=status,
                        delivery_status=outcome["delivery_status"],
                        event_status=outcome["event_status"],
                        failure_reason=outcome["failure_reason"],
                        reply_message_id=outcome["reply_message_id"],
                        event_seq=outcome["event_seq"])
                    if outcome["status"] == "done":
                        with self._lock:
                            self._paused.pop((workspace, turn_id), None)
                    return result
                if status == "max_steps_exceeded":
                    self._finish_delta(delta, "failed")
                    self._finalize_paused(
                        workspace, turn_id, status="failed",
                        model_status="max_steps_exceeded",
                        delivery_status="not_attempted", event_status="not_attempted",
                        failure_reason="max_steps_exceeded",
                        reply_message_id=None, event_seq=None)
                    with self._lock:
                        self._paused.pop((workspace, turn_id), None)
                    return result
                self._finish_delta(delta, "failed")
                self._finalize_paused(
                    workspace, turn_id, status="failed",
                    model_status=status if type(status) is str else "failed",
                    delivery_status="not_attempted", event_status="not_attempted",
                    failure_reason="model_failed",
                    reply_message_id=None, event_seq=None)
                with self._lock:
                    self._paused.pop((workspace, turn_id), None)
                return result
            finally:
                with self._cond:
                    self._active = max(0, self._active - 1)
                    self._cond.notify_all()
