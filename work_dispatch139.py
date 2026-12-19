"""Owner work dispatch over existing team, collaboration and workflow modules (Step 139).

A dispatch is an owner-authenticated request to one configured bot. It reuses:
- TeamGovStore + WorkflowHost/workflow69 to validate the target and render a
  durable dispatch work order (list_bots tool + emit template);
- CollabStore + collab_dispatch68.coordinate_bots/complete_assignment for the
  durable assignment, deduplication and outbox audit;
- ThreadRoomStore + ThreadReply133 for the original thread, durable reply job
  and single delivery; the reply is posted back to that same thread.

Only the workspace owner's person credential may create/list/read dispatches.
The target bot, thread, owner and workspace are always host-derived, never
taken from request body except the validated configured target bot id.
"""
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import threading
import time
import uuid

import collab68
from collab68 import CollabStore
from idle_backoff156 import (
    IdleBackoff156,
    drop_wake_event,
    new_wake_event,
    notify_wake,
)
from collab_dispatch68 import coordinate_bots
from identity125 import PERSON, sender_id
from message_events126 import emit_message
from messagewrite102 import post_thread_message
from usage_host82 import _identity

ALLOWED_STATUSES = ("all", "queued", "running", "paused", "completed", "failed")


class DispatchError(ValueError):
    pass


class DispatchNotFound139(DispatchError):
    pass


class DispatchConflict139(DispatchError):
    pass


def _now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _text(value, field, *, max_len, min_len=1, newlines=False):
    if type(value) is not str:
        raise DispatchError("invalid " + field)
    if len(value) < min_len or len(value) > max_len or not value.strip():
        raise DispatchError("invalid " + field)
    for ch in value:
        if ord(ch) < 32 and not (newlines and ch in "\n\t"):
            raise DispatchError("invalid " + field)
    if "\x00" in value:
        raise DispatchError("invalid " + field)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise DispatchError("invalid " + field) from None
    if collab68.contains_secret(value):
        raise DispatchError("credential rejected")
    return value


class Dispatch139Store:
    """SQLite PERSIST table for dispatch metadata (no secrets)."""

    def __init__(self, path):
        self._path = Path(path).resolve()
        self._init_schema()

    def _connect(self):
        db = sqlite3.connect(str(self._path), isolation_level=None, timeout=15.0)
        try:
            mode = db.execute("PRAGMA journal_mode=PERSIST").fetchone()[0]
            if str(mode).lower() != "persist":
                raise RuntimeError("dispatch database requires PERSIST")
            db.execute("PRAGMA busy_timeout=10000")
        except BaseException:
            db.close()
            raise
        return db

    def _init_schema(self):
        with closing(self._connect()) as db:
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS work_dispatch139 (
                    dispatch_id TEXT PRIMARY KEY,
                    workspace TEXT NOT NULL,
                    owner_id TEXT NOT NULL,
                    target_bot_id TEXT NOT NULL,
                    title TEXT NOT NULL,
                    message TEXT NOT NULL,
                    dedup_key TEXT NOT NULL,
                    request_hash TEXT NOT NULL,
                    assignment_id TEXT NOT NULL DEFAULT '',
                    thread_id TEXT,
                    trigger_message_id TEXT,
                    workflow_name TEXT NOT NULL,
                    workflow_version INTEGER,
                    workflow_prompt TEXT,
                    status TEXT NOT NULL,
                    reply TEXT,
                    reply_message_id TEXT,
                    failure_reason TEXT,
                    approval_id TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    completed_at TEXT,
                    source_thread_id TEXT,
                    source_delivery_status TEXT,
                    source_failure_reason TEXT,
                    source_reply_message_id TEXT,
                    source_delivered_at TEXT,
                    UNIQUE(workspace, owner_id, dedup_key)
                );
                CREATE INDEX IF NOT EXISTS work_dispatch139_status
                    ON work_dispatch139(workspace, status);
                """
            )
            cols = {row[1] for row in db.execute(
                "PRAGMA table_info(work_dispatch139)").fetchall()}
            for column in (
                    "source_thread_id", "source_delivery_status",
                    "source_failure_reason", "source_reply_message_id",
                    "source_delivered_at"):
                if column not in cols:
                    db.execute(
                        "ALTER TABLE work_dispatch139 ADD COLUMN " + column + " TEXT")

    ALLOWED_UPDATE = frozenset({
        "assignment_id", "thread_id", "trigger_message_id", "workflow_version",
        "workflow_prompt", "status", "reply", "reply_message_id",
        "failure_reason", "approval_id", "completed_at",
        "source_delivery_status", "source_failure_reason",
        "source_reply_message_id", "source_delivered_at",
    })

    @staticmethod
    def _row_dict(row):
        if row is None:
            return None
        cols = (
            "dispatch_id", "workspace", "owner_id", "target_bot_id", "title",
            "message", "dedup_key", "request_hash", "assignment_id", "thread_id",
            "trigger_message_id", "workflow_name", "workflow_version",
            "workflow_prompt", "status", "reply", "reply_message_id",
            "failure_reason", "approval_id", "created_at", "updated_at",
            "completed_at", "source_thread_id", "source_delivery_status",
            "source_failure_reason", "source_reply_message_id",
            "source_delivered_at",
        )
        return dict(zip(cols, row))

    def insert(self, row):
        cols = (
            "dispatch_id", "workspace", "owner_id", "target_bot_id", "title",
            "message", "dedup_key", "request_hash", "assignment_id", "thread_id",
            "trigger_message_id", "workflow_name", "workflow_version",
            "workflow_prompt", "status", "reply", "reply_message_id",
            "failure_reason", "approval_id", "created_at", "updated_at",
            "completed_at", "source_thread_id", "source_delivery_status",
            "source_failure_reason", "source_reply_message_id",
            "source_delivered_at",
        )
        with closing(self._connect()) as db:
            db.execute(
                "INSERT INTO work_dispatch139(" + ",".join(cols) + ") VALUES("
                + ",".join("?" for _ in cols) + ")",
                tuple(row.get(col) for col in cols))
        notify_wake()
        return self.get(row["workspace"], row["dispatch_id"])

    def update(self, workspace, dispatch_id, **changes):
        if not set(changes) <= self.ALLOWED_UPDATE:
            raise ValueError("invalid dispatch update")
        if not changes:
            return self.get(workspace, dispatch_id)
        changes = dict(changes)
        changes["updated_at"] = _now_iso()
        keys = sorted(changes)
        with closing(self._connect()) as db:
            db.execute(
                "UPDATE work_dispatch139 SET "
                + ",".join(key + "=?" for key in keys)
                + " WHERE workspace=? AND dispatch_id=?",
                tuple(changes[key] for key in keys) + (workspace, dispatch_id))
        notify_wake()
        return self.get(workspace, dispatch_id)

    def get(self, workspace, dispatch_id):
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT * FROM work_dispatch139 WHERE workspace=? AND dispatch_id=?",
                (workspace, dispatch_id)).fetchone()
        return self._row_dict(row)

    def get_by_dedup(self, workspace, owner_id, dedup_key):
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT * FROM work_dispatch139 WHERE workspace=? AND owner_id=?"
                " AND dedup_key=?", (workspace, owner_id, dedup_key)).fetchone()
        return self._row_dict(row)

    def list(self, workspace):
        with closing(self._connect()) as db:
            rows = db.execute(
                "SELECT * FROM work_dispatch139 WHERE workspace=?"
                " ORDER BY created_at ASC, rowid ASC", (workspace,)).fetchall()
        return [self._row_dict(row) for row in rows]


class WorkDispatch139:
    """Owner-only durable dispatch service integrated with the thread reply worker."""

    def __init__(self, *, workspace, owner_id, target_bots, team_store,
                 collab_store, workflow_host, store, worker, gate,
                 dispatch_path, log=None, clock=None):
        self.workspace = _identity(workspace)
        self.owner_id = sender_id(owner_id)
        if type(target_bots) is not dict or not target_bots or len(target_bots) > 16:
            raise ValueError("configured target bots required")
        targets = {}
        for bid, name in target_bots.items():
            ident = sender_id(bid)
            if ident == self.owner_id:
                raise ValueError("owner cannot be a target bot")
            targets[ident] = _text(name, "target bot name", max_len=120)
        if len(targets) != len(target_bots):
            raise ValueError("duplicate target bots")
        self._target_bots = targets
        for obj, names, label in (
                (team_store, ("get_bot",), "team store"),
                (collab_store, ("get_assignment", "list_assignments",
                                "complete_assignment"), "collab store"),
                (workflow_host, ("save", "call"), "workflow host"),
                (store, ("start_thread", "get_thread_messages",
                         "post_host_bridge_message"), "thread store"),
                (worker, ("offer", "list_jobs"), "reply worker"),
                (gate, ("list_approvals",), "approval gate")):
            if not all(callable(getattr(obj, name, None)) for name in names):
                raise ValueError("dispatch requires " + label)
        if getattr(worker, "workspace", None) != self.workspace:
            raise ValueError("worker workspace mismatch")
        if getattr(store, "_path", None) is None:
            raise ValueError("thread store path required")
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable")
        self._team = team_store
        self._collab = collab_store
        self._workflow = workflow_host
        self._store = store
        self._worker = worker
        self._gate = gate
        self._log = log
        self._clock = clock
        self._store139 = Dispatch139Store(dispatch_path)
        self._create_lock = threading.RLock()
        self._sync_lock = threading.RLock()
        self._lock = threading.RLock()
        self._errors = []
        self._stop_event = threading.Event()
        self._stop_event.set()
        self._running = False
        self._thread = None

    @property
    def errors(self):
        with self._lock:
            return list(self._errors)

    def _record_error(self, code):
        with self._lock:
            if len(self._errors) < 100:
                self._errors.append(code)

    def _now_iso(self):
        if self._clock is None:
            return _now_iso()
        value = self._clock()
        if type(value) is not datetime or value.utcoffset() is None:
            raise ValueError("clock must return an aware datetime")
        return value.astimezone(timezone.utc).isoformat(timespec="microseconds")

    def _authorize(self, workspace, principal_kind, person_id, is_owner):
        if workspace != self.workspace:
            raise PermissionError("forbidden")
        if principal_kind != PERSON or is_owner is not True:
            raise PermissionError("forbidden")
        try:
            who = sender_id(person_id)
        except Exception:
            raise PermissionError("forbidden") from None
        if who != self.owner_id:
            raise PermissionError("forbidden")

    @staticmethod
    def _dispatch_id(value):
        if (type(value) is not str or not value.strip() or len(value) > 100
                or any(ord(ch) < 32 for ch in value)):
            raise DispatchError("invalid dispatch id")
        return value

    def _validate_target(self, bot_id):
        target = sender_id(bot_id)
        if target not in self._target_bots:
            raise DispatchError("target bot not configured")
        try:
            bot = self._team.get_bot(target)
        except Exception:
            raise DispatchError("target bot not configured") from None
        if type(bot) is not dict or bot.get("deleted"):
            raise DispatchError("target bot not configured")
        # Verify the thread member exists without mutating the store.
        try:
            with closing(self._store._connect()) as db:
                row = db.execute(
                    "SELECT 1 FROM fish_members65 WHERE workspace=? AND bot_id=?",
                    (self.workspace, target)).fetchone()
        except sqlite3.Error:
            raise DispatchError("target bot not configured") from None
        if row is None:
            raise DispatchError("target bot not configured")
        return target

    def _validate_create(self, data):
        if type(data) is not dict:
            raise DispatchError("invalid dispatch")
        allowed = {"botId", "title", "message", "dedupKey", "deliveryId",
                   "threadId", "sourceThreadId"}
        if not set(data) <= allowed:
            raise DispatchError("unexpected fields")
        if "botId" not in data or "message" not in data:
            raise DispatchError("invalid dispatch")
        target = self._validate_target(data.get("botId"))
        title = data.get("title", "指派工作")
        if title is None:
            title = "指派工作"
        title = _text(title, "title", max_len=120)
        message = _text(data.get("message"), "message", max_len=12000, newlines=True)
        if data.get("dedupKey") is not None and data.get("deliveryId") is not None:
            raise DispatchError("unexpected fields")
        if data.get("threadId") is not None and data.get("sourceThreadId") is not None:
            raise DispatchError("unexpected fields")
        requested_thread = data.get("threadId")
        requested_source = data.get("sourceThreadId")
        direct_thread_id = None
        source_thread_id = None
        isolated = False
        source_closed = False
        candidate = requested_source if requested_source is not None else requested_thread
        if candidate is not None:
            field = "sourceThreadId" if requested_source is not None else "threadId"
            candidate = _text(candidate, field, max_len=100)
            try:
                with closing(self._store._connect()) as db:
                    row = db.execute(
                        "SELECT bot_id, opened_by, owner_kind, status "
                        "FROM fish_threads65 WHERE workspace=? AND thread_id=?",
                        (self.workspace, candidate)).fetchone()
            except sqlite3.Error:
                raise DispatchError("dispatch thread unavailable") from None
            if (row is None or row[0] not in self._target_bots
                    or row[1] != self.owner_id
                    or row[2] != PERSON):
                raise DispatchError("dispatch thread unavailable")
            source_closed = row[3] == "closed"
            if requested_source is not None:
                isolated = True
                source_thread_id = candidate
            elif row[0] == target:
                direct_thread_id = candidate
            else:
                isolated = True
                source_thread_id = candidate
        request_material = {
            "targetBotId": target, "title": title, "message": message,
            "directThreadId": direct_thread_id,
            "sourceThreadId": source_thread_id,
        }
        request_hash = hashlib.sha256(
            json.dumps(
                request_material, sort_keys=True, ensure_ascii=False,
                separators=(",", ":")).encode("utf-8")).hexdigest()
        supplied = data.get("dedupKey")
        if supplied is None:
            supplied = data.get("deliveryId")
        if supplied is not None:
            dedup_key = _text(supplied, "dedupKey", max_len=100)
        else:
            dedup_key = "content:" + request_hash
        return {
            "target": target, "title": title, "message": message,
            "thread_id": direct_thread_id, "source_thread_id": source_thread_id,
            "isolated": isolated, "dedup_key": dedup_key,
            "request_hash": request_hash, "source_closed": source_closed,
        }

    def _create_collab_assignment(self, dispatch_id, target, title, message):
        try:
            out = coordinate_bots({
                "bot_ids": [target],
                "message": message,
                "reason": "owner dispatch",
                "thread": "standing",
                "title": title,
                "reply": "resume",
                "dedup_key": "dispatch139:" + dispatch_id,
            }, store=self._collab, caller_bot=self.owner_id, is_person=True)
        except PermissionError:
            raise
        except ValueError as exc:
            text = str(exc)
            if "target bot not found" in text or "archived" in text or "reachable" in text:
                raise DispatchError("target bot unavailable") from None
            raise DispatchError("dispatch creation failed") from None
        assignments = out.get("assignments") if type(out) is dict else None
        if type(assignments) is not list or len(assignments) != 1:
            raise DispatchError("dispatch creation failed")
        aid = assignments[0].get("assignmentId")
        if type(aid) is not str or not aid:
            raise DispatchError("dispatch creation failed")
        return aid

    def _ensure_workflow(self, row):
        name = row["workflow_name"]
        target = row["target_bot_id"]
        target_name = self._target_bots[target]
        steps = [
            {"id": "team", "type": "tool", "tool": "list_bots",
             "save_as": "bots"},
            {"id": "work", "type": "emit",
             "text": "[指派給 {targetName}] {message}"},
        ]
        defaults = {"targetName": target_name, "message": row["message"]}
        result = None
        try:
            result = self._workflow.call(
                target, "run_workflow", {"name": name})
        except Exception:
            result = None
        if not (type(result) is dict and result.get("status") == "completed"):
            try:
                self._workflow.save(
                    target, name=name, steps=steps, defaults=defaults)
                result = self._workflow.call(
                    target, "run_workflow", {"name": name})
            except Exception:
                raise DispatchError("workflow failed") from None
        outputs = result.get("outputs") if type(result) is dict else None
        if (type(outputs) is not list or len(outputs) != 1
                or type(outputs[0]) is not str or not outputs[0].strip()
                or len(outputs[0]) > 32000):
            raise DispatchError("workflow failed")
        version = result.get("version")
        if type(version) is not int:
            version = row.get("workflow_version")
        return version, outputs[0]

    def _create_thread(self, row, prompt):
        try:
            result = self._store.start_thread(
                workspace=self.workspace, bot_id=row["target_bot_id"],
                title=row["title"], message=prompt,
                opener_kind=PERSON, opened_by=self.owner_id,
                owner_kind=PERSON, reply_owner_id=self.owner_id,
                reply_bot_id=row["target_bot_id"],
                delivery_id="dispatch139:" + row["dispatch_id"])
        except Exception:
            raise DispatchError("dispatch thread failed") from None
        thread_id = result.get("threadId") if type(result) is dict else None
        first = result.get("initialMessage") if type(result) is dict else None
        message_id = first.get("messageId") if type(first) is dict else None
        if (type(thread_id) is not str or not thread_id
                or type(message_id) is not str or not message_id):
            raise DispatchError("dispatch thread failed")
        if self._log is not None:
            try:
                item = dict(first, threadId=thread_id)
                emit_message(self._log, workspace=self.workspace,
                             scope="thread", result=item)
            except Exception:
                pass
        return thread_id, message_id, dict(first, threadId=thread_id)

    def _post_existing_thread(self, row, prompt):
        thread_id = row["thread_id"]
        try:
            result = post_thread_message(
                path=self._store._path, workspace=self.workspace,
                bot_id=self.owner_id, thread_id=thread_id, message=prompt,
                delivery_id="dispatch139:" + row["dispatch_id"],
                sender_kind=PERSON, sender_is_owner=True,
                reply_owner_id=self.owner_id,
                reply_bot_id=row["target_bot_id"])
        except Exception:
            raise DispatchError("dispatch thread failed") from None
        message_id = result.get("messageId") if type(result) is dict else None
        if type(message_id) is not str or not message_id:
            raise DispatchError("dispatch thread failed")
        if self._log is not None:
            try:
                emit_message(self._log, workspace=self.workspace,
                             scope="thread", result=result)
            except Exception:
                pass
        return thread_id, message_id

    def _offer(self, row):
        tid = row.get("thread_id")
        mid = row.get("trigger_message_id")
        if type(tid) is not str or type(mid) is not str:
            return False
        try:
            messages = self._store.get_thread_messages(
                workspace=self.workspace, bot_id=row["target_bot_id"],
                thread_id=tid)
        except Exception:
            return False
        item = None
        for message in messages:
            if type(message) is dict and message.get("messageId") == mid:
                item = dict(message, threadId=tid)
                break
        if item is None:
            return False
        try:
            return bool(self._worker.offer(self.workspace, item))
        except Exception:
            return False

    def _finish_creation(self, dispatch_id):
        with self._create_lock:
            return self._finish_creation_locked(dispatch_id)

    def _finish_creation_locked(self, dispatch_id):
        row = self._store139.get(self.workspace, dispatch_id)
        if row is None or row["status"] != "creating":
            return row
        changes = {}
        if not row.get("assignment_id"):
            aid = self._create_collab_assignment(
                row["dispatch_id"], row["target_bot_id"], row["title"],
                row["message"])
            changes["assignment_id"] = aid
        if not row.get("workflow_prompt"):
            version, prompt = self._ensure_workflow(row)
            changes["workflow_version"] = version
            changes["workflow_prompt"] = prompt
        if changes:
            row = self._store139.update(
                self.workspace, dispatch_id, **changes)
        if not row.get("trigger_message_id"):
            if row.get("thread_id"):
                tid, mid = self._post_existing_thread(
                    row, row["workflow_prompt"])
            else:
                tid, mid, _item = self._create_thread(
                    row, row["workflow_prompt"])
            row = self._store139.update(
                self.workspace, dispatch_id, thread_id=tid,
                trigger_message_id=mid, status="queued")
            self._offer(row)
        elif row.get("status") == "creating":
            row = self._store139.update(
                self.workspace, dispatch_id, status="queued")
            self._offer(row)
        return row

    def _complete_collab(self, row, status, summary):
        aid = row.get("assignment_id")
        if type(aid) is not str or not aid:
            return
        target = row["target_bot_id"]
        try:
            current = self._collab.get_assignment(
                assignment_id=aid, viewer_bot=target)
        except Exception:
            current = None
        if current is None or current.get("status") != "queued":
            return
        if type(summary) is not str:
            summary = status
        summary = "".join(
            ch if (ord(ch) >= 32 or ch in "\n\t") else " "
            for ch in summary)[:2000]
        if not summary.strip():
            summary = status
        if collab68.contains_secret(summary):
            summary = status
        try:
            self._collab.complete_assignment(
                assignment_id=aid, caller_bot=target,
                status=status, summary=summary)
        except PermissionError:
            raise
        except ValueError as exc:
            if "already finished" not in str(exc):
                raise

    def _find_job(self, row):
        tid = row.get("thread_id")
        mid = row.get("trigger_message_id")
        if type(tid) is not str or type(mid) is not str:
            return None
        try:
            jobs = self._worker.list_jobs()
        except Exception:
            return None
        for job in reversed(jobs):
            if (type(job) is dict and job.get("workspace") == self.workspace
                    and job.get("threadId") == tid
                    and job.get("messageId") == mid):
                return dict(job)
        return None

    def _fetch_reply(self, row, job):
        mid = job.get("replyMessageId") if type(job) is dict else None
        if type(mid) is not str:
            return None
        try:
            messages = self._store.get_thread_messages(
                workspace=self.workspace, bot_id=row["target_bot_id"],
                thread_id=row["thread_id"])
        except Exception:
            return None
        for item in messages:
            if type(item) is dict and item.get("messageId") == mid:
                return item.get("message")
        return None

    @staticmethod
    def _bridge_metadata(row, work_status, failure_reason):
        meta = {
            "dispatchId": row["dispatch_id"],
            "sourceThreadId": row.get("source_thread_id") or "",
            "workThreadId": row.get("thread_id") or "",
            "fromBot": row["target_bot_id"],
            "deliveredBy": "host",
            "status": work_status,
        }
        if failure_reason is not None:
            text = str(failure_reason).strip()
            if text:
                meta["failureReason"] = text[:500]
        return meta

    @staticmethod
    def _bridge_message_text(row, work_status, reply, failure_reason,
                             metadata=None):
        meta = metadata or WorkDispatch139._bridge_metadata(
            row, work_status, failure_reason)
        lines = [
            "[派工結果]",
            "dispatchId: " + row["dispatch_id"],
            "sourceThreadId: " + (row.get("source_thread_id") or ""),
            "workThreadId: " + (row.get("thread_id") or ""),
            "fromBot: " + row["target_bot_id"],
            "deliveredBy: host",
            "status: " + work_status,
        ]
        if failure_reason:
            lines.append("failureReason: " + str(failure_reason))
        header = "\n".join(lines)
        if reply is None or reply == "":
            return header
        body = str(reply)
        # Short replies keep the pre-140a inline header for compatibility;
        # metadata is always stored in structured fields. Long replies (up to
        # the normal 32000-character limit) are stored verbatim as the body.
        legacy = header + "\nreply:\n" + body
        if len(legacy) <= 2000:
            return legacy
        return body

    def _deliver_source(self, row, work_status, reply, failure_reason):
        if not row.get("source_thread_id") or not row.get("thread_id"):
            return row
        if row.get("source_delivery_status") == "delivered":
            return row
        if type(reply) is str and len(reply) > 32000:
            return self._store139.update(
                self.workspace, row["dispatch_id"],
                source_delivery_status="failed",
                source_failure_reason="source_delivery_failed")
        metadata = self._bridge_metadata(row, work_status, failure_reason)
        text = self._bridge_message_text(
            row, work_status, reply, failure_reason, metadata=metadata)
        delivery_id = "dispatch139-source:" + row["dispatch_id"]
        try:
            result = self._store.post_host_bridge_message(
                workspace=self.workspace,
                thread_id=row["source_thread_id"],
                sender_bot_id=row["target_bot_id"],
                message=text,
                delivery_id=delivery_id,
                metadata=metadata)
        except ValueError as exc:
            msg = str(exc)
            reason = ("source_closed" if msg == "source thread closed"
                      else "source_unavailable" if "source thread" in msg
                      else "source_delivery_failed")
            return self._store139.update(
                self.workspace, row["dispatch_id"],
                source_delivery_status="failed",
                source_failure_reason=reason)
        except Exception:
            return self._store139.update(
                self.workspace, row["dispatch_id"],
                source_delivery_status="failed",
                source_failure_reason="source_delivery_failed")
        mid = result.get("messageId") if type(result) is dict else None
        if type(mid) is not str or not mid:
            return self._store139.update(
                self.workspace, row["dispatch_id"],
                source_delivery_status="failed",
                source_failure_reason="source_delivery_failed")
        # Verify the full body and structured identifiers by reading back from
        # storage before marking the source bridge delivered.
        try:
            stored = self._store.get_thread_message_by_delivery(
                workspace=self.workspace, thread_id=row["source_thread_id"],
                delivery_id=delivery_id)
        except Exception:
            stored = None
        if (type(stored) is not dict
                or stored.get("messageId") != mid
                or stored.get("message") != text
                or stored.get("senderKind") != "bot"
                or stored.get("senderId") != row["target_bot_id"]
                or stored.get("bridge") != metadata):
            return self._store139.update(
                self.workspace, row["dispatch_id"],
                source_delivery_status="failed",
                source_failure_reason="source_delivery_verification_failed")
        if self._log is not None:
            try:
                emit_message(self._log, workspace=self.workspace,
                             scope="thread", result=result)
            except Exception:
                pass
        return self._store139.update(
            self.workspace, row["dispatch_id"],
            source_delivery_status="delivered",
            source_reply_message_id=mid,
            source_failure_reason=None,
            source_delivered_at=self._now_iso())

    def _retry_source_delivery(self, dispatch_id):
        with self._sync_lock:
            row = self._store139.get(self.workspace, dispatch_id)
            if (row is None or not row.get("source_thread_id")
                    or row.get("source_delivery_status") != "failed"):
                return row
            job = self._find_job(row)
            if job is None:
                return row
            js = job.get("status")
            if js not in ("done", "failed", "cancelled", "interrupted"):
                return row
            if js == "done":
                reply = self._fetch_reply(row, job) or ""
                work_status = ("denied" if job.get("modelStatus") == "denied"
                               else "completed")
                reason = None
            else:
                reply = None
                work_status = "failed"
                reason = job.get("failureReason") or js
            return self._deliver_source(row, work_status, reply, reason)

    def _approval_for_turn(self, turn_id):
        if type(turn_id) is not str:
            return None
        try:
            approvals = self._gate.list_approvals(
                self.workspace, status="pending")
        except Exception:
            return None
        for approval in approvals:
            if (type(approval) is dict and approval.get("turnId") == turn_id
                    and approval.get("status") == "pending"):
                return approval.get("approvalId")
        return None

    def _sync_row(self, dispatch_id):
        with self._sync_lock:
            row = self._store139.get(self.workspace, dispatch_id)
            if row is None:
                return None
            if row["status"] == "creating":
                return row
            job = self._find_job(row)
            if job is None and row["status"] in ("queued", "running", "paused"):
                self._offer(row)
                job = self._find_job(row)
            changes = {}
            if job is None:
                if row["status"] not in ("completed", "failed"):
                    changes["status"] = "queued"
                if changes:
                    row = self._store139.update(
                        self.workspace, dispatch_id, **changes)
                return row
            job_status = job.get("status")
            if job_status == "done":
                reply = self._fetch_reply(row, job)
                if reply is None:
                    reply = ""
                summary = reply[:2000] if reply.strip() else "completed"
                self._complete_collab(row, "completed", summary)
                work_status = ("denied" if job.get("modelStatus") == "denied"
                               else "completed")
                status_after = "completed"
                failure_after = None
                if row.get("source_thread_id"):
                    if row.get("source_delivery_status") not in (
                            "delivered", "failed"):
                        row = self._deliver_source(
                            row, work_status, reply, None)
                    if row.get("source_delivery_status") == "delivered":
                        status_after = "completed"
                        failure_after = None
                    else:
                        status_after = "failed"
                        failure_after = (row.get("source_failure_reason")
                                         or "source_delivery_failed")
                changes.update({
                    "status": status_after,
                    "reply": reply,
                    "reply_message_id": job.get("replyMessageId"),
                    "failure_reason": failure_after,
                    "approval_id": None,
                })
                if not row.get("completed_at"):
                    changes["completed_at"] = self._now_iso()
            elif job_status in ("failed", "cancelled", "interrupted"):
                reason = job.get("failureReason") or job_status
                self._complete_collab(row, "failed", str(reason)[:2000])
                if row.get("source_thread_id") and row.get(
                        "source_delivery_status") not in ("delivered", "failed"):
                    row = self._deliver_source(
                        row, "failed", None, str(reason))
                changes.update({
                    "status": "failed",
                    "failure_reason": reason,
                    "approval_id": None,
                })
                if not row.get("completed_at"):
                    changes["completed_at"] = self._now_iso()
            elif job_status == "paused":
                changes.update({
                    "status": "paused",
                    "approval_id": self._approval_for_turn(job.get("turnId")),
                    "failure_reason": None,
                })
            elif job_status == "running":
                changes.update({"status": "running", "approval_id": None})
            else:
                changes.update({"status": "queued", "approval_id": None})
            if changes:
                dirty = {key: value for key, value in changes.items()
                         if row.get(key) != value}
                if dirty:
                    row = self._store139.update(
                        self.workspace, dispatch_id, **dirty)
            return row

    def _view(self, row, job=None):
        if job is None:
            job = self._find_job(row)
        assignment = None
        if row.get("assignment_id"):
            try:
                assignment = self._collab.get_assignment(
                    assignment_id=row["assignment_id"],
                    viewer_bot=row["target_bot_id"])
            except Exception:
                assignment = None
        status = row["status"]
        approval_id = row.get("approval_id")
        if status == "paused" and not approval_id and type(job) is dict:
            approval_id = self._approval_for_turn(job.get("turnId"))
        result = {
            "status": status,
            "reply": row.get("reply"),
            "threadId": row.get("thread_id"),
            "workThreadId": row.get("thread_id"),
            "sourceThreadId": row.get("source_thread_id"),
            "sourceDeliveryStatus": row.get("source_delivery_status"),
            "sourceFailureReason": row.get("source_failure_reason"),
            "botId": row.get("target_bot_id"),
            "jobStatus": job.get("status") if type(job) is dict else None,
            "modelStatus": job.get("modelStatus") if type(job) is dict else None,
            "deliveryStatus": job.get("deliveryStatus") if type(job) is dict else None,
            "failureReason": row.get("failure_reason"),
            "approvalId": approval_id,
        }
        return {
            "dispatchId": row["dispatch_id"],
            "workspace": row["workspace"],
            "ownerId": row["owner_id"],
            "targetBotId": row["target_bot_id"],
            "targetBotName": self._target_bots.get(row["target_bot_id"]),
            "title": row["title"],
            "message": row["message"],
            "dedupKey": row["dedup_key"],
            "assignmentId": row.get("assignment_id") or None,
            "assignmentStatus": assignment.get("status") if type(assignment) is dict else None,
            "isolated": bool(row.get("source_thread_id")),
            "sourceThreadId": row.get("source_thread_id"),
            "workThreadId": row.get("thread_id"),
            "sourceDeliveryStatus": row.get("source_delivery_status"),
            "sourceFailureReason": row.get("source_failure_reason"),
            "sourceReplyMessageId": row.get("source_reply_message_id"),
            "sourceDeliveredAt": row.get("source_delivered_at"),
            "threadId": row.get("thread_id"),
            "triggerMessageId": row.get("trigger_message_id"),
            "workflowName": row["workflow_name"],
            "workflowVersion": row.get("workflow_version"),
            "workflowPrompt": row.get("workflow_prompt"),
            "status": status,
            "reply": row.get("reply"),
            "replyMessageId": row.get("reply_message_id"),
            "failureReason": row.get("failure_reason"),
            "approvalId": approval_id,
            "job": job,
            "result": result,
            "workResult": result,
            "createdAt": row["created_at"],
            "updatedAt": row["updated_at"],
            "completedAt": row.get("completed_at"),
        }

    def create_dispatch(self, *, workspace, principal_kind, person_id,
                        is_owner, data):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        validated = self._validate_create(data)
        dedup_key = validated["dedup_key"]
        request_hash = validated["request_hash"]
        with self._create_lock:
            existing = self._store139.get_by_dedup(
                self.workspace, self.owner_id, dedup_key)
            if existing is not None:
                if existing["request_hash"] != request_hash:
                    raise DispatchConflict139(
                        "dispatch dedup key conflict")
                if existing["status"] == "creating":
                    existing = self._finish_creation(existing["dispatch_id"])
                existing = self._retry_source_delivery(existing["dispatch_id"])
                existing = self._sync_row(existing["dispatch_id"])
                view = self._view(existing)
                return {
                    "ok": True, "workspace": self.workspace,
                    "dispatchId": view["dispatchId"],
                    "threadId": view["threadId"],
                    "workThreadId": view["workThreadId"],
                    "sourceThreadId": view["sourceThreadId"],
                    "isolated": view["isolated"],
                    "sourceDeliveryStatus": view["sourceDeliveryStatus"],
                    "sourceFailureReason": view["sourceFailureReason"],
                    "assignmentId": view["assignmentId"],
                    "targetBotId": view["targetBotId"],
                    "status": view["status"], "reply": view["reply"],
                    "failureReason": view["failureReason"],
                    "deduped": True,
                    "dispatch": view,
                }
            if validated.get("source_closed"):
                raise DispatchError("dispatch thread unavailable")
            dispatch_id = "dsp_" + uuid.uuid4().hex
            now = self._now_iso()
            row = {
                "dispatch_id": dispatch_id,
                "workspace": self.workspace,
                "owner_id": self.owner_id,
                "target_bot_id": validated["target"],
                "title": validated["title"],
                "message": validated["message"],
                "dedup_key": dedup_key,
                "request_hash": request_hash,
                "assignment_id": "",
                "thread_id": validated["thread_id"],
                "trigger_message_id": None,
                "source_thread_id": validated["source_thread_id"],
                "source_delivery_status": ("pending" if validated["isolated"]
                                           else None),
                "source_failure_reason": None,
                "source_reply_message_id": None,
                "source_delivered_at": None,
                "workflow_name": "dispatch139:" + dispatch_id,
                "workflow_version": None,
                "workflow_prompt": None,
                "status": "creating",
                "reply": None,
                "reply_message_id": None,
                "failure_reason": None,
                "approval_id": None,
                "created_at": now,
                "updated_at": now,
                "completed_at": None,
            }
            self._store139.insert(row)
            try:
                row = self._finish_creation(dispatch_id)
            except Exception:
                try:
                    current = self._store139.get(self.workspace, dispatch_id)
                    if current is not None and current.get("assignment_id"):
                        self._complete_collab(
                            current, "failed", "dispatch_creation_failed")
                except Exception:
                    pass
                self._store139.update(
                    self.workspace, dispatch_id, status="failed",
                    failure_reason="dispatch_creation_failed")
                raise
            row = self._sync_row(dispatch_id)
            view = self._view(row)
            return {
                "ok": True, "workspace": self.workspace,
                "dispatchId": view["dispatchId"],
                "threadId": view["threadId"],
                "workThreadId": view["workThreadId"],
                "sourceThreadId": view["sourceThreadId"],
                "isolated": view["isolated"],
                "sourceDeliveryStatus": view["sourceDeliveryStatus"],
                "sourceFailureReason": view["sourceFailureReason"],
                "assignmentId": view["assignmentId"],
                "targetBotId": view["targetBotId"],
                "status": view["status"], "reply": view["reply"],
                "failureReason": view["failureReason"],
                "deduped": False,
                "dispatch": view,
            }

    def get_dispatch(self, *, workspace, dispatch_id, principal_kind,
                     person_id, is_owner):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        did = self._dispatch_id(dispatch_id)
        row = self._store139.get(self.workspace, did)
        if row is None:
            raise DispatchNotFound139("dispatch not found")
        if row["status"] == "creating":
            row = self._finish_creation(did)
        row = self._sync_row(did)
        view = self._view(row)
        return {
            "ok": True, "workspace": self.workspace,
            "dispatchId": view["dispatchId"],
            "threadId": view["threadId"],
            "workThreadId": view["workThreadId"],
            "sourceThreadId": view["sourceThreadId"],
            "isolated": view["isolated"],
            "sourceDeliveryStatus": view["sourceDeliveryStatus"],
            "sourceFailureReason": view["sourceFailureReason"],
            "assignmentId": view["assignmentId"],
            "targetBotId": view["targetBotId"],
            "status": view["status"],
            "reply": view["reply"],
            "failureReason": view["failureReason"],
            "dispatch": view,
            "result": view["result"],
        }

    def list_dispatches(self, *, workspace, principal_kind, person_id,
                        is_owner, status="all"):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        if type(status) is not str or status not in ALLOWED_STATUSES:
            raise DispatchError("invalid query")
        rows = self._store139.list(self.workspace)
        views = []
        for row in rows:
            did = row["dispatch_id"]
            if row["status"] == "creating":
                row = self._finish_creation(did)
            row = self._sync_row(did)
            if status != "all" and row["status"] != status:
                continue
            views.append(self._view(row))
        return {
            "ok": True, "workspace": self.workspace,
            "status": status, "dispatches": views, "count": len(views),
        }

    def _sync_all(self):
        changed = False
        try:
            rows = self._store139.list(self.workspace)
        except Exception:
            self._record_error("dispatch store read failed")
            return False
        for row in rows:
            did = row["dispatch_id"]
            before = (
                row.get("updated_at"), row.get("status"), row.get("thread_id"),
                row.get("trigger_message_id"), row.get("reply"),
                row.get("failure_reason"), row.get("approval_id"),
                row.get("source_delivery_status"), row.get("completed_at"),
            )
            try:
                if row["status"] == "creating":
                    with self._create_lock:
                        self._finish_creation(did)
                after = self._sync_row(did)
                if after is not None and (
                        after.get("updated_at"), after.get("status"),
                        after.get("thread_id"), after.get("trigger_message_id"),
                        after.get("reply"), after.get("failure_reason"),
                        after.get("approval_id"),
                        after.get("source_delivery_status"),
                        after.get("completed_at")) != before:
                    changed = True
            except Exception:
                self._record_error("dispatch sync failed")
        return changed

    def recover(self):
        """Finish any interrupted creation and reconcile non-terminal rows."""
        rows = self._store139.list(self.workspace)
        for row in rows:
            did = row["dispatch_id"]
            if row["status"] == "creating":
                with self._create_lock:
                    try:
                        self._finish_creation(did)
                    except Exception:
                        try:
                            self._store139.update(
                                self.workspace, did, status="failed",
                                failure_reason="dispatch_creation_failed")
                        except Exception:
                            pass
                        self._record_error("dispatch recovery failed")
                        continue
            try:
                self._sync_row(did)
            except Exception:
                self._record_error("dispatch sync failed")
        return {"recovered": len(rows)}

    def _loop(self, stop_event):
        wake = new_wake_event()
        backoff = IdleBackoff156(0.2)
        try:
            while not stop_event.is_set():
                wake.clear()
                changed = self._sync_all()
                if stop_event.is_set():
                    break
                delay = backoff.next_delay(active=bool(changed))
                if wake.wait(delay):
                    backoff.reset()
        finally:
            drop_wake_event(wake)

    def start(self):
        with self._lock:
            if self._running:
                return self
            if self._thread is not None and self._thread.is_alive():
                raise RuntimeError("dispatch service still stopping")
            self._stop_event = threading.Event()
            self._running = True
            self.recover()
            thread = threading.Thread(
                target=self._loop, args=(self._stop_event,),
                name="WorkDispatch139", daemon=True)
            self._thread = thread
        thread.start()
        return self

    def stop(self, timeout=5.0):
        with self._lock:
            self._running = False
            self._stop_event.set()
            thread = self._thread
        notify_wake()
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)
        alive = thread is not None and thread.is_alive()
        with self._lock:
            if not alive:
                self._thread = None
        return not alive
