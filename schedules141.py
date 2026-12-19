"""Owner schedules and notifications over existing scheduling/notification modules (Step 141).

Reuses triggers64.TriggerStore for one-shot and timezone-aware cron schedules,
trigger fire dedup/claim/pause/resume and next-run computation, and
daemon_host75.NotificationStore75 for idempotent notification storage.

Schedules are owner-only. A fire creates an owner dispatch via
WorkDispatch139 to the configured bot and bound thread (same-bot direct or
cross-bot isolated work thread with trusted source bridge). Approval and result
notifications are derived idempotently from durable dispatch state.
"""
from contextlib import closing
from datetime import datetime, timezone
import sqlite3
import threading
import time

from daemon_host75 import NotificationStore75
from idle_backoff156 import (
    IdleBackoff156,
    drop_wake_event,
    new_wake_event,
    notify_wake,
)
from identity125 import PERSON, sender_id
from triggers64 import TriggerStore
from usage_host82 import _identity
from work_dispatch139 import (
    DispatchError,
    DispatchNotFound139,
    WorkDispatch139,
)


class ScheduleError(ValueError):
    pass


class ScheduleNotFound141(ScheduleError):
    pass


class ScheduleBindings141:
    """thread binding for each trigger id (same persistent trigger DB)."""

    def __init__(self, path):
        self._path = path
        with closing(self._connect()) as db:
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS fish_schedule_threads141 (
                    workspace TEXT NOT NULL,
                    trigger_id TEXT NOT NULL,
                    owner_id TEXT NOT NULL,
                    bot_id TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    message TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY(workspace, trigger_id)
                );
                CREATE TABLE IF NOT EXISTS fish_schedule_approvals141 (
                    workspace TEXT NOT NULL,
                    dispatch_id TEXT NOT NULL,
                    approval_id TEXT NOT NULL,
                    PRIMARY KEY(workspace, dispatch_id)
                );
                """)

    def _connect(self):
        db = sqlite3.connect(str(self._path), timeout=15.0,
                             isolation_level=None)
        db.execute("PRAGMA busy_timeout=10000")
        return db

    def insert(self, **kw):
        with closing(self._connect()) as db:
            db.execute(
                """INSERT INTO fish_schedule_threads141(
                       workspace, trigger_id, owner_id, bot_id, thread_id,
                       name, message, created_at
                   ) VALUES(?,?,?,?,?,?,?,?)""",
                (kw["workspace"], kw["trigger_id"], kw["owner_id"],
                 kw["bot_id"], kw["thread_id"], kw["name"], kw["message"],
                 kw["created_at"]))

    def get(self, workspace, trigger_id):
        with closing(self._connect()) as db:
            row = db.execute(
                """SELECT workspace, trigger_id, owner_id, bot_id, thread_id,
                          name, message, created_at
                   FROM fish_schedule_threads141
                   WHERE workspace=? AND trigger_id=?""",
                (workspace, trigger_id)).fetchone()
        if row is None:
            return None
        return {
            "workspace": row[0], "trigger_id": row[1], "owner_id": row[2],
            "bot_id": row[3], "thread_id": row[4], "name": row[5],
            "message": row[6], "created_at": row[7],
        }

    def remember_approval(self, workspace, dispatch_id, approval_id):
        with closing(self._connect()) as db:
            db.execute(
                """INSERT INTO fish_schedule_approvals141(
                       workspace, dispatch_id, approval_id)
                   VALUES(?,?,?)
                   ON CONFLICT(workspace, dispatch_id)
                   DO UPDATE SET approval_id=excluded.approval_id""",
                (workspace, dispatch_id, approval_id))

    def lookup_approval(self, workspace, dispatch_id):
        with closing(self._connect()) as db:
            row = db.execute(
                """SELECT approval_id FROM fish_schedule_approvals141
                   WHERE workspace=? AND dispatch_id=?""",
                (workspace, dispatch_id)).fetchone()
        return row[0] if row is not None else None


class ScheduleService141:
    """Owner-only schedule CRUD/pause/resume, firing and notification sync."""

    def __init__(self, *, workspace, owner_id, bot_ids, dispatch,
                 trigger_path=None, trigger_store=None,
                 notifications_path=None, notifications=None,
                 clock=None, poll_interval=0.05):
        self.workspace = _identity(workspace)
        self._owner_id = sender_id(owner_id)
        if type(bot_ids) not in (list, tuple, set, frozenset) or not bot_ids:
            raise ValueError("configured bot ids required")
        bots = []
        for item in bot_ids:
            bid = sender_id(item)
            if bid == self._owner_id:
                raise ValueError("owner cannot be a schedule target")
            if bid not in bots:
                bots.append(bid)
        self._bot_ids = tuple(bots)
        for name in ("create_dispatch", "list_dispatches"):
            if not callable(getattr(dispatch, name, None)):
                raise ValueError("dispatch service required")
        if getattr(dispatch, "workspace", None) != self.workspace:
            raise ValueError("dispatch workspace mismatch")
        self._dispatch = dispatch
        if trigger_store is not None:
            if not isinstance(trigger_store, TriggerStore):
                raise ValueError("TriggerStore required")
            self._triggers = trigger_store
        elif trigger_path is not None:
            self._triggers = TriggerStore(trigger_path)
        else:
            raise ValueError("trigger store or path required")
        self._bindings = ScheduleBindings141(self._triggers._path)
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable")
        self._clock = clock
        if notifications is not None:
            if not isinstance(notifications, NotificationStore75):
                raise ValueError("NotificationStore75 required")
            self._notifications = notifications
        elif notifications_path is not None:
            self._notifications = NotificationStore75(
                notifications_path, clock=self._clock)
        else:
            raise ValueError("notification store or path required")
        if (type(poll_interval) not in (int, float)
                or isinstance(poll_interval, bool)
                or not 0.01 <= poll_interval <= 60):
            raise ValueError("invalid poll_interval")
        self._poll_interval = float(poll_interval)
        self._lock = threading.RLock()
        self._tick_lock = threading.Lock()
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

    def _now(self):
        value = self._clock() if self._clock is not None else datetime.now(timezone.utc)
        if type(value) is not datetime or value.utcoffset() is None:
            raise ValueError("clock must return an aware datetime")
        return value.astimezone(timezone.utc)

    def _authorize(self, workspace, principal_kind, person_id, is_owner):
        if workspace != self.workspace:
            raise PermissionError("forbidden")
        if principal_kind != PERSON or is_owner is not True:
            raise PermissionError("forbidden")
        try:
            who = sender_id(person_id)
        except Exception:
            raise PermissionError("forbidden") from None
        if who != self._owner_id:
            raise PermissionError("forbidden")

    @staticmethod
    def _id(value, field="schedule id"):
        if (type(value) is not str or not value.strip() or len(value) > 100
                or any(ord(ch) < 32 for ch in value)):
            raise ScheduleError("invalid " + field)
        return value

    @staticmethod
    def _text(value, field, *, max_len):
        if (type(value) is not str or not value.strip() or len(value) > max_len
                or "\x00" in value
                or any(ord(ch) < 32 and ch not in "\n\t" for ch in value)):
            raise ScheduleError("invalid " + field)
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            raise ScheduleError("invalid " + field) from None
        return value

    def _validate_schedule(self, schedule):
        if type(schedule) is not dict:
            raise ScheduleError("invalid schedule")
        stype = schedule.get("type")
        if stype == "once":
            if set(schedule) != {"type", "at"}:
                raise ScheduleError("invalid schedule")
            at = schedule.get("at")
            if type(at) is not str or not at.strip():
                raise ScheduleError("invalid schedule")
            return {"type": "once", "at": at}
        if stype == "cron":
            if set(schedule) != {"type", "expression", "timeZone"}:
                raise ScheduleError("invalid schedule")
            expression = schedule.get("expression")
            tz = schedule.get("timeZone")
            if (type(expression) is not str or not expression.strip()
                    or type(tz) is not str or not tz.strip()):
                raise ScheduleError("invalid schedule")
            return {"type": "cron", "expression": expression,
                    "timeZone": tz}
        raise ScheduleError("invalid schedule")

    def _validate_create(self, data):
        if type(data) is not dict:
            raise ScheduleError("invalid schedule")
        allowed = {"botId", "threadId", "name", "message", "instructions",
                   "schedule", "when"}
        if not set(data) <= allowed:
            raise ScheduleError("unexpected fields")
        if "when" in data and data.get("when") != "schedule":
            raise ScheduleError("invalid schedule")
        if "botId" not in data or "threadId" not in data or "schedule" not in data:
            raise ScheduleError("invalid schedule")
        if ("message" in data) == ("instructions" in data):
            raise ScheduleError("invalid schedule")
        bot_id = sender_id(data.get("botId"))
        if bot_id not in self._bot_ids:
            raise ScheduleError("target bot not configured")
        thread_id = self._text(data.get("threadId"), "threadId", max_len=100)
        name = data.get("name", "排程工作")
        name = self._text(name, "name", max_len=80)
        message = data.get("message", data.get("instructions"))
        message = self._text(message, "message", max_len=12000)
        schedule = self._validate_schedule(data.get("schedule"))
        # Reuse the dispatch validator for configured target + owner/thread rules.
        try:
            self._dispatch._validate_create({
                "botId": bot_id, "threadId": thread_id,
                "title": name, "message": message,
            })
        except DispatchError as exc:
            raise ScheduleError(str(exc) or "invalid schedule") from None
        return {"bot_id": bot_id, "thread_id": thread_id, "name": name,
                "message": message, "schedule": schedule}

    def _binding_view(self, trigger):
        binding = self._bindings.get(self.workspace, trigger["id"])
        item = dict(trigger)
        item["scheduleId"] = trigger["id"]
        item["triggerId"] = trigger["id"]
        item["botId"] = trigger["botId"]
        item["threadId"] = binding["thread_id"] if binding else None
        item["message"] = binding["message"] if binding else trigger.get("instructions")
        item["instructions"] = item["message"]
        item["paused"] = trigger.get("enabled") is False
        item["state"] = ("active" if trigger.get("enabled") else "inactive")
        return item

    def _find_trigger(self, schedule_id):
        sid = self._id(schedule_id)
        for bot_id in self._bot_ids:
            rows = self._triggers.list_triggers(
                workspace=self.workspace, bot_id=bot_id, trigger_id=sid)
            for row in rows:
                if row.get("kind") == "schedule":
                    if self._bindings.get(self.workspace, sid) is None:
                        continue
                    return row
        raise ScheduleNotFound141("schedule not found")

    def create_schedule(self, *, workspace, principal_kind, person_id,
                        is_owner, data):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        validated = self._validate_create(data)
        now = self._now()
        spec = {
            "when": "schedule",
            "name": validated["name"],
            "instructions": validated["message"],
            "schedule": validated["schedule"],
            "overlap": "skip",
            "continuity": False,
        }
        try:
            trigger = self._triggers.create(
                workspace=self.workspace, bot_id=validated["bot_id"],
                spec=spec, now=now)
        except ValueError as exc:
            raise ScheduleError("invalid schedule") from None
        try:
            self._bindings.insert(
                workspace=self.workspace, trigger_id=trigger["id"],
                owner_id=self._owner_id, bot_id=validated["bot_id"],
                thread_id=validated["thread_id"], name=validated["name"],
                message=validated["message"],
                created_at=now.isoformat(timespec="microseconds"))
        except Exception:
            try:
                self._triggers.pause(
                    workspace=self.workspace, bot_id=validated["bot_id"],
                    trigger_id=trigger["id"], now=now)
            except Exception:
                pass
            raise ScheduleError("invalid schedule") from None
        return self._binding_view(trigger)

    def get_schedule(self, *, workspace, schedule_id, principal_kind,
                     person_id, is_owner):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        return self._binding_view(self._find_trigger(schedule_id))

    def list_schedules(self, *, workspace, principal_kind, person_id,
                       is_owner, bot_id=None, enabled=None):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        if bot_id is not None:
            bot_id = sender_id(bot_id)
            if bot_id not in self._bot_ids:
                raise ScheduleError("target bot not configured")
            bots = (bot_id,)
        else:
            bots = self._bot_ids
        if enabled is not None and type(enabled) is not bool:
            raise ScheduleError("invalid query")
        items = []
        for bid in bots:
            for trigger in self._triggers.list_triggers(
                    workspace=self.workspace, bot_id=bid):
                if trigger.get("kind") != "schedule":
                    continue
                if self._bindings.get(self.workspace, trigger["id"]) is None:
                    continue
                if enabled is not None and bool(trigger.get("enabled")) is not enabled:
                    continue
                items.append(self._binding_view(trigger))
        items.sort(key=lambda item: (item.get("createdAt") or "",
                                     item.get("scheduleId") or ""))
        return {"ok": True, "workspace": self.workspace,
                "schedules": items, "count": len(items)}

    def pause_schedule(self, *, workspace, schedule_id, principal_kind,
                       person_id, is_owner):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        trigger = self._find_trigger(schedule_id)
        updated = self._triggers.pause(
            workspace=self.workspace, bot_id=trigger["botId"],
            trigger_id=trigger["id"], now=self._now())
        return self._binding_view(updated)

    def resume_schedule(self, *, workspace, schedule_id, principal_kind,
                        person_id, is_owner):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        trigger = self._find_trigger(schedule_id)
        try:
            updated = self._triggers.resume(
                workspace=self.workspace, bot_id=trigger["botId"],
                trigger_id=trigger["id"], now=self._now())
        except ValueError as exc:
            if "trigger not found" in str(exc):
                raise ScheduleNotFound141("schedule not found") from None
            raise ScheduleError("invalid schedule") from None
        return self._binding_view(updated)

    def _notify(self, *, bot_id, dedup_id, kind, title, body="", payload=None):
        try:
            return self._notifications.record(
                workspace=self.workspace, bot_id=bot_id, dedup_id=dedup_id,
                source="schedule", kind=kind, title=title, body=body,
                payload=payload or {})
        except Exception:
            self._record_error("notification failed")
            return None

    def _handle_fire(self, trig, prompt, fire_key):
        ws = trig.get("workspace")
        trigger_id = trig.get("id")
        bot_id = trig.get("botId")
        binding = None
        if ws == self.workspace and type(trigger_id) is str:
            binding = self._bindings.get(self.workspace, trigger_id)
        if (binding is None or bot_id not in self._bot_ids
                or bot_id != binding["bot_id"]):
            raise RuntimeError("schedule binding unavailable")
        dedup_key = "schedule141:" + trigger_id + ":" + fire_key
        data = {
            "botId": bot_id, "threadId": binding["thread_id"],
            "title": binding["name"], "message": prompt,
            "dedupKey": dedup_key,
        }
        try:
            result = self._dispatch.create_dispatch(
                workspace=self.workspace, principal_kind=PERSON,
                person_id=self._owner_id, is_owner=True, data=data)
        except Exception:
            self._notify(
                bot_id=bot_id,
                dedup_id="schedule141:fire_failed:" + trigger_id + ":" + fire_key,
                kind="schedule_failed",
                title=binding["name"] + "：排程觸發失敗",
                body="排程無法建立工作",
                payload={
                    "triggerId": trigger_id, "fireKey": fire_key,
                    "botId": bot_id, "threadId": binding["thread_id"],
                    "status": "failed",
                })
            raise
        view = result.get("dispatch") if type(result) is dict else None
        dispatch_id = result.get("dispatchId") if type(result) is dict else None
        work_thread = ((view or {}).get("workThreadId")
                       or result.get("threadId"))
        source_thread = result.get("sourceThreadId")
        self._notify(
            bot_id=bot_id,
            dedup_id="schedule141:fire:" + trigger_id + ":" + fire_key,
            kind="schedule_fired",
            title=binding["name"],
            body=binding["message"],
            payload={
                "triggerId": trigger_id, "fireKey": fire_key,
                "dispatchId": dispatch_id, "botId": bot_id,
                "threadId": source_thread or work_thread,
                "workThreadId": work_thread,
                "sourceThreadId": source_thread,
                "status": (view or {}).get("status", result.get("status")),
                "approvalId": (view or {}).get("approvalId"),
            })
        return result

    def _sync_notifications(self):
        try:
            listed = self._dispatch.list_dispatches(
                workspace=self.workspace, principal_kind=PERSON,
                person_id=self._owner_id, is_owner=True, status="all")
        except Exception:
            self._record_error("dispatch list failed")
            return
        for view in listed.get("dispatches", []):
            key = view.get("dedupKey") or ""
            if not key.startswith("schedule141:"):
                continue
            rest = key[len("schedule141:"):]
            parts = rest.split(":", 1)
            if len(parts) != 2:
                continue
            trigger_id, fire_key = parts
            binding = self._bindings.get(self.workspace, trigger_id)
            if binding is None:
                continue
            did = view["dispatchId"]
            bot_id = binding["bot_id"]
            work_thread = (view.get("workThreadId") or view.get("threadId"))
            source_thread = view.get("sourceThreadId")
            approval_id = view.get("approvalId")
            if approval_id:
                try:
                    self._bindings.remember_approval(
                        self.workspace, did, approval_id)
                except Exception:
                    self._record_error("approval binding failed")
            if not approval_id:
                try:
                    approval_id = self._bindings.lookup_approval(
                        self.workspace, did)
                except Exception:
                    approval_id = None
            if not approval_id:
                prior = None
                try:
                    prior = self._notifications.get_notification_by_dedup(
                        self.workspace, "schedule141:approval:" + did)
                except Exception:
                    prior = None
                if type(prior) is dict:
                    approval_id = (prior.get("payload") or {}).get("approvalId")
            base_payload = {
                "triggerId": trigger_id, "fireKey": fire_key,
                "dispatchId": did, "botId": bot_id,
                "threadId": source_thread or work_thread,
                "workThreadId": work_thread,
                "sourceThreadId": source_thread,
                "status": view.get("status"),
                "approvalId": approval_id,
                "assignmentId": view.get("assignmentId"),
            }
            self._notify(
                bot_id=bot_id,
                dedup_id="schedule141:fire:" + trigger_id + ":" + fire_key,
                kind="schedule_fired", title=binding["name"],
                body=binding["message"], payload=base_payload)
            if view.get("status") == "paused" and view.get("approvalId"):
                self._notify(
                    bot_id=bot_id,
                    dedup_id="schedule141:approval:" + did,
                    kind="approval_pending",
                    title=binding["name"] + "：待主人審批",
                    body="排程工作需要主人審批",
                    payload=base_payload)
            if view.get("status") in ("completed", "failed"):
                result = view.get("result") or {}
                body = (view.get("reply") or view.get("failureReason")
                        or view.get("status") or "")
                payload = dict(base_payload)
                payload.update({
                    "modelStatus": result.get("modelStatus"),
                    "deliveryStatus": result.get("deliveryStatus"),
                    "sourceDeliveryStatus": view.get("sourceDeliveryStatus"),
                    "sourceFailureReason": view.get("sourceFailureReason"),
                    "failureReason": view.get("failureReason"),
                })
                self._notify(
                    bot_id=bot_id,
                    dedup_id="schedule141:result:" + did,
                    kind="result",
                    title=binding["name"] + "：" + (
                        "已完成" if view.get("status") == "completed" else "失敗"),
                    body=body[:32768],
                    payload=payload)

    def tick(self):
        """Run one synchronous scheduler poll + notification reconciliation."""
        with self._tick_lock:
            now = self._now()
            try:
                runs = self._triggers.poll(
                    now=now, dispatch=self._handle_fire)
            except Exception:
                self._record_error("schedule poll failed")
                runs = []
            self._sync_notifications()
            return runs

    def _loop(self, stop_event):
        wake = new_wake_event()
        backoff = IdleBackoff156(self._poll_interval)
        try:
            while not stop_event.is_set():
                wake.clear()
                try:
                    runs = self.tick()
                except Exception:
                    self._record_error("schedule loop failed")
                    runs = []
                if stop_event.is_set():
                    break
                delay = backoff.next_delay(active=bool(runs))
                if wake.wait(delay):
                    backoff.reset()
        finally:
            drop_wake_event(wake)

    def start(self):
        with self._lock:
            if self._running:
                return self
            if self._thread is not None and self._thread.is_alive():
                raise RuntimeError("schedule service still stopping")
            self._stop_event = threading.Event()
            self._running = True
            thread = threading.Thread(
                target=self._loop, args=(self._stop_event,),
                name="ScheduleService141", daemon=True)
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

    def list_notifications(self, *, workspace, principal_kind, person_id,
                           is_owner, unread=None, kind=None, trigger_id=None,
                           limit=200):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        if unread is not None and type(unread) is not bool:
            raise ScheduleError("invalid query")
        if kind is not None:
            kind = self._text(kind, "kind", max_len=64)
        if trigger_id is not None:
            trigger_id = self._id(trigger_id, "trigger id")
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ScheduleError("invalid query")
        rows = self._notifications.list_notifications(
            self.workspace, unread_only=bool(unread), limit=limit)
        items = []
        for row in rows:
            payload = row.get("payload") or {}
            if kind is not None and row.get("kind") != kind:
                continue
            if trigger_id is not None and payload.get("triggerId") != trigger_id:
                continue
            items.append({
                "id": row["id"], "notificationId": row["id"],
                "kind": row["kind"], "title": row["title"],
                "body": row["body"], "source": row["source"],
                "botId": row["bot_id"], "workspace": row["workspace"],
                "dedupId": row["dedup_id"], "payload": payload,
                "createdAt": row["created_at"], "readAt": row["read_at"],
                "unread": row["read_at"] is None,
                "bot_id": row["bot_id"], "dedup_id": row["dedup_id"],
                "created_at": row["created_at"], "read_at": row["read_at"],
            })
        return {"ok": True, "workspace": self.workspace,
                "notifications": items, "count": len(items)}

    def ack_notification(self, *, workspace, notification_id, principal_kind,
                         person_id, is_owner):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        nid = self._id(notification_id, "notification id")
        record = self._notifications.get_notification(self.workspace, nid)
        if record is None:
            raise ScheduleNotFound141("notification not found")
        if record.get("read_at") is not None:
            return {"ok": True, "acked": False, "alreadyRead": True,
                    "notificationId": nid}
        changed = self._notifications.ack_workspace(self.workspace, nid)
        return {"ok": True, "acked": bool(changed), "alreadyRead": not changed,
                "notificationId": nid}


def init_schedule_schema141(trigger_path):
    """Initialize trigger tables and schedule binding table at data-dir init."""
    TriggerStore(trigger_path)
    ScheduleBindings141(trigger_path)
