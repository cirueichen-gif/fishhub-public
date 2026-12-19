"""Advanced owner schedules over schedules141/triggers64 (Step 148).

Adds, without changing the Step 141 table schema:
- ``interval`` schedules (``every_minutes``) and ``limit_reset`` schedules
  (engine/account/repeat) in the owner-only schedule API;
- owner-only update (time/name/message/script), delete and run-now operations;
- optional built-in precheck scripts selected by allowlist name only. Unknown
  script names fail closed; nothing is evaluated or executed as a command;
- a precheck returning no wakeup marks the fire ``noop`` and never creates a
  dispatch, so no model call and no usage record are made;
- persistent trigger fire keys and Step 141 downtime catch-up-once semantics
  are retained (poll computes one next run after now and never backfills).

Notifications already created by Step 141 remain unchanged; an optional
``push`` service (notify_push148) is drained after notification sync in tick.
"""
from contextlib import closing
import json
from pathlib import Path
import re
import sqlite3

from identity125 import sender_id
from triggers64 import _parse_iso_utc
from schedules141 import (
    ScheduleError,
    ScheduleNotFound141,
    ScheduleService141,
    init_schedule_schema141,
)

BUILTIN_PRECHECKS148 = frozenset({
    "always_send", "always_skip", "flag_file_nonempty",
})
_FLAG_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")


def _validate_precheck148(name, args):
    if type(name) is not str or name not in BUILTIN_PRECHECKS148:
        raise ScheduleError("invalid schedule")
    if args is None:
        args = {}
    if type(args) is not dict:
        raise ScheduleError("invalid schedule")
    if name == "flag_file_nonempty":
        if set(args) != {"name"}:
            raise ScheduleError("invalid schedule")
        fname = args.get("name")
        if (type(fname) is not str or not _FLAG_NAME_RE.fullmatch(fname)
                or fname in (".", "..")):
            raise ScheduleError("invalid schedule")
    elif args:
        raise ScheduleError("invalid schedule")
    return name, dict(args)


def _validate_schedule148(schedule):
    if type(schedule) is not dict:
        raise ScheduleError("invalid schedule")
    stype = schedule.get("type")
    if stype == "once":
        if set(schedule) != {"type", "at"}:
            raise ScheduleError("invalid schedule")
        at = schedule.get("at")
        if type(at) is not str or not at.strip():
            raise ScheduleError("invalid schedule")
        return {"type": "once", "at": at}, "schedule"
    if stype == "cron":
        if set(schedule) != {"type", "expression", "timeZone"}:
            raise ScheduleError("invalid schedule")
        expression = schedule.get("expression")
        tz = schedule.get("timeZone")
        if (type(expression) is not str or not expression.strip()
                or type(tz) is not str or not tz.strip()):
            raise ScheduleError("invalid schedule")
        return {"type": "cron", "expression": expression,
                "timeZone": tz}, "schedule"
    if stype == "interval":
        aliases = {
            "startsAt": "starts_at",
            "endsAt": "ends_at",
            "neverEnds": "never_ends",
        }
        allowed = {"type", "every_minutes", "starts_at", "ends_at",
                   "never_ends"} | set(aliases)
        if not set(schedule) <= allowed or "every_minutes" not in schedule:
            raise ScheduleError("invalid schedule")
        every = schedule.get("every_minutes")
        if (type(every) is not int or isinstance(every, bool)
                or not 1 <= every <= 525600):
            raise ScheduleError("invalid schedule")
        out = {"type": "interval", "every_minutes": every}
        for camel, snake in aliases.items():
            if camel in schedule:
                if snake in schedule:
                    raise ScheduleError("invalid schedule")
                out[snake] = schedule[camel]
            elif snake in schedule:
                out[snake] = schedule[snake]
        if "never_ends" in out and type(out["never_ends"]) is not bool:
            raise ScheduleError("invalid schedule")
        return out, "schedule"
    if stype == "limit_reset":
        if not set(schedule) <= {"type", "engine", "account", "repeat"}:
            raise ScheduleError("invalid schedule")
        engine = schedule.get("engine")
        account = schedule.get("account")
        repeat = schedule.get("repeat", "once")
        if (type(engine) is not str or not engine.strip()
                or len(engine) > 100):
            raise ScheduleError("invalid schedule")
        if account is not None and (
                type(account) is not str or not account.strip()
                or len(account) > 100):
            raise ScheduleError("invalid schedule")
        if repeat not in ("once", "every_reset"):
            raise ScheduleError("invalid schedule")
        return {
            "type": "limit_reset",
            "engine": engine.strip(),
            "account": account.strip() if account is not None else None,
            "repeat": repeat,
        }, "limit_reset"
    raise ScheduleError("invalid schedule")


class ScheduleService148(ScheduleService141):
    """Step 141 schedule service extended with Step 148 capabilities."""

    def __init__(self, *args, precheck_root=None,
                 quota_snapshot_provider=None, push=None, **kwargs):
        super().__init__(*args, **kwargs)
        if quota_snapshot_provider is not None and not callable(
                quota_snapshot_provider):
            raise ValueError("quota_snapshot_provider must be callable")
        self._quota_snapshot_provider = quota_snapshot_provider
        if push is not None and not callable(getattr(push, "drain", None)):
            raise ValueError("push service must provide drain")
        self._push = push
        if precheck_root is not None:
            root = Path(precheck_root)
        else:
            root = Path(self._triggers._path).resolve().parent / "precheck"
        self._precheck_root = root

    def _trigger_spec148(self, workspace, bot_id, trigger_id):
        path = str(self._triggers._path)
        with closing(sqlite3.connect(path, timeout=15.0)) as db:
            row = db.execute(
                """SELECT spec_json FROM fish_triggers64
                   WHERE workspace=? AND bot_id=? AND trigger_id=?""",
                (workspace, bot_id, trigger_id)).fetchone()
        if row is None:
            return {}
        try:
            value = json.loads(row[0])
        except Exception:
            return {}
        return value if type(value) is dict else {}

    def _binding_view(self, trigger):
        item = super()._binding_view(trigger)
        kind = trigger.get("kind") or "schedule"
        item["when"] = kind
        spec = self._trigger_spec148(
            trigger.get("workspace"), trigger.get("botId"), trigger.get("id"))
        if kind == "limit_reset":
            item["schedule"] = {
                "type": "limit_reset",
                "engine": trigger.get("engine"),
                "account": trigger.get("account"),
                "repeat": trigger.get("repeat") or "once",
            }
        item["script"] = spec.get("script")
        item["scriptArgs"] = spec.get("script_args") or {}
        return item

    def _find_trigger(self, schedule_id):
        sid = self._id(schedule_id)
        for bot_id in self._bot_ids:
            rows = self._triggers.list_triggers(
                workspace=self.workspace, bot_id=bot_id, trigger_id=sid)
            for row in rows:
                if row.get("kind") in ("schedule", "limit_reset"):
                    if self._bindings.get(self.workspace, sid) is None:
                        continue
                    return row
        raise ScheduleNotFound141("schedule not found")

    def list_schedules(self, *, workspace, principal_kind, person_id,
                       is_owner, bot_id=None, enabled=None):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        if bot_id is not None:
            try:
                bot_id = sender_id(bot_id)
            except Exception:
                raise ScheduleError("invalid query") from None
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
                if trigger.get("kind") not in ("schedule", "limit_reset"):
                    continue
                if self._bindings.get(self.workspace, trigger["id"]) is None:
                    continue
                if (enabled is not None
                        and bool(trigger.get("enabled")) is not enabled):
                    continue
                items.append(self._binding_view(trigger))
        items.sort(key=lambda item: (item.get("createdAt") or "",
                                     item.get("scheduleId") or ""))
        return {"ok": True, "workspace": self.workspace,
                "schedules": items, "count": len(items)}

    def _validate_create(self, data):
        if type(data) is not dict:
            raise ScheduleError("invalid schedule")
        allowed = {"botId", "threadId", "name", "message", "instructions",
                   "schedule", "when", "engine", "account", "repeat",
                   "script", "scriptArgs"}
        if not set(data) <= allowed:
            raise ScheduleError("unexpected fields")
        when = data.get("when")
        if when is not None and when not in ("schedule", "limit_reset"):
            raise ScheduleError("invalid schedule")
        if "botId" not in data or "threadId" not in data:
            raise ScheduleError("invalid schedule")
        if ("message" in data) == ("instructions" in data):
            raise ScheduleError("invalid schedule")
        raw_schedule = data.get("schedule")
        top_extra = [key for key in ("engine", "account", "repeat")
                     if key in data]
        if when == "limit_reset" and raw_schedule is None:
            raw_schedule = {"type": "limit_reset"}
            for key in top_extra:
                raw_schedule[key] = data[key]
            if "engine" not in raw_schedule:
                raise ScheduleError("invalid schedule")
        else:
            if raw_schedule is None:
                raise ScheduleError("invalid schedule")
            if top_extra:
                raise ScheduleError("unexpected fields")
        schedule, kind = _validate_schedule148(raw_schedule)
        if when == "schedule" and kind != "schedule":
            raise ScheduleError("invalid schedule")
        if when == "limit_reset" and kind != "limit_reset":
            raise ScheduleError("invalid schedule")

        bot_id = self._bot_ids_dispatch_target(data.get("botId"))
        thread_id = self._text(data.get("threadId"), "threadId", max_len=100)
        name = self._text(data.get("name", "排程工作"), "name", max_len=80)
        message = data.get("message", data.get("instructions"))
        message = self._text(message, "message", max_len=12000)
        script = data.get("script")
        script_args = data.get("scriptArgs")
        if script is None:
            if script_args is not None:
                raise ScheduleError("invalid schedule")
            script_args = {}
        else:
            script, script_args = _validate_precheck148(script, script_args)
        try:
            self._dispatch._validate_create({
                "botId": bot_id, "threadId": thread_id,
                "title": name, "message": message,
            })
        except Exception as exc:
            if isinstance(exc, ScheduleError):
                raise
            from work_dispatch139 import DispatchError
            if isinstance(exc, DispatchError):
                raise ScheduleError(str(exc) or "invalid schedule") from None
            raise ScheduleError("invalid schedule") from None
        return {
            "bot_id": bot_id, "thread_id": thread_id, "name": name,
            "message": message, "schedule": schedule, "kind": kind,
            "script": script, "script_args": script_args,
        }

    def _bot_ids_dispatch_target(self, value):
        try:
            bot_id = sender_id(value)
        except Exception:
            raise ScheduleError("invalid schedule") from None
        if bot_id not in self._bot_ids:
            raise ScheduleError("target bot not configured")
        return bot_id

    def create_schedule(self, *, workspace, principal_kind, person_id,
                        is_owner, data):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        validated = self._validate_create(data)
        now = self._now()
        if validated["kind"] == "limit_reset":
            sched = validated["schedule"]
            spec = {
                "when": "limit_reset",
                "name": validated["name"],
                "instructions": validated["message"],
                "engine": sched["engine"],
                "account": sched["account"],
                "repeat": sched["repeat"],
                "overlap": "skip",
                "continuity": False,
            }
        else:
            spec = {
                "when": "schedule",
                "name": validated["name"],
                "instructions": validated["message"],
                "schedule": validated["schedule"],
                "overlap": "skip",
                "continuity": False,
            }
        if validated["script"] is not None:
            spec["script"] = validated["script"]
            spec["script_args"] = validated["script_args"]
        try:
            trigger = self._triggers.create(
                workspace=self.workspace, bot_id=validated["bot_id"],
                spec=spec, now=now)
        except ValueError:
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

    def _validate_update(self, data):
        if type(data) is not dict or not data:
            raise ScheduleError("invalid schedule")
        allowed = {"name", "message", "instructions", "schedule",
                   "script", "scriptArgs"}
        if not set(data) <= allowed:
            raise ScheduleError("unexpected fields")
        if "message" in data and "instructions" in data:
            raise ScheduleError("invalid schedule")
        out = {}
        if "name" in data:
            out["name"] = self._text(data.get("name"), "name", max_len=80)
        if "message" in data or "instructions" in data:
            out["message"] = self._text(
                data.get("message", data.get("instructions")),
                "message", max_len=12000)
        if "schedule" in data:
            schedule, kind = _validate_schedule148(data.get("schedule"))
            out["schedule"] = schedule
            out["schedule_kind"] = kind
        if "script" in data:
            script = data.get("script")
            if script is None:
                if "scriptArgs" in data:
                    raise ScheduleError("invalid schedule")
                out["clear_script"] = True
            else:
                script, args = _validate_precheck148(
                    script, data.get("scriptArgs"))
                out["script"] = script
                out["script_args"] = args
        elif "scriptArgs" in data:
            raise ScheduleError("invalid schedule")
        if not out:
            raise ScheduleError("invalid schedule")
        return out

    def update_schedule(self, *, workspace, schedule_id, principal_kind,
                        person_id, is_owner, data):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        trigger = self._find_trigger(schedule_id)
        validated = self._validate_update(data)
        kind = trigger.get("kind")
        patch = {}
        if "name" in validated:
            patch["name"] = validated["name"]
        if "message" in validated:
            patch["instructions"] = validated["message"]
        if "schedule" in validated:
            sched = validated["schedule"]
            if kind == "schedule":
                if validated["schedule_kind"] != "schedule":
                    raise ScheduleError("invalid schedule")
                if sched["type"] == "once":
                    try:
                        at_dt = _parse_iso_utc(sched["at"], "schedule.at")
                    except ValueError:
                        raise ScheduleError("invalid schedule") from None
                    if at_dt <= self._now():
                        raise ScheduleError("invalid schedule")
                patch["schedule"] = sched
            else:
                if validated["schedule_kind"] != "limit_reset":
                    raise ScheduleError("invalid schedule")
                patch["engine"] = sched["engine"]
                patch["account"] = sched["account"]
                patch["repeat"] = sched["repeat"]
        if validated.get("clear_script"):
            patch["clear_script"] = True
        elif "script" in validated:
            patch["script"] = validated["script"]
            patch["script_args"] = validated["script_args"]
        try:
            updated = self._triggers.update(
                workspace=self.workspace, bot_id=trigger["botId"],
                trigger_id=trigger["id"], patch=patch, now=self._now())
        except ValueError as exc:
            if "trigger not found" in str(exc):
                raise ScheduleNotFound141("schedule not found") from None
            raise ScheduleError("invalid schedule") from None
        binding = self._bindings.get(self.workspace, trigger["id"])
        new_name = validated.get("name", binding["name"] if binding else
                                 trigger.get("name"))
        new_msg = validated.get(
            "message", binding["message"] if binding else
            trigger.get("instructions"))
        path = str(self._triggers._path)
        with closing(sqlite3.connect(path, timeout=15.0)) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute(
                    """UPDATE fish_schedule_threads141
                       SET name=?, message=?
                       WHERE workspace=? AND trigger_id=?""",
                    (new_name, new_msg, self.workspace, trigger["id"]))
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return self._binding_view(updated)

    def delete_schedule(self, *, workspace, schedule_id, principal_kind,
                        person_id, is_owner):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        trigger = self._find_trigger(schedule_id)
        deleted = self._triggers.delete(
            workspace=self.workspace, bot_id=trigger["botId"],
            trigger_id=trigger["id"])
        if not deleted:
            raise ScheduleNotFound141("schedule not found")
        path = str(self._triggers._path)
        with closing(sqlite3.connect(path, timeout=15.0)) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute(
                    """DELETE FROM fish_schedule_threads141
                       WHERE workspace=? AND trigger_id=?""",
                    (self.workspace, trigger["id"]))
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return {"ok": True, "deleted": True,
                "scheduleId": trigger["id"], "id": trigger["id"]}

    def run_now_schedule(self, *, workspace, schedule_id, principal_kind,
                         person_id, is_owner):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        trigger = self._find_trigger(schedule_id)
        latest = self._triggers.run_now(
            workspace=self.workspace, bot_id=trigger["botId"],
            trigger_id=trigger["id"], now=self._now(),
            dispatch=self._handle_fire,
            script_runner=self._run_precheck148)
        if latest is not None:
            self._sync_notifications()
            if self._push is not None:
                try:
                    self._push.drain(now=self._now())
                except Exception:
                    self._record_error("notification push failed")
        return {"ok": True, "scheduleId": trigger["id"],
                "ran": latest is not None, "run": latest}

    def _run_precheck148(self, script, script_args, trig):
        if type(script) is not str or script not in BUILTIN_PRECHECKS148:
            raise ValueError("unknown precheck script")
        prompt = trig.get("instructions") if type(trig) is dict else None
        if type(prompt) is not str:
            raise ValueError("invalid precheck prompt")
        if script == "always_skip":
            return None
        if script == "always_send":
            return {"send": {"prompt": prompt}}
        # flag_file_nonempty: a single flat regular file under precheck_root.
        args = script_args if type(script_args) is dict else {}
        if set(args) != {"name"}:
            raise ValueError("invalid precheck args")
        fname = args.get("name")
        if (type(fname) is not str or not _FLAG_NAME_RE.fullmatch(fname)
                or fname in (".", "..")):
            raise ValueError("invalid precheck args")
        root = self._precheck_root
        if root.is_symlink() or not root.is_dir():
            return None
        candidate = root / fname
        try:
            if candidate.is_symlink():
                return None
            resolved_root = root.resolve()
            resolved = candidate.resolve(strict=True)
        except (OSError, RuntimeError):
            return None
        if resolved.parent != resolved_root or not resolved.is_file():
            return None
        try:
            with open(resolved, "rb") as handle:
                data = handle.read(4097)
        except OSError:
            return None
        if data.strip():
            return {"send": {"prompt": prompt}}
        return None

    def tick(self, quota_snapshot=None):
        """Poll schedule + limit_reset + notifications (+ optional push)."""
        with self._tick_lock:
            now = self._now()
            try:
                runs = list(self._triggers.poll(
                    now=now, dispatch=self._handle_fire,
                    script_runner=self._run_precheck148))
            except Exception:
                self._record_error("schedule poll failed")
                runs = []
            snap = quota_snapshot
            if snap is None and self._quota_snapshot_provider is not None:
                try:
                    snap = self._quota_snapshot_provider(now)
                except Exception:
                    self._record_error("quota snapshot failed")
                    snap = None
            if snap is not None:
                try:
                    runs.extend(self._triggers.poll_limit_resets(
                        snap, now=now, dispatch=self._handle_fire,
                        script_runner=self._run_precheck148))
                except Exception:
                    self._record_error("limit reset poll failed")
            self._sync_notifications()
            if self._push is not None:
                try:
                    self._push.drain(now=now)
                except Exception:
                    self._record_error("notification push failed")
            return runs


def init_schedule_schema148(trigger_path):
    """Same persistent tables as Step 141 (no migration needed)."""
    init_schedule_schema141(trigger_path)
