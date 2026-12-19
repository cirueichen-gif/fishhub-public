"""Pluggable adapter for the four wait tools (wait_until / list_waits / cancel_wait / check_back)
on top of waits58 (durable waits) and service59.serve (poll loop). Offline: every condition goes
through an injected `services` object; nothing here touches network, files or processes.

Trusted context: the host builds `Context(person, conversation)`; it is never read from tool args.
Every read or cancel is scoped to that person AND conversation. Free text (label, note, if,
follow_up) is stored and returned as data only and is never executed or evaluated.
`follow_up` is accepted only when the host's context says the person explicitly asked for it.
Two kinds are kept apart: wait_until (condition waits) and check_back (time waits).
"""
import json
import re
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone, tzinfo
from math import isfinite
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from waits58 import Waits, _num

KINDS = ("url_contains", "url_missing", "file_exists", "file_missing", "file_changed",
         "process_running", "process_gone", "bot_idle")
_NEED = {"url_contains": ("url", "text"), "url_missing": ("url", "text"), "file_exists": ("path",),
         "file_missing": ("path",), "file_changed": ("path",), "process_running": ("process",),
         "process_gone": ("process",), "bot_idle": ("bot",)}
MAX_HOURS = 168
DEFAULT_HOURS = 24
CHECK_BACK_GRACE = 24 * 3600
_REL = re.compile(r"in (\d+(?:\.\d+)?) ?(seconds?|secs?|minutes?|mins?|hours?|hrs?|days?)", re.I)
_UNIT = {"s": 1, "m": 60, "h": 3600, "d": 86400}
_WEEKDAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
_WEEKDAY_TIME = re.compile(r"(mon|tue|wed|thu|fri|sat|sun) ([1-9]|0[1-9]|1[0-2])(?::([0-5][0-9]))? ?(am|pm)", re.I)
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True)
class Context:
    person: str
    conversation: str
    follow_up_ok: bool = False
    timezone: str | tzinfo | None = None

    def __post_init__(self):
        for v in (self.person, self.conversation):
            if type(v) is not str or not v or len(v) > 100 or "\x00" in v:
                raise ValueError("invalid context")
        if type(self.follow_up_ok) is not bool:
            raise ValueError("invalid context")
        if isinstance(self.timezone, str):
            try:
                object.__setattr__(self, "timezone", ZoneInfo(self.timezone))
            except (ZoneInfoNotFoundError, ValueError):
                raise ValueError("invalid context timezone") from None
        elif self.timezone is not None and not isinstance(self.timezone, tzinfo):
            raise ValueError("invalid context timezone")


def _s(value, name, maxlen):
    if type(value) is not str or not value or len(value) > maxlen or "\x00" in value:
        raise ValueError("invalid " + name)
    return value


def _strict(args, required, optional=()):
    if type(args) is not dict or any(type(k) is not str for k in args):
        raise ValueError("args must be an object")
    extra = set(args) - set(required) - set(optional)
    if extra:
        raise ValueError("unexpected fields: " + ", ".join(sorted(extra)))
    missing = [k for k in required if k not in args]
    if missing:
        raise ValueError("missing fields: " + ", ".join(missing))


def _utc_datetime(ts):
    # UTC arithmetic also covers calendar dates outside the host C runtime's range.
    return _EPOCH + timedelta(seconds=ts)


def _iso(ts, field):
    try:
        return _utc_datetime(ts).isoformat()
    except (OverflowError, OSError, TypeError, ValueError):
        raise ValueError(f"invalid {field}: timestamp outside the supported calendar") from None


def _weekday_timestamp(match, now, user_zone):
    if user_zone is None:
        raise ValueError("weekday time needs a trusted user timezone")
    day, hour, minute, meridiem = match.groups()
    local_now = _utc_datetime(now).astimezone(user_zone)
    days = (_WEEKDAYS.index(day.lower()) - local_now.weekday()) % 7
    target = (local_now + timedelta(days=days)).replace(
        hour=int(hour) % 12 + 12 * (meridiem.lower() == "pm"),
        minute=int(minute or 0), second=0, microsecond=0, tzinfo=None)
    for offset in (0, 7):
        wall_time = target + timedelta(days=offset)
        candidates = (wall_time.replace(tzinfo=user_zone, fold=fold).timestamp() for fold in (0, 1))
        future = [ts for ts in candidates if ts > now and
                  _utc_datetime(ts).astimezone(user_zone).replace(tzinfo=None) == wall_time]
        if future:
            return min(future)
        if wall_time > local_now.replace(tzinfo=None):
            raise ValueError("weekday time does not exist in the user timezone")
    raise ValueError("invalid weekday time")


def parse_when(when, now, user_zone=None):
    """Parse a relative time, a zoned ISO time or a weekday in the trusted user timezone."""
    when = _s(when, "when", 100).strip()
    m = _REL.fullmatch(when)
    if m:
        seconds = float(m.group(1)) * _UNIT[m.group(2)[0].lower()]
        ts = now + seconds
    elif weekday := _WEEKDAY_TIME.fullmatch(when):
        try:
            ts = _weekday_timestamp(weekday, now, user_zone)
        except (OverflowError, OSError):
            raise ValueError("invalid when: weekday time outside the supported calendar") from None
    else:
        try:
            dt = datetime.fromisoformat(when)
        except ValueError:
            raise ValueError("unsupported when: use 'in N minutes/hours/days', 'Fri 9am' or ISO time with timezone") from None
        if dt.tzinfo is None or dt.utcoffset() is None:
            raise ValueError("ISO time needs a timezone")
        try:
            ts = dt.timestamp()
        except (OverflowError, OSError, ValueError):
            raise ValueError("invalid when") from None
    if not isfinite(ts) or not now < ts <= now + MAX_HOURS * 3600:
        raise ValueError("when must be in the future and within %d hours" % MAX_HOURS)
    return ts


class Waits60(Waits):
    """Waits + owner/conversation metadata, expiry, restart recovery. Drop-in for service59.serve."""

    _poll_managed = True

    def __init__(self, hub, services=None, *, clock=time.time, new_id=None, check_back_grace=CHECK_BACK_GRACE):
        super().__init__(hub)
        if not callable(clock) or (new_id is not None and not callable(new_id)):
            raise ValueError("invalid clock or id source")
        self.check_back_grace = _num(check_back_grace, "check_back_grace")
        if self.check_back_grace <= 0:
            raise ValueError("invalid check_back_grace")
        self.services, self.clock = services, clock
        self.new_id = new_id or (lambda: "w" + uuid.uuid4().hex[:16])

    # ---- condition closures (rebuilt from persisted spec, so a restart loses nothing) ----
    def _cond(self, spec):
        svc, k = self.services, spec["kind"]
        if svc is None:
            return None
        if k in ("url_contains", "url_missing"):
            url, text = spec["url"], spec["text"]
            def fn():
                body = svc.fetch_url(url)
                if type(body) is not str:
                    return False
                return (text in body) if k == "url_contains" else (text not in body)
        elif k in ("file_exists", "file_missing"):
            path = spec["path"]
            def fn():
                return (svc.file_state(path) is not None) if k == "file_exists" else (svc.file_state(path) is None)
        elif k == "file_changed":
            path, base = spec["path"], spec["baseline"]
            def fn():
                return svc.file_state(path) != base
        elif k == "process_running":
            def fn(): return svc.process_running(spec["process"]) is True
        elif k == "process_gone":
            def fn(): return svc.process_running(spec["process"]) is False
        else:
            def fn(): return svc.bot_idle(spec["bot"]) is True
        return fn

    def _recover(self):
        rows = self.db.execute("""SELECT m.id, m.spec FROM wait60 m JOIN waits58 w ON w.id=m.id
                                  WHERE w.state='pending' AND m.type='wait_until'""").fetchall()
        for wid, spec in rows:
            name = "c60-" + wid
            if name not in self.conditions:
                fn = self._cond(json.loads(spec))
                if fn is not None:
                    self.conditions[name] = fn

    def _end(self, wid, reason):
        def extra(db):
            c = db.execute("UPDATE wait60 SET ended=? WHERE id=? AND ended IS NULL", (reason, wid))
            if c.rowcount != 1:
                raise RuntimeError("wait metadata missing")
        return extra

    def sweep(self, now):
        """End (never fire) every pending wait whose time ran out."""
        rows = self.db.execute("""SELECT m.id FROM wait60 m JOIN waits58 w ON w.id=m.id
                                  WHERE w.state='pending' AND m.expires<=? ORDER BY m.rowid""", (now,)).fetchall()
        return [wid for (wid,) in rows if self.cancel(wid, extra=self._end(wid, "expired"))]

    def poll(self, now):
        now = _num(now, "now")
        self.sweep(now)      # expired waits are ended first, so they can never be released
        self._recover()
        return super().poll(now)

    # ---- creation ----
    def _current_time(self, field):
        now = _num(self.clock(), field)
        _iso(now, field)
        return now

    def _new(self, ctx, typ, label, note, cond_if, follow_up, spec, *, created, due=None, expires):
        if follow_up is not None and not ctx.follow_up_ok:
            raise ValueError("follow_up needs the person's explicit authorization")
        wid = self.new_id()
        name = None
        if due is None:
            name = "c60-" + wid
            fn = self._cond(spec)
            if fn is None:
                raise ValueError("no service available for this condition")
            self.conditions[name] = fn

        def extra(db):
            db.execute("INSERT INTO wait60(id,owner,conv,type,label,note,cond_if,follow_up,spec,created,expires)"
                       " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                       (wid, ctx.person, ctx.conversation, typ, label, note, cond_if, follow_up,
                        json.dumps(spec, sort_keys=True), created, expires))
        try:
            self.create(wid, due=due, condition=name, extra=extra)
        except BaseException:
            self.conditions.pop(name, None)
            raise
        return wid

    # ---- notices (host sends the message; nothing runs here) ----
    def notices(self):
        c = self.db.execute("""SELECT m.id,m.owner,m.conv,m.type,m.label,m.note,m.cond_if,m.follow_up
                               FROM wait60 m JOIN waits58 w ON w.id=m.id
                               WHERE w.state='fired' AND m.notified=0 ORDER BY m.rowid""")
        keys = ("id", "person", "conversation", "type", "label", "note", "if", "follow_up")
        return [dict(zip(keys, r)) for r in c]

    def ack(self, wid):
        c = self.db.execute("""UPDATE wait60 SET notified=1 WHERE id=? AND notified=0
                               AND EXISTS(SELECT 1 FROM waits58 WHERE id=wait60.id AND state='fired')""", (wid,))
        return c.rowcount == 1

    # ---- scoped reads ----
    def _mine(self, ctx, typ=None, wid=None):
        now = self._current_time("now")
        sql = """SELECT m.id,m.type,m.label,m.spec,m.created,m.expires FROM wait60 m JOIN waits58 w ON w.id=m.id
                 WHERE m.owner=? AND m.conv=? AND w.state='pending' AND m.expires>?"""
        args = [ctx.person, ctx.conversation, now]
        if typ is not None:
            sql += " AND m.type=?"; args.append(typ)
        if wid is not None:
            sql += " AND m.id=?"; args.append(wid)
        return self.db.execute(sql + " ORDER BY m.rowid", args).fetchall()


def _describe(typ, spec):
    if typ == "check_back":
        return "at " + _iso(spec["due"], "due")
    k = spec["kind"]
    return " ".join([k] + [str(spec[f]) for f in _NEED[k]])


class WaitTools:
    """call(ctx, tool, args) -> {"ok": True, ...} or {"ok": False, "error": ...}."""

    def __init__(self, waits):
        if not isinstance(waits, Waits60):
            raise ValueError("needs Waits60")
        self.w = waits

    def call(self, ctx, tool, args):
        try:
            if type(ctx) is not Context:
                raise ValueError("untrusted context")
            fn = {"wait_until": self.wait_until, "list_waits": self.list_waits,
                  "cancel_wait": self.cancel_wait, "check_back": self.check_back}.get(tool)
            if fn is None:
                raise ValueError("unknown tool")
            return fn(ctx, args)
        except ValueError as e:
            return {"ok": False, "error": str(e)}

    def wait_until(self, ctx, args):
        kind = args.get("kind") if type(args) is dict else None
        if kind not in KINDS:
            raise ValueError("invalid kind")
        _strict(args, ("kind", "label") + _NEED[kind], ("hours", "follow_up"))
        label = _s(args["label"], "label", 100)
        hours = _num(args.get("hours", DEFAULT_HOURS), "hours")
        if not 1 <= hours <= MAX_HOURS:
            raise ValueError("invalid hours")
        follow_up = _s(args["follow_up"], "follow_up", 500) if "follow_up" in args else None
        spec = {"kind": kind}
        for f in _NEED[kind]:
            v = args[f]
            if f == "url":
                v = _s(v, f, 500)
                if not re.fullmatch(r"https?://\S+", v):
                    raise ValueError("invalid url")
            elif f == "text":
                v = _s(v, f, 200)
            else:
                v = _s(v, f, 500 if f == "path" else 100)
            spec[f] = v
        created = self.w._current_time("created")
        expires = created + hours * 3600
        expires_at = _iso(expires, "expires")
        svc = self.w.services
        if svc is None:
            raise ValueError("no service available for this condition")
        if kind == "file_changed":
            base = svc.file_state(spec["path"])
            if base is not None and type(base) is not str:
                raise ValueError("invalid file state")
            spec["baseline"] = base
        wid = self.w._new(ctx, "wait_until", label, None, None, follow_up, spec,
                          created=created, expires=expires)
        return {"ok": True, "id": wid, "type": "wait_until", "label": label, "expires_at": expires_at}

    def check_back(self, ctx, args):
        _strict(args, (), ("cancel", "if", "note", "when"))
        if "cancel" in args:
            _strict(args, ("cancel",))
            return self._cancel(ctx, "check_back", _s(args["cancel"], "cancel", 100))
        if not args:
            return self._list(ctx, "check_back")
        _strict(args, ("when",), ("if", "note"))
        note = _s(args["note"], "note", 500) if "note" in args else None
        cond_if = _s(args["if"], "if", 500) if "if" in args else None  # advice text, never evaluated
        created = self.w._current_time("created")
        due = parse_when(args["when"], created, ctx.timezone)
        due_at = _iso(due, "due")
        expires = due + self.w.check_back_grace
        _iso(expires, "expires")
        wid = self.w._new(ctx, "check_back", note or "check back", note, cond_if, None, {"due": due},
                          created=created, due=due, expires=expires)
        return {"ok": True, "id": wid, "type": "check_back", "due_at": due_at}

    def list_waits(self, ctx, args):
        _strict(args, ())
        return self._list(ctx, "wait_until")

    def _list(self, ctx, kind):
        out = []
        for wid, typ, label, spec, created, expires in self.w._mine(ctx, kind):
            out.append({"id": wid, "type": typ, "label": label, "checks": _describe(typ, json.loads(spec)),
                        "created_at": _iso(created, "created"), "expires_at": _iso(expires, "expires")})
        return {"ok": True, "waits": out}

    def cancel_wait(self, ctx, args):
        _strict(args, ("id",))
        return self._cancel(ctx, "wait_until", _s(args["id"], "id", 100))

    def _cancel(self, ctx, typ, target):
        if target == "all":
            ids = [r[0] for r in self.w._mine(ctx, typ)]
        else:
            ids = [r[0] for r in self.w._mine(ctx, typ, target)]
            if not ids:
                return {"ok": False, "error": "no such wait"}
        done = [i for i in ids if self.w.cancel(i, extra=self.w._end(i, "cancelled"))]
        return {"ok": True, "cancelled": done}
