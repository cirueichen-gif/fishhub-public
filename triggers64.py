"""Persistent SQLite automation lifecycle engine (schedule, limit_reset, app_event, webhook)."""

import calendar
from contextlib import closing
from datetime import datetime, timedelta, timezone
import hmac
import json
import os
from pathlib import Path
import secrets
import sqlite3
import uuid
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from idle_backoff156 import notify_wake

_MONTHS = {n.lower(): i for i, n in enumerate(calendar.month_abbr) if n}
_DOWS = {"sun": 0, "mon": 1, "tue": 2, "wed": 3, "thu": 4, "fri": 5, "sat": 6}
_MACROS = {
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
    "@monthly": "0 0 1 * *",
    "@weekly": "0 0 * * 0",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@hourly": "0 * * * *",
}
_WEEKDAY_TO_PY = {
    "monday": 0, "tuesday": 1, "wednesday": 2, "thursday": 3,
    "friday": 4, "saturday": 5, "sunday": 6,
}
_SEARCH_DAYS = 366 * 9


def _db_path(path):
    if not isinstance(path, (str, os.PathLike)):
        raise ValueError("persistent trigger database required")
    raw = os.fspath(path)
    if type(raw) is not str:
        raise ValueError("persistent trigger database required")
    stripped = raw.strip()
    if not stripped or stripped.lower() == ":memory:" or stripped.lower().startswith("file:"):
        raise ValueError("persistent trigger database required")
    return Path(raw).absolute()


def _req_str(value, field):
    if type(value) is not str or not value.strip():
        raise ValueError(field)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(field) from exc
    return value


def _utc_now(clock_val=None):
    dt = datetime.now(timezone.utc) if clock_val is None else clock_val
    if type(dt) is not datetime:
        raise ValueError("clock must return an aware datetime")
    try:
        if dt.utcoffset() is not None:
            return dt.astimezone(timezone.utc)
    except (OverflowError, ValueError) as exc:
        raise ValueError("datetime outside UTC range") from exc
    raise ValueError("clock must return an aware datetime")


def _parse_iso_utc(text, field):
    _req_str(text, field)
    norm = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
    try:
        dt = datetime.fromisoformat(norm)
    except ValueError as exc:
        raise ValueError(field) from exc
    return _utc_now(dt)


def _ts(utc_dt):
    return utc_dt.isoformat(timespec="microseconds")


def _parse_iana_tz(name):
    _req_str(name, "timeZone")
    low = name.strip().lower()
    if low.startswith(("utc+", "utc-", "gmt+", "gmt-", "+", "-")) or ":" in name:
        raise ValueError("explicit IANA timeZone required")
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, OSError) as exc:
        raise ValueError("invalid IANA timeZone") from exc


def _parse_hhmm(value):
    _req_str(value, "schedule.time")
    parts = value.split(":")
    if len(parts) != 2 or not (parts[0].isdecimal() and parts[1].isdecimal()):
        raise ValueError("schedule.time")
    if len(parts[0]) != 2 or len(parts[1]) != 2:
        raise ValueError("schedule.time")
    h, m = int(parts[0]), int(parts[1])
    if not (0 <= h <= 23 and 0 <= m <= 59):
        raise ValueError("schedule.time")
    return h, m


def _cron_num(tok, lo, hi, names):
    t = tok.strip().lower()
    if names and t in names:
        return names[t]
    if not t.isdecimal() or len(t) > 2:
        raise ValueError("invalid cron token")
    v = int(t)
    if not lo <= v <= hi:
        raise ValueError("cron value out of range")
    return v


def _cron_field(text, lo, hi, names):
    out = set()
    for item in text.split(","):
        if not item:
            raise ValueError("empty cron item")
        step = 1
        if "/" in item:
            item, s = item.split("/", 1)
            if not s.isdecimal() or not 1 <= int(s) <= hi:
                raise ValueError("invalid cron step")
            step = int(s)
        if item == "*":
            a, b = lo, hi
        elif "-" in item:
            x, y = item.split("-", 1)
            a, b = _cron_num(x, lo, hi, names), _cron_num(y, lo, hi, names)
            if a > b:
                raise ValueError("invalid cron range")
        else:
            a = _cron_num(item, lo, hi, names)
            b = hi if step > 1 else a
        out.update(range(a, b + 1, step))
    return out


class _Cron:
    def __init__(self, expr):
        _req_str(expr, "schedule.expression")
        if len(expr) > 200:
            raise ValueError("schedule.expression")
        text = " ".join(expr.split())
        text = _MACROS.get(text.lower(), text)
        parts = text.split(" ")
        if len(parts) != 5:
            raise ValueError("cron requires 5 fields")
        mi, hr, dom, mon, dow = parts
        self.minutes = sorted(_cron_field(mi, 0, 59, None))
        self.hours = sorted(_cron_field(hr, 0, 23, None))
        self.months = _cron_field(mon, 1, 12, _MONTHS)
        self.dom_last = False
        dom_items = []
        for it in dom.split(","):
            if it.upper() == "L":
                self.dom_last = True
            else:
                dom_items.append(it)
        self.doms = _cron_field(",".join(dom_items), 1, 31, None) if dom_items else set()
        self.nth, self.last_wd = set(), set()
        dow_items = []
        for it in dow.split(","):
            low = it.lower()
            if "#" in low:
                w, k = low.split("#", 1)
                w = _cron_num(w, 0, 7, _DOWS) % 7
                if not k.isdecimal() or not 1 <= int(k) <= 5:
                    raise ValueError("invalid cron nth weekday")
                self.nth.add((w, int(k)))
            elif len(low) > 1 and low.endswith("l"):
                self.last_wd.add(_cron_num(low[:-1], 0, 7, _DOWS) % 7)
            else:
                dow_items.append(it)
        self.dows = {_cron_num(x, 0, 7, _DOWS) % 7 for x in []}
        if dow_items:
            self.dows = {d % 7 for d in _cron_field(",".join(dow_items), 0, 7, _DOWS)}
        self.dom_star = dom.startswith("*")
        self.dow_star = dow.startswith("*")

    def _match_day(self, d):
        if d.month not in self.months:
            return False
        last_dom = calendar.monthrange(d.year, d.month)[1]
        dom_ok = (d.day in self.doms) or (self.dom_last and d.day == last_dom)
        wd = (d.weekday() + 1) % 7
        dow_ok = (
            (wd in self.dows)
            or ((wd, (d.day - 1) // 7 + 1) in self.nth)
            or (wd in self.last_wd and d.day + 7 > last_dom)
        )
        if self.dom_star or self.dow_star:
            return dom_ok and dow_ok
        return dom_ok or dow_ok

    def next_after(self, after_utc, tz):
        start_d = after_utc.astimezone(tz).date()
        for offset in range(_SEARCH_DAYS):
            d = start_d + timedelta(days=offset)
            if not self._match_day(d):
                continue
            for h in self.hours:
                for m in self.minutes:
                    naive = datetime(d.year, d.month, d.day, h, m)
                    aware = naive.replace(tzinfo=tz, fold=0)
                    utc = aware.astimezone(timezone.utc)
                    if utc <= after_utc:
                        continue
                    if utc.astimezone(tz).replace(tzinfo=None) != naive:
                        continue  # skip non-existent DST local time
                    return utc
        return None


def _next_local_hhmm(after_utc, tz, hour, minute, allowed_py_weekdays=None):
    start_d = after_utc.astimezone(tz).date()
    for offset in range(_SEARCH_DAYS):
        d = start_d + timedelta(days=offset)
        if allowed_py_weekdays is not None and d.weekday() not in allowed_py_weekdays:
            continue
        naive = datetime(d.year, d.month, d.day, hour, minute)
        utc = naive.replace(tzinfo=tz, fold=0).astimezone(timezone.utc)
        if utc <= after_utc:
            continue
        if utc.astimezone(tz).replace(tzinfo=None) != naive:
            continue
        return utc
    return None


def _validate_and_compute_next(sched, *, after_utc, created_utc, is_create=False):
    stype = sched["type"]
    starts_at = _parse_iso_utc(sched["starts_at"], "schedule.starts_at") if "starts_at" in sched else None
    ends_at = _parse_iso_utc(sched["ends_at"], "schedule.ends_at") if "ends_at" in sched and not sched.get("never_ends") else None
    if starts_at is not None and ends_at is not None and ends_at < starts_at:
        raise ValueError("ends_at before starts_at")
    search_after = after_utc
    if starts_at is not None and starts_at - timedelta(microseconds=1) > search_after:
        search_after = starts_at - timedelta(microseconds=1)

    if stype == "once":
        at = _parse_iso_utc(sched.get("at"), "schedule.at")
        if is_create and at <= after_utc:
            raise ValueError("once schedule must be in the future")
        cand = at if at > after_utc else None
    elif stype == "interval":
        em = sched.get("every_minutes")
        if type(em) is not int or not 1 <= em <= 525600:
            raise ValueError("schedule.every_minutes")
        step = timedelta(minutes=em)
        anchor = starts_at if starts_at is not None else created_utc
        if search_after < anchor:
            cand = anchor
        else:
            steps = int((search_after - anchor) // step) + 1
            cand = anchor + steps * step
    elif stype == "daily":
        tz = _parse_iana_tz(sched.get("timeZone"))
        hh, mm = _parse_hhmm(sched.get("time"))
        cand = _next_local_hhmm(search_after, tz, hh, mm)
    elif stype == "weekly":
        tz = _parse_iana_tz(sched.get("timeZone"))
        hh, mm = _parse_hhmm(sched.get("time"))
        wds = sched.get("weekdays")
        if not wds:
            raise ValueError("schedule.weekdays")
        allowed = {_WEEKDAY_TO_PY[w] for w in wds}
        cand = _next_local_hhmm(search_after, tz, hh, mm, allowed)
    elif stype == "cron":
        tz = _parse_iana_tz(sched.get("timeZone"))
        cron = _Cron(sched.get("expression"))
        cand = cron.next_after(search_after, tz)
    else:
        raise ValueError("schedule.type")

    if cand is not None and ends_at is not None and cand > ends_at:
        return None
    return cand


def _normalize_spec(spec, *, is_create=True):
    when = spec["when"]
    if when == "schedule":
        if "schedule" not in spec:
            raise ValueError("schedule required")
    elif when == "app_event":
        _req_str(spec.get("app"), "app")
        _req_str(spec.get("event"), "event")
    elif when == "limit_reset":
        _req_str(spec.get("engine"), "engine")
        if spec.get("account") is not None:
            _req_str(spec["account"], "account")
    elif when == "webhook":
        pass
    out = dict(spec)
    out.setdefault("overlap", "skip")
    out.setdefault("continuity", False)
    out.setdefault("same_conversation", False)
    out.setdefault("run_on", "maus")
    out.setdefault("run_on_startup", False)
    if when == "limit_reset":
        out.setdefault("repeat", "once")
    return out


class TriggerStore:
    """SQLite PERSIST automation store with atomic cross-connection firing."""

    def __init__(self, path):
        self._path = _db_path(path)
        with closing(sqlite3.connect(self._path, timeout=5, isolation_level=None)) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute("""CREATE TABLE IF NOT EXISTS fish_triggers64(
                    workspace TEXT NOT NULL,
                    bot_id TEXT NOT NULL,
                    trigger_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    name TEXT NOT NULL,
                    instructions TEXT NOT NULL,
                    enabled INTEGER NOT NULL,
                    spec_json TEXT NOT NULL,
                    webhook_token TEXT,
                    next_run_at TEXT,
                    skipped_runs INTEGER NOT NULL DEFAULT 0,
                    last_skipped_at TEXT,
                    failure_streak INTEGER NOT NULL DEFAULT 0,
                    latest_run_json TEXT,
                    reset_cursor_json TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY(workspace, bot_id, trigger_id)
                )""")
                db.execute("""CREATE INDEX IF NOT EXISTS fish_triggers64_due
                    ON fish_triggers64(enabled, kind, next_run_at)""")
                db.execute("""CREATE TABLE IF NOT EXISTS fish_trigger_fires64(
                    workspace TEXT NOT NULL,
                    bot_id TEXT NOT NULL,
                    trigger_id TEXT NOT NULL,
                    fire_key TEXT NOT NULL,
                    source TEXT NOT NULL,
                    status TEXT NOT NULL,
                    prompt TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    finished_at TEXT,
                    error TEXT,
                    PRIMARY KEY(workspace, bot_id, trigger_id, fire_key)
                )""")
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise

    def _connect(self):
        return sqlite3.connect(self._path, timeout=5, isolation_level=None)

    def _row_to_dict(self, row, *, include_address=False):
        (ws, bot, tid, kind, name, instr, en, spec_s, tok, next_at,
         skipped, last_skip, fail_streak, latest_s, _cursor_s, created, updated) = row
        spec = json.loads(spec_s)
        item = {
            "id": tid,
            "workspace": ws,
            "botId": bot,
            "kind": kind,
            "name": name,
            "instructions": instr,
            "enabled": bool(en),
            "overlap": spec.get("overlap", "skip"),
            "continuity": spec.get("continuity", False),
            "sameConversation": spec.get("same_conversation", False),
            "runOn": spec.get("run_on", "maus"),
            "runOnStartup": spec.get("run_on_startup", False),
            "timeoutMinutes": spec.get("timeout_minutes"),
            "schedule": spec.get("schedule"),
            "app": spec.get("app"),
            "event": spec.get("event"),
            "filter": spec.get("filter"),
            "engine": spec.get("engine"),
            "account": spec.get("account"),
            "repeat": spec.get("repeat"),
            "webhookEventTypes": spec.get("webhook_event_types"),
            "webhookPayloadFilter": spec.get("webhook_payload_filter"),
            "hasScript": bool(spec.get("script")),
            "nextRunAt": next_at,
            "skippedRuns": skipped,
            "lastSkippedAt": last_skip,
            "failureStreak": fail_streak,
            "latestRun": json.loads(latest_s) if latest_s else None,
            "createdAt": created,
            "updatedAt": updated,
        }
        if kind == "webhook" and include_address and tok:
            item["webhookAddress"] = f"hook://{ws}/{tid}/{tok}"
            item["webhookToken"] = tok
        return item

    def create(self, *, workspace, bot_id, spec, now=None):
        now_dt = _utc_now(now)
        norm = _normalize_spec(spec, is_create=True)
        tid = uuid.uuid4().hex
        next_at = None
        if norm["when"] == "schedule":
            next_dt = _validate_and_compute_next(
                norm["schedule"], after_utc=now_dt, created_utc=now_dt, is_create=True
            )
            next_at = _ts(next_dt) if next_dt is not None else None
        tok = secrets.token_urlsafe(24) if norm["when"] == "webhook" else None
        now_s = _ts(now_dt)
        spec_json = json.dumps(norm, sort_keys=True, ensure_ascii=False)
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute(
                    """INSERT INTO fish_triggers64 VALUES(?,?,?,?,?,?,?,?,?,?,0,NULL,0,NULL,NULL,?,?)""",
                    (workspace, bot_id, tid, norm["when"], norm["name"], norm["instructions"],
                     1, spec_json, tok, next_at, now_s, now_s),
                )
                row = db.execute(
                    "SELECT * FROM fish_triggers64 WHERE workspace=? AND bot_id=? AND trigger_id=?",
                    (workspace, bot_id, tid),
                ).fetchone()
                db.execute("COMMIT")
                notify_wake()
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return self._row_to_dict(row, include_address=bool(tok))

    def list_triggers(self, *, workspace, bot_id, trigger_id=None, search=None, include_address=False):
        with closing(self._connect()) as db:
            if trigger_id is not None:
                rows = db.execute(
                    "SELECT * FROM fish_triggers64 WHERE workspace=? AND bot_id=? AND trigger_id=?",
                    (workspace, bot_id, trigger_id),
                ).fetchall()
            else:
                rows = db.execute(
                    "SELECT * FROM fish_triggers64 WHERE workspace=? AND bot_id=? ORDER BY created_at, trigger_id",
                    (workspace, bot_id),
                ).fetchall()
        out = [self._row_to_dict(r, include_address=include_address) for r in rows]
        if search is not None:
            q = search.lower()
            out = [r for r in out if q in r["name"].lower() or q in r["instructions"].lower()]
        return out

    def pause(self, *, workspace, bot_id, trigger_id, now=None):
        now_s = _ts(_utc_now(now))
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                cur = db.execute(
                    """UPDATE fish_triggers64 SET enabled=0, next_run_at=NULL, updated_at=?
                    WHERE workspace=? AND bot_id=? AND trigger_id=?""",
                    (now_s, workspace, bot_id, trigger_id),
                )
                if cur.rowcount != 1:
                    raise ValueError("trigger not found")
                row = db.execute(
                    "SELECT * FROM fish_triggers64 WHERE workspace=? AND bot_id=? AND trigger_id=?",
                    (workspace, bot_id, trigger_id),
                ).fetchone()
                db.execute("COMMIT")
                notify_wake()
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return self._row_to_dict(row)

    def resume(self, *, workspace, bot_id, trigger_id, now=None):
        now_dt = _utc_now(now)
        now_s = _ts(now_dt)
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                row = db.execute(
                    "SELECT * FROM fish_triggers64 WHERE workspace=? AND bot_id=? AND trigger_id=?",
                    (workspace, bot_id, trigger_id),
                ).fetchone()
                if not row:
                    raise ValueError("trigger not found")
                kind = row[3]
                spec = json.loads(row[7])
                created_dt = _parse_iso_utc(row[15], "created_at")
                next_at = None
                enabled = 1
                if kind == "schedule":
                    next_dt = _validate_and_compute_next(
                        spec["schedule"], after_utc=now_dt, created_utc=created_dt, is_create=False
                    )
                    if next_dt is None:
                        enabled = 0
                    else:
                        next_at = _ts(next_dt)
                db.execute(
                    """UPDATE fish_triggers64 SET enabled=?, next_run_at=?, updated_at=?
                    WHERE workspace=? AND bot_id=? AND trigger_id=?""",
                    (enabled, next_at, now_s, workspace, bot_id, trigger_id),
                )
                updated = db.execute(
                    "SELECT * FROM fish_triggers64 WHERE workspace=? AND bot_id=? AND trigger_id=?",
                    (workspace, bot_id, trigger_id),
                ).fetchone()
                db.execute("COMMIT")
                notify_wake()
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return self._row_to_dict(updated)

    def update(self, *, workspace, bot_id, trigger_id, patch, now=None):
        now_dt = _utc_now(now)
        now_s = _ts(now_dt)
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                row = db.execute(
                    "SELECT * FROM fish_triggers64 WHERE workspace=? AND bot_id=? AND trigger_id=?",
                    (workspace, bot_id, trigger_id),
                ).fetchone()
                if not row:
                    raise ValueError("trigger not found")
                kind, enabled, spec = row[3], row[6], json.loads(row[7])
                created_dt = _parse_iso_utc(row[15], "created_at")
                name = patch.get("name", row[4])
                instr = patch.get("instructions", row[5])
                if patch.get("clear_timeout"):
                    spec.pop("timeout_minutes", None)
                if patch.get("clear_script"):
                    spec.pop("script", None)
                    spec.pop("script_args", None)
                for k in (
                    "overlap", "continuity", "same_conversation", "run_on", "run_on_startup",
                    "timeout_minutes", "script", "script_args", "filter",
                    "webhook_event_types", "webhook_payload_filter", "engine", "account",
                    "repeat", "schedule", "app", "event", "event_config",
                ):
                    if k in patch:
                        spec[k] = patch[k]
                spec["when"] = kind
                spec["name"] = name
                spec["instructions"] = instr
                norm = _normalize_spec(spec, is_create=False)
                next_at = row[9]
                if kind == "schedule":
                    if enabled:
                        next_dt = _validate_and_compute_next(
                            norm["schedule"], after_utc=now_dt, created_utc=created_dt, is_create=False
                        )
                        if next_dt is None:
                            enabled = 0
                            next_at = None
                        else:
                            next_at = _ts(next_dt)
                    else:
                        _validate_and_compute_next(
                            norm["schedule"], after_utc=now_dt, created_utc=created_dt, is_create=False
                        )
                        next_at = None
                db.execute(
                    """UPDATE fish_triggers64 SET name=?, instructions=?, enabled=?, spec_json=?,
                    next_run_at=?, updated_at=? WHERE workspace=? AND bot_id=? AND trigger_id=?""",
                    (name, instr, enabled, json.dumps(norm, sort_keys=True, ensure_ascii=False),
                     next_at, now_s, workspace, bot_id, trigger_id),
                )
                updated = db.execute(
                    "SELECT * FROM fish_triggers64 WHERE workspace=? AND bot_id=? AND trigger_id=?",
                    (workspace, bot_id, trigger_id),
                ).fetchone()
                db.execute("COMMIT")
                notify_wake()
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return self._row_to_dict(updated)

    def delete(self, *, workspace, bot_id, trigger_id):
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                cur = db.execute(
                    "DELETE FROM fish_triggers64 WHERE workspace=? AND bot_id=? AND trigger_id=?",
                    (workspace, bot_id, trigger_id),
                )
                db.execute(
                    "DELETE FROM fish_trigger_fires64 WHERE workspace=? AND bot_id=? AND trigger_id=?",
                    (workspace, bot_id, trigger_id),
                )
                db.execute("COMMIT")
                notify_wake()
                return cur.rowcount == 1
            except BaseException:
                db.execute("ROLLBACK")
                raise

    def run_now(self, *, workspace, bot_id, trigger_id, now=None, dispatch=None, script_runner=None):
        now_dt = _utc_now(now)
        fire_key = "manual:" + uuid.uuid4().hex
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                row = db.execute(
                    "SELECT * FROM fish_triggers64 WHERE workspace=? AND bot_id=? AND trigger_id=?",
                    (workspace, bot_id, trigger_id),
                ).fetchone()
                if not row:
                    raise ValueError("trigger not found")
                trig = self._row_to_dict(row)
                spec = json.loads(row[7])
                claimed = self._claim_fire_locked(
                    db, workspace, bot_id, trigger_id, fire_key, "manual",
                    row[5], _ts(now_dt), spec.get("overlap", "skip"),
                    spec.get("timeout_minutes"), now_dt, check_overlap=False,
                )
                db.execute("COMMIT")
                notify_wake()
            except BaseException:
                db.execute("ROLLBACK")
                raise
        if not claimed:
            return None
        return self._execute_claimed(trig, spec, fire_key, "manual", now_dt, dispatch, script_runner)

    def _claim_fire_locked(self, db, ws, bot, tid, fire_key, source, prompt, now_s,
                           overlap, timeout_min, now_dt, *, check_overlap=True):
        if check_overlap and overlap == "skip":
            running = db.execute(
                """SELECT started_at FROM fish_trigger_fires64
                WHERE workspace=? AND bot_id=? AND trigger_id=? AND status='running'
                ORDER BY started_at DESC LIMIT 1""",
                (ws, bot, tid),
            ).fetchone()
            if running is not None:
                started_dt = _parse_iso_utc(running[0], "started_at")
                timed_out = timeout_min is not None and (now_dt - started_dt) >= timedelta(minutes=timeout_min)
                if not timed_out:
                    db.execute(
                        """UPDATE fish_triggers64 SET skipped_runs=skipped_runs+1, last_skipped_at=?
                        WHERE workspace=? AND bot_id=? AND trigger_id=?""",
                        (now_s, ws, bot, tid),
                    )
                    return False
        cur = db.execute(
            """INSERT INTO fish_trigger_fires64 VALUES(?,?,?,?,?,'running',?,?,NULL,NULL)
            ON CONFLICT(workspace, bot_id, trigger_id, fire_key) DO NOTHING""",
            (ws, bot, tid, fire_key, source, prompt, now_s),
        )
        return cur.rowcount == 1

    def _execute_claimed(self, trig, spec, fire_key, source, now_dt, dispatch, script_runner):
        ws, bot, tid = trig["workspace"], trig["botId"], trig["id"]
        prompt = trig["instructions"]
        status, err_msg = "completed", None
        try:
            if spec.get("script") and script_runner is not None:
                res = script_runner(spec["script"], spec.get("script_args") or {}, trig)
                if res is None:
                    status = "noop"
                elif (
                    type(res) is dict
                    and set(res.keys()) == {"send"}
                    and type(res["send"]) is dict
                    and set(res["send"].keys()) == {"prompt"}
                    and type(res["send"]["prompt"]) is str
                    and res["send"]["prompt"].strip()
                ):
                    prompt = res["send"]["prompt"]
                else:
                    raise ValueError("invalid script result")
            if status != "noop" and dispatch is not None:
                dispatch(trig, prompt, fire_key)
        except Exception as exc:
            status = "failed"
            err_msg = str(exc) or type(exc).__name__

        fin_s = _ts(_utc_now(now_dt))
        latest = {
            "fireKey": fire_key,
            "source": source,
            "status": status,
            "at": fin_s,
            "error": err_msg,
        }
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute(
                    """UPDATE fish_trigger_fires64 SET status=?, prompt=?, finished_at=?, error=?
                    WHERE workspace=? AND bot_id=? AND trigger_id=? AND fire_key=?""",
                    (status, prompt, fin_s, err_msg, ws, bot, tid, fire_key),
                )
                fail_sql = "failure_streak + 1" if status == "failed" else "0"
                db.execute(
                    f"""UPDATE fish_triggers64 SET latest_run_json=?, failure_streak={fail_sql}, updated_at=?
                    WHERE workspace=? AND bot_id=? AND trigger_id=?""",
                    (json.dumps(latest, ensure_ascii=False), fin_s, ws, bot, tid),
                )
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return latest

    def poll(self, *, now=None, dispatch=None, script_runner=None):
        now_dt = _utc_now(now)
        now_s = _ts(now_dt)
        claims = []
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                rows = db.execute(
                    """SELECT * FROM fish_triggers64
                    WHERE enabled=1 AND kind='schedule' AND next_run_at IS NOT NULL AND next_run_at <= ?
                    ORDER BY next_run_at, trigger_id""",
                    (now_s,),
                ).fetchall()
                for row in rows:
                    ws, bot, tid = row[0], row[1], row[2]
                    spec = json.loads(row[7])
                    due_s = row[9]
                    due_dt = _parse_iso_utc(due_s, "next_run_at")
                    created_dt = _parse_iso_utc(row[15], "created_at")
                    next_dt = _validate_and_compute_next(
                        spec["schedule"], after_utc=now_dt, created_utc=created_dt, is_create=False
                    )
                    new_en = 0 if (spec["schedule"]["type"] == "once" or next_dt is None) else 1
                    new_next = None if new_en == 0 else _ts(next_dt)
                    db.execute(
                        """UPDATE fish_triggers64 SET enabled=?, next_run_at=?, updated_at=?
                        WHERE workspace=? AND bot_id=? AND trigger_id=?""",
                        (new_en, new_next, now_s, ws, bot, tid),
                    )
                    fire_key = "sched:" + _ts(due_dt)
                    if self._claim_fire_locked(
                        db, ws, bot, tid, fire_key, "schedule", row[5], now_s,
                        spec.get("overlap", "skip"), spec.get("timeout_minutes"), now_dt,
                    ):
                        claims.append((self._row_to_dict(row), spec, fire_key))
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return [
            self._execute_claimed(trig, spec, fk, "schedule", now_dt, dispatch, script_runner)
            for trig, spec, fk in claims
        ]

    def poll_limit_resets(self, quota_snapshot, *, now=None, dispatch=None, script_runner=None):
        if type(quota_snapshot) is not dict or type(quota_snapshot.get("accounts")) is not list:
            raise ValueError("invalid quota snapshot")
        now_dt = _utc_now(now)
        now_s = _ts(now_dt)
        claims = []
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                rows = db.execute(
                    "SELECT * FROM fish_triggers64 WHERE enabled=1 AND kind='limit_reset'"
                ).fetchall()
                for row in rows:
                    ws, bot, tid = row[0], row[1], row[2]
                    spec = json.loads(row[7])
                    eng, acct = spec["engine"], spec.get("account")
                    prev = json.loads(row[14]) if row[14] else None
                    matched = [
                        a for a in quota_snapshot["accounts"]
                        if type(a) is dict and a.get("status") == "ok"
                        and a.get("engine") == eng
                        and (acct is None or a.get("account") == acct)
                    ]
                    if not matched:
                        continue
                    # Use the first matching ok account deterministically
                    acc_row = matched[0]
                    windows = [w for w in (acc_row.get("windows") or []) if type(w) is dict]
                    exhausted = any((w.get("usedPercent") or 0) >= 100 for w in windows)
                    resets_list = sorted(w["resetsAt"] for w in windows if type(w.get("resetsAt")) is str)
                    cur_resets = resets_list[0] if resets_list else None
                    reset_marker = None
                    if prev is not None:
                        if prev.get("exhausted") and not exhausted:
                            reset_marker = f"cleared:{cur_resets or acc_row.get('checkedAt') or now_s}"
                        elif prev.get("resetsAt") and not exhausted:
                            prev_reset_dt = _parse_iso_utc(prev["resetsAt"], "resetsAt")
                            if cur_resets and cur_resets != prev["resetsAt"]:
                                cur_reset_dt = _parse_iso_utc(cur_resets, "resetsAt")
                                if cur_reset_dt > prev_reset_dt:
                                    reset_marker = f"advanced:{prev['resetsAt']}->{cur_resets}"
                            elif now_dt >= prev_reset_dt and not prev.get("firedFor"):
                                reset_marker = f"reached:{prev['resetsAt']}"
                    new_cursor = {
                        "exhausted": exhausted,
                        "resetsAt": cur_resets,
                        "firedFor": reset_marker or (prev.get("firedFor") if prev and cur_resets == prev.get("resetsAt") else None),
                    }
                    new_en = 0 if (reset_marker and spec.get("repeat", "once") == "once") else 1
                    db.execute(
                        """UPDATE fish_triggers64 SET enabled=?, reset_cursor_json=?, updated_at=?
                        WHERE workspace=? AND bot_id=? AND trigger_id=?""",
                        (new_en, json.dumps(new_cursor, sort_keys=True), now_s, ws, bot, tid),
                    )
                    if reset_marker:
                        fk = f"reset:{acc_row.get('account') or eng}:{reset_marker}"
                        if self._claim_fire_locked(
                            db, ws, bot, tid, fk, "limit_reset", row[5], now_s,
                            spec.get("overlap", "skip"), spec.get("timeout_minutes"), now_dt,
                        ):
                            claims.append((self._row_to_dict(row), spec, fk))
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return [
            self._execute_claimed(trig, spec, fk, "limit_reset", now_dt, dispatch, script_runner)
            for trig, spec, fk in claims
        ]

    def ingest_app_event(self, *, workspace, bot_id, app, event, payload, event_id,
                         now=None, dispatch=None, script_runner=None):
        _req_str(workspace, "workspace")
        _req_str(bot_id, "bot_id")
        _req_str(app, "app")
        _req_str(event, "event")
        _req_str(event_id, "event_id")
        if type(payload) is not dict:
            raise ValueError("payload")
        now_dt = _utc_now(now)
        now_s = _ts(now_dt)
        claims = []
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                rows = db.execute(
                    """SELECT * FROM fish_triggers64
                    WHERE workspace=? AND bot_id=? AND enabled=1 AND kind='app_event'""",
                    (workspace, bot_id),
                ).fetchall()
                for row in rows:
                    spec = json.loads(row[7])
                    if spec.get("app") != app or spec.get("event") != event:
                        continue
                    if not _match_app_filter(spec.get("filter") or {}, payload):
                        continue
                    fk = "app:" + event_id
                    if self._claim_fire_locked(
                        db, workspace, bot_id, row[2], fk, "app_event", row[5], now_s,
                        spec.get("overlap", "skip"), spec.get("timeout_minutes"), now_dt,
                    ):
                        claims.append((self._row_to_dict(row), spec, fk))
                db.execute("COMMIT")
                notify_wake()
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return [
            self._execute_claimed(trig, spec, fk, "app_event", now_dt, dispatch, script_runner)
            for trig, spec, fk in claims
        ]

    def ingest_webhook(self, *, workspace, webhook_token, event_type, payload, delivery_id,
                       now=None, dispatch=None, script_runner=None):
        _req_str(workspace, "workspace")
        _req_str(webhook_token, "webhook_token")
        _req_str(event_type, "event_type")
        _req_str(delivery_id, "delivery_id")
        if type(payload) is not dict:
            raise ValueError("payload")
        now_dt = _utc_now(now)
        now_s = _ts(now_dt)
        claims = []
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                rows = db.execute(
                    "SELECT * FROM fish_triggers64 WHERE workspace=? AND enabled=1 AND kind='webhook'",
                    (workspace,),
                ).fetchall()
                for row in rows:
                    tok = row[8] or ""
                    if not tok or not hmac.compare_digest(tok, webhook_token):
                        continue
                    spec = json.loads(row[7])
                    allowed_types = spec.get("webhook_event_types")
                    if allowed_types and event_type not in allowed_types:
                        continue
                    pfilter = spec.get("webhook_payload_filter") or {}
                    if any(str(payload.get(k, "")) != v for k, v in pfilter.items()):
                        continue
                    fk = "hook:" + delivery_id
                    if self._claim_fire_locked(
                        db, row[0], row[1], row[2], fk, "webhook", row[5], now_s,
                        spec.get("overlap", "skip"), spec.get("timeout_minutes"), now_dt,
                    ):
                        claims.append((self._row_to_dict(row), spec, fk))
                db.execute("COMMIT")
                notify_wake()
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return [
            self._execute_claimed(trig, spec, fk, "webhook", now_dt, dispatch, script_runner)
            for trig, spec, fk in claims
        ]


def _match_app_filter(flt, payload):
    if "from" in flt and flt["from"].lower() not in str(payload.get("from", "")).lower():
        return False
    if "subject_contains" in flt and flt["subject_contains"].lower() not in str(payload.get("subject", "")).lower():
        return False
    if "contains" in flt:
        hay = " ".join(str(payload.get(k, "")) for k in ("subject", "body", "text", "snippet"))
        if flt["contains"].lower() not in hay.lower():
            return False
    if "label" in flt:
        labels = payload.get("labels")
        if isinstance(labels, list):
            if flt["label"] not in labels:
                return False
        elif payload.get("label") != flt["label"]:
            return False
    return True
