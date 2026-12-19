"""Workspace Calendar, Data Sandbox, and Attachment Vault Tools (Step 78).

Pure Python standard library only. Zero UI (no tkinter), zero network,
and explicit SQLite PRAGMA journal_mode=PERSIST on every persistent database.

Provides:
- CalendarReader78 (`cal_read`)
- DataSandbox78 (`data_load`, `data_describe`, `data_sql`, `data_export`)
- AttachmentVault78 (`attach_file`, `file_receive`, `file_list`, `file_info`,
  `file_pack`, `file_unpack`, `file_delete`, `file_send`)
- Unified `TOOL_DEFINITIONS` and `call_tool(target, name, args)`
"""
from __future__ import annotations

import calendar as _calendar
from contextlib import closing, contextmanager
import csv
from datetime import date, datetime, time as dtime, timedelta, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
import stat
import struct
import threading
import time
import unicodedata
import wave
from xml.etree import ElementTree as ET
import zipfile

try:
    from zoneinfo import ZoneInfo

    TAIPEI = ZoneInfo("Asia/Taipei")
    TAIPEI.utcoffset(datetime(2026, 1, 1))
except Exception:  # pragma: no cover
    TAIPEI = timezone(timedelta(hours=8), "Asia/Taipei")


# ---------------------------------------------------------------------------
# Shared Errors & SQLite PERSIST Helpers
# ---------------------------------------------------------------------------

class CalError(Exception):
    """Calendar error carrying a stable machine-readable code."""

    code = "error"

    def __init__(self, msg, code=None):
        super().__init__(msg)
        if code:
            self.code = code


class PermissionDenied(CalError):
    code = "denied"


class DataError(Exception):
    """Data sandbox error."""


class SqlRejected(DataError):
    """Raised when SQL fails syntax or authorizer read-only/isolation checks."""


class FilesError(Exception):
    """Attachment vault error."""


def validate_db_path(path):
    """Validate that `path` is a safe file-backed SQLite database path."""
    if not isinstance(path, (str, os.PathLike)):
        raise ValueError("persistent SQLite database path required")
    raw = os.fspath(path)
    if type(raw) is not str or "\x00" in raw:
        raise ValueError("persistent SQLite database path required")
    stripped = raw.strip()
    low = stripped.lower()
    if not stripped or low == ":memory:" or low.startswith("file:"):
        raise ValueError("persistent SQLite database path required (no :memory: or URI)")
    p = Path(raw)
    if ".." in p.parts:
        raise ValueError("database path must not contain traversal")
    if _is_link_or_reparse(p):
        raise ValueError("database path must not be a symlink or junction")
    abs_p = p.absolute()
    if abs_p.exists() and abs_p.is_dir():
        raise ValueError("database path must not be a directory")
    return abs_p


def _connect_persist(path, *, timeout=30.0, check_same_thread=True):
    """Open a file-backed SQLite connection explicitly enforcing PRAGMA journal_mode=PERSIST."""
    validated = validate_db_path(path)
    validated.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(
        str(validated),
        timeout=timeout,
        isolation_level=None,
        check_same_thread=check_same_thread,
    )
    try:
        db.execute("PRAGMA busy_timeout=30000")
        row = db.execute("PRAGMA journal_mode=PERSIST").fetchone()
        mode = str(row[0]).lower() if row and row[0] is not None else ""
        if mode != "persist":
            raise RuntimeError(f"SQLite journal_mode must be PERSIST, got {mode!r}")
        return db
    except Exception:
        db.close()
        raise


def _req_str(value, field, *, max_len=128):
    if type(value) is not str or not value.strip() or "\x00" in value or len(value) > max_len:
        raise ValueError(f"invalid {field}")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(f"invalid {field}") from exc
    return value


def _is_link_or_reparse(p: Path) -> bool:
    """Detect symlinks and Windows junctions / reparse points."""
    try:
        if p.is_symlink():
            return True
    except OSError:
        return True
    if hasattr(p, "is_junction"):
        try:
            if p.is_junction():
                return True
        except OSError:
            return True
    try:
        st = os.lstat(p)
    except OSError:
        return False
    if stat.S_ISLNK(st.st_mode):
        return True
    attrs = getattr(st, "st_file_attributes", 0)
    if attrs & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0):
        return True
    return False


# ---------------------------------------------------------------------------
# 1. CalendarReader78 (cal_read)
# ---------------------------------------------------------------------------

TZ_NAME = "Asia/Taipei"
MAX_SPAN = timedelta(days=366)
MAX_EVENTS = 500
MAX_OCCURRENCES = 2000
READ_ACTIONS = ("list", "get", "busy", "day", "week", "free")
WRITE_ACTIONS = (
    "create", "update", "delete", "send", "invite",
    "cancel", "import", "save", "add", "edit", "remove", "patch", "put", "post",
)

_DATE_ONLY = re.compile(r"^(\d{4})-?(\d{2})-?(\d{2})$")
_ESC_MAP = {"n": "\n", "N": "\n", ",": ",", ";": ";", "\\": "\\"}
_DAYS = ["MO", "TU", "WE", "TH", "FR", "SA", "SU"]
_MAX_RRULE_STEPS = 400_000


def to_taipei(value, *, end=False):
    """Parse str/date/datetime into timezone-aware Asia/Taipei datetime."""
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, date):
        dt = datetime.combine(value, dtime())
        if end:
            try:
                dt += timedelta(days=1)
            except OverflowError:
                raise CalError("日期超出範圍", "bad_time") from None
    elif isinstance(value, str):
        s = value.strip()
        if not s:
            raise CalError("時間不能空白", "bad_time")
        mo = _DATE_ONLY.match(s)
        if mo:
            try:
                d = date(int(mo.group(1)), int(mo.group(2)), int(mo.group(3)))
            except ValueError:
                raise CalError(f"日期不正確：{s}", "bad_time") from None
            return to_taipei(d, end=end)
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(s)
        except ValueError:
            raise CalError(f"時間格式不正確：{value}", "bad_time") from None
    else:
        raise CalError(f"時間型別不支援：{type(value).__name__}", "bad_time")
    try:
        if dt.tzinfo is None:
            return dt.replace(tzinfo=TAIPEI)
        return dt.astimezone(TAIPEI)
    except (OverflowError, ValueError):
        raise CalError("時間超出範圍", "bad_time") from None


def check_range(start, end):
    """Validate half-open [start, end) range up to 366 days."""
    s, e = to_taipei(start), to_taipei(end, end=True)
    if e <= s:
        raise CalError("結束時間要晚於開始時間", "bad_range")
    if e - s > MAX_SPAN:
        raise CalError("區間最長 366 天", "range_too_long")
    return s, e


def iso_taipei(dt):
    return dt.astimezone(TAIPEI).isoformat(timespec="seconds")


def fake_events():
    """Offline synthetic fixture events for default CalendarReader78()."""
    return [
        {
            "id": "fake-1",
            "title": "吸貓時間",
            "start": "2026-12-14T20:00:00+08:00",
            "end": "2026-12-14T21:00:00+08:00",
            "location": "客廳",
            "notes": "",
            "attendees": [],
        },
        {
            "id": "fake-2",
            "title": "跨夜整理",
            "start": "2026-12-14T23:30:00+08:00",
            "end": "2026-12-15T00:30:00+08:00",
            "location": "",
            "notes": "跨午夜",
            "attendees": [],
        },
        {
            "id": "fake-3",
            "title": "全日：家庭日",
            "start": "2026-12-16",
            "end": "2026-12-17",
            "all_day": True,
            "location": "",
            "notes": "",
            "attendees": [],
        },
        {
            "id": "fake-4",
            "title": "UTC 輸入的早餐",
            "start": "2026-12-15T00:00:00Z",
            "end": "2026-12-15T01:00:00Z",
            "location": "",
            "notes": "台灣 08:00",
            "attendees": [],
        },
        {
            "id": "fake-5",
            "title": "每週一晨會",
            "start": "2026-12-07T09:00:00+08:00",
            "end": "2026-12-07T09:30:00+08:00",
            "location": "",
            "notes": "",
            "attendees": [],
            "rrule": "FREQ=WEEKLY;BYDAY=MO;COUNT=4",
        },
    ]


def _unescape_ics(v):
    return re.sub(r"\\(.)", lambda m: _ESC_MAP.get(m.group(1), m.group(0)), v)


def _unfold_ics(text):
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    return re.sub(r"\n[ \t]", "", text)


def _ics_dt(value, params):
    value = value.strip()
    if params.get("VALUE") == "DATE" or re.fullmatch(r"\d{8}", value):
        try:
            d = datetime.strptime(value[:8], "%Y%m%d").date()
        except ValueError:
            raise CalError(f"無法解析 ics 日期：{value}", "bad_ics") from None
        return datetime.combine(d, dtime(), tzinfo=TAIPEI), True
    m = re.fullmatch(r"(\d{8})T(\d{6})(Z?)", value)
    if not m:
        raise CalError(f"無法解析 ics 時間：{value}", "bad_ics")
    try:
        naive = datetime.strptime(m.group(1) + m.group(2), "%Y%m%d%H%M%S")
    except ValueError:
        raise CalError(f"無法解析 ics 時間：{value}", "bad_ics") from None
    if m.group(3):
        return naive.replace(tzinfo=timezone.utc).astimezone(TAIPEI), False
    tzid = params.get("TZID", "")
    if tzid:
        try:
            from zoneinfo import ZoneInfo as _Z
            return naive.replace(tzinfo=_Z(tzid)).astimezone(TAIPEI), False
        except Exception:
            if tzid in ("Asia/Taipei", "Taipei Standard Time", "China Standard Time"):
                return naive.replace(tzinfo=TAIPEI), False
            raise CalError(f"不認得的時區 {tzid}（為避免排錯時間，整筆跳過）", "bad_tz") from None
    return naive.replace(tzinfo=TAIPEI), False


def _ics_duration(v):
    m = re.fullmatch(r"P(?:(\d+)W)?(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?", v.strip())
    if not m or not any(m.groups()):
        raise CalError(f"無法解析 DURATION：{v}", "bad_ics")
    w, d, h, mi, s = (int(x or 0) for x in m.groups())
    try:
        return timedelta(weeks=w, days=d, hours=h, minutes=mi, seconds=s)
    except OverflowError:
        raise CalError(f"DURATION 太大：{v}", "bad_ics") from None


def _finish_ics(cur):
    if "_s" not in cur:
        raise CalError("缺 DTSTART", "bad_ics")
    start, all_day = _ics_dt(*cur["_s"])
    if "_e" in cur:
        end, _ = _ics_dt(*cur["_e"])
    elif "_d" in cur:
        try:
            end = start + _ics_duration(cur["_d"])
        except OverflowError:
            raise CalError("DURATION 太大", "bad_ics") from None
    else:
        end = start + (timedelta(days=1) if all_day else timedelta())
    if end < start:
        raise CalError("結束早於開始", "bad_ics")
    ev = {
        "id": cur.get("id") or f"ics-{start.strftime('%Y%m%d%H%M')}",
        "title": cur.get("title", ""),
        "start": iso_taipei(start),
        "end": iso_taipei(end),
        "all_day": all_day,
        "location": cur.get("location", ""),
        "notes": cur.get("notes", ""),
        "attendees": cur["attendees"],
    }
    tzid = cur["_s"][1].get("TZID", "")
    if tzid and tzid not in ("Asia/Taipei",) and not cur["_s"][0].endswith("Z"):
        ev["_tz"] = tzid
    if cur.get("status") == "CANCELLED":
        ev["cancelled"] = True
    if cur.get("rrule"):
        ev["rrule"] = cur["rrule"]
    ex = []
    for v, p in cur["exdates"]:
        try:
            dt, ad = _ics_dt(v, p)
        except CalError:
            continue
        ex.append(dt.strftime("%Y-%m-%d") if ad else iso_taipei(dt))
    if ex:
        ev["exdates"] = ex
    return ev


def parse_ics(text):
    """Parse iCalendar text into (events, skipped), isolating VALARM and bad events."""
    events, skipped, cur, alarm = [], [], None, 0
    for raw in _unfold_ics(text).split("\n"):
        line = raw.strip("\ufeff")
        tag = line.strip().upper()
        if tag == "BEGIN:VEVENT":
            cur, alarm = {"attendees": [], "exdates": []}, 0
        elif tag == "END:VEVENT" and cur is not None:
            try:
                events.append(_finish_ics(cur))
            except CalError as exc:
                skipped.append({"id": cur.get("id", ""), "reason": str(exc)})
            cur = None
        elif cur is not None and tag == "BEGIN:VALARM":
            alarm += 1
        elif cur is not None and tag == "END:VALARM":
            alarm = max(0, alarm - 1)
        elif cur is not None and not alarm and ":" in line:
            head, value = line.split(":", 1)
            parts = head.split(";")
            key = parts[0].strip().upper()
            params = {}
            for p in parts[1:]:
                if "=" in p:
                    k, v = p.split("=", 1)
                    params[k.strip().upper()] = v.strip().strip('"')
            if key == "UID":
                cur["id"] = value.strip()
            elif key == "SUMMARY":
                cur["title"] = _unescape_ics(value)
            elif key == "LOCATION":
                cur["location"] = _unescape_ics(value)
            elif key == "DESCRIPTION":
                cur["notes"] = _unescape_ics(value)
            elif key == "DTSTART":
                cur["_s"] = (value, params)
            elif key == "DTEND":
                cur["_e"] = (value, params)
            elif key == "DURATION":
                cur["_d"] = value
            elif key == "RRULE":
                cur["rrule"] = value
            elif key == "EXDATE":
                for v in value.split(","):
                    cur["exdates"].append((v, params))
            elif key == "ATTENDEE":
                cur["attendees"].append(value[7:] if value.lower().startswith("mailto:") else value)
            elif key == "STATUS":
                cur["status"] = value.strip().upper()
    return events, skipped


def _zone(name):
    if not name:
        return TAIPEI
    try:
        from zoneinfo import ZoneInfo as _Z
        return _Z(name)
    except Exception:
        if name in ("Asia/Taipei", "Taipei Standard Time", "China Standard Time"):
            return TAIPEI
        raise CalError(f"不認得的時區 {name}", "bad_tz") from None


def _nth_weekday(year, month, wd, n):
    days = [d for d in range(1, _calendar.monthrange(year, month)[1] + 1) if date(year, month, d).weekday() == wd]
    try:
        return days[n - 1] if n > 0 else days[n]
    except IndexError:
        return None


def _int_opt(opts, key, lo, hi, default=None):
    if key not in opts:
        return default
    try:
        v = int(opts[key])
    except ValueError:
        raise CalError(f"重複規則 {key} 不是數字", "bad_rrule") from None
    if not lo <= v <= hi:
        raise CalError(f"重複規則 {key} 超出範圍 {lo}–{hi}", "bad_rrule")
    return v


def _expand_event(ev, s, e):
    st, en = to_taipei(ev["start"]), to_taipei(ev["end"])
    span = en - st
    rule = ev.get("rrule")
    if not rule:
        return [(st, en)] if (en > s and st < e) or (en == st and s <= st < e) else []
    opts = {}
    for p in rule.split(";"):
        if "=" in p:
            k, v = p.split("=", 1)
            opts[k.strip().upper()] = v.strip().upper()
    freq = opts.get("FREQ", "")
    if freq not in ("DAILY", "WEEKLY", "MONTHLY", "YEARLY"):
        raise CalError(f"不支援的重複規則：{rule}", "bad_rrule")
    interval = _int_opt(opts, "INTERVAL", 1, 1000, 1)
    count = _int_opt(opts, "COUNT", 1, 100000)
    until_excl = None
    if "UNTIL" in opts:
        u = opts["UNTIL"]
        try:
            if re.fullmatch(r"\d{8}", u):
                until_excl = _ics_dt(u, {})[0] + timedelta(days=1)
            else:
                until_excl = _ics_dt(u, {})[0] + timedelta(seconds=1)
        except (CalError, OverflowError):
            raise CalError("重複規則 UNTIL 不正確", "bad_rrule") from None
    byday = [d for d in opts.get("BYDAY", "").split(",") if d]
    plain, ordinal = [], []
    for d in byday:
        m = re.fullmatch(r"([+-]?\d{1,2})?(MO|TU|WE|TH|FR|SA|SU)", d)
        if not m:
            raise CalError(f"重複規則 BYDAY 不正確：{d}", "bad_rrule")
        (ordinal if m.group(1) else plain).append((int(m.group(1)) if m.group(1) else 0, _DAYS.index(m.group(2))))
    if (freq == "WEEKLY" and ordinal) or (freq in ("DAILY", "YEARLY") and byday) or (freq == "MONTHLY" and plain):
        raise CalError(f"不支援的 BYDAY 組合：{rule}", "bad_rrule")
    zone = _zone(ev.get("_tz"))
    ls = st.astimezone(zone)
    ex_dt = {to_taipei(x) for x in ev.get("exdates", []) if len(x) > 10}
    ex_day = {x for x in ev.get("exdates", []) if len(x) == 10}
    out, n = [], 0
    try:
        for i in range(_MAX_RRULE_STEPS):
            if freq == "DAILY":
                cand = [ls + timedelta(days=i * interval)]
            elif freq == "WEEKLY":
                base = ls - timedelta(days=ls.weekday()) + timedelta(weeks=i * interval)
                wds = [w for _, w in plain] or [ls.weekday()]
                cand = sorted(c for c in (base + timedelta(days=w) for w in wds) if c >= ls)
            elif freq == "MONTHLY":
                mo = ls.month - 1 + i * interval
                y, m_ = ls.year + mo // 12, mo % 12 + 1
                if ordinal:
                    ds = [_nth_weekday(y, m_, w, k) for k, w in ordinal]
                    cand = sorted(ls.replace(year=y, month=m_, day=d) for d in ds if d)
                    cand = [c for c in cand if c >= ls]
                else:
                    try:
                        cand = [ls.replace(year=y, month=m_)]
                    except ValueError:
                        cand = []
            else:
                try:
                    cand = [ls.replace(year=ls.year + i * interval)]
                except ValueError:
                    cand = []
            for c in cand:
                if until_excl and c.astimezone(TAIPEI) >= until_excl:
                    return out
                if count is not None and n >= count:
                    return out
                n += 1
                c_tpe = c.astimezone(TAIPEI)
                if c_tpe in ex_dt or c_tpe.strftime("%Y-%m-%d") in ex_day:
                    continue
                if c_tpe >= e:
                    return out
                if c_tpe + span > s or (span == timedelta(0) and c_tpe >= s):
                    out.append((c_tpe, c_tpe + span))
                    if len(out) >= MAX_OCCURRENCES:
                        return out
    except (OverflowError, ValueError):
        return out
    return out


def _clean_event(ev):
    if not isinstance(ev, dict):
        raise CalError("事件要是物件", "bad_event")
    for k in ("id", "start", "end"):
        if ev.get(k) in (None, ""):
            raise CalError(f"事件缺 {k}", "bad_event")
    out = {k: (list(v) if isinstance(v, list) else v) for k, v in ev.items()}
    out["id"] = str(out["id"])
    to_taipei(out["start"])
    to_taipei(out["end"])
    return out


class CalendarReader78:
    """Read-only offline calendar reader enforcing Asia/Taipei (+08:00) output."""

    def __init__(self, source=None, *, enabled=True, scope=None, name="行事曆"):
        if type(enabled) is not bool:
            raise CalError("enabled 必須是布林值", "bad_args")
        if scope is not None:
            if scope not in ("read", "off"):
                raise CalError("scope 只能是 read 或 off", "bad_scope")
            enabled = enabled and (scope == "read")
        self.enabled = enabled
        self.scope = "read" if enabled else "off"
        self.name = name
        self.revoked = False
        self.skipped = []
        self.warnings = []
        self.truncated = False
        if source is None:
            self._events = fake_events()
        elif isinstance(source, str):
            self._events, self.skipped = parse_ics(source)
        elif isinstance(source, (list, tuple)):
            self._events = []
            for ev in source:
                try:
                    self._events.append(_clean_event(ev))
                except CalError as exc:
                    eid = str(ev.get("id", "")) if isinstance(ev, dict) else ""
                    self.skipped.append({"id": eid, "reason": str(exc)})
        else:
            raise CalError("source 要是 None、事件 list 或 .ics 文字", "bad_source")

    def revoke(self):
        self.revoked = True
        self.enabled = False
        self.scope = "off"

    def _guard(self):
        if self.revoked:
            raise PermissionDenied("這個行事曆已撤銷，不能查詢")
        if not self.enabled or self.scope != "read":
            raise PermissionDenied("這個行事曆目前是關閉的，不能查詢")

    @staticmethod
    def _public(ev):
        return {
            k: (list(v) if isinstance(v, list) else v)
            for k, v in ev.items()
            if k not in ("rrule", "exdates") and not k.startswith("_")
        }

    def _hits(self, s, e):
        rows, self.warnings = [], []
        for ev in self._events:
            if ev.get("cancelled"):
                continue
            try:
                spans = _expand_event(ev, s, e)
            except CalError as exc:
                self.warnings.append({"id": ev["id"], "reason": str(exc)})
                continue
            for a, b in spans:
                row = self._public(ev)
                row.update(start=iso_taipei(a), end=iso_taipei(b), all_day=bool(ev.get("all_day")))
                if ev.get("rrule"):
                    row["recurring"] = True
                rows.append(row)
        rows.sort(key=lambda r: (r["start"], r["id"]))
        return rows

    def list_events(self, start, end):
        self._guard()
        s, e = check_range(start, end)
        rows = self._hits(s, e)
        self.truncated = len(rows) > MAX_EVENTS
        return rows[:MAX_EVENTS]

    def get(self, event_id):
        self._guard()
        eid = str(event_id)
        for ev in self._events:
            if ev["id"] == eid and not ev.get("cancelled"):
                out = self._public(ev)
                out.update(
                    start=iso_taipei(to_taipei(ev["start"])),
                    end=iso_taipei(to_taipei(ev["end"])),
                    all_day=bool(ev.get("all_day")),
                )
                if ev.get("rrule"):
                    out["recurring"] = True
                return out
        raise CalError("找不到這個行程", "not_found")

    def busy(self, start, end):
        """Return merged non-all-day busy intervals clipped to [start, end) without titles."""
        self._guard()
        s, e = check_range(start, end)
        spans = sorted(
            (max(to_taipei(r["start"]), s), min(to_taipei(r["end"]), e))
            for r in self._hits(s, e)
            if not r["all_day"]
        )
        merged = []
        for a, b in spans:
            if merged and a <= merged[-1][1]:
                merged[-1][1] = max(merged[-1][1], b)
            else:
                merged.append([a, b])
        return [{"start": iso_taipei(a), "end": iso_taipei(b)} for a, b in merged if b > a]

    def day(self, d):
        self._guard()
        s = to_taipei(d).replace(hour=0, minute=0, second=0, microsecond=0)
        return self.list_events(s, s + timedelta(days=1))

    def week(self, d):
        self._guard()
        s = to_taipei(d).replace(hour=0, minute=0, second=0, microsecond=0)
        s -= timedelta(days=s.weekday())
        return self.list_events(s, s + timedelta(days=7))

    def free(self, start, end, minutes=30, day_start=9, day_end=18):
        self._guard()
        s, e = check_range(start, end)
        ints = all(isinstance(x, int) and not isinstance(x, bool) for x in (minutes, day_start, day_end))
        if not ints or not (1 <= minutes <= 1440) or not (0 <= day_start < day_end <= 24):
            raise CalError("minutes 或上下班時間不正確", "bad_args")
        busy_spans = [(to_taipei(b["start"]), to_taipei(b["end"])) for b in self.busy(s, e)]
        out = []
        d = s.replace(hour=0, minute=0, second=0, microsecond=0)
        while d < e:
            lo = max(d + timedelta(hours=day_start), s)
            hi = min(d + timedelta(hours=day_end), e)
            cur = lo
            for a, b in busy_spans:
                if b <= cur or a >= hi:
                    continue
                if a - cur >= timedelta(minutes=minutes):
                    out.append((cur, a))
                cur = max(cur, b)
            if hi - cur >= timedelta(minutes=minutes):
                out.append((cur, hi))
            d += timedelta(days=1)
        return [{"start": iso_taipei(a), "end": iso_taipei(b)} for a, b in out]

    def run(self, action, args=None):
        if not isinstance(action, str):
            raise CalError("action 要是字串", "bad_action")
        act = action.strip().lower()
        if act in WRITE_ACTIONS:
            raise PermissionDenied(f"本模組唯讀，不能 {act}")
        self._guard()
        if args is not None and not isinstance(args, dict):
            raise CalError("args 要是物件", "bad_args")
        args = dict(args or {})
        if act not in READ_ACTIONS:
            raise CalError(f"沒有這個動作：{action}", "bad_action")
        try:
            if act == "list":
                return self.list_events(args.get("start"), args.get("end"))
            if act == "get":
                return self.get(args.get("id", ""))
            if act == "busy":
                return self.busy(args.get("start"), args.get("end"))
            if act == "day":
                return self.day(args.get("date"))
            if act == "week":
                return self.week(args.get("date"))
            return self.free(
                args.get("start"),
                args.get("end"),
                args.get("minutes", 30),
                args.get("day_start", 9),
                args.get("day_end", 18),
            )
        except CalError:
            raise
        except (OverflowError, ValueError, TypeError, KeyError, AttributeError):
            raise CalError("參數不正確或超出範圍", "bad_args") from None

    def call_tool(self, args):
        """Execute `cal_read` safely, always returning an outcome dictionary."""
        return _call_cal_tool(self, "cal_read", args)


def _call_cal_tool(reader, name, args):
    try:
        if name != "cal_read":
            return {"ok": False, "code": "bad_tool", "error": f"沒有這個工具：{name}"}
        if not isinstance(reader, CalendarReader78):
            return {"ok": False, "code": "bad_tool", "error": "reader 必須是 CalendarReader78"}
        if not isinstance(args, dict):
            return {"ok": False, "code": "bad_args", "error": "args 要是物件"}
        inner = args.get("args")
        if inner is None:
            inner = {}
        elif not isinstance(inner, dict):
            raise CalError("args 要是物件", "bad_args")
        action = args.get("action", "")
        data = reader.run(action, inner)
        out = {"ok": True, "tz": TZ_NAME, "data": data}
        act = action.strip().lower() if isinstance(action, str) else ""
        if getattr(reader, "truncated", False) and act == "list":
            out["truncated"] = True
        if getattr(reader, "warnings", None) and act in ("list", "busy", "day", "week", "free"):
            out["warnings"] = list(reader.warnings)
        return out
    except CalError as exc:
        return {"ok": False, "code": exc.code, "error": str(exc)}
    except Exception:
        return {"ok": False, "code": "internal", "error": "查詢失敗（內部錯誤）"}


# ---------------------------------------------------------------------------
# 2. DataSandbox78 (data_load, data_describe, data_sql, data_export)
# ---------------------------------------------------------------------------

MAX_DATA_FILE_BYTES = 200 * 1024 * 1024
MAX_DATA_ROWS = 1_000_000
MAX_DATA_COLUMNS = 500
DEFAULT_SQL_LIMIT = 200
MAX_SQL_LIMIT = 10_000
QUERY_MS = 5000
SAMPLE_ROWS = 5
DISTINCT_CAP = 10_000
MAX_SAVED_RESULTS = 50
DATA_ENCODINGS = ("utf-8-sig", "utf-8", "cp950", "big5hkscs", "gb18030", "latin-1")

_INT_NUM_RE = re.compile(r"^[+-]?\d{1,18}$")
_THOUSANDS_INT_RE = re.compile(r"^[+-]?\d{1,3}(?:,\d{3})+$")
_THOUSANDS_FLOAT_RE = re.compile(r"^[+-]?\d{1,3}(?:,\d{3})+(?:\.\d*)?$")
_FLOAT_NUM_RE = re.compile(r"^[+-]?(?:\d+\.\d*|\.\d+|\d+[eE][+-]?\d+|\d+\.\d*[eE][+-]?\d+|\.\d+[eE][+-]?\d+)$")


def clean_ident(text, fallback="t"):
    """Sanitize a table or column name into a safe SQLite identifier."""
    s = re.sub(r"[^0-9A-Za-z_\u3400-\u9fff]+", "_", str(text or "").strip()).strip("_")[:63]
    if not s:
        s = fallback
    if s[0].isdigit():
        s = "_" + s
    return s[:63]


def unique_idents(names):
    out, seen = [], set()
    for i, n in enumerate(names):
        base = clean_ident(n, f"col{i + 1}")
        name, k = base, 2
        while name.lower() in seen:
            name = f"{base[:58]}_{k}"
            k += 1
        seen.add(name.lower())
        out.append(name)
    return out


def quote_ident(ident):
    return '"' + str(ident).replace('"', '""') + '"'


def _strip_thousands(v):
    if not isinstance(v, str):
        return v
    s = v.strip()
    if _THOUSANDS_INT_RE.match(s) or _THOUSANDS_FLOAT_RE.match(s):
        return s.replace(",", "")
    return s


def _is_leading_zero_code(s):
    unsigned = s.lstrip("+-")
    return len(unsigned) > 1 and unsigned.startswith("0") and "." not in unsigned and "e" not in unsigned.lower()


class TypeTracker:
    """Infer narrowest SQLite type per column: empty -> INTEGER -> REAL -> TEXT."""

    def __init__(self, columns):
        self.kinds = {c: "empty" for c in columns}

    def see(self, col, value):
        k = self.kinds[col]
        if k == "text" or value is None:
            return
        if isinstance(value, bool):
            self.kinds[col] = "text" if k not in ("empty", "integer") else "integer"
            return
        if isinstance(value, (list, dict)):
            v = "text"
        elif isinstance(value, int):
            v = "integer"
        elif isinstance(value, float):
            v = "real"
        else:
            raw = str(value).strip()
            if raw == "":
                return
            s = _strip_thousands(raw)
            if _is_leading_zero_code(s):
                v = "text"
            elif _INT_NUM_RE.match(s):
                v = "integer"
            elif _FLOAT_NUM_RE.match(s):
                v = "real"
            else:
                v = "text"
        order = {"empty": 0, "integer": 1, "real": 2, "text": 3}
        if order[v] > order[k]:
            self.kinds[col] = v

    def sql_type(self, col):
        return {"integer": "INTEGER", "real": "REAL"}.get(self.kinds[col], "TEXT")


def _convert_cell(value, kind):
    if value is None:
        return None
    if isinstance(value, str):
        s = value.strip()
        if s == "":
            return None
        if kind == "INTEGER":
            return int(_strip_thousands(s))
        if kind == "REAL":
            return float(_strip_thousands(s))
        return value
    if isinstance(value, bool):
        return int(value) if kind == "INTEGER" else str(value).lower()
    if kind == "TEXT" and not isinstance(value, str):
        return json.dumps(value, ensure_ascii=False) if isinstance(value, (list, dict)) else str(value)
    return value


def _read_text_auto(path: Path):
    raw = path.read_bytes()
    for enc in DATA_ENCODINGS:
        try:
            return raw.decode(enc), enc
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", "replace"), "utf-8"


def read_delimited_file(path: Path, delimiter=None):
    text, enc = _read_text_auto(path)
    if delimiter is None:
        sample = text[:65536]
        try:
            delimiter = csv.Sniffer().sniff(sample, delimiters=",\t;|").delimiter
        except csv.Error:
            delimiter = "\t" if str(path).lower().endswith(".tsv") else ","
    reader = csv.reader(io.StringIO(text, newline=""), delimiter=delimiter)
    try:
        header = next(reader)
    except StopIteration:
        raise DataError("檔案是空的") from None
    rows = []
    for row in reader:
        if not any(c.strip() for c in row):
            continue
        rows.append(row)
        if len(rows) > MAX_DATA_ROWS:
            raise DataError(f"超過 {MAX_DATA_ROWS} 列")
    width = max([len(header)] + [len(r) for r in rows])
    header = header + [f"col{i + 1}" for i in range(len(header), width)]
    return header, [r + [""] * (width - len(r)) for r in rows], {"encoding": enc, "delimiter": delimiter}


def read_json_file(path: Path):
    text, enc = _read_text_auto(path)
    s = text.strip()
    if not s:
        raise DataError("JSON 檔案是空的")
    try:
        data = json.loads(s)
    except ValueError:
        data = []
        for i, line in enumerate(s.splitlines(), 1):
            if line.strip():
                try:
                    data.append(json.loads(line))
                except ValueError:
                    raise DataError(f"第 {i} 行不是合法 JSON") from None
    if isinstance(data, dict):
        lists = [v for v in data.values() if isinstance(v, list)]
        data = lists[0] if len(lists) == 1 else [data]
    if not isinstance(data, list) or not all(isinstance(r, dict) for r in data):
        raise DataError("JSON 要是物件陣列，或每行一個 JSON 物件")
    if len(data) > MAX_DATA_ROWS:
        raise DataError(f"超過 {MAX_DATA_ROWS} 列")
    header = []
    for r in data:
        for k in r:
            if k not in header:
                header.append(k)
    return header, [[r.get(k) for k in header] for r in data], {"encoding": enc}


def read_sqlite_ro(path: Path):
    """Open an external SQLite file strictly read-only (?mode=ro) and extract user tables."""
    resolved = path.resolve(strict=True)
    uri = resolved.as_uri() + "?mode=ro"
    src = sqlite3.connect(uri, uri=True)
    try:
        out = {}
        tables = [
            r[0]
            for r in src.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
            ).fetchall()
        ]
        for name in tables:
            cur = src.execute(f"SELECT * FROM {quote_ident(name)} LIMIT {MAX_DATA_ROWS + 1}")
            cols = [d[0] for d in (cur.description or ())]
            rows = cur.fetchall()
            if len(rows) > MAX_DATA_ROWS:
                raise DataError(f"{name} 超過 {MAX_DATA_ROWS} 列")
            out[name] = (cols, [list(r) for r in rows])
        return out
    finally:
        src.close()


_SQL_COMMENT = r"^\s*(?:(?:--[^\n]*\n\s*)|(?:/\*(?:(?!\*/)[\s\S])*\*/)\s*)*"
_ALLOWED_SQL_START = re.compile(
    _SQL_COMMENT + r"(select|with|explain\s+query\s+plan\s+(?:select|with))\b",
    re.I,
)
_ALLOWED_STRUCT_PRAGMAS = {"table_info", "table_xinfo", "index_list", "index_info"}
_ALLOWED_PRAGMA_VTABS = {f"pragma_{p}" for p in _ALLOWED_STRUCT_PRAGMAS}
_READ_SQL_ACTIONS = {
    sqlite3.SQLITE_SELECT,
    sqlite3.SQLITE_READ,
    sqlite3.SQLITE_FUNCTION,
    sqlite3.SQLITE_RECURSIVE,
}


def _strip_sql_strings_and_comments(sql):
    return re.sub(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|--[^\n]*|/\*[\s\S]*?\*/", "", sql)


def validate_select(sql):
    """Gate 1: ensure a single SELECT / WITH / EXPLAIN QUERY PLAN statement."""
    s = str(sql or "").strip()
    if not s:
        raise SqlRejected("SQL 是空的")
    if len(s) > 20_000:
        raise SqlRejected("SQL 太長")
    if not _ALLOWED_SQL_START.match(s):
        raise SqlRejected("只允許單條 SELECT / WITH / EXPLAIN QUERY PLAN 查詢")
    if not sqlite3.complete_statement(s if s.endswith(";") else s + ";"):
        raise SqlRejected("SQL 語法不完整")
    body = s.rstrip().rstrip(";")
    if ";" in _strip_sql_strings_and_comments(body):
        raise SqlRejected("禁止多語句分號，一次只能執行一條查詢")
    return body


@contextmanager
def _sql_time_limit(conn, ms):
    deadline = time.perf_counter() + ms / 1000.0
    conn.set_progress_handler(lambda: 1 if time.perf_counter() >= deadline else 0, 1000)
    try:
        yield
    finally:
        conn.set_progress_handler(None, 1000)


def _csv_safe(v):
    """Prefix leading single quote on strings vulnerable to spreadsheet formula injection."""
    if not isinstance(v, str):
        return v
    for ch in unicodedata.normalize("NFKC", v):
        if ch in "=+-@\t\r\n" or ch == "−":
            return "'" + v
        if not ch.isspace() and unicodedata.category(ch) not in ("Cc", "Cf"):
            break
    return v


class DataSandbox78:
    """Workspace-isolated SQLite PERSIST data analysis sandbox."""

    def __init__(self, db_path, *, query_ms=QUERY_MS, clock=time.perf_counter):
        self.db_path = validate_db_path(db_path)
        self.query_ms = int(query_ms)
        self.clock = clock
        self.lock = threading.RLock()
        self.db = _connect_persist(self.db_path, check_same_thread=False)
        self._init_schema()

    def _init_schema(self):
        with self.lock:
            self.db.executescript(
                """
                CREATE TABLE IF NOT EXISTS _ws78_tables (
                    workspace TEXT NOT NULL,
                    table_name TEXT NOT NULL,
                    phys_name TEXT NOT NULL UNIQUE,
                    columns_json TEXT NOT NULL,
                    row_count INTEGER NOT NULL,
                    created_at REAL NOT NULL,
                    PRIMARY KEY (workspace, table_name)
                );
                CREATE TABLE IF NOT EXISTS _ws78_results (
                    workspace TEXT NOT NULL,
                    result_id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    sql_text TEXT NOT NULL,
                    columns_json TEXT NOT NULL,
                    rows_json TEXT NOT NULL,
                    truncated INTEGER NOT NULL,
                    ms INTEGER NOT NULL,
                    created_at REAL NOT NULL,
                    PRIMARY KEY (workspace, result_id)
                );
                CREATE TABLE IF NOT EXISTS _ws78_result_seq (
                    workspace TEXT PRIMARY KEY,
                    last_seq INTEGER NOT NULL
                );
                """
            )

    def close(self):
        with self.lock:
            try:
                self.db.close()
            except Exception:
                pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    @staticmethod
    def _ws_hash(workspace):
        return hashlib.sha256(workspace.encode("utf-8")).hexdigest()[:12]

    def _ws_tables(self, ws):
        rows = self.db.execute(
            "SELECT table_name, phys_name, columns_json, row_count FROM _ws78_tables "
            "WHERE workspace=? ORDER BY table_name",
            (ws,),
        ).fetchall()
        return [
            {
                "table": r[0],
                "phys_name": r[1],
                "columns": json.loads(r[2]),
                "rows": r[3],
            }
            for r in rows
        ]

    def tables(self, workspace):
        ws = _req_str(workspace, "workspace")
        with self.lock:
            return [t["table"] for t in self._ws_tables(ws)]

    def _resolve_table(self, ws, name):
        target = str(name or "").strip().lower()
        for t in self._ws_tables(ws):
            if t["table"].lower() == target:
                return t
        raise DataError(f"工作區 {ws} 沒有這個表：{name}")

    def _write_table(self, ws, name, header, rows, replace=True):
        cols = unique_idents(header)
        if len(cols) > MAX_DATA_COLUMNS:
            raise DataError(f"欄位超過 {MAX_DATA_COLUMNS} 個")
        tracker = TypeTracker(cols)
        for r in rows:
            for c, v in zip(cols, r):
                tracker.see(c, v)
        types = [tracker.sql_type(c) for c in cols]
        tname = clean_ident(name)
        phys = f"__ws_{self._ws_hash(ws)}_{tname}"
        with self.lock:
            existing = next((t for t in self._ws_tables(ws) if t["table"].lower() == tname.lower()), None)
            if existing is not None and not replace:
                raise DataError(f"已經有表叫 {tname}")
            self.db.execute("BEGIN IMMEDIATE")
            try:
                if existing is not None:
                    self.db.execute(f"DROP TABLE IF EXISTS {quote_ident(existing['phys_name'])}")
                    self.db.execute(
                        "DELETE FROM _ws78_tables WHERE workspace=? AND table_name=?",
                        (ws, existing["table"]),
                    )
                col_defs = ", ".join(f"{quote_ident(c)} {t}" for c, t in zip(cols, types))
                self.db.execute(f"CREATE TABLE {quote_ident(phys)} ({col_defs})")
                if rows:
                    placeholders = ",".join("?" * len(cols))
                    self.db.executemany(
                        f"INSERT INTO {quote_ident(phys)} VALUES ({placeholders})",
                        ([_convert_cell(v, t) for v, t in zip(r, types)] for r in rows),
                    )
                col_map = dict(zip(cols, types))
                self.db.execute(
                    "INSERT INTO _ws78_tables(workspace, table_name, phys_name, columns_json, row_count, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (ws, tname, phys, json.dumps(col_map, ensure_ascii=False), len(rows), time.time()),
                )
                self.db.execute("COMMIT")
            except BaseException:
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                raise
        return {"workspace": ws, "table": tname, "rows": len(rows), "columns": col_map}

    def load(self, workspace, path, *, name=None, kind="auto", replace=True):
        ws = _req_str(workspace, "workspace")
        if not isinstance(path, (str, os.PathLike)):
            raise DataError("path 無效")
        p = Path(path)
        if _is_link_or_reparse(p):
            raise DataError(f"拒絕讀取符號連結或捷徑：{p.name}")
        if not p.is_file():
            raise DataError(f"找不到檔案：{p.name}")
        if p.stat().st_size > MAX_DATA_FILE_BYTES:
            raise DataError("檔案超過 200MB")
        ext = p.suffix.lower()
        resolved_kind = (
            kind
            if kind != "auto"
            else {
                ".csv": "csv",
                ".tsv": "tsv",
                ".txt": "csv",
                ".json": "json",
                ".jsonl": "json",
                ".ndjson": "json",
                ".sqlite": "sqlite",
                ".sqlite3": "sqlite",
                ".db": "sqlite",
            }.get(ext)
        )
        if resolved_kind is None:
            raise DataError(f"看不出檔案格式（{ext or '無副檔名'}），請指定 csv / tsv / json / sqlite")
        base = name or p.stem
        if resolved_kind == "sqlite":
            loaded = [
                self._write_table(ws, clean_ident(t), cols, rows, replace=replace)
                for t, (cols, rows) in read_sqlite_ro(p).items()
            ]
            return {"workspace": ws, "kind": "sqlite", "tables": loaded}
        if resolved_kind in ("csv", "tsv"):
            header, rows, meta = read_delimited_file(p, "\t" if resolved_kind == "tsv" else None)
        elif resolved_kind == "json":
            header, rows, meta = read_json_file(p)
        else:
            raise DataError(f"不支援的格式：{resolved_kind}")
        info = self._write_table(ws, base, header, rows, replace=replace)
        info.update(meta, kind=resolved_kind)
        return info

    def schema_text(self, workspace, max_tables=20):
        ws = _req_str(workspace, "workspace")
        lines = []
        with self.lock:
            for t in self._ws_tables(ws)[:max_tables]:
                cols = ", ".join(f"{quote_ident(c)} {typ}" for c, typ in t["columns"].items())
                lines.append(f"CREATE TABLE {quote_ident(t['table'])} ({cols}); -- {t['rows']} 列")
        return "\n".join(lines)

    def describe(self, workspace, table=None):
        ws = _req_str(workspace, "workspace")
        with self.lock:
            if table is None:
                return {
                    "workspace": ws,
                    "tables": self.tables(ws),
                    "schema": self.schema_text(ws),
                    "untrusted_data": True,
                }
            meta = self._resolve_table(ws, table)
            tname = meta["table"]
            phys = meta["phys_name"]
            total = self.db.execute(f"SELECT COUNT(*) FROM {quote_ident(phys)}").fetchone()[0]
            stats = []
            for c, typ in meta["columns"].items():
                qc, qp = quote_ident(c), quote_ident(phys)
                nulls, mn, mx, distinct = self.db.execute(
                    f"SELECT SUM({qc} IS NULL), MIN({qc}), MAX({qc}), "
                    f"(SELECT COUNT(*) FROM (SELECT DISTINCT {qc} FROM {qp} LIMIT {DISTINCT_CAP})) "
                    f"FROM {qp}"
                ).fetchone()
                entry = {
                    "column": c,
                    "type": typ,
                    "nulls": nulls or 0,
                    "distinct": distinct,
                    "distinct_capped": distinct >= DISTINCT_CAP,
                    "min": mn,
                    "max": mx,
                }
                if typ in ("INTEGER", "REAL"):
                    entry["avg"] = self.db.execute(f"SELECT AVG({qc}) FROM {qp}").fetchone()[0]
                else:
                    entry["top"] = self.db.execute(
                        f"SELECT {qc}, COUNT(*) n FROM {qp} WHERE {qc} IS NOT NULL "
                        f"GROUP BY 1 ORDER BY n DESC LIMIT 3"
                    ).fetchall()
                stats.append(entry)
            sample = [
                list(r)
                for r in self.db.execute(f"SELECT * FROM {quote_ident(phys)} LIMIT {SAMPLE_ROWS}").fetchall()
            ]
        return {
            "workspace": ws,
            "table": tname,
            "rows": total,
            "columns": stats,
            "sample": sample,
            "untrusted_data": True,
        }

    def sql(self, workspace, sql, *, limit=DEFAULT_SQL_LIMIT, save=True):
        ws = _req_str(workspace, "workspace")
        body = validate_select(sql)
        if type(limit) is bool or not isinstance(limit, int):
            limit = int(limit)
        limit = max(1, min(limit, MAX_SQL_LIMIT))
        t0 = self.clock()
        with self.lock:
            ws_tables = self._ws_tables(ws)
            allowed_phys = {t["phys_name"] for t in ws_tables}
            allowed_logical = {t["table"] for t in ws_tables}
            allowed_logical_lower = {t["table"].lower() for t in ws_tables}
            created_views = []

            def _authorizer(action, arg1, arg2, dbname, source):
                if action == sqlite3.SQLITE_SELECT or action == sqlite3.SQLITE_RECURSIVE:
                    return sqlite3.SQLITE_OK
                if action == sqlite3.SQLITE_FUNCTION:
                    if (arg2 or "").lower() == "load_extension":
                        return sqlite3.SQLITE_DENY
                    return sqlite3.SQLITE_OK
                if action == sqlite3.SQLITE_READ:
                    if dbname is None:
                        return sqlite3.SQLITE_OK
                    if dbname == "main" and arg1 in allowed_phys:
                        return sqlite3.SQLITE_OK
                    if dbname == "temp" and arg1 in allowed_logical:
                        return sqlite3.SQLITE_OK
                    if dbname == "main" and (arg1 or "").lower() in _ALLOWED_PRAGMA_VTABS:
                        return sqlite3.SQLITE_OK
                    return sqlite3.SQLITE_DENY
                if action == sqlite3.SQLITE_PRAGMA:
                    if (arg1 or "").lower() in _ALLOWED_STRUCT_PRAGMAS and (arg2 or "").lower() in allowed_logical_lower:
                        return sqlite3.SQLITE_OK
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_DENY

            try:
                for t in ws_tables:
                    vname = t["table"]
                    self.db.execute(f"DROP VIEW IF EXISTS temp.{quote_ident(vname)}")
                    self.db.execute(
                        f"CREATE TEMP VIEW {quote_ident(vname)} AS SELECT * FROM main.{quote_ident(t['phys_name'])}"
                    )
                    created_views.append(vname)
                self.db.set_authorizer(_authorizer)
                try:
                    with _sql_time_limit(self.db, self.query_ms):
                        cur = self.db.execute(body)
                        cols = [d[0] for d in (cur.description or ())]
                        rows = [list(r) for r in cur.fetchmany(limit + 1)]
                except sqlite3.DatabaseError as exc:
                    msg = str(exc)
                    if "interrupted" in msg:
                        raise DataError(f"查詢超過 {self.query_ms / 1000:.1f} 秒，已中斷") from None
                    if "not authorized" in msg or "prohibited" in msg:
                        raise SqlRejected("查詢被安全守門拒絕（唯讀或跨區隔離限制）") from None
                    if "incomplete input" in msg:
                        raise SqlRejected("SQL 語法不完整") from None
                    raise DataError(f"SQL 錯誤：{msg}") from None
                finally:
                    self.db.set_authorizer(None)
            finally:
                for vname in created_views:
                    try:
                        self.db.execute(f"DROP VIEW IF EXISTS temp.{quote_ident(vname)}")
                    except sqlite3.Error:
                        pass

            truncated = len(rows) > limit
            kept_rows = rows[:limit]
            ms = int((self.clock() - t0) * 1000)
            rid = None
            if save:
                self.db.execute("BEGIN IMMEDIATE")
                try:
                    row = self.db.execute(
                        "SELECT last_seq FROM _ws78_result_seq WHERE workspace=?",
                        (ws,),
                    ).fetchone()
                    seq = (row[0] + 1) if row else 1
                    rid = f"q_{seq}"
                    self.db.execute(
                        "INSERT INTO _ws78_result_seq(workspace, last_seq) VALUES (?, ?) "
                        "ON CONFLICT(workspace) DO UPDATE SET last_seq=excluded.last_seq",
                        (ws, seq),
                    )
                    self.db.execute(
                        "INSERT INTO _ws78_results(workspace, result_id, seq, sql_text, columns_json, rows_json, truncated, ms, created_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            ws,
                            rid,
                            seq,
                            body,
                            json.dumps(cols, ensure_ascii=False),
                            json.dumps(kept_rows, ensure_ascii=False),
                            int(truncated),
                            ms,
                            time.time(),
                        ),
                    )
                    self.db.execute(
                        "DELETE FROM _ws78_results WHERE workspace=? AND seq <= ?",
                        (ws, seq - MAX_SAVED_RESULTS),
                    )
                    self.db.execute("COMMIT")
                except BaseException:
                    if self.db.in_transaction:
                        self.db.execute("ROLLBACK")
                    raise
            return {
                "workspace": ws,
                "id": rid,
                "sql": body,
                "columns": cols,
                "rows": kept_rows,
                "truncated": truncated,
                "ms": ms,
            }

    def result(self, workspace, rid=None):
        ws = _req_str(workspace, "workspace")
        with self.lock:
            if rid is None:
                row = self.db.execute(
                    "SELECT result_id, sql_text, columns_json, rows_json, truncated, ms "
                    "FROM _ws78_results WHERE workspace=? ORDER BY seq DESC LIMIT 1",
                    (ws,),
                ).fetchone()
            else:
                row = self.db.execute(
                    "SELECT result_id, sql_text, columns_json, rows_json, truncated, ms "
                    "FROM _ws78_results WHERE workspace=? AND result_id=?",
                    (ws, str(rid)),
                ).fetchone()
        if not row:
            raise DataError(f"沒有這個查詢結果：{rid or 'latest'}")
        return {
            "workspace": ws,
            "id": row[0],
            "sql": row[1],
            "columns": json.loads(row[2]),
            "rows": json.loads(row[3]),
            "truncated": bool(row[4]),
            "ms": row[5],
        }

    def export(self, workspace, target, path, *, fmt=None):
        ws = _req_str(workspace, "workspace")
        if not isinstance(path, (str, os.PathLike)):
            raise DataError("匯出路徑無效")
        raw_p = os.fspath(path)
        if "\x00" in raw_p:
            raise DataError("匯出路徑無效")
        p = Path(raw_p)
        if _is_link_or_reparse(p) or (p.exists() and p.is_dir()):
            raise DataError("匯出路徑不能是符號連結或資料夾")
        fmt_val = (fmt or p.suffix.lstrip(".") or "csv").lower()
        if re.match(r"^q_\d+$", str(target)):
            res = self.result(ws, target)
            cols, rows = res["columns"], res["rows"]
        else:
            with self.lock:
                meta = self._resolve_table(ws, target)
                cur = self.db.execute(f"SELECT * FROM {quote_ident(meta['phys_name'])}")
                cols = [d[0] for d in (cur.description or ())]
                rows = [list(r) for r in cur.fetchall()]
        p.parent.mkdir(parents=True, exist_ok=True)
        if fmt_val == "csv":
            with p.open("w", encoding="utf-8-sig", newline="") as fh:
                w = csv.writer(fh)
                w.writerow([_csv_safe(c) for c in cols])
                for r in rows:
                    w.writerow(["" if v is None else _csv_safe(v) for v in r])
        elif fmt_val == "json":
            p.write_text(
                json.dumps([dict(zip(cols, r)) for r in rows], ensure_ascii=False, indent=1),
                encoding="utf-8",
            )
        else:
            raise DataError("只能匯出 csv 或 json")
        return {"workspace": ws, "path": str(p), "rows": len(rows), "format": fmt_val}

    def call_tool(self, name, args):
        return _call_data_tool(self, name, args)


def _call_data_tool(sandbox, name, args):
    if not isinstance(sandbox, DataSandbox78):
        raise DataError("sandbox 必須是 DataSandbox78")
    args = dict(args or {})
    ws = args.get("workspace", "")
    if name == "data_load":
        return sandbox.load(
            ws,
            args.get("path", ""),
            name=args.get("name"),
            kind=args.get("kind", "auto"),
            replace=args.get("replace", True),
        )
    if name == "data_describe":
        return sandbox.describe(ws, args.get("table"))
    if name == "data_sql":
        return sandbox.sql(ws, args.get("sql", ""), limit=args.get("limit", DEFAULT_SQL_LIMIT))
    if name == "data_export":
        return sandbox.export(ws, args.get("target", ""), args.get("path", ""), fmt=args.get("fmt"))
    raise ValueError(f"沒有這個工具：{name}")


# ---------------------------------------------------------------------------
# 3. AttachmentVault78 (attach_file, file_receive, file_list, file_info,
#                       file_pack, file_unpack, file_delete, file_send)
# ---------------------------------------------------------------------------

MAX_VAULT_FILE_BYTES = 100 * 1024 * 1024
MAX_PACK_BYTES = 500 * 1024 * 1024
MAX_UNPACK_BYTES = 500 * 1024 * 1024
MAX_UNPACK_FILES = 2000
MAX_ZIP_RATIO = 100
ZIP_RATIO_FLOOR = 1024 * 1024
MAX_XML_BYTES = 20 * 1024 * 1024
PREVIEW_CHARS = 4000
PREVIEW_ROWS = 20
HEAD_BYTES = 4096
CHUNK_BYTES = 1024 * 1024

RESERVED_NAMES = {
    "CON", "PRN", "AUX", "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
}
TEXT_EXTS = {
    "txt", "md", "markdown", "csv", "tsv", "json", "ndjson", "jsonl", "geojson",
    "html", "htm", "xml", "svg", "yaml", "yml", "toml", "ini", "cfg", "conf",
    "log", "srt", "vtt", "rtf", "tex", "py", "js", "mjs", "ts", "tsx", "jsx",
    "css", "scss", "sql", "sh", "bat", "cmd", "ps1", "c", "h", "cpp", "hpp",
    "cs", "java", "kt", "go", "rs", "rb", "php", "lua", "r", "",
}
KIND_EXTS = {
    "png": {"png"},
    "jpeg": {"jpg", "jpeg", "jpe", "jfif"},
    "gif": {"gif"},
    "webp": {"webp"},
    "bmp": {"bmp", "dib"},
    "pdf": {"pdf"},
    "zip": {"zip"},
    "docx": {"docx", "docm", "dotx"},
    "xlsx": {"xlsx", "xlsm", "xltx"},
    "pptx": {"pptx", "pptm", "potx"},
    "odt": {"odt"},
    "ods": {"ods"},
    "odp": {"odp"},
    "epub": {"epub"},
    "jar": {"jar"},
    "apk": {"apk"},
    "gzip": {"gz", "tgz"},
    "7z": {"7z"},
    "rar": {"rar"},
    "mp3": {"mp3"},
    "wav": {"wav"},
    "ogg": {"ogg", "oga", "ogv", "opus"},
    "flac": {"flac"},
    "mp4": {"mp4", "m4v"},
    "m4a": {"m4a", "aac"},
    "mov": {"mov"},
    "heic": {"heic", "heif"},
    "avif": {"avif"},
    "webm": {"webm"},
    "mkv": {"mkv", "mka"},
    "avi": {"avi"},
    "sqlite": {"sqlite", "sqlite3", "db"},
    "exe": {"exe", "dll", "msi", "scr", "com", "sys"},
    "elf": {"so", "bin", ""},
    "macho": {"dylib", "bin", ""},
    "html": {"html", "htm"},
    "svg": {"svg"},
}
MIMES = {
    "png": "image/png",
    "jpeg": "image/jpeg",
    "gif": "image/gif",
    "webp": "image/webp",
    "bmp": "image/bmp",
    "pdf": "application/pdf",
    "zip": "application/zip",
    "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    "odt": "application/vnd.oasis.opendocument.text",
    "ods": "application/vnd.oasis.opendocument.spreadsheet",
    "odp": "application/vnd.oasis.opendocument.presentation",
    "epub": "application/epub+zip",
    "jar": "application/java-archive",
    "apk": "application/vnd.android.package-archive",
    "gzip": "application/gzip",
    "7z": "application/x-7z-compressed",
    "rar": "application/vnd.rar",
    "mp3": "audio/mpeg",
    "wav": "audio/wav",
    "ogg": "audio/ogg",
    "flac": "audio/flac",
    "mp4": "video/mp4",
    "m4a": "audio/mp4",
    "mov": "video/quicktime",
    "heic": "image/heic",
    "avif": "image/avif",
    "webm": "video/webm",
    "mkv": "video/x-matroska",
    "avi": "video/x-msvideo",
    "sqlite": "application/vnd.sqlite3",
    "exe": "application/vnd.microsoft.portable-executable",
    "elf": "application/x-elf",
    "macho": "application/x-mach-binary",
    "html": "text/html",
    "svg": "image/svg+xml",
    "text": "text/plain",
    "binary": "application/octet-stream",
    "empty": "application/octet-stream",
}
LABELS = {
    "png": "PNG 圖片",
    "jpeg": "JPEG 圖片",
    "gif": "GIF 圖片",
    "webp": "WebP 圖片",
    "bmp": "BMP 圖片",
    "pdf": "PDF 文件",
    "zip": "zip 壓縮檔",
    "docx": "Word 文件",
    "xlsx": "Excel 試算表",
    "pptx": "PowerPoint 簡報",
    "odt": "OpenDocument 文件",
    "ods": "OpenDocument 試算表",
    "odp": "OpenDocument 簡報",
    "epub": "EPUB 電子書",
    "jar": "Java 程式包",
    "apk": "Android 安裝檔",
    "gzip": "gzip 壓縮檔",
    "7z": "7z 壓縮檔",
    "rar": "RAR 壓縮檔",
    "mp3": "MP3 音訊",
    "wav": "WAV 音訊",
    "ogg": "Ogg 音訊／影片",
    "flac": "FLAC 音訊",
    "mp4": "MP4 影片",
    "m4a": "M4A 音訊",
    "mov": "QuickTime 影片",
    "heic": "HEIC 圖片",
    "avif": "AVIF 圖片",
    "webm": "WebM 影片",
    "mkv": "Matroska 影片",
    "avi": "AVI 影片",
    "sqlite": "SQLite 資料庫",
    "exe": "Windows PE 程式",
    "elf": "Linux ELF 程式",
    "macho": "macOS 程式",
    "html": "HTML 網頁",
    "svg": "SVG 向量圖",
    "text": "文字檔",
    "binary": "二進位檔",
    "empty": "空檔案",
}
PROGRAM_KINDS = {"exe", "elf", "macho", "jar", "apk"}
RISKY_EXTS = {
    "exe", "dll", "msi", "scr", "com", "sys", "bat", "cmd", "ps1",
    "vbs", "vbe", "js", "jse", "wsf", "hta", "lnk", "jar", "apk",
    "reg", "cpl", "pif", "sh", "app", "command", "docm", "xlsm", "pptm",
}
UNPACKABLE_KINDS = {"zip", "docx", "xlsx", "pptx", "odt", "ods", "odp", "epub"}
_BIDI_RE = re.compile(r"[\u200e\u200f\u202a-\u202e\u2066-\u2069]")
_KNOWN_SAFE_OR_DOC_EXTS = {k for s in KIND_EXTS.values() for k in s if k} | TEXT_EXTS


def safe_name(name, fallback="file"):
    """Sanitize filename: strip directory, bidi/Cf chars, control/Windows-illegal chars, reserved names."""
    raw = unicodedata.normalize("NFKC", str(name or "")).replace("\\", "/").split("/")[-1].strip()
    cleaned_chars = []
    for c in raw:
        if _BIDI_RE.match(c) or unicodedata.category(c) == "Cf":
            continue
        if ord(c) < 32 or ord(c) == 127 or c in '<>:"|?*':
            cleaned_chars.append("_")
        else:
            cleaned_chars.append(c)
    text = "".join(cleaned_chars)
    stem, dot, ext = text.rpartition(".")
    if not dot or not stem.strip(". ") or not re.fullmatch(r"[A-Za-z0-9]{1,10}", ext):
        stem, ext = text, ""
    stem = re.sub(r"\s+", " ", stem.lstrip(".").rstrip(". ")).strip()
    stem = "".join(list(stem)[:180])
    if not stem:
        stem = fallback
    if stem.split(".")[0].upper() in RESERVED_NAMES:
        stem = "_" + stem
    return stem + ("." + ext.lower() if ext else "")


def unique_in(folder, name):
    """Return a non-colliding filename in `folder`, never overwriting existing files or links."""
    folder = Path(folder)
    stem, dot, ext = name.rpartition(".")
    if not dot or not stem:
        stem, ext = name, ""
    n = 1
    candidate = name
    while (folder / candidate).exists() or _is_link_or_reparse(folder / candidate):
        n += 1
        candidate = f"{stem} ({n}){'.' + ext if ext else ''}"
    return candidate


def _ext_of(name):
    stem, dot, ext = str(name).rpartition(".")
    return ext.lower() if dot and stem else ""


def _decode_text_bytes(data):
    for bom, enc in ((b"\xef\xbb\xbf", "utf-8-sig"), (b"\xff\xfe", "utf-16"), (b"\xfe\xff", "utf-16")):
        if data.startswith(bom):
            try:
                return data.decode(enc), enc
            except UnicodeDecodeError:
                return None, None
    if b"\x00" in data:
        return None, None
    for enc in ("utf-8", "cp950", "gb18030"):
        try:
            return data.decode(enc), enc
        except UnicodeDecodeError as exc:
            if enc == "utf-8" and exc.start >= len(data) - 3 and exc.reason == "unexpected end of data":
                return data[:exc.start].decode("utf-8"), "utf-8"
    return None, None


def _zip_kind(path):
    try:
        with zipfile.ZipFile(path) as z:
            names = set(z.namelist())
            if "mimetype" in names:
                info = z.getinfo("mimetype")
                if info.file_size <= 200:
                    m = z.read("mimetype").decode("ascii", "replace").strip()
                    for kind, mime in (
                        ("odt", "opendocument.text"),
                        ("ods", "opendocument.spreadsheet"),
                        ("odp", "opendocument.presentation"),
                        ("epub", "epub+zip"),
                    ):
                        if m.endswith(mime):
                            return kind
            if "[Content_Types].xml" in names:
                for kind, prefix in (("docx", "word/"), ("xlsx", "xl/"), ("pptx", "ppt/")):
                    if any(n.startswith(prefix) for n in names):
                        return kind
            if "AndroidManifest.xml" in names:
                return "apk"
            if "META-INF/MANIFEST.MF" in names and any(n.endswith(".class") for n in names):
                return "jar"
    except (zipfile.BadZipFile, OSError, KeyError, NotImplementedError, RuntimeError):
        pass
    return "zip"


def sniff_magic(head):
    """Detect real content kind from leading magic bytes."""
    h = bytes(head)
    if not h:
        return "empty"
    if h.startswith(b"\x89PNG\r\n\x1a\n"):
        return "png"
    if h.startswith(b"\xff\xd8\xff"):
        return "jpeg"
    if h[:6] in (b"GIF87a", b"GIF89a"):
        return "gif"
    if h[:4] == b"RIFF" and len(h) >= 12:
        return {b"WEBP": "webp", b"WAVE": "wav", b"AVI ": "avi"}.get(h[8:12], "binary")
    if h.startswith(b"BM") and len(h) >= 26 and h[6:10] == b"\x00\x00\x00\x00":
        return "bmp"
    if h.startswith(b"%PDF-"):
        return "pdf"
    if h[:4] in (b"PK\x03\x04", b"PK\x05\x06"):
        return "zip"
    if h.startswith(b"\x1f\x8b"):
        return "gzip"
    if h.startswith(b"7z\xbc\xaf\x27\x1c"):
        return "7z"
    if h.startswith(b"Rar!\x1a\x07"):
        return "rar"
    if h.startswith(b"ID3") or (len(h) > 1 and h[0] == 0xFF and h[1] in (0xFB, 0xF3, 0xF2)):
        return "mp3"
    if h.startswith(b"OggS"):
        return "ogg"
    if h.startswith(b"fLaC"):
        return "flac"
    if len(h) >= 12 and h[4:8] == b"ftyp":
        brand = h[8:12]
        if brand == b"qt  ":
            return "mov"
        if brand in (b"M4A ", b"M4B "):
            return "m4a"
        if brand in (b"heic", b"heix", b"mif1", b"msf1", b"heim", b"heis"):
            return "heic"
        if brand in (b"avif", b"avis"):
            return "avif"
        return "mp4"
    if h.startswith(b"\x1a\x45\xdf\xa3"):
        return "webm" if b"webm" in h[:64] else "mkv"
    if h.startswith(b"SQLite format 3\x00"):
        return "sqlite"
    if h.startswith(b"MZ"):
        return "exe"
    if h.startswith(b"\x7fELF"):
        return "elf"
    if h[:4] in (b"\xcf\xfa\xed\xfe", b"\xce\xfa\xed\xfe", b"\xfe\xed\xfa\xcf", b"\xfe\xed\xfa\xce"):
        return "macho"
    if h[:4] == b"\xca\xfe\xba\xbe":
        return "macho" if len(h) >= 8 and struct.unpack(">I", h[4:8])[0] < 40 else "binary"
    text, _ = _decode_text_bytes(h)
    if text is None:
        return "binary"
    low = text.lstrip("\ufeff \t\r\n")[:512].lower()
    if low.startswith("<!doctype html") or low.startswith("<html"):
        return "html"
    if low.startswith("<svg") or (low.startswith("<?xml") and "<svg" in low):
        return "svg"
    return "text"


def detect_file(path, *, original_name=None):
    """Identify magic-byte format and generate security warnings (mismatch, exe, double-ext, RLO)."""
    p = Path(path)
    with open(p, "rb") as f:
        head = f.read(HEAD_BYTES)
    kind = sniff_magic(head)
    if kind == "zip":
        kind = _zip_kind(p)
    check_name = original_name if original_name is not None else p.name
    ext = _ext_of(check_name)
    warnings = []
    if kind == "text":
        fits = ext in TEXT_EXTS
    elif kind in ("html", "svg"):
        fits = ext in KIND_EXTS[kind] or ext in TEXT_EXTS
    elif kind in ("binary", "empty"):
        fits = True
    else:
        fits = ext in KIND_EXTS.get(kind, ())
        if not fits and kind in ("docx", "xlsx", "pptx", "odt", "ods", "odp", "epub", "jar", "apk") and ext == "zip":
            fits = True
    if not fits and ext:
        warnings.append(f"副檔名 .{ext} 與實際內容（{LABELS.get(kind, kind)}）不符")
    if kind in PROGRAM_KINDS or ext in RISKY_EXTS:
        warnings.append("這是會執行程式的檔案，禁止自動執行")
    parts = [x for x in str(check_name).lower().replace("\\", "/").split("/")[-1].split(".") if x]
    if len(parts) >= 3 and parts[-1] in RISKY_EXTS and parts[-2] in _KNOWN_SAFE_OR_DOC_EXTS:
        warnings.append(f"偵測到雙副檔名偽裝（.{parts[-2]}.{parts[-1]}）")
    if _BIDI_RE.search(str(check_name)) or (original_name is not None and _BIDI_RE.search(p.name)):
        warnings.append("檔名含 RLO / 文字方向控制隱形字元，常見於偽裝檔案")
    return {
        "kind": kind,
        "mime": MIMES.get(kind, "application/octet-stream"),
        "label": LABELS.get(kind, kind),
        "program": kind in PROGRAM_KINDS,
        "ext_ok": fits or not ext,
        "warnings": warnings,
    }


def _image_size(head):
    h = bytes(head)
    try:
        if h.startswith(b"\x89PNG\r\n\x1a\n") and h[12:16] == b"IHDR":
            return struct.unpack(">II", h[16:24])
        if h[:6] in (b"GIF87a", b"GIF89a"):
            return struct.unpack("<HH", h[6:10])
        if h.startswith(b"BM"):
            w, hh = struct.unpack("<ii", h[18:26])
            return w, abs(hh)
        if h[:4] == b"RIFF" and h[8:12] == b"WEBP":
            chunk = h[12:16]
            if chunk == b"VP8X":
                return 1 + int.from_bytes(h[24:27], "little"), 1 + int.from_bytes(h[27:30], "little")
            if chunk == b"VP8L":
                b = int.from_bytes(h[21:25], "little")
                return (b & 0x3FFF) + 1, ((b >> 14) & 0x3FFF) + 1
            if chunk == b"VP8 ":
                w, hh = struct.unpack("<HH", h[26:30])
                return w & 0x3FFF, hh & 0x3FFF
        if h.startswith(b"\xff\xd8"):
            i = 2
            while i + 9 < len(h):
                if h[i] != 0xFF:
                    i += 1
                    continue
                marker = h[i + 1]
                if marker in (0xD8, 0x01) or 0xD0 <= marker <= 0xD7 or marker == 0xFF:
                    i += 1 if marker == 0xFF else 2
                    continue
                length = struct.unpack(">H", h[i + 2:i + 4])[0]
                if marker in (0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF):
                    hh, w = struct.unpack(">HH", h[i + 5:i + 9])
                    return w, hh
                i += 2 + length
    except struct.error:
        return None
    return None


def _clip_text(text, limit):
    return text if len(text) <= limit else text[:limit] + f"\n…（後面還有 {len(text) - limit} 字）"


def _human_size(n):
    val = float(n)
    for unit in ("B", "KB", "MB", "GB"):
        if val < 1024 or unit == "GB":
            return f"{int(val)} {unit}" if unit == "B" else f"{val:.1f} {unit}"
        val /= 1024


def _zip_member_parts(name):
    text = name.replace("\\", "/")
    if "\x00" in text or text.startswith("/") or re.match(r"^[A-Za-z]:", text):
        return None
    parts = [x for x in text.split("/") if x not in ("", ".")]
    if not parts or any(x == ".." for x in parts):
        return None
    return parts


def zip_problems(infos):
    """Pre-flight inspection of zip entries; non-empty list rejects entire archive."""
    problems = []
    files = [i for i in infos if not i.is_dir()]
    if len(files) > MAX_UNPACK_FILES:
        problems.append(f"超過 {MAX_UNPACK_FILES} 個檔案")
    total = sum(i.file_size for i in files)
    if total > MAX_UNPACK_BYTES:
        problems.append(f"解開總大小超過 {MAX_UNPACK_BYTES // 1024 // 1024}MB")
    packed = sum(i.compress_size for i in files)
    if total > ZIP_RATIO_FLOOR and total > MAX_ZIP_RATIO * max(packed, 1):
        problems.append(f"壓縮比超過 {MAX_ZIP_RATIO} 倍（疑似 Zip 炸彈）")
    seen = set()
    for i in infos:
        name = i.filename
        if (i.external_attr >> 16) & 0o170000 == stat.S_IFLNK:
            problems.append(f"{name} 是符號連結")
        if i.flag_bits & 0x1:
            problems.append(f"{name} 有加密")
        if not i.is_dir() and i.file_size > ZIP_RATIO_FLOOR and i.file_size > MAX_ZIP_RATIO * max(i.compress_size, 1):
            problems.append(f"{name} 壓縮比超過 {MAX_ZIP_RATIO} 倍")
        parts = _zip_member_parts(name)
        if parts is None:
            problems.append(f"{name} 路徑越界")
        elif not i.is_dir():
            key = "/".join(parts).lower()
            if key in seen:
                problems.append(f"{name} 重複")
            seen.add(key)
    return problems


def _read_zip_xml(z, name, limit=MAX_XML_BYTES):
    info = z.getinfo(name)
    if info.file_size > limit:
        raise FilesError(f"{name} 解開超過上限，不預覽")
    with z.open(info) as f:
        data = f.read(limit + 1)
    if len(data) > limit:
        raise FilesError(f"{name} 實際內容比標示的大，不預覽")
    if re.search(rb"<!DOCTYPE|<!ENTITY", data, re.I):
        raise FilesError(f"{name} 含 DOCTYPE/ENTITY 宣告，不預覽")
    return ET.fromstring(data)


def preview_file(path, *, kind=None, name=None, limit=PREVIEW_CHARS):
    p = Path(path)
    disp_name = name or p.name
    kind = kind or detect_file(p, original_name=disp_name)["kind"]
    size = p.stat().st_size
    out = {
        "kind": kind,
        "summary": f"{LABELS.get(kind, kind)}，{_human_size(size)}",
        "text": "",
        "rows": [],
        "meta": {},
    }
    if kind in ("text", "html", "svg"):
        with open(p, "rb") as f:
            raw = f.read(limit * 4 + 4)
        text, enc = _decode_text_bytes(raw)
        text = text or ""
        out["meta"]["encoding"] = enc
        ext = _ext_of(disp_name)
        if ext in ("csv", "tsv"):
            delim = "\t" if ext == "tsv" else ","
            out["rows"] = [r[:50] for r in list(csv.reader(io.StringIO(text), delimiter=delim))[:PREVIEW_ROWS]]
            out["summary"] += f"，前 {len(out['rows'])} 列"
        elif ext in ("json", "geojson") and size <= 2 * 1024 * 1024:
            try:
                full, _ = _decode_text_bytes(p.read_bytes())
                text = json.dumps(json.loads(full or ""), ensure_ascii=False, indent=2)
            except (ValueError, TypeError):
                out["meta"]["json_error"] = True
        out["text"] = _clip_text(text, limit)
        return out
    if kind in ("png", "jpeg", "gif", "webp", "bmp"):
        with open(p, "rb") as f:
            head = f.read(256 * 1024 if kind == "jpeg" else 64)
        dims = _image_size(head)
        if dims:
            out["meta"]["width"], out["meta"]["height"] = dims
            out["summary"] += f"，{dims[0]}×{dims[1]}"
        return out
    if kind == "pdf":
        if size > MAX_VAULT_FILE_BYTES:
            raise FilesError("PDF 太大，不預覽")
        data = p.read_bytes()
        m = re.match(rb"%PDF-(\d\.\d)", data)
        counts = [int(x) for x in re.findall(rb"/Type\s*/Pages\b[^>]*?/Count\s+(\d+)", data)]
        counts += [int(x) for x in re.findall(rb"/Count\s+(\d+)[^>]*?/Type\s*/Pages\b", data)]
        pages = max(counts) if counts else len(re.findall(rb"/Type\s*/Page(?![a-zA-Z])", data))
        info = {"version": m.group(1).decode() if m else "", "pages": pages, "encrypted": b"/Encrypt" in data}
        out["meta"].update(info)
        out["summary"] += f"，PDF {info['version']}，約 {pages} 頁"
        return out
    if kind in ("zip", "epub", "jar", "apk", "docx", "xlsx", "pptx", "odt", "ods", "odp"):
        with zipfile.ZipFile(p) as z:
            infos = z.infolist()
            problems = zip_problems(infos)
            files = [i for i in infos if not i.is_dir()]
            out["meta"].update(
                {
                    "count": len(files),
                    "bytes": sum(i.file_size for i in files),
                    "entries": [{"name": i.filename, "size": i.file_size} for i in files[:50]],
                    "problems": problems,
                }
            )
            if problems:
                out["summary"] += f"，內容可疑不預覽：{problems[0]}"
                return out
            if kind == "docx":
                ns_w = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"
                root = _read_zip_xml(z, "word/document.xml")
                paras = ["".join(t.text or "" for t in para.iter(ns_w + "t")) for para in root.iter(ns_w + "p")]
                out["text"] = _clip_text("\n".join(paras).strip(), limit)
                return out
            out["text"] = "\n".join(f"{e['name']}（{_human_size(e['size'])}）" for e in out["meta"]["entries"])
            out["summary"] += f"，{len(files)} 個檔案"
            return out
    if kind == "wav":
        try:
            with wave.open(str(p), "rb") as w:
                seconds = w.getnframes() / float(w.getframerate() or 1)
                out["meta"].update({"seconds": round(seconds, 2), "channels": w.getnchannels(), "rate": w.getframerate()})
                out["summary"] += f"，{seconds:.1f} 秒，{w.getnchannels()} 聲道"
        except (wave.Error, EOFError):
            out["summary"] += "，讀不到長度"
        return out
    if kind == "sqlite":
        uri = f"file:{p.resolve().as_posix().replace('?', '%3f').replace('#', '%23')}?mode=ro&immutable=1"
        db = sqlite3.connect(uri, uri=True)
        try:
            tables = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").fetchall()]
        except sqlite3.DatabaseError:
            tables = []
        finally:
            db.close()
        out["meta"]["tables"] = tables
        out["text"] = "\n".join(tables[:PREVIEW_ROWS * 5])
        out["summary"] += f"，{len(tables)} 張表格"
        return out
    if kind in PROGRAM_KINDS:
        out["summary"] += "，不預覽程式檔"
    return out


class AttachmentVault78:
    """(workspace, bot_id)-scoped attachment vault with SHA-256 dedup and inbox/outbox boundaries."""

    def __init__(self, db_path, vault_dir, *, extra_sources=()):
        self.db_path = validate_db_path(db_path)
        if not isinstance(vault_dir, (str, os.PathLike)):
            raise ValueError("vault_dir required")
        raw_v = os.fspath(vault_dir)
        if type(raw_v) is not str or not raw_v.strip() or "\x00" in raw_v:
            raise ValueError("vault_dir required")
        self.vault_dir = Path(raw_v).absolute()
        if _is_link_or_reparse(self.vault_dir) or (self.vault_dir.exists() and not self.vault_dir.is_dir()):
            raise ValueError("vault_dir must be a regular directory")
        self.blobs_dir = self.vault_dir / "blobs"
        self.inbox = self.vault_dir / "inbox"
        self.outbox = self.vault_dir / "outbox"
        self.partial = self.vault_dir / ".partial"
        for d in (self.vault_dir, self.blobs_dir, self.inbox, self.outbox, self.partial):
            d.mkdir(parents=True, exist_ok=True)
            if _is_link_or_reparse(d):
                raise ValueError(f"vault directory cannot be a symlink or junction: {d}")
        self.extra_sources = [Path(s) for s in extra_sources]
        self.lock = threading.RLock()
        self.db = _connect_persist(self.db_path, check_same_thread=False)
        self._init_schema()
        self._sweep_partial()

    def _init_schema(self):
        with self.lock:
            self.db.executescript(
                """
                CREATE TABLE IF NOT EXISTS vault_files78 (
                    id TEXT PRIMARY KEY,
                    workspace TEXT NOT NULL,
                    bot_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    size INTEGER NOT NULL,
                    sha256 TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    mime TEXT NOT NULL,
                    source TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    warnings_json TEXT NOT NULL,
                    UNIQUE(workspace, bot_id, sha256)
                );
                CREATE INDEX IF NOT EXISTS vault_files78_ws_bot
                    ON vault_files78(workspace, bot_id, created_at DESC);
                """
            )

    def _sweep_partial(self):
        for p in self.partial.iterdir():
            try:
                if p.is_dir() and not _is_link_or_reparse(p):
                    shutil.rmtree(p)
                else:
                    p.unlink()
            except OSError:
                pass

    def close(self):
        with self.lock:
            try:
                self.db.close()
            except Exception:
                pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    @staticmethod
    def _row_to_dict(row):
        if not row:
            return None
        keys = ("id", "workspace", "bot_id", "name", "size", "sha256", "kind", "mime", "source", "created_at", "warnings")
        item = dict(zip(keys, row))
        item["warnings"] = json.loads(item["warnings"] or "[]")
        item["label"] = LABELS.get(item["kind"], item["kind"])
        return item

    def _allowed_source(self, p: Path):
        if _is_link_or_reparse(p):
            raise FilesError(f"{p.name} 是符號連結或捷徑，拒絕收檔")
        for root in [self.inbox, *self.extra_sources]:
            if _is_link_or_reparse(root):
                continue
            try:
                root_real = root.resolve(strict=True)
                p_real = p.resolve(strict=True)
                rel = p_real.relative_to(root_real)
            except (ValueError, OSError):
                continue
            # Also check every segment along the original relative path under root for links/junctions.
            try:
                orig_rel = p.absolute().relative_to(root.absolute())
                cur = root.absolute()
                for part in orig_rel.parts:
                    cur = cur / part
                    if _is_link_or_reparse(cur):
                        raise FilesError(f"路徑含符號連結或捷徑，拒絕收檔：{cur.name}")
            except FilesError:
                raise
            except ValueError:
                pass
            if not rel.parts:
                raise FilesError("不允許收目錄本身")
            return p_real
        raise FilesError(f"只允許從受控 inbox 收檔：{self.inbox}")

    def list_files(self, workspace, bot_id):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        with self.lock:
            rows = self.db.execute(
                "SELECT id, workspace, bot_id, name, size, sha256, kind, mime, source, created_at, warnings_json "
                "FROM vault_files78 WHERE workspace=? AND bot_id=? ORDER BY created_at DESC, id",
                (ws, bot),
            ).fetchall()
        return [self._row_to_dict(r) for r in rows]

    def info(self, workspace, bot_id, file_id, *, preview=False, chars=PREVIEW_CHARS):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        fid = str(file_id or "")
        with self.lock:
            row = self.db.execute(
                "SELECT id, workspace, bot_id, name, size, sha256, kind, mime, source, created_at, warnings_json "
                "FROM vault_files78 WHERE id=? AND workspace=? AND bot_id=?",
                (fid, ws, bot),
            ).fetchone()
        item = self._row_to_dict(row)
        if not item:
            raise FilesError(f"附件區找不到屬於 ({ws}, {bot}) 的編號：{file_id}")
        if preview:
            chars = max(200, min(int(chars), 20_000))
            item["preview"] = self.preview(ws, bot, fid, limit=chars)
        return item

    def path(self, workspace, bot_id, file_id):
        item = self.info(workspace, bot_id, file_id)
        p = self.blobs_dir / item["sha256"]
        if _is_link_or_reparse(p) or not p.is_file():
            raise FilesError(f"{item['name']} 的檔案本體遺失")
        return p

    def preview(self, workspace, bot_id, file_id, *, limit=PREVIEW_CHARS):
        item = self.info(workspace, bot_id, file_id)
        out = preview_file(self.path(workspace, bot_id, file_id), kind=item["kind"], name=item["name"], limit=limit)
        out["warnings"] = item["warnings"]
        return out

    def receive(self, workspace, bot_id, path, *, source="inbox", anywhere=False, name=None):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        if not isinstance(path, (str, os.PathLike)):
            raise FilesError("無效的檔案路徑")
        p = Path(path)
        if _is_link_or_reparse(p):
            raise FilesError(f"{p.name} 是符號連結或捷徑，拒絕收檔")
        if not anywhere:
            self._allowed_source(p)
        try:
            st = os.lstat(p)
        except OSError:
            raise FilesError(f"找不到檔案：{p.name}") from None
        if not stat.S_ISREG(st.st_mode):
            raise FilesError(f"{p.name} 不是一般檔案（拒絕目錄與特殊檔）")
        if st.st_size > MAX_VAULT_FILE_BYTES:
            raise FilesError(f"{p.name} 超過 {MAX_VAULT_FILE_BYTES // 1024 // 1024}MB 上限")
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(str(p), flags)
        except OSError as exc:
            raise FilesError(f"打不開 {p.name}：{exc.strerror or exc}") from None
        with os.fdopen(fd, "rb") as f:
            if not stat.S_ISREG(os.fstat(f.fileno()).st_mode):
                raise FilesError(f"{p.name} 不是一般檔案")
            return self._ingest(ws, bot, f, name or p.name, source or "inbox")

    def receive_bytes(self, workspace, bot_id, data, name, *, source="tool"):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        raw = bytes(data)
        if len(raw) > MAX_VAULT_FILE_BYTES:
            raise FilesError(f"超過 {MAX_VAULT_FILE_BYTES // 1024 // 1024}MB 上限")
        return self._ingest(ws, bot, io.BytesIO(raw), name, source)

    def _ingest(self, ws, bot, stream, orig_name, source):
        clean = safe_name(orig_name)
        tmp = self.partial / ("in-" + secrets.token_hex(8))
        digest = hashlib.sha256()
        size = 0
        try:
            with open(tmp, "xb") as out:
                while True:
                    chunk = stream.read(CHUNK_BYTES)
                    if not chunk:
                        break
                    size += len(chunk)
                    if size > MAX_VAULT_FILE_BYTES:
                        raise FilesError(f"{clean} 超過 {MAX_VAULT_FILE_BYTES // 1024 // 1024}MB 上限")
                    digest.update(chunk)
                    out.write(chunk)
            sha = digest.hexdigest()
            found = detect_file(tmp, original_name=orig_name)
            with self.lock:
                row = self.db.execute(
                    "SELECT id FROM vault_files78 WHERE workspace=? AND bot_id=? AND sha256=?",
                    (ws, bot, sha),
                ).fetchone()
                if row:
                    item = self.info(ws, bot, row[0])
                    item["duplicate"] = True
                    return item
                blob = self.blobs_dir / sha
                if not blob.exists():
                    os.replace(tmp, blob)
                file_id = secrets.token_hex(8)
                self.db.execute("BEGIN IMMEDIATE")
                try:
                    self.db.execute(
                        "INSERT INTO vault_files78(id, workspace, bot_id, name, size, sha256, kind, mime, source, created_at, warnings_json) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            file_id,
                            ws,
                            bot,
                            clean,
                            size,
                            sha,
                            found["kind"],
                            found["mime"],
                            str(source)[:200],
                            time.time(),
                            json.dumps(found["warnings"], ensure_ascii=False),
                        ),
                    )
                    self.db.execute("COMMIT")
                except BaseException:
                    if self.db.in_transaction:
                        self.db.execute("ROLLBACK")
                    raise
            item = self.info(ws, bot, file_id)
            item["duplicate"] = False
            return item
        finally:
            try:
                tmp.unlink()
            except OSError:
                pass

    def attach_file(self, workspace, bot_id, *, name=None, file_id=None, path=None):
        """Attach an existing vault item by file_id, or safely receive from inbox by name/path."""
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        if file_id:
            item = self.info(ws, bot, file_id)
            _ = self.path(ws, bot, file_id)
            return item
        if name is not None:
            raw = str(name)
            if not raw or raw in (".", "..") or any(c in raw for c in "/\\\x00"):
                raise FilesError(f"只接受 inbox 內的檔名，不收路徑：{raw}")
            for root in [self.inbox, *self.extra_sources]:
                cand = root / raw
                if cand.exists() or _is_link_or_reparse(cand):
                    return self.receive(ws, bot, cand, source="attach_file")
            raise FilesError(f"inbox 裡找不到：{raw}")
        if path is not None:
            return self.receive(ws, bot, path, source="attach_file", anywhere=False)
        raise FilesError("attach_file 需要 file_id、name 或 inbox 內的 path")

    def export(self, workspace, bot_id, file_id, *, folder=None, anywhere=False):
        """Export an attachment to outbox (default) without overwriting existing files."""
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        item = self.info(ws, bot, file_id)
        src = self.path(ws, bot, file_id)
        target = Path(folder) if folder is not None else self.outbox
        if not anywhere:
            if _is_link_or_reparse(target):
                raise FilesError("outbox 不能是符號連結或捷徑")
            try:
                target.resolve(strict=True).relative_to(self.outbox.resolve(strict=True))
            except (ValueError, OSError):
                raise FilesError(f"只允許匯出至 outbox：{self.outbox}") from None
        if _is_link_or_reparse(target) or not target.is_dir():
            raise FilesError(f"目的地不是資料夾：{target}")
        with self.lock:
            out_name = unique_in(target, item["name"])
            dest = target / out_name
            with open(src, "rb") as fin, open(dest, "xb") as fout:
                shutil.copyfileobj(fin, fout, CHUNK_BYTES)
        return dest

    def delete(self, workspace, bot_id, file_id):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        item = self.info(ws, bot, file_id)
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                self.db.execute(
                    "DELETE FROM vault_files78 WHERE id=? AND workspace=? AND bot_id=?",
                    (item["id"], ws, bot),
                )
                remaining = self.db.execute(
                    "SELECT COUNT(*) FROM vault_files78 WHERE sha256=?",
                    (item["sha256"],),
                ).fetchone()[0]
                self.db.execute("COMMIT")
            except BaseException:
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                raise
            if remaining == 0:
                blob = self.blobs_dir / item["sha256"]
                if blob.exists() and not _is_link_or_reparse(blob):
                    blob.unlink()
        return True

    def pack(self, workspace, bot_id, file_ids, *, name="pack.zip"):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        ids = [str(x) for x in (file_ids or ())]
        if not ids:
            raise FilesError("先選要打包的檔案")
        items = [self.info(ws, bot, i) for i in ids]
        if sum(i["size"] for i in items) > MAX_PACK_BYTES:
            raise FilesError(f"總大小超過 {MAX_PACK_BYTES // 1024 // 1024}MB")
        zip_name = safe_name(name if _ext_of(name) == "zip" else f"{name}.zip")
        tmp = self.partial / ("pack-" + secrets.token_hex(8))
        used = set()
        try:
            with zipfile.ZipFile(tmp, "x", zipfile.ZIP_DEFLATED) as z:
                for item in items:
                    arc = item["name"]
                    stem, dot, ext = arc.rpartition(".")
                    if not dot or not stem:
                        stem, ext = arc, ""
                    n = 1
                    while arc.lower() in used:
                        n += 1
                        arc = f"{stem} ({n}){'.' + ext if ext else ''}"
                    used.add(arc.lower())
                    z.write(self.path(ws, bot, item["id"]), arc)
            if tmp.stat().st_size > MAX_VAULT_FILE_BYTES:
                raise FilesError(f"打包後超過 {MAX_VAULT_FILE_BYTES // 1024 // 1024}MB")
            with open(tmp, "rb") as f:
                return self._ingest(ws, bot, f, zip_name, "pack:" + ",".join(ids)[:180])
        finally:
            try:
                tmp.unlink()
            except OSError:
                pass

    def unpack(self, workspace, bot_id, file_id):
        ws = _req_str(workspace, "workspace")
        bot = _req_str(bot_id, "bot_id")
        item = self.info(ws, bot, file_id)
        if item["kind"] in ("7z", "rar", "gzip"):
            raise FilesError(f"{item['label']} 此版本只辨識不解壓")
        if item["kind"] not in UNPACKABLE_KINDS:
            raise FilesError(f"{item['name']} 不是 zip 格式")
        src = self.path(ws, bot, file_id)
        try:
            zf = zipfile.ZipFile(src)
        except zipfile.BadZipFile:
            raise FilesError(f"{item['name']} 已損壞，無法解壓") from None
        results = []
        stage = self.partial / ("out-" + secrets.token_hex(8))
        stage.mkdir()
        try:
            with zf:
                problems = zip_problems(zf.infolist())
                if problems:
                    raise FilesError("整包拒絕解壓：" + "；".join(problems[:5]))
                written = 0
                for info in zf.infolist():
                    if info.is_dir():
                        continue
                    parts = _zip_member_parts(info.filename)
                    flat = stage / f"{len(results):05d}"
                    with zf.open(info) as fin, open(flat, "xb") as fout:
                        got = 0
                        while True:
                            chunk = fin.read(65536)
                            if not chunk:
                                break
                            got += len(chunk)
                            written += len(chunk)
                            if got > info.file_size or written > MAX_UNPACK_BYTES or got > MAX_VAULT_FILE_BYTES:
                                raise FilesError(f"{info.filename} 解壓串流超標，立即中止清除")
                            fout.write(chunk)
                    results.append((flat, parts))
            source = f"unpack:{item['id']}"
            received = []
            for flat, parts in results:
                with open(flat, "rb") as f:
                    got = self._ingest(ws, bot, f, parts[-1], source)
                got["path_in_zip"] = "/".join(parts)
                received.append(got)
            return received
        except (zipfile.BadZipFile, RuntimeError, NotImplementedError, EOFError) as exc:
            raise FilesError(f"解壓失敗：{exc}") from None
        finally:
            shutil.rmtree(stage, ignore_errors=True)

    def call_tool(self, name, args):
        return _call_vault_tool(self, name, args)


def _call_vault_tool(vault, name, args):
    if not isinstance(vault, AttachmentVault78):
        raise FilesError("vault 必須是 AttachmentVault78")
    args = dict(args or {})
    ws = args.get("workspace", "")
    bot = args.get("bot_id", "")
    if name == "attach_file":
        return vault.attach_file(
            ws,
            bot,
            name=args.get("name"),
            file_id=args.get("id") or args.get("file_id"),
            path=args.get("path"),
        )
    if name == "file_receive":
        raw = str(args.get("name", ""))
        if not raw or raw in (".", "..") or any(c in raw for c in "/\\\x00"):
            raise FilesError(f"只接受 inbox 內的檔名，不收路徑：{raw}")
        for root in [vault.inbox, *vault.extra_sources]:
            cand = root / raw
            if cand.exists() or _is_link_or_reparse(cand):
                return vault.receive(ws, bot, cand, source="tool")
        raise FilesError(f"inbox 裡找不到：{raw}")
    if name == "file_list":
        return {"files": vault.list_files(ws, bot)}
    if name == "file_info":
        chars = max(200, min(int(args.get("chars") or PREVIEW_CHARS), 20_000))
        return vault.info(ws, bot, args.get("id", ""), preview=True, chars=chars)
    if name == "file_pack":
        ids = args.get("ids") or []
        if isinstance(ids, str):
            ids = [x for x in re.split(r"[\s,]+", ids) if x]
        return vault.pack(ws, bot, ids, name=args.get("name") or "pack.zip")
    if name == "file_unpack":
        return {"files": vault.unpack(ws, bot, args.get("id", ""))}
    if name == "file_send":
        return {"path": str(vault.export(ws, bot, args.get("id", "")))}
    if name == "file_delete":
        return {"ok": vault.delete(ws, bot, args.get("id", ""))}
    raise ValueError(f"沒有這個工具：{name}")


# ---------------------------------------------------------------------------
# Unified Tool Definitions & Dispatcher
# ---------------------------------------------------------------------------

TOOL_DEFINITIONS = [
    {
        "name": "cal_read",
        "description": "唯讀查行事曆（台灣時間 Asia/Taipei）：list、get、busy、day、week、free；禁止任何寫入。",
        "input": {"action": "list|get|busy|day|week|free", "args": "參數物件"},
    },
    {
        "name": "data_load",
        "description": "按 workspace 匯入 CSV/TSV/JSON/JSONL 或唯讀外部 SQLite 表。",
        "input": {"workspace": "工作區", "path": "檔案路徑", "name": "選填表名"},
    },
    {
        "name": "data_describe",
        "description": "檢視工作區資料表結構與統計（含 untrusted_data: True 標記）。",
        "input": {"workspace": "工作區", "table": "選填表名"},
    },
    {
        "name": "data_sql",
        "description": "雙道守門執行唯讀 SELECT/WITH/EXPLAIN QUERY PLAN 查詢。",
        "input": {"workspace": "工作區", "sql": "SQL 查詢", "limit": f"1-{MAX_SQL_LIMIT}"},
    },
    {
        "name": "data_export",
        "description": "將工作區表或查詢結果 q_N 匯出為 JSON 或防公式注入 UTF-8-SIG CSV。",
        "input": {"workspace": "工作區", "target": "表名或 q_N", "path": "輸出路徑"},
    },
    {
        "name": "attach_file",
        "description": "安全驗證或從受控 inbox 收取附件並綁定至 (workspace, bot_id)。",
        "input": {"workspace": "工作區", "bot_id": "成員", "name": "inbox 檔名", "id": "或既有的 file_id"},
    },
    {
        "name": "file_receive",
        "description": "從受控 inbox 收檔並以 SHA-256 去重記錄至 (workspace, bot_id)。",
        "input": {"workspace": "工作區", "bot_id": "成員", "name": "inbox 檔名"},
    },
    {
        "name": "file_list",
        "description": "列出 (workspace, bot_id) 擁有的附件。",
        "input": {"workspace": "工作區", "bot_id": "成員"},
    },
    {
        "name": "file_info",
        "description": "查看附件格式、警示與安全預覽。",
        "input": {"workspace": "工作區", "bot_id": "成員", "id": "附件編號", "chars": "預覽字數"},
    },
    {
        "name": "file_pack",
        "description": "將同一 (workspace, bot_id) 的附件打包成 zip。",
        "input": {"workspace": "工作區", "bot_id": "成員", "ids": "編號清單", "name": "zip 檔名"},
    },
    {
        "name": "file_unpack",
        "description": "預檢並串流解壓 zip（防 Zip 炸彈與越界），收進 (workspace, bot_id)。",
        "input": {"workspace": "工作區", "bot_id": "成員", "id": "zip 編號"},
    },
    {
        "name": "file_send",
        "description": "將附件匯出至受控 outbox，絕不覆寫同名檔。",
        "input": {"workspace": "工作區", "bot_id": "成員", "id": "附件編號"},
    },
    {
        "name": "file_delete",
        "description": "刪除 (workspace, bot_id) 的附件記錄與無參照內容。",
        "input": {"workspace": "工作區", "bot_id": "成員", "id": "附件編號"},
    },
]

_DATA_TOOLS = {"data_load", "data_describe", "data_sql", "data_export"}
_VAULT_TOOLS = {
    "attach_file", "file_receive", "file_list", "file_info",
    "file_pack", "file_unpack", "file_send", "file_delete",
}


def call_tool(target, name, args):
    """Unified tool dispatcher for CalendarReader78, DataSandbox78, AttachmentVault78, or a mapping."""
    if name == "cal_read" or isinstance(target, CalendarReader78):
        reader = target.get("calendar") if isinstance(target, dict) else getattr(target, "calendar", target)
        return _call_cal_tool(reader, name, args)
    if name in _DATA_TOOLS or isinstance(target, DataSandbox78):
        sandbox = target.get("data") if isinstance(target, dict) else getattr(target, "data", target)
        return _call_data_tool(sandbox, name, args)
    if name in _VAULT_TOOLS or isinstance(target, AttachmentVault78):
        vault = target.get("vault") if isinstance(target, dict) else getattr(target, "vault", target)
        return _call_vault_tool(vault, name, args)
    raise ValueError(f"沒有這個工具：{name}")
