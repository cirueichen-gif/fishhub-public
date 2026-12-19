"""Pluggable notification push for the standalone FishHub host (Step 148).

Existing notifications stay in ``daemon_host75.NotificationStore75``. This
module only bridges them to an optional push channel. The default is OFF; when
enabled through trusted host config it supports a local fake HTTP webhook
channel on loopback only.

Safety properties:
- only loopback ``http://`` webhook URLs are accepted (no remote hosts, TLS,
  credentials, fragments or redirects);
- the push payload is a fixed, minimal projection: notification id, kind,
  generic kind title, bot id and creation time. The notification body, source
  title, payload, schedule message and replies are never read or forwarded;
- delivery state is persisted in ``fish_notify_push148`` so delivered or
  exhausted notifications are not sent again after restart;
- failures are retried a bounded number of times with persisted exponential
  backoff computed from the injected clock (no blocking sleeps);
- optional quiet hours are evaluated in an explicit IANA timezone.
"""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import http.client
from math import isfinite
import json
import sqlite3
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from collab68 import validate_db_path


class PushConfigError148(ValueError):
    pass


class PushDeliveryError148(RuntimeError):
    """Fixed, content-free error raised by push channels."""

    def __init__(self, code="channel error"):
        super().__init__(code)
        self.code = code


def _is_number(value):
    return (type(value) in (int, float) and not isinstance(value, bool)
            and isfinite(value))


def parse_hhmm148(value):
    if type(value) is not str or len(value) != 5 or value[2] != ":":
        raise PushConfigError148("invalid quiet hours")
    if not (value[:2].isdecimal() and value[3:].isdecimal()):
        raise PushConfigError148("invalid quiet hours")
    hour, minute = int(value[:2]), int(value[3:])
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise PushConfigError148("invalid quiet hours")
    return hour * 60 + minute


class QuietHours148:
    """Quiet window ``[start, end)`` in an explicit IANA timezone."""

    def __init__(self, *, timeZone, start, end):
        if (type(timeZone) is not str or not timeZone.strip()
                or len(timeZone) > 80):
            raise PushConfigError148("invalid quiet hours")
        name = timeZone.strip()
        low = name.lower()
        if (low.startswith(("utc+", "utc-", "gmt+", "gmt-", "+", "-"))
                or ":" in name):
            raise PushConfigError148("invalid quiet hours")
        try:
            self._zone = ZoneInfo(name)
        except (ZoneInfoNotFoundError, ValueError, OSError):
            raise PushConfigError148("invalid quiet hours") from None
        self.time_zone = name
        self.start_minute = parse_hhmm148(start)
        self.end_minute = parse_hhmm148(end)
        if self.start_minute == self.end_minute:
            raise PushConfigError148("invalid quiet hours")
        self.start = start
        self.end = end

    def is_quiet(self, now_utc):
        local = now_utc.astimezone(self._zone)
        minute = local.hour * 60 + local.minute
        if self.start_minute < self.end_minute:
            return self.start_minute <= minute < self.end_minute
        return minute >= self.start_minute or minute < self.end_minute

    def summary(self):
        return {"timeZone": self.time_zone, "start": self.start,
                "end": self.end}


def validate_loopback_webhook_url148(url):
    """Validate and split a localhost-only fake webhook URL."""
    if type(url) is not str or not url.strip() or len(url) > 512:
        raise PushConfigError148("invalid push url")
    if any(ord(ch) < 33 or ord(ch) == 127 for ch in url):
        raise PushConfigError148("invalid push url")
    try:
        parsed = urlsplit(url)
    except ValueError:
        raise PushConfigError148("invalid push url") from None
    if parsed.scheme != "http":
        raise PushConfigError148("invalid push url")
    if parsed.username is not None or parsed.password is not None:
        raise PushConfigError148("invalid push url")
    if parsed.fragment:
        raise PushConfigError148("invalid push url")
    hostname = parsed.hostname
    if hostname not in ("127.0.0.1", "localhost", "::1"):
        raise PushConfigError148("invalid push url")
    try:
        port = parsed.port
    except ValueError:
        raise PushConfigError148("invalid push url") from None
    if port is None or not 1 <= port <= 65535:
        raise PushConfigError148("invalid push url")
    path = parsed.path or "/"
    if not path.startswith("/") or "//" in path:
        raise PushConfigError148("invalid push url")
    target = path + (("?" + parsed.query) if parsed.query else "")
    if len(target) > 400:
        raise PushConfigError148("invalid push url")
    return hostname, port, target


def normalize_push_config148(raw):
    """Validate trusted config and fill defaults (disabled by default)."""
    if raw is None:
        raw = {}
    if type(raw) is not dict:
        raise PushConfigError148("invalid push config")
    allowed = {"enabled", "channel", "url", "maxAttempts",
               "backoffSeconds", "maxBackoffSeconds", "timeoutSeconds",
               "quietHours"}
    if set(raw) - allowed:
        raise PushConfigError148("unexpected push config field")
    enabled = raw.get("enabled", False)
    if type(enabled) is not bool:
        raise PushConfigError148("invalid push enabled")
    channel = raw.get("channel", "fake-webhook")
    if channel != "fake-webhook":
        raise PushConfigError148("invalid push channel")
    url = raw.get("url")
    if url is not None:
        validate_loopback_webhook_url148(url)
    if enabled and url is None:
        raise PushConfigError148("invalid push url")
    max_attempts = raw.get("maxAttempts", 3)
    if (type(max_attempts) is not int or isinstance(max_attempts, bool)
            or not 1 <= max_attempts <= 8):
        raise PushConfigError148("invalid push maxAttempts")
    backoff = raw.get("backoffSeconds", 1.0)
    if not _is_number(backoff) or not 0 <= float(backoff) <= 30:
        raise PushConfigError148("invalid push backoffSeconds")
    max_backoff = raw.get("maxBackoffSeconds", 30.0)
    if (not _is_number(max_backoff)
            or not 0.01 <= float(max_backoff) <= 60
            or float(max_backoff) < float(backoff)):
        raise PushConfigError148("invalid push maxBackoffSeconds")
    timeout = raw.get("timeoutSeconds", 3.0)
    if not _is_number(timeout) or not 0.05 <= float(timeout) <= 30:
        raise PushConfigError148("invalid push timeoutSeconds")
    quiet_raw = raw.get("quietHours")
    quiet = None
    if quiet_raw is not None:
        if type(quiet_raw) is not dict or set(quiet_raw) != {
                "timeZone", "start", "end"}:
            raise PushConfigError148("invalid quiet hours")
        quiet = QuietHours148(**quiet_raw)
    return {
        "enabled": enabled,
        "channel": "fake-webhook",
        "url": url,
        "maxAttempts": max_attempts,
        "backoffSeconds": float(backoff),
        "maxBackoffSeconds": float(max_backoff),
        "timeoutSeconds": float(timeout),
        "quietHours": None if quiet is None else quiet.summary(),
    }


def public_push_config148(raw):
    """Config view safe for status/check output (no URL)."""
    cfg = normalize_push_config148(raw)
    return {
        "enabled": cfg["enabled"],
        "channel": cfg["channel"],
        "maxAttempts": cfg["maxAttempts"],
        "backoffSeconds": cfg["backoffSeconds"],
        "maxBackoffSeconds": cfg["maxBackoffSeconds"],
        "timeoutSeconds": cfg["timeoutSeconds"],
        "quietHours": cfg["quietHours"],
    }


class LocalFakeWebhook148:
    """Loopback-only fake HTTP webhook channel (local testing, no retries)."""

    name = "fake-webhook"

    def __init__(self, url, *, timeout=3.0):
        host, port, target = validate_loopback_webhook_url148(url)
        self._host = host
        self._port = port
        self._target = target
        self._timeout = float(timeout)

    def send(self, payload, *, timeout=None):
        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True,
                         allow_nan=False).encode("utf-8")
        conn = http.client.HTTPConnection(
            self._host, self._port,
            timeout=self._timeout if timeout is None else float(timeout))
        try:
            conn.request("POST", self._target, raw, {
                "Content-Type": "application/json; charset=utf-8",
                "Content-Length": str(len(raw)),
                "Connection": "close",
                "User-Agent": "FishHub-NotifyPush148",
            })
            resp = conn.getresponse()
            try:
                resp.read(4096)
            except Exception:
                pass
            status = int(resp.status)
        except Exception:
            raise PushDeliveryError148("channel error") from None
        finally:
            try:
                conn.close()
            except Exception:
                pass
        if not 200 <= status < 300:
            raise PushDeliveryError148("http_%d" % status)
        return {"status": status}


_KIND_TITLES = {
    "schedule_fired": "排程已觸發",
    "approval_pending": "有待審批項目",
    "result": "排程工作結果",
    "schedule_failed": "排程觸發失敗",
    "room_approval_pending": "房間回覆待審批",
    "room_reply_result": "房間回覆結果",
    "room_reply_failed": "房間回覆失敗",
}


def build_push_payload148(note):
    """Return the fixed minimal push projection.

    Only ``id``, ``bot_id``, ``kind`` and ``created_at`` are used. The caller
    should not even load body/title/payload from storage; accepting a broader
    dict here still cannot forward those fields because they are not copied.
    """
    kind = note.get("kind")
    kind = kind if type(kind) is str and len(kind) <= 64 else "notification"
    created = note.get("created_at")
    created = created if type(created) is str and len(created) <= 64 else None
    bot_id = note.get("bot_id")
    bot_id = bot_id if type(bot_id) is str and len(bot_id) <= 128 else None
    nid = note.get("id")
    nid = nid if type(nid) is str and len(nid) <= 128 else "notification"
    return {
        "type": "fishhub_notification",
        "notificationId": nid,
        "kind": kind,
        "title": _KIND_TITLES.get(kind, "FishHub 通知"),
        "botId": bot_id,
        "createdAt": created,
    }


class NotifyPush148:
    """Persisted notification -> push channel dispatcher (opt-in)."""

    def __init__(self, *, notifications_path, config, channel=None,
                 clock=None):
        cfg = normalize_push_config148(config)
        if cfg["enabled"] is not True:
            raise PushConfigError148("notification push disabled")
        self._path = validate_db_path(notifications_path)
        self._config = cfg
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable")
        self._clock = clock
        if channel is None:
            channel = LocalFakeWebhook148(
                cfg["url"], timeout=cfg["timeoutSeconds"])
        if not callable(getattr(channel, "send", None)):
            raise ValueError("push channel required")
        self._channel = channel
        self._quiet = (None if cfg["quietHours"] is None
                       else QuietHours148(**cfg["quietHours"]))
        self._init_schema()

    def _connect(self):
        db = sqlite3.connect(str(self._path), timeout=30.0,
                             isolation_level=None)
        db.execute("PRAGMA busy_timeout=30000")
        return db

    def _init_schema(self):
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute(
                    """CREATE TABLE IF NOT EXISTS fish_notify_push148 (
                        workspace TEXT NOT NULL,
                        notification_id TEXT NOT NULL,
                        status TEXT NOT NULL,
                        attempts INTEGER NOT NULL DEFAULT 0,
                        next_attempt_at TEXT,
                        last_attempt_at TEXT,
                        last_error TEXT,
                        channel TEXT NOT NULL,
                        updated_at TEXT NOT NULL,
                        PRIMARY KEY(workspace, notification_id)
                    )""")
                db.execute(
                    """CREATE INDEX IF NOT EXISTS fish_notify_push148_due
                       ON fish_notify_push148(status, next_attempt_at)""")
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise

    def _now(self, value=None):
        dt = (self._clock() if value is None and self._clock is not None
              else value if value is not None else datetime.now(timezone.utc))
        if type(dt) is not datetime or dt.utcoffset() is None:
            raise ValueError("clock must return an aware datetime")
        return dt.astimezone(timezone.utc)

    @staticmethod
    def _iso(dt):
        return dt.isoformat(timespec="microseconds")

    def _read_notifications(self):
        """Read only non-content columns; body/title/payload are never loaded."""
        with closing(sqlite3.connect(str(self._path), timeout=30.0)) as db:
            db.execute("PRAGMA busy_timeout=30000")
            rows = db.execute(
                """SELECT id, workspace, bot_id, kind, created_at
                   FROM fish_notifications75
                   ORDER BY created_at, id""").fetchall()
        return [{"id": row[0], "workspace": row[1], "bot_id": row[2],
                 "kind": row[3], "created_at": row[4]} for row in rows]

    def _read_states(self):
        with closing(self._connect()) as db:
            rows = db.execute(
                """SELECT workspace, notification_id, status, attempts,
                          next_attempt_at, last_attempt_at, last_error, channel
                   FROM fish_notify_push148""").fetchall()
        return {(row[0], row[1]): {
            "workspace": row[0], "notificationId": row[1],
            "status": row[2], "attempts": row[3],
            "nextAttemptAt": row[4], "lastAttemptAt": row[5],
            "lastError": row[6], "channel": row[7],
        } for row in rows}

    def _upsert(self, *, workspace, notification_id, status, attempts,
                next_attempt_at, last_attempt_at, last_error, now_s):
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute(
                    """INSERT INTO fish_notify_push148(
                           workspace, notification_id, status, attempts,
                           next_attempt_at, last_attempt_at, last_error,
                           channel, updated_at)
                       VALUES(?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(workspace, notification_id) DO UPDATE SET
                           status=excluded.status,
                           attempts=excluded.attempts,
                           next_attempt_at=excluded.next_attempt_at,
                           last_attempt_at=excluded.last_attempt_at,
                           last_error=excluded.last_error,
                           channel=excluded.channel,
                           updated_at=excluded.updated_at""",
                    (workspace, notification_id, status, attempts,
                     next_attempt_at, last_attempt_at, last_error,
                     self._channel.name, now_s))
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise

    def drain(self, *, now=None, limit=100):
        """Attempt eligible undelivered notifications once (non-blocking)."""
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("invalid push limit")
        now_dt = self._now(now)
        now_s = self._iso(now_dt)
        rows = self._read_notifications()
        states = self._read_states()
        result = {"sent": 0, "failed": 0, "dead": 0, "quiet": 0,
                  "skipped": 0}
        attempted = 0
        for note in rows:
            if attempted >= limit:
                break
            key = (note["workspace"], note["id"])
            state = states.get(key)
            if state is not None and state["status"] in ("sent", "dead"):
                result["skipped"] += 1
                continue
            if state is not None and state["status"] == "retry":
                next_at = state.get("nextAttemptAt")
                try:
                    due = (next_at is None
                           or self._now(datetime.fromisoformat(next_at)) <= now_dt)
                except Exception:
                    due = True
                if not due:
                    result["skipped"] += 1
                    continue
            if self._quiet is not None and self._quiet.is_quiet(now_dt):
                result["quiet"] += 1
                if state is None or state["status"] != "quiet":
                    self._upsert(
                        workspace=note["workspace"],
                        notification_id=note["id"], status="quiet",
                        attempts=0 if state is None else state["attempts"],
                        next_attempt_at=None,
                        last_attempt_at=(None if state is None
                                         else state["lastAttemptAt"]),
                        last_error="quiet_hours", now_s=now_s)
                continue
            attempts = 0 if state is None else int(state["attempts"])
            payload = build_push_payload148(note)
            attempted += 1
            try:
                self._channel.send(payload, timeout=self._config["timeoutSeconds"])
            except Exception as exc:
                attempts += 1
                code = (exc.code if isinstance(exc, PushDeliveryError148)
                        else "channel error")
                # Never persist arbitrary exception text (could echo content).
                if type(code) is not str or len(code) > 64:
                    code = "channel error"
                if attempts >= self._config["maxAttempts"]:
                    status = "dead"
                    next_s = None
                    result["dead"] += 1
                else:
                    status = "retry"
                    delay = min(
                        self._config["backoffSeconds"]
                        * (2 ** (attempts - 1)),
                        self._config["maxBackoffSeconds"])
                    next_s = self._iso(now_dt + timedelta(seconds=delay))
                    result["failed"] += 1
                self._upsert(
                    workspace=note["workspace"],
                    notification_id=note["id"], status=status,
                    attempts=attempts, next_attempt_at=next_s,
                    last_attempt_at=now_s, last_error=code, now_s=now_s)
            else:
                attempts += 1
                self._upsert(
                    workspace=note["workspace"],
                    notification_id=note["id"], status="sent",
                    attempts=attempts, next_attempt_at=None,
                    last_attempt_at=now_s, last_error=None, now_s=now_s)
                result["sent"] += 1
        return result

    def list_states(self, *, workspace=None, limit=200):
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("invalid limit")
        with closing(self._connect()) as db:
            if workspace is None:
                rows = db.execute(
                    """SELECT workspace, notification_id, status, attempts,
                              next_attempt_at, last_attempt_at, last_error,
                              channel, updated_at
                       FROM fish_notify_push148
                       ORDER BY updated_at, notification_id LIMIT ?""",
                    (limit,)).fetchall()
            else:
                rows = db.execute(
                    """SELECT workspace, notification_id, status, attempts,
                              next_attempt_at, last_attempt_at, last_error,
                              channel, updated_at
                       FROM fish_notify_push148 WHERE workspace=?
                       ORDER BY updated_at, notification_id LIMIT ?""",
                    (workspace, limit)).fetchall()
        return [{
            "workspace": row[0], "notificationId": row[1], "status": row[2],
            "attempts": row[3], "nextAttemptAt": row[4],
            "lastAttemptAt": row[5], "lastError": row[6],
            "channel": row[7], "updatedAt": row[8],
        } for row in rows]


def build_notify_push148(notifications_path, raw_config, *, clock=None,
                         channel=None):
    """Return a NotifyPush148 only when explicitly enabled; else None."""
    cfg = normalize_push_config148(raw_config)
    if cfg["enabled"] is not True:
        return None
    return NotifyPush148(
        notifications_path=notifications_path, config=cfg, channel=channel,
        clock=clock)
