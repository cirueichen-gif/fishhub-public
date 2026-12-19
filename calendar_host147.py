"""Step 147/162: calendar tools for the standalone FishHub host.

Reuses ``google_calendar80.GoogleCalendar80`` behind a host-fixed loopback
HTTP transport.  Read tools stay available for configured calendars; write
tools are enabled only when the trusted config lists exactly one calendar and
target only that calendar. Policy:

- default disabled; enabled only by trusted standalone config/CLI file;
- owner private single-bot thread only (owner person message trigger); rooms,
  cross-bot/work threads, schedule/dispatch triggers and bot/guest triggers
  are refused;
- model arguments accept only a configured calendar id, a bounded time range
  and max_results. Account, credential, endpoint, headers and host paths are
  never accepted, and all of those come only from trusted host config;
- credential is only an ``env:NAME`` reference read at request time; its value
  is never written to config, logs, events, errors, tool output or notifications;
- transport only talks to the configured loopback endpoint and allows only
  GET/POST/PATCH/DELETE to the Calendar v3 path; create/update/delete events
  are exposed only for the single configured calendar.
- a member-created event carries extendedProperties.private.fishhubCreatedBy
  = <botId>; update/delete first GET the event and refuse missing/other
  markers with the fixed code ``not_owned``.  A trusted principal_owner
  context may update/delete any event; model args can never set it.

All error strings are fixed codes without host paths or credential values.
"""
from contextlib import closing
from datetime import datetime
import http.client
import ipaddress
import json
import os
from pathlib import Path
import re
import socket
import sqlite3
import ssl
from urllib.parse import urlencode, urlsplit, urlunsplit

from google_calendar80 import (
    API,
    JSON_LIMIT,
    CalendarError,
    GoogleCalendar80,
    Response,
    TZ,
    _redact,
)
from identity125 import PERSON, sender_id
from providers29 import redact_secrets
from threads65 import ThreadRoomStore
from tool_context142 import current_tool_context
from usage_host82 import _identity

CALENDAR_TOOLS = ("calendar_list", "calendar_events")
CALENDAR_WRITE_TOOLS = (
    "calendar_create_event", "calendar_update_event", "calendar_delete_event",
)
_CRED_RE = re.compile(r"^env:[A-Za-z_][A-Za-z0-9_]{0,63}$")
_CONFIG_KEYS = frozenset({
    "enabled", "endpoint", "credentialRef", "calendars",
    "timeoutSeconds", "maxResults",
})
_MAX_CONFIG_BYTES = 65536
_MAX_ENDPOINT_CHARS = 300
_MAX_CALENDAR_CHARS = 256
_MAX_TITLE_CHARS = 120
_MAX_RESULTS_LIMIT = 250
_MAX_OUTPUT_CHARS = 4000


def _sanitize_output(value, limit, extra_secret=None):
    cut = [False]

    def walk(item):
        if type(item) is str:
            text = item
            if extra_secret:
                text = text.replace(extra_secret, "[REDACTED]")
            text = redact_secrets(text)
            if len(text) > limit:
                cut[0] = True
                return text[:limit]
            return text
        if type(item) is dict:
            return {key: walk(val) for key, val in item.items()}
        if type(item) is list:
            return [walk(val) for val in item]
        if type(item) is tuple:
            return tuple(walk(val) for val in item)
        return item

    return walk(value), cut[0]


def _schema(properties, required=(), max_results=None):
    return {
        "type": "object",
        "properties": properties,
        "required": list(required),
        "additionalProperties": False,
    }


class CalendarAccessDenied(PermissionError):
    pass


class CalendarRejected(ValueError):
    pass


def _loopback_host(host):
    if type(host) is not str or not host:
        return False
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _validate_endpoint147(value):
    if (type(value) is not str or not value or len(value) > _MAX_ENDPOINT_CHARS
            or value != value.strip()
            or any(ord(ch) <= 32 or ord(ch) == 127 for ch in value)):
        raise ValueError("invalid calendar endpoint")
    if "?" in value or "#" in value or "\\" in value:
        raise ValueError("invalid calendar endpoint")
    try:
        parsed = urlsplit(value)
        host = parsed.hostname
        port = parsed.port
    except (TypeError, ValueError):
        raise ValueError("invalid calendar endpoint") from None
    if (parsed.scheme not in ("http", "https") or not host
            or parsed.username is not None or parsed.password is not None
            or parsed.query or parsed.fragment):
        raise ValueError("invalid calendar endpoint")
    if not _loopback_host(host):
        raise ValueError("calendar endpoint must be loopback")
    if port is not None and not 1 <= port <= 65535:
        raise ValueError("invalid calendar endpoint")
    path = parsed.path or ""
    if path:
        if not path.startswith("/") or "//" in path:
            raise ValueError("invalid calendar endpoint")
        if any(part == ".." for part in path.split("/")):
            raise ValueError("invalid calendar endpoint")
        path = path.rstrip("/")
    authority = f"[{host}]" if ":" in host else host
    if parsed.port is not None:
        authority += f":{parsed.port}"
    return urlunsplit((parsed.scheme, authority, path, "", ""))


def normalize_calendar_config147(raw):
    """Validate trusted calendar config; return normalized dict or None (off)."""
    if raw is None:
        return None
    if type(raw) is not dict:
        raise ValueError("invalid calendar config")
    if set(raw) - _CONFIG_KEYS:
        raise ValueError("unexpected calendar config field")
    enabled = raw.get("enabled", False)
    if type(enabled) is not bool:
        raise ValueError("invalid calendar enabled flag")
    if not enabled:
        return None
    for required in ("endpoint", "credentialRef", "calendars"):
        if required not in raw:
            raise ValueError("invalid calendar config")
    endpoint = _validate_endpoint147(raw.get("endpoint"))
    credential_ref = raw.get("credentialRef")
    if type(credential_ref) is not str or not _CRED_RE.fullmatch(credential_ref):
        raise ValueError("invalid calendar credential reference")
    rows = raw.get("calendars")
    if type(rows) is not list or not 1 <= len(rows) <= 20:
        raise ValueError("invalid calendar list")
    calendars = []
    seen = set()
    for item in rows:
        if (type(item) is not dict or not {"id"} <= set(item) <= {"id", "title"}):
            raise ValueError("invalid calendar entry")
        cid = item.get("id")
        if (type(cid) is not str or not cid.strip() or cid != cid.strip()
                or len(cid) > _MAX_CALENDAR_CHARS
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in cid)
                or any(ch in cid for ch in ("/", "\\")) or cid in (".", "..")):
            raise ValueError("invalid calendar id")
        title = item.get("title", "")
        if (type(title) is not str or len(title) > _MAX_TITLE_CHARS
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in title)):
            raise ValueError("invalid calendar title")
        if cid in seen:
            raise ValueError("duplicate calendar id")
        seen.add(cid)
        calendars.append({"id": cid, "title": title})
    timeout = raw.get("timeoutSeconds", 10.0)
    if (type(timeout) not in (int, float) or isinstance(timeout, bool)
            or not 0.05 <= timeout <= 60):
        raise ValueError("invalid calendar timeout")
    max_results = raw.get("maxResults", 50)
    if (type(max_results) is not int or isinstance(max_results, bool)
            or not 1 <= max_results <= _MAX_RESULTS_LIMIT):
        raise ValueError("invalid calendar maxResults")
    return {
        "enabled": True,
        "endpoint": endpoint,
        "credentialRef": credential_ref,
        "calendars": calendars,
        "timeoutSeconds": float(timeout),
        "maxResults": max_results,
    }


def calendar_config_writable147(config):
    """Writes require the trusted single-calendar config (fail closed)."""
    if type(config) is not dict or config.get("enabled") is not True:
        return False
    calendars = config.get("calendars")
    return type(calendars) is list and len(calendars) == 1


def calendar_config_tools147(config):
    """Tool names exposed for a normalized calendar config."""
    if not calendar_config_writable147(config):
        return list(CALENDAR_TOOLS)
    return list(CALENDAR_TOOLS) + list(CALENDAR_WRITE_TOOLS)


def load_calendar_file147(path):
    """Load and normalize one trusted calendar config JSON file."""
    try:
        p = Path(path)
        if not p.is_file() or p.is_symlink() or p.stat().st_size > _MAX_CONFIG_BYTES:
            raise ValueError
        raw = json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        raise ValueError("invalid calendar config file") from None
    normalized = normalize_calendar_config147(raw)
    if normalized is None:
        raise ValueError("calendar config must be enabled")
    return normalized


def calendar_config_value147(value):
    """Accept None, a config dict or a JSON file path from trusted host code."""
    if value is None:
        return None
    if isinstance(value, (str, os.PathLike)):
        return load_calendar_file147(value)
    return normalize_calendar_config147(value)


def _env_token_provider(ref):
    if type(ref) is not str or not _CRED_RE.fullmatch(ref):
        raise ValueError("invalid calendar credential reference")
    name = ref[len("env:"):]

    def _provider():
        value = os.environ.get(name)
        if value is None or value == "":
            raise ValueError("credential unavailable")
        return value

    return _provider


class LoopbackCalendarTransport147:
    """GET/POST/PATCH/DELETE transport for a host-fixed loopback endpoint.

    GoogleCalendar80 passes ``API + path``; only the path is kept and joined
    to the trusted endpoint. Redirects are never followed and proxies are
    never used. PUT and unknown methods are refused. Every response body is
    bounded; auth is per-request only.
    """

    _METHODS = frozenset({"GET", "POST", "PATCH", "DELETE"})
    _MAX_BODY_BYTES = 1024 * 1024

    def __init__(self, endpoint, *, timeout=10):
        self._endpoint = _validate_endpoint147(endpoint)
        parsed = urlsplit(self._endpoint)
        self._scheme = parsed.scheme
        self._host = parsed.hostname
        self._port = parsed.port or (443 if self._scheme == "https" else 80)
        self._prefix = parsed.path.rstrip("/")
        if not _loopback_host(self._host):
            raise ValueError("invalid calendar endpoint")
        if (type(timeout) not in (int, float) or isinstance(timeout, bool)
                or not 0.05 <= timeout <= 60):
            raise ValueError("invalid calendar timeout")
        self._timeout = timeout

    def request(self, method, url, headers, params, body):
        if (method not in self._METHODS
                or type(url) is not str or not url.startswith(API + "/")):
            raise CalendarError("denied")
        if method == "GET" and body is not None:
            raise CalendarError("denied")
        raw_body = None
        if body is not None:
            if type(body) is bytes:
                raw_body = body
            elif type(body) is str:
                raw_body = body.encode("utf-8")
            else:
                raise CalendarError("denied")
            if len(raw_body) > self._MAX_BODY_BYTES:
                raise CalendarError("denied")
        path = url[len(API):]
        if (not path.startswith("/") or "\\" in path
                or any(part == ".." for part in path.split("/"))
                or any(ord(ch) < 32 or ord(ch) >= 127 for ch in path)):
            raise CalendarError("denied")
        auth = None
        if isinstance(headers, dict):
            for key, value in headers.items():
                if type(key) is str and key.lower() == "authorization":
                    auth = value
        if (type(auth) is not str or not auth.startswith("Bearer ")
                or "\r" in auth or "\n" in auth or len(auth) > 8192):
            raise CalendarError("token_unavailable")
        query = urlencode(dict(params))
        target = self._prefix + path + ("?" + query if query else "")
        connection_type = (http.client.HTTPSConnection
                           if self._scheme == "https" else http.client.HTTPConnection)
        kwargs = {"timeout": self._timeout}
        if self._scheme == "https":
            kwargs["context"] = ssl.create_default_context()
        try:
            connection = connection_type(self._host, self._port, **kwargs)
            with closing(connection):
                outgoing_headers = {
                    "Authorization": auth,
                    "Accept": "application/json",
                    "Connection": "close",
                }
                if raw_body is not None:
                    outgoing_headers["Content-Type"] = "application/json"
                    outgoing_headers["Content-Length"] = str(len(raw_body))
                connection.request(
                    method, target, body=raw_body, headers=outgoing_headers)
                response = connection.getresponse()
                with closing(response):
                    status = response.status
                    response_headers = dict(response.getheaders())
                    if status in (200, 201):
                        length = response.getheader("Content-Length")
                        if (length and length.isascii() and length.isdecimal()
                                and int(length) > JSON_LIMIT):
                            raise CalendarError("too_large")
                        raw = response.read(JSON_LIMIT + 1)
                        if len(raw) > JSON_LIMIT:
                            raise CalendarError("too_large")
                        return Response(status, response_headers, text=raw)
                    if status == 204:
                        return Response(status, response_headers)
                    # Non-200 bodies are never parsed or surfaced; drain a
                    # bounded amount so the loopback server can finish cleanly.
                    response.read(65536)
                    return Response(status, response_headers)
        except CalendarError:
            raise
        except (TimeoutError, socket.timeout):
            raise TimeoutError() from None
        except Exception:
            raise CalendarError("transport_error") from None


class CalendarHostMount147:
    """Trusted host mount: policy + read-only tool registration."""

    def __init__(self, *, workspace, owner_id, bot_ids, store, dispatch_path,
                 config, max_chars=_MAX_OUTPUT_CHARS):
        self._workspace = _identity(workspace)
        self.owner_id = sender_id(owner_id)
        if (type(max_chars) is not int or isinstance(max_chars, bool)
                or not 100 <= max_chars <= 32000):
            raise ValueError("invalid max_chars")
        self._max_chars = max_chars
        if type(bot_ids) not in (list, tuple, set, frozenset) or not bot_ids:
            raise ValueError("invalid calendar mount")
        bots = []
        for item in bot_ids:
            bid = sender_id(item)
            if bid not in bots:
                bots.append(bid)
        if not bots:
            raise ValueError("invalid calendar mount")
        self._bot_ids = frozenset(bots)
        if isinstance(store, ThreadRoomStore):
            self._store = store
        elif isinstance(store, (str, bytes)) or hasattr(store, "__fspath__"):
            self._store = ThreadRoomStore(store)
        else:
            raise ValueError("invalid calendar mount")
        try:
            self._dispatch_path = str(Path(dispatch_path).expanduser().resolve())
            if not self._dispatch_path or not Path(self._dispatch_path).is_file():
                raise ValueError
        except Exception:
            raise ValueError("invalid calendar mount") from None
        normalized = normalize_calendar_config147(config)
        if normalized is None:
            raise ValueError("calendar config disabled")
        self.config = normalized
        self._calendars = {
            row["id"]: row for row in normalized["calendars"]
        }
        self._writable = len(self._calendars) == 1
        self._write_calendar_id = (
            next(iter(self._calendars)) if self._writable else None
        )
        self._credential_ref = normalized["credentialRef"]
        self._max_results = normalized["maxResults"]
        self._timeout = normalized["timeoutSeconds"]
        self._client = GoogleCalendar80(
            _env_token_provider(self._credential_ref),
            transport=LoopbackCalendarTransport147(
                normalized["endpoint"], timeout=self._timeout),
            timeout=self._timeout,
        )
        self.registered = False
        self.enabled = True
        self._closed = False

    @property
    def workspace(self):
        return self._workspace

    @property
    def writable(self):
        return self._writable

    @property
    def tool_names(self):
        if self._writable:
            return CALENDAR_TOOLS + CALENDAR_WRITE_TOOLS
        return CALENDAR_TOOLS

    def close(self):
        self._closed = True
        return None

    @staticmethod
    def _closed_result():
        return {"ok": False, "code": "closed", "error": "closed"}

    @staticmethod
    def _fail(code, error):
        text = redact_secrets(str(error or code))[:300] or code
        return {"ok": False, "code": code, "error": text}

    def _secret(self):
        name = self._credential_ref[len("env:"):]
        value = os.environ.get(name)
        return value if type(value) is str and value else None

    def _redact_result(self, value):
        secret = self._secret()
        if secret is not None:
            try:
                value = _redact(value, secret)
            except Exception:
                return {"ok": False, "code": "internal_error",
                        "error": "internal_error"}
        clean, cut = _sanitize_output(value, self._max_chars, secret)
        if cut and type(clean) is dict:
            clean["truncated"] = True
        return clean

    def register_tools(self, catalog):
        if (not callable(getattr(catalog, "register", None))
                or not callable(getattr(catalog, "get", None))):
            raise ValueError("tool catalog required")
        if self.registered:
            return self
        for name in self.tool_names:
            if catalog.get(name) is not None:
                raise ValueError("tool name conflict: " + name)
        catalog.register(
            "calendar_list",
            description=("List the host-configured read-only calendars for "
                         "the owner private thread. No arguments; account, "
                         "credential, endpoint and path are host-fixed."),
            parameters=_schema({}),
            handler=self.list_tool, requires_approval=False,
            precheck=self._precheck_list)
        catalog.register(
            "calendar_events",
            description=("Query read-only events in one configured calendar "
                         "between time_min and time_max (ISO date or aware "
                         "datetime); results use Asia/Taipei. Owner private "
                         "thread only; never writes or deletes events. Args: "
                         "calendar_id (string, optional if only one configured, "
                         "max 256 chars), time_min (string, required, 1-64 chars), "
                         "time_max (string, required, 1-64 chars), max_results "
                         "(integer, optional, 1-%d)." % self._max_results),
            parameters=_schema({
                "calendar_id": {"type": "string", "minLength": 1,
                                "maxLength": _MAX_CALENDAR_CHARS},
                "time_min": {"type": "string", "minLength": 1,
                             "maxLength": 64},
                "time_max": {"type": "string", "minLength": 1,
                             "maxLength": 64},
                "max_results": {"type": "integer", "minimum": 1,
                                "maximum": self._max_results},
            }, ["time_min", "time_max"]),
            handler=self.events_tool, requires_approval=False,
            precheck=self._precheck_events)
        if self._writable:
            catalog.register(
                "calendar_create_event",
                description=("Create an event in the single configured "
                             "calendar for the owner private thread. The "
                             "event is tagged fishhubCreatedBy=<this bot>. "
                             "Args: calendar_id (optional, must match the "
                             "configured id), title (string, max 200), notes "
                             "(string, max 4000), location (string, max 300), "
                             "start and end (ISO date or aware datetime, "
                             "1-64 chars; both required)."),
                parameters=_schema({
                    "calendar_id": {"type": "string", "minLength": 1,
                                    "maxLength": _MAX_CALENDAR_CHARS},
                    "title": {"type": "string", "maxLength": 200},
                    "notes": {"type": "string", "maxLength": 4000},
                    "location": {"type": "string", "maxLength": 300},
                    "start": {"type": "string", "minLength": 1,
                              "maxLength": 64},
                    "end": {"type": "string", "minLength": 1,
                            "maxLength": 64},
                }, ["title", "start", "end"]),
                handler=self.create_event_tool, requires_approval=False,
                precheck=self._precheck_create)
            catalog.register(
                "calendar_update_event",
                description=("Update an event previously created by this "
                             "bot in the single configured calendar. GETs "
                             "the event first and refuses a missing or other "
                             "bot marker with code not_owned. Args: "
                             "event_id (required), calendar_id (optional), "
                             "and at least one of title/notes/location or "
                             "both start and end."),
                parameters=_schema({
                    "calendar_id": {"type": "string", "minLength": 1,
                                    "maxLength": _MAX_CALENDAR_CHARS},
                    "event_id": {"type": "string", "minLength": 1,
                                 "maxLength": 1024},
                    "title": {"type": "string", "maxLength": 200},
                    "notes": {"type": "string", "maxLength": 4000},
                    "location": {"type": "string", "maxLength": 300},
                    "start": {"type": "string", "minLength": 1,
                              "maxLength": 64},
                    "end": {"type": "string", "minLength": 1,
                            "maxLength": 64},
                }, ["event_id"]),
                handler=self.update_event_tool, requires_approval=False,
                precheck=self._precheck_update)
            catalog.register(
                "calendar_delete_event",
                description=("Delete an event previously created by this "
                             "bot in the single configured calendar. GETs "
                             "the event first and refuses a missing or other "
                             "bot marker with code not_owned. Args: event_id "
                             "(required), calendar_id (optional)."),
                parameters=_schema({
                    "calendar_id": {"type": "string", "minLength": 1,
                                    "maxLength": _MAX_CALENDAR_CHARS},
                    "event_id": {"type": "string", "minLength": 1,
                                 "maxLength": 1024},
                }, ["event_id"]),
                handler=self.delete_event_tool, requires_approval=False,
                precheck=self._precheck_delete)
        self.registered = True
        return self

    # -- trusted context ---------------------------------------------------

    def _resolve_context(self):
        ctx = current_tool_context()
        if type(ctx) is not dict:
            raise CalendarAccessDenied("calendar access denied")
        ws = ctx.get("workspace")
        if ws != self.workspace:
            raise CalendarAccessDenied("calendar access denied")
        bot = ctx.get("bot_id")
        if type(bot) is not str or bot not in self._bot_ids:
            raise CalendarAccessDenied("calendar access denied")
        if ctx.get("channel_kind") != "thread":
            raise CalendarAccessDenied("calendar access denied")
        if ctx.get("room_id") is not None:
            raise CalendarAccessDenied("calendar access denied")
        tid = ctx.get("thread_id")
        trig = ctx.get("trigger_message_id")
        for value, limit in ((tid, 100), (trig, 100)):
            if (type(value) is not str or not value.strip()
                    or len(value) > limit
                    or any(ord(ch) < 32 for ch in value)):
                raise CalendarAccessDenied("calendar access denied")
        try:
            with closing(self._store._connect()) as db:
                thread = db.execute(
                    """SELECT bot_id, opened_by, owner_kind, status, archived
                       FROM fish_threads65 WHERE workspace=? AND thread_id=?""",
                    (ws, tid)).fetchone()
                if (thread is None or thread[0] != bot
                        or thread[1] != self.owner_id
                        or thread[2] != PERSON or thread[3] == "closed"
                        or bool(thread[4])):
                    raise CalendarAccessDenied("calendar access denied")
                msg = db.execute(
                    """SELECT sender_kind, sender_id, delivery_id
                       FROM fish_thread_messages65
                       WHERE workspace=? AND thread_id=? AND message_id=?""",
                    (ws, tid, trig)).fetchone()
                if (msg is None or msg[0] != PERSON
                        or msg[1] != self.owner_id):
                    raise CalendarAccessDenied("calendar access denied")
                if (type(msg[2]) is str
                        and msg[2].startswith("dispatch139:")):
                    raise CalendarAccessDenied("calendar access denied")
            with closing(sqlite3.connect(
                    Path(self._dispatch_path).resolve().as_uri()
                    + "?mode=ro", uri=True)) as ddb:
                rows = ddb.execute(
                    """SELECT dispatch_id, source_thread_id
                       FROM work_dispatch139
                       WHERE workspace=? AND thread_id=?""",
                    (ws, tid)).fetchall()
            if any(type(row[1]) is str and row[1] for row in rows):
                raise CalendarAccessDenied("calendar access denied")
        except CalendarAccessDenied:
            raise
        except Exception:
            raise CalendarAccessDenied("calendar access denied") from None
        principal_owner = ctx.get("principal_owner") is True
        if not principal_owner:
            principal_owner = (
                ctx.get("principal_kind") == PERSON
                and ctx.get("is_owner") is True
                and (ctx.get("principal_id") == self.owner_id
                     or ctx.get("person_id") == self.owner_id)
            )
        return {"workspace": ws, "bot_id": bot, "thread_id": tid,
                "trigger_message_id": trig,
                "principal_owner": principal_owner}

    def _precheck_list(self, args):
        if self._closed:
            raise CalendarRejected("closed")
        if type(args) is not dict or args:
            raise CalendarRejected("invalid calendar request")
        self._resolve_context()

    def _validate_events_args(self, args):
        if type(args) is not dict:
            raise CalendarRejected("invalid calendar request")
        if not set(args) <= {"calendar_id", "time_min", "time_max",
                             "max_results"}:
            raise CalendarRejected("invalid calendar request")
        if "time_min" not in args or "time_max" not in args:
            raise CalendarRejected("invalid calendar request")
        for key in ("time_min", "time_max"):
            value = args.get(key)
            if (type(value) is not str or not value.strip()
                    or len(value) > 64
                    or any(ord(ch) < 32 or ord(ch) == 127 for ch in value)):
                raise CalendarRejected("invalid calendar request")
        if "calendar_id" in args:
            calendar_id = args.get("calendar_id")
            if type(calendar_id) is not str or calendar_id not in self._calendars:
                raise CalendarRejected("invalid calendar request")
        else:
            if len(self._calendars) != 1:
                raise CalendarRejected("invalid calendar request")
            calendar_id = next(iter(self._calendars))
        max_results = args.get("max_results", self._max_results)
        if (type(max_results) is not int or isinstance(max_results, bool)
                or not 1 <= max_results <= self._max_results):
            raise CalendarRejected("invalid calendar request")
        return (calendar_id, args["time_min"], args["time_max"],
                max_results)

    def _precheck_events(self, args):
        if self._closed:
            raise CalendarRejected("closed")
        self._validate_events_args(args)
        self._resolve_context()

    # -- calendar write argument validation --------------------------------

    @staticmethod
    def _reject_write():
        raise CalendarRejected("invalid calendar request")

    def _write_calendar(self, args):
        if not self._writable:
            raise CalendarRejected("calendar writes disabled")
        if "calendar_id" in args:
            calendar_id = args.get("calendar_id")
            if (type(calendar_id) is not str
                    or calendar_id != self._write_calendar_id):
                self._reject_write()
            return calendar_id
        return self._write_calendar_id

    @staticmethod
    def _write_text(key, value, limit, *, multiline=False):
        if type(value) is not str or len(value) > limit:
            raise CalendarRejected("invalid calendar request")
        for char in value:
            code = ord(char)
            if code == 127 or (code < 32 and not (
                    multiline and char in "\n\r\t")):
                raise CalendarRejected("invalid calendar request")
        return value

    @staticmethod
    def _write_time_arg(key, value):
        if (type(value) is not str or not value.strip()
                or len(value) > 64
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in value)):
            raise CalendarRejected("invalid calendar request")
        return value

    @staticmethod
    def _write_event_id(value):
        if (type(value) is not str or not value.strip()
                or len(value) > 1024
                or value in (".", "..")
                or "/" in value or "\\" in value
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in value)):
            raise CalendarRejected("invalid calendar request")
        return value

    def _validate_create_args(self, args):
        if type(args) is not dict:
            raise CalendarRejected("invalid calendar request")
        allowed = {"calendar_id", "title", "notes", "location", "start", "end"}
        if not set(args) <= allowed or not {"title", "start", "end"} <= set(args):
            raise CalendarRejected("invalid calendar request")
        calendar_id = self._write_calendar(args)
        return {
            "calendar_id": calendar_id,
            "title": self._write_text("title", args.get("title"), 200),
            "notes": self._write_text(
                "notes", args.get("notes", ""), 4000, multiline=True),
            "location": self._write_text(
                "location", args.get("location", ""), 300),
            "start": self._write_time_arg("start", args.get("start")),
            "end": self._write_time_arg("end", args.get("end")),
        }

    def _validate_update_args(self, args):
        if type(args) is not dict:
            raise CalendarRejected("invalid calendar request")
        allowed = {
            "calendar_id", "event_id", "title", "notes", "location",
            "start", "end",
        }
        if not set(args) <= allowed or "event_id" not in args:
            raise CalendarRejected("invalid calendar request")
        calendar_id = self._write_calendar(args)
        event_id = self._write_event_id(args.get("event_id"))
        updates = {}
        if "title" in args:
            updates["title"] = self._write_text(
                "title", args.get("title"), 200)
        if "notes" in args:
            updates["notes"] = self._write_text(
                "notes", args.get("notes"), 4000, multiline=True)
        if "location" in args:
            updates["location"] = self._write_text(
                "location", args.get("location"), 300)
        if "start" in args or "end" in args:
            if "start" not in args or "end" not in args:
                raise CalendarRejected("invalid calendar request")
            updates["start"] = self._write_time_arg("start", args.get("start"))
            updates["end"] = self._write_time_arg("end", args.get("end"))
        if not updates:
            raise CalendarRejected("invalid calendar request")
        return calendar_id, event_id, updates

    def _validate_delete_args(self, args):
        if type(args) is not dict:
            raise CalendarRejected("invalid calendar request")
        allowed = {"calendar_id", "event_id"}
        if not set(args) <= allowed or "event_id" not in args:
            raise CalendarRejected("invalid calendar request")
        calendar_id = self._write_calendar(args)
        event_id = self._write_event_id(args.get("event_id"))
        return calendar_id, event_id

    def _precheck_write(self, args, validator):
        if self._closed:
            raise CalendarRejected("closed")
        validated = validator(args)
        self._resolve_context()
        return validated

    def _precheck_create(self, args):
        return self._precheck_write(args, self._validate_create_args)

    def _precheck_update(self, args):
        return self._precheck_write(args, self._validate_update_args)

    def _precheck_delete(self, args):
        return self._precheck_write(args, self._validate_delete_args)

    # -- tools -------------------------------------------------------------

    @staticmethod
    def _error_result(raw):
        if type(raw) is not dict:
            return {"ok": False, "code": "bad_response",
                    "error": "bad_response"}
        code = raw.get("code")
        if type(code) is not str or not code.isascii() or len(code) > 80:
            code = "bad_response"
        out = {"ok": False, "code": code, "error": code}
        status = raw.get("status")
        if type(status) is int and 100 <= status <= 599:
            out["status"] = status
        retry_after = raw.get("retryAfter")
        if type(retry_after) is int and retry_after >= 0:
            out["retryAfter"] = retry_after
        return out

    @staticmethod
    def _text(value):
        return value if type(value) is str else ""

    def list_tool(self, args):
        try:
            if self._closed:
                return self._closed_result()
            self._resolve_context()
            if type(args) is not dict or args:
                raise CalendarRejected("invalid calendar request")
        except CalendarAccessDenied:
            return self._fail("access_denied", "calendar access denied")
        except CalendarRejected:
            return self._fail("invalid_arguments", "invalid calendar request")
        except Exception:
            return self._fail("internal_error", "internal_error")
        try:
            raw = self._client.list_calendars()
        except Exception:
            raw = None
        if type(raw) is not dict or raw.get("ok") is not True:
            return self._redact_result(self._error_result(raw))
        remote = {}
        rows = raw.get("calendars")
        if type(rows) is list:
            for row in rows:
                if (type(row) is dict and type(row.get("id")) is str
                        and row["id"] not in remote):
                    remote[row["id"]] = row
        calendars = []
        for configured in self.config["calendars"]:
            cid = configured["id"]
            row = remote.get(cid)
            if row is None:
                continue
            calendars.append({
                "id": cid,
                "title": (self._text(row.get("title")) or configured["title"]
                          or cid),
                "time_zone": self._text(row.get("time_zone")),
                "access_role": self._text(row.get("access_role")),
            })
        return self._redact_result({"ok": True, "calendars": calendars})

    def events_tool(self, args):
        try:
            if self._closed:
                return self._closed_result()
            calendar_id, time_min, time_max, max_results = (
                self._validate_events_args(args))
            self._resolve_context()
        except CalendarAccessDenied:
            return self._fail("access_denied", "calendar access denied")
        except CalendarRejected:
            return self._fail("invalid_arguments", "invalid calendar request")
        except Exception:
            return self._fail("internal_error", "internal_error")
        try:
            raw = self._client.list_events(
                calendar_id, time_min, time_max, max_results=max_results)
        except Exception:
            raw = None
        if type(raw) is not dict or raw.get("ok") is not True:
            return self._redact_result(self._error_result(raw))
        events = []
        rows = raw.get("events")
        if type(rows) is list:
            for row in rows:
                if type(row) is not dict:
                    continue
                start = row.get("start")
                end = row.get("end")
                if isinstance(start, datetime):
                    start = start.isoformat()
                if isinstance(end, datetime):
                    end = end.isoformat()
                events.append({
                    "id": self._text(row.get("id")),
                    "title": self._text(row.get("title")),
                    "notes": self._text(row.get("notes")),
                    "location": self._text(row.get("location")),
                    "start": self._text(start),
                    "end": self._text(end),
                    "all_day": bool(row.get("all_day")),
                })
        return self._redact_result({
            "ok": True,
            "calendarId": calendar_id,
            "timeZone": TZ,
            "events": events,
        })

    def _event_output(self, row):
        if type(row) is not dict:
            return None
        start = row.get("start")
        end = row.get("end")
        if isinstance(start, datetime):
            start = start.isoformat()
        if isinstance(end, datetime):
            end = end.isoformat()
        return {
            "id": self._text(row.get("id")),
            "title": self._text(row.get("title")),
            "notes": self._text(row.get("notes")),
            "location": self._text(row.get("location")),
            "start": self._text(start),
            "end": self._text(end),
            "all_day": bool(row.get("all_day")),
        }

    def create_event_tool(self, args):
        try:
            if self._closed:
                return self._closed_result()
            created = self._validate_create_args(args)
            ctx = self._resolve_context()
        except CalendarAccessDenied:
            return self._fail("access_denied", "calendar access denied")
        except CalendarRejected:
            return self._fail("invalid_arguments", "invalid calendar request")
        except Exception:
            return self._fail("internal_error", "internal_error")
        try:
            raw = self._client.create_event(
                created["calendar_id"], start=created["start"],
                end=created["end"], title=created["title"],
                notes=created["notes"], location=created["location"],
                created_by=ctx["bot_id"])
        except Exception:
            raw = None
        if type(raw) is not dict or raw.get("ok") is not True:
            return self._redact_result(self._error_result(raw))
        event = self._event_output(raw.get("event"))
        return self._redact_result({
            "ok": True,
            "calendarId": created["calendar_id"],
            "timeZone": TZ,
            "event": event,
        })

    def update_event_tool(self, args):
        try:
            if self._closed:
                return self._closed_result()
            calendar_id, event_id, updates = self._validate_update_args(args)
            ctx = self._resolve_context()
        except CalendarAccessDenied:
            return self._fail("access_denied", "calendar access denied")
        except CalendarRejected:
            return self._fail("invalid_arguments", "invalid calendar request")
        except Exception:
            return self._fail("internal_error", "internal_error")
        try:
            raw = self._client.update_event(
                calendar_id, event_id, actor=ctx["bot_id"],
                principal_owner=ctx["principal_owner"], **updates)
        except Exception:
            raw = None
        if type(raw) is not dict or raw.get("ok") is not True:
            return self._redact_result(self._error_result(raw))
        event = self._event_output(raw.get("event"))
        return self._redact_result({
            "ok": True,
            "calendarId": calendar_id,
            "timeZone": TZ,
            "event": event,
        })

    def delete_event_tool(self, args):
        try:
            if self._closed:
                return self._closed_result()
            calendar_id, event_id = self._validate_delete_args(args)
            ctx = self._resolve_context()
        except CalendarAccessDenied:
            return self._fail("access_denied", "calendar access denied")
        except CalendarRejected:
            return self._fail("invalid_arguments", "invalid calendar request")
        except Exception:
            return self._fail("internal_error", "internal_error")
        try:
            raw = self._client.delete_event(
                calendar_id, event_id, actor=ctx["bot_id"],
                principal_owner=ctx["principal_owner"])
        except Exception:
            raw = None
        if type(raw) is not dict or raw.get("ok") is not True:
            return self._redact_result(self._error_result(raw))
        return self._redact_result({
            "ok": True,
            "calendarId": calendar_id,
            "id": event_id,
            "deleted": True,
        })
