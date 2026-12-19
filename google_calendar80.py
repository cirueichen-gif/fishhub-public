"""Google Calendar v3 and iCalendar adapter.

The adapter supports read actions and, through an injected write-capable
transport, create_event/update_event/delete_event.  The default
``UrllibTransport`` remains GET-only; the FishHub host uses its loopback
transport for the configured calendar endpoint.
"""
import http.client
import ipaddress
import json
import re
import socket
import sqlite3
import ssl
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from typing import Mapping, Protocol
from urllib.error import HTTPError
from urllib.parse import quote, urlencode, urlsplit, urlunsplit
from urllib.request import (
    HTTPRedirectHandler, ProxyHandler, Request, build_opener,
)

from workspace_tools78 import CalendarReader78, TAIPEI, validate_db_path

API = "https://www.googleapis.com/calendar/v3"
TZ = "Asia/Taipei"
ICS_LIMIT = 5 * 1024 * 1024
JSON_LIMIT = 16 * 1024 * 1024
MAX_PAGES = 1000
MARKER_KEY = "fishhubCreatedBy"
_WRITE_STATUSES = frozenset({200, 201, 204})
_MAX_TITLE = 200
_MAX_NOTES = 4000
_MAX_LOCATION = 300
_MAX_EVENT_ID = 1024


@dataclass(frozen=True)
class Response:
    status: int
    headers: Mapping[str, str] = field(repr=False)
    json: object = field(default=None, repr=False)
    text: str | bytes | None = field(default=None, repr=False)


class Transport(Protocol):
    def request(self, method, url, headers, params, body) -> Response: ...


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class CalendarError(Exception):
    def __init__(self, code, *, status=None, retry_after=None):
        super().__init__(code)
        self.code = code
        self.status = status
        self.retry_after = retry_after

    def result(self):
        result = {"ok": False, "code": self.code, "error": self.code}
        if self.status is not None:
            result["status"] = self.status
        if self.retry_after is not None:
            result["retryAfter"] = self.retry_after
        return result


class UrllibTransport:
    """Google HTTPS via urllib. ICS connections use DNS-validated IPs directly."""

    def __init__(self, *, timeout=10):
        self.timeout = _timeout(timeout)
        self._opener = build_opener(ProxyHandler({}), _NoRedirect())

    def request(self, method, url, headers, params, body):
        if method != "GET" or body is not None or not url.startswith(API + "/"):
            raise CalendarError("denied")
        request = Request(url + "?" + urlencode(params), headers=headers, method="GET")
        try:
            response = self._opener.open(request, timeout=self.timeout)
        except HTTPError as exc:
            with exc:
                return Response(exc.code, dict(exc.headers.items()))
        with response:
            return Response(
                response.status, dict(response.headers.items()),
                text=_read_bounded(response, JSON_LIMIT),
            )

    def fetch_ics(self, url, *, addresses, timeout, max_bytes):
        target = urlsplit(url)
        secure = target.scheme == "https"
        port = target.port or (443 if secure else 80)
        connection_args = {"port": port, "timeout": timeout}
        if secure:
            connection_args["context"] = ssl.create_default_context()
        connection_type = http.client.HTTPSConnection if secure else http.client.HTTPConnection
        route = urlunsplit(("", "", target.path or "/", target.query, ""))
        for address in addresses:
            with closing(connection_type(target.hostname, **connection_args)) as connection:
                # The URL hostname remains the HTTP Host and TLS verification name.
                connection._create_connection = (
                    lambda destination, deadline, source, ip=address:
                    socket.create_connection((ip, destination[1]), deadline, source)
                )
                try:
                    connection.connect()
                except (TimeoutError, ssl.SSLError):
                    raise
                except OSError:
                    continue
                connection.request("GET", route, headers={"Accept": "text/calendar"})
                with connection.getresponse() as response:
                    headers = dict(response.getheaders())
                    content = _read_bounded(response, max_bytes) if response.status == 200 else None
                    return Response(response.status, headers, text=content)
        raise CalendarError("transport_error")


def _timeout(value):
    if type(value) not in (int, float) or not 0 < value <= 60:
        raise ValueError("invalid timeout")
    return value


def _read_bounded(response, limit):
    length = response.getheader("Content-Length") if hasattr(response, "getheader") else (
        response.headers.get("Content-Length")
    )
    if length and length.isascii() and length.isdecimal() and int(length) > limit:
        raise CalendarError("too_large")
    raw = response.read(limit + 1)
    if len(raw) > limit:
        raise CalendarError("too_large")
    return raw


def _resolve(host, port):
    return [result[4][0] for result in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)]


def _public_ip(address):
    if not address.is_global or address.is_multicast or address.is_reserved:
        return False
    if address.version == 4:
        return True
    # Restrict to native global unicast. Exclude transition and special-purpose space.
    return (
        address.scope_id is None
        and address in ipaddress.ip_network("2000::/3")
        and not any(address in ipaddress.ip_network(block) for block in (
            "2001::/23", "2001:db8::/32", "2002::/16", "3fff::/20",
        ))
    )


def _checked_ics_url(url, resolver):
    if not isinstance(url, str) or not url or any(
        ord(char) <= 32 or ord(char) >= 127 or char == "\\" for char in url
    ):
        raise CalendarError("unsafe_url")
    try:
        parsed = urlsplit(url)
        hostname = parsed.hostname
        port = parsed.port
        if (
            parsed.scheme not in ("http", "https") or not hostname or parsed.fragment
            or parsed.username is not None or parsed.password is not None
            or "%" in hostname or port == 0
        ):
            raise CalendarError("unsafe_url")
        hostname = hostname.rstrip(".")
        if hostname == "localhost" or hostname.endswith((".localhost", ".local", ".internal")):
            raise CalendarError("unsafe_url")
        try:
            addresses = [ipaddress.ip_address(hostname)]
        except ValueError:
            addresses = [ipaddress.ip_address(value) for value in resolver(
                hostname, port or (443 if parsed.scheme == "https" else 80)
            )]
        if not addresses or not all(_public_ip(address) for address in addresses):
            raise CalendarError("unsafe_url")
        authority = f"[{hostname}]" if ":" in hostname else hostname
        if port is not None:
            authority += f":{port}"
        normalized = urlunsplit((parsed.scheme, authority, parsed.path, parsed.query, ""))
        return normalized, tuple(dict.fromkeys(map(str, addresses)))
    except (ValueError, TypeError, UnicodeError):
        raise CalendarError("unsafe_url") from None


def _retry_after(headers, secret):
    for key, value in headers.items():
        if key.lower() == "retry-after" and isinstance(value, str):
            if not value.isascii() or not value.isdecimal():
                return None
            if secret is not None and _secret_pattern(secret).search(value):
                return None
            try:
                return int(value)
            except ValueError:
                return None
    return None


def _check_status(response, *, secret=None):
    status = response.status
    if type(status) is not int or not 100 <= status <= 599:
        raise CalendarError("bad_response")
    if status == 200:
        return
    code = {401: "unauthorized", 403: "forbidden", 410: "gone", 429: "rate_limited"}.get(
        status, "upstream_error" if status >= 500 else "http_error"
    )
    retry = _retry_after(response.headers, secret) if status == 429 else None
    raise CalendarError(code, status=status, retry_after=retry)


def _secret_pattern(secret):
    # Tokens are printable ASCII. A URL may escape any byte, even an unreserved
    # character. Fold case only inside each escape, never in the token itself.
    parts = []
    for char in secret:
        literal = re.escape(char)
        escaped = f"(?i:%{ord(char):02x})"
        parts.append(f"(?:{escaped}|{literal})")
    return re.compile("".join(parts))


def _redact(value, secret):
    if isinstance(value, str):
        # The all-non-ASCII marker cannot match a token or join its fragments.
        return _secret_pattern(secret).sub("［已遮罩］", value)
    elif isinstance(value, list):
        value = [_redact(item, secret) for item in value]
    elif isinstance(value, dict):
        value = {key: _redact(item, secret) for key, item in value.items()}
    return value


def _identifier(value):
    if not isinstance(value, str) or not value.strip() or any(ord(char) < 32 for char in value):
        raise CalendarError("bad_args")
    return value


def _aware(value):
    dt = value if isinstance(value, datetime) else datetime.fromisoformat(value)
    if dt.utcoffset() is None:
        raise ValueError("offset required")
    return dt.astimezone(TAIPEI)


def _bound(value):
    try:
        if isinstance(value, str) and len(value) == 10:
            value = date.fromisoformat(value)
        if isinstance(value, date) and not isinstance(value, datetime):
            return datetime.combine(value, time.min, TAIPEI)
        return _aware(value)
    except (TypeError, ValueError, OverflowError):
        raise CalendarError("bad_time") from None


def _google_time(value):
    if "dateTime" in value:
        return _aware(value["dateTime"]), False
    day = date.fromisoformat(value["date"])
    return datetime.combine(day, time.min, TAIPEI), True


def _text_fields(row, keys):
    return {out: row[in_] if isinstance(row.get(in_), str) else "" for out, in_ in keys.items()}


def _google_event(row, event_id):
    try:
        start, all_day = _google_time(row["start"])
        end, end_all_day = _google_time(row["end"])
        if end < start or all_day != end_all_day:
            raise ValueError("invalid interval")
    except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
        raise CalendarError("bad_response") from None
    return {
        "id": event_id, "start": start, "end": end, "all_day": all_day,
        **_text_fields(row, {"title": "summary", "notes": "description", "location": "location"}),
    }


def _google_events(rows):
    events = {}
    for row in rows:
        event_id = row.get("id")
        if not isinstance(event_id, str) or not event_id:
            raise CalendarError("bad_response")
        if isinstance(row.get("status"), str) and row["status"].lower() == "cancelled":
            events[event_id] = None
        else:
            events[event_id] = _google_event(row, event_id)
    changes = sorted((event for event in events.values() if event), key=lambda e: (e["start"], e["id"]))
    return changes, sorted(event_id for event_id, event in events.items() if event is None)


def _write_time(value):
    """Return (aware datetime, Google time object, all_day) for writes."""
    try:
        if isinstance(value, str) and len(value) == 10:
            day = date.fromisoformat(value)
            return (
                datetime.combine(day, time.min, TAIPEI),
                {"date": day.isoformat()},
                True,
            )
        if isinstance(value, date) and not isinstance(value, datetime):
            return (
                datetime.combine(value, time.min, TAIPEI),
                {"date": value.isoformat()},
                True,
            )
        dt = _aware(value)
        return dt, {"dateTime": dt.isoformat()}, False
    except (TypeError, ValueError, OverflowError):
        raise CalendarError("bad_time") from None


def _event_times(start, end, all_day=None):
    if all_day is not None and type(all_day) is not bool:
        raise CalendarError("bad_args")
    start_dt, start_body, start_all_day = _write_time(start)
    end_dt, end_body, end_all_day = _write_time(end)
    if start_all_day != end_all_day or end_dt <= start_dt:
        raise CalendarError("bad_time")
    if all_day is not None and all_day != start_all_day:
        raise CalendarError("bad_args")
    return start_body, end_body, start_all_day


def _write_text(value, field, limit, *, allow_multiline=False):
    if type(value) is not str or len(value) > limit:
        raise CalendarError("bad_args")
    for char in value:
        code = ord(char)
        if code == 127 or (code < 32 and not (
                allow_multiline and char in "\n\r\t")):
            raise CalendarError("bad_args")
    return value


def _write_event_id(value):
    value = _identifier(value)
    if (len(value) > _MAX_EVENT_ID or value in (".", "..")
            or "/" in value or "\\" in value):
        raise CalendarError("bad_args")
    return value


def _event_marker(event):
    if type(event) is not dict:
        return None
    extended = event.get("extendedProperties")
    if type(extended) is not dict:
        return None
    private = extended.get("private")
    if type(private) is not dict:
        return None
    marker = private.get(MARKER_KEY)
    return marker if type(marker) is str and marker else None


def _private_properties(event):
    if type(event) is not dict:
        return None
    extended = event.get("extendedProperties")
    if type(extended) is not dict:
        return None
    private = extended.get("private")
    return dict(private) if type(private) is dict else None


class _SyncState:
    def __init__(self, path):
        self.path = validate_db_path(path)

    @contextmanager
    def _connection(self):
        with closing(sqlite3.connect(validate_db_path(self.path), timeout=10)) as db:
            row = db.execute("PRAGMA journal_mode=PERSIST").fetchone()
            if not row or row[0].lower() != "persist":
                raise CalendarError("state_error")
            with db:
                db.execute(
                    "CREATE TABLE IF NOT EXISTS calendar80_sync ("
                    "workspace TEXT NOT NULL, calendar_id TEXT NOT NULL, "
                    "cursor TEXT, generation INTEGER NOT NULL, PRIMARY KEY (workspace, calendar_id))"
                )
                yield db

    @staticmethod
    def _read(db, key):
        return db.execute(
            "SELECT cursor, generation FROM calendar80_sync WHERE workspace=? AND calendar_id=?", key
        ).fetchone() or (None, 0)

    def read(self, key):
        with self._connection() as db:
            return self._read(db, key)

    def write(self, key, generation, cursor):
        with self._connection() as db:
            db.execute("BEGIN IMMEDIATE")
            if self._read(db, key)[1] != generation:
                raise CalendarError("sync_conflict")
            db.execute(
                "INSERT INTO calendar80_sync VALUES (?, ?, ?, ?) "
                "ON CONFLICT(workspace, calendar_id) DO UPDATE SET "
                "cursor=excluded.cursor, generation=excluded.generation",
                (*key, cursor, generation + 1),
            )
        return generation + 1


class GoogleCalendar80:
    """Calendar v3 adapter. Workspace IDs must come from the trusted host."""

    def __init__(self, token_provider=None, *, transport=None, state_path=None,
                 resolver=None, ics_transport=None, timeout=10):
        self._token_provider = token_provider
        self._timeout = _timeout(timeout)
        self._transport = transport if transport is not None else UrllibTransport(timeout=timeout)
        self._ics_transport = ics_transport if ics_transport is not None else self._transport
        self._resolver = resolver if resolver is not None else _resolve
        self._state = _SyncState(state_path) if state_path is not None else None

    def _token(self):
        provider = self._token_provider
        try:
            token = provider() if callable(provider) else provider.get_token()
        except Exception:
            raise CalendarError("token_unavailable") from None
        if not isinstance(token, str) or not token or any(not 33 <= ord(char) <= 126 for char in token):
            raise CalendarError("token_unavailable")
        return token

    def _request(self, path, params, secret):
        try:
            response = self._transport.request(
                "GET", API + path, {"Authorization": "Bearer " + secret, "Accept": "application/json"},
                dict(params), None,
            )
        except TimeoutError:
            raise CalendarError("timeout") from None
        except Exception:
            raise CalendarError("transport_error") from None
        if type(response) is not Response:
            raise CalendarError("bad_response")
        _check_status(response, secret=secret)
        try:
            data = response.json if response.json is not None else json.loads(response.text)
        except (ValueError, TypeError, RecursionError):
            raise CalendarError("bad_response") from None
        if not isinstance(data, dict):
            raise CalendarError("bad_response")
        return data

    def _pages(self, path, params, secret):
        query = dict(params)
        seen = set()
        rows = []
        for _ in range(MAX_PAGES):
            page = self._request(path, query, secret)
            items = page.get("items", [])
            if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
                raise CalendarError("bad_response")
            rows.extend(items)
            page_token = page.get("nextPageToken")
            if page_token is None or page_token == "":
                return rows, page.get("nextSyncToken")
            if (
                not isinstance(page_token, str) or page_token in seen
                or _redact(page_token, secret) != page_token
            ):
                raise CalendarError("bad_pagination")
            seen.add(page_token)
            query["pageToken"] = page_token
        raise CalendarError("bad_pagination")

    @staticmethod
    def _events_path(calendar_id):
        calendar_id = _identifier(calendar_id)
        if calendar_id in (".", ".."):
            raise CalendarError("bad_args")
        return "/calendars/" + quote(calendar_id, safe="") + "/events"

    @classmethod
    def _event_path(cls, calendar_id, event_id):
        return cls._events_path(calendar_id) + "/" + quote(
            _write_event_id(event_id), safe="")

    @staticmethod
    def _event_params(max_results):
        if type(max_results) is not int or not 1 <= max_results <= 2500:
            raise CalendarError("bad_args")
        return {"singleEvents": "true", "timeZone": TZ, "maxResults": max_results}

    def list_calendars(self):
        try:
            secret = self._token()
            rows, _ = self._pages("/users/me/calendarList", {"minAccessRole": "reader"}, secret)
            calendars = [_text_fields(row, {
                "id": "id", "title": "summary", "time_zone": "timeZone", "access_role": "accessRole",
            }) for row in rows]
            return {"ok": True, "calendars": _redact(calendars, secret)}
        except CalendarError as exc:
            return exc.result()
        except Exception:
            return CalendarError("bad_response").result()

    def list_events(self, calendar_id, time_min, time_max, *, max_results=250):
        try:
            path = self._events_path(calendar_id)
            start, end = _bound(time_min), _bound(time_max)
            if end <= start:
                raise CalendarError("bad_range")
            params = self._event_params(max_results)
            params.update(timeMin=start.isoformat(), timeMax=end.isoformat())
            secret = self._token()
            rows, _ = self._pages(path, params, secret)
            events, _ = _google_events(rows)
            return {"ok": True, "events": _redact(events, secret)}
        except CalendarError as exc:
            return exc.result()
        except Exception:
            return CalendarError("bad_response").result()

    def _write_request(self, method, path, secret, payload=None):
        headers = {
            "Authorization": "Bearer " + secret,
            "Accept": "application/json",
        }
        body = None
        if payload is not None:
            try:
                body = json.dumps(
                    payload, ensure_ascii=False, allow_nan=False,
                    separators=(",", ":"),
                ).encode("utf-8")
            except (TypeError, ValueError, RecursionError):
                raise CalendarError("bad_args") from None
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(body))
        try:
            response = self._transport.request(
                method, API + path, headers, {}, body,
            )
        except TimeoutError:
            raise CalendarError("timeout") from None
        except Exception:
            raise CalendarError("transport_error") from None
        if type(response) is not Response:
            raise CalendarError("bad_response")
        status = response.status
        if type(status) is not int or not 100 <= status <= 599:
            raise CalendarError("bad_response")
        if status not in _WRITE_STATUSES:
            _check_status(response, secret=secret)
        if status == 204:
            return None
        try:
            data = response.json if response.json is not None else json.loads(
                response.text)
        except (ValueError, TypeError, RecursionError):
            raise CalendarError("bad_response") from None
        if type(data) is not dict:
            raise CalendarError("bad_response")
        return data

    def _check_event_access(self, existing, actor, principal_owner):
        if principal_owner is True:
            return
        marker = _event_marker(existing)
        if marker is None or actor is None or marker != actor:
            raise CalendarError("not_owned")

    def create_event(self, calendar_id, start=None, end=None, *, title="",
                     notes="", location="", created_by=None, all_day=None):
        """Create an event tagged with fishhubCreatedBy=<created_by>."""
        try:
            path = self._events_path(calendar_id)
            creator = _identifier(created_by)
            if len(creator) > 256:
                raise CalendarError("bad_args")
            title = _write_text(title, "title", _MAX_TITLE)
            notes = _write_text(notes, "notes", _MAX_NOTES,
                                allow_multiline=True)
            location = _write_text(location, "location", _MAX_LOCATION)
            start_body, end_body, _ = _event_times(start, end, all_day)
            payload = {
                "summary": title,
                "start": start_body,
                "end": end_body,
                "extendedProperties": {
                    "private": {MARKER_KEY: creator},
                },
            }
            if notes:
                payload["description"] = notes
            if location:
                payload["location"] = location
            secret = self._token()
            data = self._write_request("POST", path, secret, payload)
            event_id = data.get("id") if type(data) is dict else None
            if type(event_id) is not str or not event_id:
                raise CalendarError("bad_response")
            event = _google_event(data, event_id)
            return _redact({"ok": True, "event": event}, secret)
        except CalendarError as exc:
            return exc.result()
        except Exception:
            return CalendarError("bad_response").result()

    def update_event(self, calendar_id, event_id, *, title=None, notes=None,
                     location=None, start=None, end=None, actor=None,
                     principal_owner=False):
        """Patch an event only when it was created by actor, or by the owner."""
        try:
            path = self._event_path(calendar_id, event_id)
            if type(principal_owner) is not bool:
                raise CalendarError("bad_args")
            actor_id = _identifier(actor) if actor is not None else None
            patch = {}
            if title is not None:
                patch["summary"] = _write_text(
                    title, "title", _MAX_TITLE)
            if notes is not None:
                patch["description"] = _write_text(
                    notes, "notes", _MAX_NOTES, allow_multiline=True)
            if location is not None:
                patch["location"] = _write_text(
                    location, "location", _MAX_LOCATION)
            if start is not None or end is not None:
                if start is None or end is None:
                    raise CalendarError("bad_args")
                start_body, end_body, _ = _event_times(start, end)
                patch["start"] = start_body
                patch["end"] = end_body
            if not patch:
                raise CalendarError("bad_args")
            secret = self._token()
            existing = self._request(path, {}, secret)
            self._check_event_access(existing, actor_id, principal_owner)
            private = _private_properties(existing)
            if private is not None:
                patch["extendedProperties"] = {"private": private}
            data = self._write_request("PATCH", path, secret, patch)
            result_id = data.get("id") if type(data) is dict else None
            if type(result_id) is not str or not result_id:
                raise CalendarError("bad_response")
            event = _google_event(data, result_id)
            return _redact({"ok": True, "event": event}, secret)
        except CalendarError as exc:
            return exc.result()
        except Exception:
            return CalendarError("bad_response").result()

    def delete_event(self, calendar_id, event_id, *, actor=None,
                     principal_owner=False):
        """Delete an event only when it was created by actor, or by the owner."""
        try:
            path = self._event_path(calendar_id, event_id)
            if type(principal_owner) is not bool:
                raise CalendarError("bad_args")
            actor_id = _identifier(actor) if actor is not None else None
            secret = self._token()
            existing = self._request(path, {}, secret)
            self._check_event_access(existing, actor_id, principal_owner)
            self._write_request("DELETE", path, secret, None)
            return _redact({
                "ok": True, "id": _write_event_id(event_id),
                "deleted": True,
            }, secret)
        except CalendarError as exc:
            return exc.result()
        except Exception:
            return CalendarError("bad_response").result()

    def sync(self, workspace, calendar_id):
        """First run or reset returns a snapshot. Subsequent runs return changes."""
        try:
            path = self._events_path(calendar_id)
            key = (_identifier(workspace), calendar_id)
            if self._state is None:
                raise CalendarError("state_required")
            params = self._event_params(250)
            params["showDeleted"] = "true"
            secret = self._token()
            cursor, generation = self._state.read(key)
            if cursor is not None and _redact(cursor, secret) != cursor:
                generation = self._state.write(key, generation, cursor=None)
                cursor = None
            try:
                query = {**params, "syncToken": cursor} if cursor is not None else params
                rows, next_cursor = self._pages(path, query, secret)
            except CalendarError as exc:
                if exc.code != "gone" or cursor is None:
                    raise
                generation = self._state.write(key, generation, None)
                cursor = None
                rows, next_cursor = self._pages(path, params, secret)
            if not isinstance(next_cursor, str) or not next_cursor or _redact(next_cursor, secret) != next_cursor:
                raise CalendarError("bad_response")
            events, removed = _google_events(rows)
            result = _redact({"events": events, "removed_ids": removed}, secret)
            self._state.write(key, generation, next_cursor)
            return {"ok": True, "full": cursor is None, **result}
        except CalendarError as exc:
            return exc.result()
        except (sqlite3.Error, OSError):
            return CalendarError("state_error").result()
        except Exception:
            return CalendarError("bad_response").result()

    def fetch_ics(self, url, *, time_min=None, time_max=None):
        try:
            today = datetime.now(TAIPEI).date()
            start = _bound(today if time_min is None else time_min)
            end = _bound(start + timedelta(days=90) if time_max is None else time_max)
            if end <= start or end - start > timedelta(days=366):
                raise CalendarError("bad_range")
            safe_url, addresses = _checked_ics_url(url, self._resolver)
            response = self._ics_transport.fetch_ics(
                safe_url, addresses=addresses, timeout=self._timeout, max_bytes=ICS_LIMIT,
            )
            _check_status(response)
            content = response.text
            if isinstance(content, str):
                content = content.encode("utf-8")
            if not isinstance(content, bytes):
                raise CalendarError("bad_response")
            if len(content) > ICS_LIMIT:
                raise CalendarError("too_large")
            reader = CalendarReader78(content.decode("utf-8-sig"))
            events = {}
            for row in reader.list_events(start, end):
                event_id = row["id"]
                begins = _aware(row["start"])
                if row.get("recurring"):
                    event_id += "@" + begins.isoformat()
                events[event_id] = {
                    "id": event_id, "start": begins, "end": _aware(row["end"]),
                    "all_day": row["all_day"],
                    **_text_fields(row, {"title": "title", "notes": "notes", "location": "location"}),
                }
            return {
                "ok": True, "events": sorted(events.values(), key=lambda e: (e["start"], e["id"])),
                "truncated": reader.truncated, "skipped": len(reader.skipped),
                "warnings": len(reader.warnings),
            }
        except TimeoutError:
            return CalendarError("timeout").result()
        except CalendarError as exc:
            # Injected transports and resolvers are not a source of public error text.
            codes = {"unsafe_url", "too_large", "bad_range", "bad_time", "bad_response", "transport_error"}
            if exc.status is not None and type(exc.status) is int and 100 <= exc.status <= 599:
                return CalendarError("http_error", status=exc.status).result()
            return CalendarError(exc.code if type(exc.code) is str and exc.code in codes else "ics_error").result()
        except (OSError, AttributeError):
            return CalendarError("transport_error").result()
        except Exception:
            return CalendarError("ics_error").result()

    def run(self, action, **kwargs):
        """Allowlisted dispatch. Every other action is denied."""
        operations = {
            "list_calendars": self.list_calendars, "list_events": self.list_events,
            "sync": self.sync, "fetch_ics": self.fetch_ics,
            "create_event": self.create_event, "update_event": self.update_event,
            "delete_event": self.delete_event,
        }
        if not isinstance(action, str) or action not in operations:
            return CalendarError("denied").result()
        try:
            return operations[action](**kwargs)
        except TypeError:
            return CalendarError("bad_args").result()
