"""Loopback HTTP JSON + SSE event API for #41 Home (Step 93).

Read-only HTTP surface over EventLog92: cursor-paginated JSON and a live SSE
stream with reconnect cursor, heartbeat and bounded concurrent streams.
Loopback-only bind, literal Host allowlist, bearer token auth, fixed error
messages, suppressed request logging and no token/payload echo.

Step 125: when the authenticate hook also offers ``principal(token)``, a
person credential is accepted on the four message routes only (read and post
room/thread messages); every other route answers 403 to a person. The speaker
kind always comes from the credential, never from the body.

Step 126: every room/thread message written here (and a new thread's first
message) appends one reference-only "message" event, and the reply carries
eventSeq (null if the append failed; the message itself is kept). The stream
honours a standard Last-Event-ID header for reconnects, using the later of
it and ?after=. The owner person may also read /api/v1/events and the stream;
other persons stay on the message routes.

Step 131 (G2): with ``owner_reads`` (the default) the owner person may also
read /api/v1/rooms, /api/v1/threads and /api/v1/state for the whole
workspace and open a thread with POST /api/v1/threads (body adds "botId").
``owner_reads=False`` puts the owner back on the Step 126 routes, for a Home
that reads the lists with its own read-only bot credential instead.

Step 133: optional trusted-host hook ``on_thread_message(workspace, result)``
is called after a new thread message is stored and its message event is
appended. It is injected through the constructor only (never through HTTP),
skips delivery retries the store deduped, and failures in the hook never fail
the stored message response. The hook must return quickly (queue the work).

Step 133 RC3: ``durable_reply_owner`` (trusted constructor only) makes the
store insert a durable pending reply job in the same SQLite transaction as
the owner's new thread message (including a new thread's first message).
``durable_reply_bot`` optionally limits those jobs to one designated bot's
threads. Body fields can never set either; bots and guests never create such
jobs.

Step 161: with ``owner_manages`` (default off on EventApi93 for backwards
compatibility; SessionDaemon112/host assembly turn it on by default), the
owner person may create rooms and manage rooms and threads in their own
workspace. The verified ``is_owner`` flag is passed to the store wrappers;
member bots keep their chief/member permission rules unchanged.
"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from math import isfinite
import hmac
import json
import re
import select
import socket
import threading
import time
import urllib.parse

from eventstream92 import CursorExpired, EventLog92, SSE_HEADERS, format_sse_batch
from foldercreate122 import create_folder_api
from idle_backoff156 import (
    IdleBackoff156,
    drop_wake_event,
    new_wake_event,
    notify_wake,
)
from identity125 import BOT, PERSON, Principal125, sender_id
from listapi120 import list_folders_page, list_rooms_page, list_threads_page
from message_events126 import emit_message
from message_delta160 import event_visible_to_principal
from messagepage97 import room_messages_page, thread_messages_page
from messagewrite102 import post_room_message, post_thread_message
from ownerread131 import owner_create_thread, owner_rooms_page, owner_threads_page
from owner_approval137 import (
    ApprovalConflict137,
    ApprovalNotFound137,
    ApprovalNotReady137,
)
from memory_write146 import ProposalConflict146, ProposalNotFound146
from roommanage108 import manage_room
from roomwrite107 import create_room
from threadcreate105 import create_thread
from threadmanage119 import manage_thread
from usage_host82 import _identity
from usage_ledger63 import _db_path
from work_dispatch139 import (
    DispatchConflict139,
    DispatchError,
    DispatchNotFound139,
)
from schedules141 import ScheduleError, ScheduleNotFound141

_TOKEN_RE = re.compile(r"[A-Za-z0-9._~+/=-]{16,512}")
_AFTER_RE = re.compile(r"[0-9]{1,15}")
_ROOM_MSG_RE = re.compile(r"/api/v1/rooms/([A-Za-z0-9_-]{1,80})/messages")
_ROOM_MANAGE_RE = re.compile(r"/api/v1/rooms/([A-Za-z0-9_-]{1,80})/manage")
_THREAD_MSG_RE = re.compile(r"/api/v1/threads/([A-Za-z0-9_-]{1,80})/messages")
_THREAD_MANAGE_RE = re.compile(r"/api/v1/threads/([A-Za-z0-9_-]{1,80})/manage")
_APPROVAL_RE = re.compile(r"/api/v1/approvals/([A-Za-z0-9_-]{1,100})")
_APPROVAL_DECISION_RE = re.compile(
    r"/api/v1/approvals/([A-Za-z0-9_-]{1,100})/decision")
_APPROVAL_RESULT_RE = re.compile(
    r"/api/v1/approvals/([A-Za-z0-9_-]{1,100})/result")
_THREAD_USAGE_RE = re.compile(
    r"/api/v1/threads/([A-Za-z0-9_-]{1,80})/usage")
_DISPATCH_ID_RE = re.compile(r"/api/v1/dispatches/([A-Za-z0-9_-]{1,100})")
_SCHEDULE_ID_RE = re.compile(r"/api/v1/schedules/([A-Za-z0-9_-]{1,100})")
_SCHEDULE_ACTION_RE = re.compile(
    r"/api/v1/schedules/([A-Za-z0-9_-]{1,100})/"
    r"(pause|resume|update|delete|run)")
_NOTIFICATION_ACK_RE = re.compile(
    r"/api/v1/notifications/([A-Za-z0-9_-]{1,120})/ack")
_MEMORY_PROPOSAL_RE = re.compile(
    r"/api/v1/memory-proposals/([A-Za-z0-9_-]{1,100})")
_MEMORY_PROPOSAL_DECISION_RE = re.compile(
    r"/api/v1/memory-proposals/([A-Za-z0-9_-]{1,100})/decision")
_MAX_AFTER = 10 ** 12
_EVENT_PATHS = ("/api/v1/events", "/api/v1/events/stream")
_OWNER_READ_PATHS = ("/api/v1/rooms", "/api/v1/threads", "/api/v1/state")
_MAX_WRITE_BODY = 16384
_MAX_DRAIN_BODY = 262144


class _EventHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def handle_error(self, request, client_address):
        return


class _EventHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "FishHubEvents/1"
    sys_version = ""
    timeout = 10.0

    def version_string(self):
        return self.server_version

    def log_message(self, format, *args):
        return

    @property
    def owner(self):
        return self.server.owner

    def _send(self, code, payload, extra=None):
        self._discard_unread_body()
        raw = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Connection", "close")
        for key, value in (extra or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(raw)
        self.close_connection = True

    def _discard_unread_body(self):
        if getattr(self, "_body_read", False):
            return
        self._body_read = True
        values = self.headers.get_all("Content-Length") or []
        if len(values) != 1:
            return
        raw_len = values[0].strip()
        if len(raw_len) > 10 or not raw_len.isascii() or not raw_len.isdigit():
            return
        length = int(raw_len)
        if not 0 < length <= _MAX_DRAIN_BODY:
            return
        try:
            self.rfile.read(length)
        except Exception:
            return

    def _read_json_dict(self):
        values = self.headers.get_all("Content-Length") or []
        if len(values) != 1:
            self._send(400, {"ok": False, "error": "invalid content length"})
            return None
        raw_len = values[0].strip()
        if len(raw_len) > 10 or not raw_len.isascii() or not raw_len.isdigit():
            self._send(400, {"ok": False, "error": "invalid content length"})
            return None
        length = int(raw_len)
        if length > _MAX_WRITE_BODY:
            self._send(413, {"ok": False, "error": "body too large"})
            return None
        if length == 0:
            self._body_read = True
            self._send(400, {"ok": False, "error": "invalid JSON body"})
            return None
        self._body_read = True
        try:
            body = self.rfile.read(length)
            if len(body) != length:
                raise OSError("short body")
        except OSError:
            self._send(400, {"ok": False, "error": "invalid JSON body"})
            return None
        try:
            data = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError):
            self._send(400, {"ok": False, "error": "invalid JSON body"})
            return None
        if type(data) is not dict:
            self._send(400, {"ok": False, "error": "JSON object required"})
            return None
        return data

    def _host_ok(self):
        values = self.headers.get_all("Host") or []
        if len(values) != 1 or len(values[0]) > 128:
            return False
        return values[0].strip().lower() in self.owner._allowed_hosts

    def _authorized(self):
        self._principal = None
        self._principal_kind = BOT
        self._principal_owner = False
        values = self.headers.get_all("Authorization") or []
        if len(values) != 1 or not values[0].startswith("Bearer "):
            return False
        candidate = values[0][len("Bearer "):]
        if not candidate or any(ch.isspace() for ch in candidate):
            return False
        if self.owner._authenticate is not None:
            principal_hook = getattr(self.owner._authenticate, "principal", None)
            if callable(principal_hook):
                try:
                    identity = principal_hook(candidate)
                    if type(identity) is not tuple or len(identity) != 2:
                        return False
                    ws, who = identity
                    if not isinstance(who, Principal125):
                        return False
                    if _identity(ws) != self.owner.workspace:
                        return False
                    _identity(who.id)
                    self._principal = (ws, who.id)
                    self._principal_kind = who.kind
                    self._principal_owner = who.is_owner
                    return True
                except Exception:
                    return False
            try:
                identity = self.owner._authenticate(candidate)
                if type(identity) is not tuple or len(identity) != 2:
                    return False
                ws, bot = identity
                if _identity(ws) != self.owner.workspace:
                    return False
                _identity(bot)
                self._principal = (ws, bot)
                return True
            except Exception:
                return False
        try:
            cand_bytes = candidate.encode("utf-8")
            token_bytes = self.owner._token_bytes
        except (AttributeError, UnicodeEncodeError):
            return False
        return hmac.compare_digest(cand_bytes, token_bytes)

    def _guard(self):
        if not self._host_ok():
            self._send(400, {"ok": False, "error": "invalid host"})
            return False
        if not self._authorized():
            self._send(401, {"ok": False, "error": "unauthorized"},
                       {"WWW-Authenticate": "Bearer"})
            return False
        return True

    def _person_route_ok(self, message_route):
        """A person credential reaches only the message routes (Step 125)."""
        if getattr(self, "_principal_kind", BOT) == PERSON and not message_route:
            self._send(403, {"ok": False, "error": "forbidden"})
            return False
        return True

    def _owner_reads(self):
        """Step 131: the owner person may read the lists and open threads."""
        return (getattr(self, "_principal_kind", BOT) == PERSON
                and getattr(self, "_principal_owner", False) is True
                and self.owner._owner_reads is True)

    def _owner_manages(self):
        """Step 161: the verified owner person may manage their workspace."""
        return (self._owner_reads()
                and self.owner._owner_manages is True)

    def _query(self, allowed):
        try:
            parsed = urllib.parse.urlsplit(self.path)
        except ValueError:
            return None, None
        if parsed.fragment or ("?" in self.path and not parsed.query):
            return None, None
        try:
            pairs = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True,
                                           strict_parsing=bool(parsed.query))
        except ValueError:
            return parsed.path, None
        params = {}
        for key, value in pairs:
            if key not in allowed or key in params:
                return parsed.path, None
            params[key] = value
        return parsed.path, params

    def _after(self, params, default=0):
        raw = params.get("after", str(default))
        if not _AFTER_RE.fullmatch(raw):
            return None
        value = int(raw)
        if value > _MAX_AFTER:
            return None
        return value

    def _last_event_id(self):
        """Step 126: standard SSE resume. None if absent, False if invalid."""
        values = self.headers.get_all("Last-Event-ID") or []
        if not values:
            return None
        if len(values) != 1:
            return False
        raw = values[0].strip()
        if not _AFTER_RE.fullmatch(raw):
            return False
        value = int(raw)
        if value > _MAX_AFTER:
            return False
        return value

    def _announce(self, scope, message):
        return emit_message(self.owner.log, workspace=self.owner.workspace,
                            scope=scope, result=message)

    def _event_visible(self, event):
        try:
            return event_visible_to_principal(
                event, rooms_path=self.owner._rooms_path,
                workspace=self.owner.workspace,
                principal_present=self._principal is not None,
                principal_kind=getattr(self, "_principal_kind", BOT),
                principal_id=(self._principal[1]
                              if self._principal is not None else None),
                is_owner=bool(getattr(self, "_principal_owner", False)))
        except Exception:
            kind = event.get("kind") if type(event) is dict else None
            data = event.get("data") if type(event) is dict else None
            if kind in ("message.delta", "message.delta.done"):
                return False
            if (kind == "message" and type(data) is dict
                    and data.get("scope") == "thread"):
                return self._principal is None
            return True

    def _visible_events_page(self, after, limit):
        first = self.owner.log.read(
            workspace=self.owner.workspace, after=after, limit=limit)
        visible = [e for e in first["events"] if self._event_visible(e)]
        if len(visible) == len(first["events"]):
            return first
        result = dict(first)
        result["events"] = visible
        cursor = (first["events"][-1]["seq"] if first["events"] else after)
        has_more = first["hasMore"]
        while has_more and len(visible) < limit:
            page = self.owner.log.read(
                workspace=self.owner.workspace, after=cursor, limit=limit)
            raw = page["events"]
            if not raw:
                has_more = False
                result["hasMore"] = False
                break
            visible.extend(e for e in raw if self._event_visible(e))
            cursor = raw[-1]["seq"]
            has_more = page["hasMore"]
            result["lastSeq"] = page["lastSeq"]
            result["hasMore"] = has_more
        if len(visible) > limit:
            visible = visible[:limit]
            result["hasMore"] = True
        result["events"] = visible
        return result

    def _limit(self, params, default=200):
        raw = params.get("limit", str(default))
        if not _AFTER_RE.fullmatch(raw):
            return None
        value = int(raw)
        if not 1 <= value <= 500:
            return None
        return value

    def do_GET(self):
        if not self._guard():
            return
        try:
            parsed_path = urllib.parse.urlsplit(self.path).path
        except ValueError:
            self._send(400, {"ok": False, "error": "invalid query"})
            return
        # Step 126: the owner person may also read the event log and stream.
        approval_mounted = getattr(self.owner, "_owner_approval", None) is not None
        dispatch_mounted = getattr(self.owner, "_dispatch_service", None) is not None
        schedule_mounted = getattr(self.owner, "_schedule_service", None) is not None
        memory_write_mounted = (
            getattr(self.owner, "_memory_write", None) is not None)
        approval_get_path = bool(approval_mounted and (
            parsed_path == "/api/v1/approvals"
            or _APPROVAL_RE.fullmatch(parsed_path)
            or _APPROVAL_RESULT_RE.fullmatch(parsed_path)
            or _THREAD_USAGE_RE.fullmatch(parsed_path)))
        dispatch_get_path = bool(dispatch_mounted and (
            parsed_path == "/api/v1/dispatches"
            or _DISPATCH_ID_RE.fullmatch(parsed_path)))
        schedule_get_path = bool(schedule_mounted and (
            parsed_path == "/api/v1/schedules"
            or _SCHEDULE_ID_RE.fullmatch(parsed_path)))
        notifications_get_path = bool(
            schedule_mounted and parsed_path == "/api/v1/notifications")
        memory_get_path = bool(memory_write_mounted and (
            parsed_path == "/api/v1/memory-proposals"
            or _MEMORY_PROPOSAL_RE.fullmatch(parsed_path)))
        if not self._person_route_ok(bool(
                _ROOM_MSG_RE.fullmatch(parsed_path)
                or _THREAD_MSG_RE.fullmatch(parsed_path)
                or (parsed_path in _EVENT_PATHS
                    and getattr(self, "_principal_owner", False) is True)
                or (parsed_path in _OWNER_READ_PATHS and self._owner_reads())
                or approval_get_path
                or dispatch_get_path
                or schedule_get_path
                or notifications_get_path
                or memory_get_path)):
            return
        if parsed_path == "/api/v1/state":
            path, params = self._query(set())
            if path is None or params is None or params:
                self._send(400, {"ok": False, "error": "invalid query"})
                return
            if self.owner._state_provider is None:
                self._send(501, {"ok": False, "error": "state unavailable"})
                return
            readers = self.owner._state_readers
            if readers is not None and not self._owner_reads() and (
                    self._principal is None or self._principal[1] not in readers):
                self._send(403, {"ok": False, "error": "forbidden"})
                return
            try:
                state = self.owner._state_provider()
                if type(state) is not dict:
                    raise ValueError("invalid state")
                raw = json.dumps(state, ensure_ascii=False, allow_nan=False).encode("utf-8")
            except Exception:
                self._send(500, {"ok": False, "error": "state failed"})
                return
            self._send(200, state)
        elif parsed_path == "/api/v1/events":
            path, params = self._query({"after", "limit"})
            if path is None:
                self._send(400, {"ok": False, "error": "invalid query"})
                return
            if params is None:
                self._send(400, {"ok": False, "error": "invalid query"})
                return
            after = self._after(params)
            limit = self._limit(params)
            if after is None or limit is None:
                self._send(400, {"ok": False, "error": "invalid query"})
                return
            try:
                page = self._visible_events_page(after, limit)
            except CursorExpired as exc:
                self._send(409, {"ok": False, "error": "cursor expired",
                                 "after": exc.after, "earliestSeq": exc.earliest})
                return
            except ValueError:
                self._send(400, {"ok": False, "error": "invalid query"})
                return
            except Exception:
                self._send(500, {"ok": False, "error": "event read failed"})
                return
            self._send(200, page)
        elif parsed_path == "/api/v1/events/stream":
            path, params = self._query({"after"})
            if path is None or params is None:
                self._send(400, {"ok": False, "error": "invalid query"})
                return
            after = self._after(params)
            resume = self._last_event_id()
            if after is None or resume is False:
                self._send(400, {"ok": False, "error": "invalid query"})
                return
            if resume is not None:
                after = max(after, resume)
            try:
                self.owner.log.read(workspace=self.owner.workspace,
                                    after=after, limit=1)
            except CursorExpired as exc:
                self._send(409, {"ok": False, "error": "cursor expired",
                                 "after": exc.after, "earliestSeq": exc.earliest})
                return
            except ValueError:
                self._send(400, {"ok": False, "error": "invalid query"})
                return
            except Exception:
                self._send(500, {"ok": False, "error": "event read failed"})
                return
            self._stream(after)
        elif _ROOM_MSG_RE.fullmatch(parsed_path) or _THREAD_MSG_RE.fullmatch(parsed_path):
            self._messages(parsed_path)
        elif approval_get_path:
            self._owner_approval_get(parsed_path)
        elif dispatch_get_path:
            self._dispatch_get(parsed_path)
        elif schedule_get_path or notifications_get_path:
            self._schedule_get(parsed_path)
        elif memory_get_path:
            self._memory_write_get(parsed_path)
        elif parsed_path in ("/api/v1/threads", "/api/v1/rooms", "/api/v1/folders"):
            self._listing(parsed_path)
        else:
            self._send(404, {"ok": False, "error": "not found"})

    def _listing(self, path):
        page, page_size = 1, 50
        if path == "/api/v1/threads":
            _, params = self._query({"page", "pageSize"})
            if params is None:
                self._send(400, {"ok": False, "error": "invalid query"})
                return
            raw_page = params.get("page", "1")
            raw_size = params.get("pageSize", "50")
            if not _AFTER_RE.fullmatch(raw_page) or not _AFTER_RE.fullmatch(raw_size):
                self._send(400, {"ok": False, "error": "invalid query"})
                return
            page, page_size = int(raw_page), int(raw_size)
            if page < 1 or not 1 <= page_size <= 100:
                self._send(400, {"ok": False, "error": "invalid query"})
                return
        else:
            _, params = self._query(set())
            if params is None or params:
                self._send(400, {"ok": False, "error": "invalid query"})
                return
        if self.owner._rooms_path is None:
            self._send(501, {"ok": False, "error": "list unavailable"})
            return
        principal = self._principal
        if principal is None:
            self._send(401, {"ok": False, "error": "unauthorized"},
                       {"WWW-Authenticate": "Bearer"})
            return
        workspace, bot_id = principal
        try:
            if self._principal_kind == PERSON:
                if not self._owner_reads() or path == "/api/v1/folders":
                    raise PermissionError("forbidden")
                if path == "/api/v1/threads":
                    data = owner_threads_page(
                        path=self.owner._rooms_path, workspace=workspace,
                        person_id=bot_id, page=page, page_size=page_size)
                else:
                    data = owner_rooms_page(
                        path=self.owner._rooms_path, workspace=workspace,
                        person_id=bot_id)
            elif path == "/api/v1/threads":
                data = list_threads_page(
                    path=self.owner._rooms_path, workspace=workspace, bot_id=bot_id,
                    page=page, page_size=page_size)
            elif path == "/api/v1/rooms":
                data = list_rooms_page(
                    path=self.owner._rooms_path, workspace=workspace, bot_id=bot_id)
            else:
                data = list_folders_page(
                    path=self.owner._rooms_path, workspace=workspace, bot_id=bot_id)
        except PermissionError:
            self._send(403, {"ok": False, "error": "forbidden"})
            return
        except ValueError as exc:
            if str(exc) in ("invalid query", "invalid message"):
                self._send(400, {"ok": False, "error": "invalid query"})
            elif str(exc) in ("store missing", "schema incomplete", "store unreadable"):
                self._send(503, {"ok": False, "error":
                                 "rooms unavailable" if path == "/api/v1/rooms"
                                 else "threads unavailable"})
            else:
                self._send(400, {"ok": False, "error": "invalid query"})
            return
        except Exception:
            self._send(500, {"ok": False, "error": "list failed"})
            return
        self._send(200, data)

    def _messages(self, path):
        match = _ROOM_MSG_RE.fullmatch(path)
        thread_match = _THREAD_MSG_RE.fullmatch(path)
        room_id = match.group(1) if match else None
        thread_id = thread_match.group(1) if thread_match else None
        _, params = self._query({"after", "limit"})
        if params is None:
            self._send(400, {"ok": False, "error": "invalid query"})
            return
        after = self._after(params)
        limit = self._limit(params, default=50)
        if after is None or limit is None:
            self._send(400, {"ok": False, "error": "invalid query"})
            return
        if self.owner._rooms_path is None:
            self._send(501, {"ok": False, "error": "messages unavailable"})
            return
        try:
            principal = None
            if self._principal is not None:
                principal = Principal125(self._principal_kind, self._principal[1],
                                         self._principal_owner)
            if room_id is not None:
                page = room_messages_page(
                    path=self.owner._rooms_path, workspace=self.owner.workspace,
                    room_id=room_id, after=after, limit=limit, principal=principal)
            else:
                page = thread_messages_page(
                    path=self.owner._rooms_path, workspace=self.owner.workspace,
                    thread_id=thread_id, after=after, limit=limit, principal=principal)
        except PermissionError:
            self._send(403, {"ok": False, "error": "forbidden"})
            return
        except ValueError as exc:
            message = str(exc)
            if message in ("room not found", "thread not found"):
                self._send(404, {"ok": False, "error": message})
            elif message in ("invalid cursor", "invalid limit"):
                self._send(400, {"ok": False, "error": "invalid query"})
            elif message in ("store missing", "schema incomplete", "store unreadable"):
                self._send(503, {"ok": False, "error": "messages unavailable"})
            else:
                self._send(400, {"ok": False, "error": "invalid query"})
            return
        except Exception:
            self._send(500, {"ok": False, "error": "messages failed"})
            return
        self._send(200, page)

    def _owner_approval_principal(self):
        return (
            getattr(self, "_principal_kind", BOT),
            self._principal[1] if self._principal is not None else None,
            getattr(self, "_principal_owner", False),
        )

    def _owner_approval_get(self, parsed_path):
        module = getattr(self.owner, "_owner_approval", None)
        if module is None:
            self._send(404, {"ok": False, "error": "not found"})
            return
        kind, person_id, is_owner = self._owner_approval_principal()
        workspace = self.owner.workspace
        try:
            if parsed_path == "/api/v1/approvals":
                path, params = self._query({"status"})
                if path is None or params is None:
                    self._send(400, {"ok": False, "error": "invalid query"})
                    return
                data = module.list_approvals(
                    workspace=workspace, principal_kind=kind,
                    person_id=person_id, is_owner=is_owner,
                    status=params.get("status", "pending"))
            else:
                path, params = self._query(set())
                if path is None or params is None or params:
                    self._send(400, {"ok": False, "error": "invalid query"})
                    return
                result_match = _APPROVAL_RESULT_RE.fullmatch(parsed_path)
                approval_match = _APPROVAL_RE.fullmatch(parsed_path)
                usage_match = _THREAD_USAGE_RE.fullmatch(parsed_path)
                if result_match is not None:
                    data = module.result(
                        workspace=workspace,
                        approval_id=result_match.group(1),
                        principal_kind=kind, person_id=person_id,
                        is_owner=is_owner)
                elif approval_match is not None:
                    data = module.get_approval(
                        workspace=workspace,
                        approval_id=approval_match.group(1),
                        principal_kind=kind, person_id=person_id,
                        is_owner=is_owner)
                elif usage_match is not None:
                    data = module.thread_usage(
                        workspace=workspace, thread_id=usage_match.group(1),
                        principal_kind=kind, person_id=person_id,
                        is_owner=is_owner)
                else:
                    self._send(404, {"ok": False, "error": "not found"})
                    return
        except PermissionError:
            self._send(403, {"ok": False, "error": "forbidden"})
            return
        except ValueError as exc:
            message = str(exc)
            if isinstance(exc, ApprovalNotFound137) or message in (
                    "approval not found", "thread not found"):
                self._send(404, {"ok": False, "error": message})
            elif message in ("invalid approval id", "invalid thread id",
                             "invalid query"):
                self._send(400, {"ok": False, "error": "invalid query"})
            elif message == "threads unavailable":
                self._send(503, {"ok": False, "error": "approval unavailable"})
            else:
                self._send(400, {"ok": False, "error": "invalid query"})
            return
        except Exception:
            self._send(500, {"ok": False, "error": "approval failed"})
            return
        self._send(200, data)

    def _dispatch_get(self, parsed_path):
        module = getattr(self.owner, "_dispatch_service", None)
        if module is None:
            self._send(404, {"ok": False, "error": "not found"})
            return
        kind, person_id, is_owner = self._owner_approval_principal()
        workspace = self.owner.workspace
        try:
            if parsed_path == "/api/v1/dispatches":
                path, params = self._query({"status"})
                if path is None or params is None:
                    self._send(400, {"ok": False, "error": "invalid query"})
                    return
                data = module.list_dispatches(
                    workspace=workspace, principal_kind=kind,
                    person_id=person_id, is_owner=is_owner,
                    status=params.get("status", "all"))
            else:
                path, params = self._query(set())
                if path is None or params is None or params:
                    self._send(400, {"ok": False, "error": "invalid query"})
                    return
                match = _DISPATCH_ID_RE.fullmatch(parsed_path)
                if match is None:
                    self._send(404, {"ok": False, "error": "not found"})
                    return
                data = module.get_dispatch(
                    workspace=workspace, dispatch_id=match.group(1),
                    principal_kind=kind, person_id=person_id,
                    is_owner=is_owner)
        except PermissionError:
            self._send(403, {"ok": False, "error": "forbidden"})
            return
        except DispatchNotFound139:
            self._send(404, {"ok": False, "error": "dispatch not found"})
            return
        except DispatchError as exc:
            if str(exc) == "invalid query":
                self._send(400, {"ok": False, "error": "invalid query"})
            else:
                self._send(400, {"ok": False, "error": "invalid dispatch"})
            return
        except Exception:
            self._send(500, {"ok": False, "error": "dispatch failed"})
            return
        self._send(200, data)

    def _memory_write_get(self, parsed_path):
        module = getattr(self.owner, "_memory_write", None)
        if module is None:
            self._send(404, {"ok": False, "error": "not found"})
            return
        kind, person_id, is_owner = self._owner_approval_principal()
        workspace = self.owner.workspace
        try:
            if parsed_path == "/api/v1/memory-proposals":
                path, params = self._query({"status"})
                if path is None or params is None:
                    self._send(400, {"ok": False, "error": "invalid query"})
                    return
                data = module.list_proposals(
                    workspace=workspace, principal_kind=kind,
                    person_id=person_id, is_owner=is_owner,
                    status=params.get("status", "pending"))
            else:
                path, params = self._query(set())
                if path is None or params is None or params:
                    self._send(400, {"ok": False, "error": "invalid query"})
                    return
                match = _MEMORY_PROPOSAL_RE.fullmatch(parsed_path)
                if match is None:
                    self._send(404, {"ok": False, "error": "not found"})
                    return
                data = module.get_proposal(
                    workspace=workspace, proposal_id=match.group(1),
                    principal_kind=kind, person_id=person_id,
                    is_owner=is_owner)
        except PermissionError:
            self._send(403, {"ok": False, "error": "forbidden"})
            return
        except ProposalNotFound146:
            self._send(404, {"ok": False, "error": "proposal not found"})
            return
        except ValueError as exc:
            if str(exc) in ("invalid proposal id", "invalid query"):
                self._send(400, {"ok": False, "error": str(exc)})
            else:
                self._send(400, {"ok": False, "error": "invalid query"})
            return
        except Exception:
            self._send(500, {"ok": False, "error": "memory proposals failed"})
            return
        self._send(200, data)

    def _schedule_get(self, parsed_path):
        module = getattr(self.owner, "_schedule_service", None)
        if module is None:
            self._send(404, {"ok": False, "error": "not found"})
            return
        kind, person_id, is_owner = self._owner_approval_principal()
        workspace = self.owner.workspace
        try:
            if parsed_path == "/api/v1/schedules":
                path, params = self._query({"botId", "enabled"})
                if path is None or params is None:
                    self._send(400, {"ok": False, "error": "invalid query"})
                    return
                enabled = None
                if "enabled" in params:
                    if params["enabled"] == "true":
                        enabled = True
                    elif params["enabled"] == "false":
                        enabled = False
                    else:
                        self._send(400, {"ok": False, "error": "invalid query"})
                        return
                data = module.list_schedules(
                    workspace=workspace, principal_kind=kind,
                    person_id=person_id, is_owner=is_owner,
                    bot_id=params.get("botId"), enabled=enabled)
            elif parsed_path == "/api/v1/notifications":
                path, params = self._query({"unread", "kind", "triggerId",
                                            "limit"})
                if path is None or params is None:
                    self._send(400, {"ok": False, "error": "invalid query"})
                    return
                unread = None
                if "unread" in params:
                    if params["unread"] == "true":
                        unread = True
                    elif params["unread"] == "false":
                        unread = False
                    else:
                        self._send(400, {"ok": False, "error": "invalid query"})
                        return
                raw_limit = params.get("limit", "200")
                if not _AFTER_RE.fullmatch(raw_limit):
                    self._send(400, {"ok": False, "error": "invalid query"})
                    return
                limit = int(raw_limit)
                if not 1 <= limit <= 1000:
                    self._send(400, {"ok": False, "error": "invalid query"})
                    return
                data = module.list_notifications(
                    workspace=workspace, principal_kind=kind,
                    person_id=person_id, is_owner=is_owner, unread=unread,
                    kind=params.get("kind"), trigger_id=params.get("triggerId"),
                    limit=limit)
            else:
                path, params = self._query(set())
                if path is None or params is None or params:
                    self._send(400, {"ok": False, "error": "invalid query"})
                    return
                match = _SCHEDULE_ID_RE.fullmatch(parsed_path)
                if match is None:
                    self._send(404, {"ok": False, "error": "not found"})
                    return
                data = module.get_schedule(
                    workspace=workspace, schedule_id=match.group(1),
                    principal_kind=kind, person_id=person_id,
                    is_owner=is_owner)
        except PermissionError:
            self._send(403, {"ok": False, "error": "forbidden"})
            return
        except ScheduleNotFound141 as exc:
            self._send(404, {"ok": False, "error": str(exc) or "not found"})
            return
        except (ScheduleError, ValueError):
            self._send(400, {"ok": False, "error": "invalid query"})
            return
        except Exception:
            self._send(500, {"ok": False, "error": "schedules failed"})
            return
        self._send(200, data)

    def _stream(self, after):
        if not self.owner._acquire_stream():
            self._send(503, {"ok": False, "error": "stream capacity reached"})
            return
        try:
            self.send_response(200)
            for key, value in SSE_HEADERS.items():
                self.send_header(key, value)
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            try:
                self.wfile.flush()
            except OSError:
                return
            cursor = after
            last_write = time.monotonic()
            original = (self._principal, self._principal_kind)
            def still_authorized():
                return (self.owner._authenticate is None or
                        (self._authorized()
                         and (self._principal, self._principal_kind) == original))

            next_check = time.monotonic() + 1.0
            wake = new_wake_event()
            backoff = IdleBackoff156(self.owner._poll_interval)
            try:
                while not self.owner._stop.is_set():
                    wake.clear()
                    if time.monotonic() >= next_check:
                        if not still_authorized():
                            return
                        next_check = time.monotonic() + 1.0
                    if self._client_gone():
                        return
                    try:
                        page = self.owner.log.read(workspace=self.owner.workspace,
                                                   after=cursor, limit=500)
                    except CursorExpired:
                        try:
                            self.wfile.write(b": cursor-expired\n\n")
                            self.wfile.flush()
                        except OSError:
                            pass
                        return
                    except Exception:
                        return
                    # A session may have ended while the page was being read.
                    if page["events"] and not still_authorized():
                        return
                    raw_events = page["events"]
                    if raw_events:
                        visible = [e for e in raw_events
                                   if self._event_visible(e)]
                    else:
                        visible = []
                    if visible:
                        try:
                            self.wfile.write(format_sse_batch(visible).encode("utf-8"))
                            self.wfile.flush()
                        except OSError:
                            return
                        last_write = time.monotonic()
                        backoff.reset()
                    if raw_events:
                        cursor = raw_events[-1]["seq"]
                        continue
                    heartbeat = self.owner._heartbeat
                    now = time.monotonic()
                    if heartbeat is not None and now - last_write >= heartbeat:
                        try:
                            self.wfile.write(b": ping\n\n")
                            self.wfile.flush()
                        except OSError:
                            return
                        last_write = time.monotonic()
                        now = time.monotonic()
                    delay = backoff.next_delay(active=False)
                    if heartbeat is not None:
                        delay = min(delay, max(0.0, heartbeat - (now - last_write)))
                    delay = min(delay, max(0.0, next_check - now))
                    if wake.wait(delay):
                        backoff.reset()
            finally:
                drop_wake_event(wake)
        finally:
            self.owner._release_stream()

    def _client_gone(self):
        try:
            readable, _, _ = select.select([self.connection], [], [], 0)
            if not readable:
                return False
            return self.connection.recv(1, socket.MSG_PEEK) == b""
        except OSError:
            return True

    def _session_request(self, auth):
        if not self._host_ok():
            return self._send(400, {"ok": False, "error": "invalid host"})
        owner_login = self.path == "/api/v1/owner/login"
        login = owner_login or self.path == "/api/v1/login"
        if not login and not self._guard():
            return
        invalid = {"ok": False, "error": "invalid request"}
        if ("Transfer-Encoding" in self.headers or (login and "Authorization" in self.headers)
                or "Origin" in self.headers):
            return self._send(400, invalid)
        data = self._read_json_dict()
        if data is None:
            return
        if owner_login and (set(data) != {"personId", "passphrase"}
                            or type(data["personId"]) is not str
                            or type(data["passphrase"]) is not str):
            return self._send(400, invalid)
        if login and not owner_login and (set(data) != {"code"} or type(data["code"]) is not str):
            return self._send(400, invalid)
        if not login and data:
            return self._send(400, invalid)
        from owner_login130 import OwnerLocked
        try:
            if owner_login:
                result = auth.owner_login(data["personId"], data["passphrase"])
            elif login:
                result = auth.exchange(data["code"])
            else:
                result = auth.logout(self.headers["Authorization"][7:])
        except OwnerLocked:
            return self._send(429, {"ok": False, "error": "too many attempts"})
        except Exception:
            return self._send(503, {"ok": False, "error": "session unavailable"})
        if not result:
            return self._send(401, {"ok": False, "error": "unauthorized"})
        self._send(200, {"ok": True, "token": result} if login else {"ok": True})

    def do_POST(self):
        if self.path in ("/api/v1/login", "/api/v1/logout", "/api/v1/owner/login"):
            from session_auth100 import HomeSessions111
            auth = self.owner._authenticate
            if isinstance(auth, HomeSessions111) and auth.workspace == self.owner.workspace:
                return self._session_request(auth)
        if not self._guard():
            return
        try:
            parsed = urllib.parse.urlsplit(self.path)
        except ValueError:
            self._send(400, {"ok": False, "error": "invalid query"})
            return
        path = parsed.path
        approval_decision_match = (
            _APPROVAL_DECISION_RE.fullmatch(path)
            if getattr(self.owner, "_owner_approval", None) is not None else None)
        dispatch_create_path = bool(
            getattr(self.owner, "_dispatch_service", None) is not None
            and path == "/api/v1/dispatches")
        schedule_mounted = getattr(self.owner, "_schedule_service", None) is not None
        schedule_create_path = bool(
            schedule_mounted and path == "/api/v1/schedules")
        schedule_action_match = (
            _SCHEDULE_ACTION_RE.fullmatch(path) if schedule_mounted else None)
        notification_ack_match = (
            _NOTIFICATION_ACK_RE.fullmatch(path) if schedule_mounted else None)
        notification_ack_path = bool(
            schedule_mounted and path == "/api/v1/notifications/ack")
        memory_decision_match = (
            _MEMORY_PROPOSAL_DECISION_RE.fullmatch(path)
            if getattr(self.owner, "_memory_write", None) is not None else None)
        owner_manage_route = bool(
            path == "/api/v1/rooms"
            or _ROOM_MANAGE_RE.fullmatch(path)
            or _THREAD_MANAGE_RE.fullmatch(path))
        if not self._person_route_ok(bool(_ROOM_MSG_RE.fullmatch(path)
                                          or _THREAD_MSG_RE.fullmatch(path)
                                          or (path == "/api/v1/threads"
                                              and self._owner_reads())
                                          or (owner_manage_route
                                              and self._owner_manages())
                                          or approval_decision_match is not None
                                          or memory_decision_match is not None
                                          or dispatch_create_path
                                          or schedule_create_path
                                          or schedule_action_match is not None
                                          or notification_ack_match is not None
                                          or notification_ack_path)):
            return
        room_match = _ROOM_MSG_RE.fullmatch(path)
        manage_match = _ROOM_MANAGE_RE.fullmatch(path)
        thread_manage_match = _THREAD_MANAGE_RE.fullmatch(path)
        thread_match = _THREAD_MSG_RE.fullmatch(path)
        create_thread_path = path == "/api/v1/threads"
        create_room_path = path == "/api/v1/rooms"
        create_folder_path = path == "/api/v1/folders"
        if not self.owner._allow_writes or (
                room_match is None and thread_match is None and manage_match is None
                and thread_manage_match is None
                and not create_thread_path and not create_room_path
                 and not create_folder_path and approval_decision_match is None
                 and memory_decision_match is None
                 and not dispatch_create_path
                 and not schedule_create_path
                 and schedule_action_match is None
                 and notification_ack_match is None
                 and not notification_ack_path):
            self._send(405, {"ok": False, "error": "method not allowed"})
            return
        if parsed.fragment or ("?" in self.path and not parsed.query) or parsed.query:
            self._send(400, {"ok": False, "error": "invalid query"})
            return
        principal = self._principal
        if principal is None:
            self._send(401, {"ok": False, "error": "unauthorized"},
                       {"WWW-Authenticate": "Bearer"})
            return
        data = self._read_json_dict()
        if data is None:
            return
        workspace, bot_id = principal
        try:
            if approval_decision_match is not None:
                if not set(data).issubset({"decision", "selectedOption", "note"}):
                    self._send(400, {"ok": False, "error": "unexpected fields"})
                    return
                if "decision" not in data:
                    self._send(400, {"ok": False, "error": "invalid decision"})
                    return
                result = self.owner._owner_approval.decide(
                    workspace=workspace,
                    approval_id=approval_decision_match.group(1),
                    decision=data.get("decision"),
                    selected_option=data.get("selectedOption"),
                    note=data.get("note"),
                    principal_kind=self._principal_kind,
                    person_id=bot_id,
                    is_owner=self._principal_owner)
            elif memory_decision_match is not None:
                if not set(data).issubset({"decision", "note"}):
                    self._send(400, {"ok": False, "error": "unexpected fields"})
                    return
                if "decision" not in data:
                    self._send(400, {"ok": False, "error": "invalid decision"})
                    return
                result = self.owner._memory_write.decide_proposal(
                    workspace=workspace,
                    proposal_id=memory_decision_match.group(1),
                    decision=data.get("decision"), note=data.get("note"),
                    principal_kind=self._principal_kind,
                    person_id=bot_id,
                    is_owner=self._principal_owner)
            elif dispatch_create_path:
                result = self.owner._dispatch_service.create_dispatch(
                    workspace=workspace, principal_kind=self._principal_kind,
                    person_id=bot_id, is_owner=self._principal_owner,
                    data=data)
            elif schedule_create_path:
                result = self.owner._schedule_service.create_schedule(
                    workspace=workspace, principal_kind=self._principal_kind,
                    person_id=bot_id, is_owner=self._principal_owner,
                    data=data)
            elif schedule_action_match is not None:
                action = schedule_action_match.group(2)
                if action != "update" and data:
                    self._send(400, {"ok": False, "error": "unexpected fields"})
                    return
                schedule_id = schedule_action_match.group(1)
                service = self.owner._schedule_service
                if action == "pause":
                    result = self.owner._schedule_service.pause_schedule(
                        workspace=workspace, schedule_id=schedule_id,
                        principal_kind=self._principal_kind,
                        person_id=bot_id, is_owner=self._principal_owner)
                elif action == "resume":
                    result = self.owner._schedule_service.resume_schedule(
                        workspace=workspace, schedule_id=schedule_id,
                        principal_kind=self._principal_kind,
                        person_id=bot_id, is_owner=self._principal_owner)
                elif action == "update":
                    updater = getattr(service, "update_schedule", None)
                    if not callable(updater):
                        self._send(404, {"ok": False, "error": "not found"})
                        return
                    result = updater(
                        workspace=workspace, schedule_id=schedule_id,
                        principal_kind=self._principal_kind,
                        person_id=bot_id, is_owner=self._principal_owner,
                        data=data)
                elif action == "delete":
                    deleter = getattr(service, "delete_schedule", None)
                    if not callable(deleter):
                        self._send(404, {"ok": False, "error": "not found"})
                        return
                    result = deleter(
                        workspace=workspace, schedule_id=schedule_id,
                        principal_kind=self._principal_kind,
                        person_id=bot_id, is_owner=self._principal_owner)
                else:
                    runner = getattr(service, "run_now_schedule", None)
                    if not callable(runner):
                        self._send(404, {"ok": False, "error": "not found"})
                        return
                    result = runner(
                        workspace=workspace, schedule_id=schedule_id,
                        principal_kind=self._principal_kind,
                        person_id=bot_id, is_owner=self._principal_owner)
            elif notification_ack_match is not None:
                if data:
                    self._send(400, {"ok": False, "error": "unexpected fields"})
                    return
                result = self.owner._schedule_service.ack_notification(
                    workspace=workspace,
                    notification_id=notification_ack_match.group(1),
                    principal_kind=self._principal_kind,
                    person_id=bot_id, is_owner=self._principal_owner)
            elif notification_ack_path:
                if set(data) == {"notificationId"}:
                    nid = data.get("notificationId")
                elif set(data) == {"notification_id"}:
                    nid = data.get("notification_id")
                else:
                    self._send(400, {"ok": False, "error": "unexpected fields"})
                    return
                result = self.owner._schedule_service.ack_notification(
                    workspace=workspace,
                    notification_id=nid,
                    principal_kind=self._principal_kind,
                    person_id=bot_id, is_owner=self._principal_owner)
            elif manage_match is not None:
                action = data.get("action")
                if type(action) is not str:
                    self._send(400, {"ok": False, "error": "invalid message"})
                    return
                allowed = {
                    "add_members": {"action", "memberBotIds"},
                    "remove_members": {"action", "memberBotIds"},
                    "set_members": {"action", "memberBotIds"},
                    "rename": {"action", "name"},
                    "set_bulletin": {"action", "bulletin"},
                    "new_thread": {"action"},
                    "archive": {"action"},
                }.get(action)
                if allowed is None or not set(data).issubset(allowed):
                    self._send(400, {"ok": False, "error":
                                     "unexpected fields" if allowed is not None
                                     else "invalid message"})
                    return
                if action in ("add_members", "remove_members", "set_members"):
                    if "memberBotIds" not in data:
                        self._send(400, {"ok": False, "error": "invalid message"})
                        return
                elif action == "rename" and "name" not in data:
                    self._send(400, {"ok": False, "error": "invalid message"})
                    return
                elif action == "set_bulletin" and "bulletin" not in data:
                    self._send(400, {"ok": False, "error": "invalid message"})
                    return
                result = manage_room(
                    path=self.owner._rooms_path, workspace=workspace, bot_id=bot_id,
                    room_id=manage_match.group(1), action=action,
                    member_bot_ids=data.get("memberBotIds"), name=data.get("name"),
                    bulletin=data.get("bulletin"),
                    is_owner=self._owner_manages())
            elif thread_manage_match is not None:
                action = data.get("action")
                if type(action) is not str:
                    self._send(400, {"ok": False, "error": "invalid message"})
                    return
                allowed = {
                    "close": {"action"},
                    "rename": {"action", "title"},
                    "set_main": {"action"},
                    "move_folder": {"action", "folder"},
                }.get(action)
                if allowed is None or not set(data).issubset(allowed):
                    self._send(400, {"ok": False, "error":
                                     "unexpected fields" if allowed is not None
                                     else "invalid message"})
                    return
                extra = {}
                if action == "rename":
                    if "title" not in data:
                        self._send(400, {"ok": False, "error": "invalid message"})
                        return
                    extra["title"] = data.get("title")
                elif action == "move_folder":
                    if "folder" not in data or (
                            data.get("folder") is not None
                            and type(data.get("folder")) is not str):
                        self._send(400, {"ok": False, "error": "invalid message"})
                        return
                    extra["folder"] = data.get("folder")
                result = manage_thread(
                    path=self.owner._rooms_path, workspace=workspace, bot_id=bot_id,
                    thread_id=thread_manage_match.group(1), action=action,
                    is_owner=self._owner_manages(), **extra)
            elif create_room_path:
                if not set(data).issubset({"name", "memberBotIds", "bulletin"}):
                    self._send(400, {"ok": False, "error": "unexpected fields"})
                    return
                if "name" not in data:
                    self._send(400, {"ok": False, "error": "invalid message"})
                    return
                result = create_room(
                    path=self.owner._rooms_path, workspace=workspace, bot_id=bot_id,
                    name=data.get("name"), member_bot_ids=data.get("memberBotIds"),
                    bulletin=data.get("bulletin"),
                    is_owner=self._owner_manages())
            elif create_folder_path:
                if not set(data).issubset({"name", "emoji"}):
                    self._send(400, {"ok": False, "error": "unexpected fields"})
                    return
                if "name" not in data:
                    self._send(400, {"ok": False, "error": "invalid message"})
                    return
                result = create_folder_api(
                    path=self.owner._rooms_path, workspace=workspace, bot_id=bot_id,
                    name=data.get("name"), emoji=data.get("emoji"))
            elif create_thread_path and self._principal_kind == PERSON:
                if not set(data).issubset({"botId", "title", "message", "folder",
                                           "helper", "reportBack", "parentThread"}):
                    self._send(400, {"ok": False, "error": "unexpected fields"})
                    return
                if "botId" not in data or "title" not in data or "message" not in data:
                    self._send(400, {"ok": False, "error": "invalid message"})
                    return
                result = owner_create_thread(
                    path=self.owner._rooms_path, workspace=workspace, person_id=bot_id,
                    bot_id=data.get("botId"), title=data.get("title"),
                    message=data.get("message"), folder=data.get("folder"),
                    helper=data.get("helper", False),
                    report_back=data.get("reportBack", False),
                    parent_thread=data.get("parentThread"),
                    reply_owner_id=self.owner._durable_reply_owner,
                    reply_bot_id=self.owner._durable_reply_bot)
            elif create_thread_path:
                if not set(data).issubset({"title", "message", "folder", "helper",
                                           "reportBack", "parentThread"}):
                    self._send(400, {"ok": False, "error": "unexpected fields"})
                    return
                if "title" not in data or "message" not in data:
                    self._send(400, {"ok": False, "error": "invalid message"})
                    return
                result = create_thread(
                    path=self.owner._rooms_path, workspace=workspace, bot_id=bot_id,
                    title=data.get("title"), message=data.get("message"),
                    folder=data.get("folder"), helper=data.get("helper", False),
                    report_back=data.get("reportBack", False),
                    parent_thread=data.get("parentThread"))
            elif room_match is not None:
                if not set(data).issubset({"message", "mentionIds", "attachVoiceNote"}):
                    self._send(400, {"ok": False, "error": "unexpected fields"})
                    return
                if "message" not in data:
                    self._send(400, {"ok": False, "error": "invalid message"})
                    return
                result = post_room_message(
                    path=self.owner._rooms_path, workspace=workspace, bot_id=bot_id,
                    room_id=room_match.group(1), message=data.get("message"),
                    mention_ids=data.get("mentionIds"),
                    attach_voice_note=data.get("attachVoiceNote", False),
                    sender_kind=self._principal_kind,
                    sender_is_owner=self._principal_owner)
            else:
                if not set(data).issubset({"message", "wake", "deliveryId"}):
                    self._send(400, {"ok": False, "error": "unexpected fields"})
                    return
                if "message" not in data:
                    self._send(400, {"ok": False, "error": "invalid message"})
                    return
                result = post_thread_message(
                    path=self.owner._rooms_path, workspace=workspace, bot_id=bot_id,
                    thread_id=thread_match.group(1), message=data.get("message"),
                    wake=data.get("wake", False),
                    delivery_id=data.get("deliveryId"),
                    sender_kind=self._principal_kind,
                    sender_is_owner=self._principal_owner,
                    reply_owner_id=self.owner._durable_reply_owner,
                    reply_bot_id=self.owner._durable_reply_bot)
        except PermissionError:
            self._send(403, {"ok": False, "error": "forbidden"})
            return
        except ValueError as exc:
            message = str(exc)
            if dispatch_create_path:
                if isinstance(exc, DispatchConflict139):
                    self._send(409, {"ok": False, "error": message})
                elif isinstance(exc, DispatchError):
                    safe = message if message in (
                        "unexpected fields", "credential rejected",
                        "target bot not configured", "target bot unavailable",
                        "dispatch thread failed", "workflow failed",
                        "dispatch thread unavailable",
                        "dispatch creation failed", "dispatch failed") else "invalid dispatch"
                    self._send(400, {"ok": False, "error": safe})
                else:
                    self._send(400, {"ok": False, "error": "invalid dispatch"})
                return
            if approval_decision_match is not None:
                if isinstance(exc, ApprovalNotFound137):
                    self._send(404, {"ok": False, "error": "approval not found"})
                elif isinstance(exc, ApprovalNotReady137):
                    self._send(409, {"ok": False, "error": "approval not ready"})
                elif isinstance(exc, ApprovalConflict137):
                    self._send(409, {"ok": False, "error": "approval already decided"})
                else:
                    self._send(400, {"ok": False, "error": "invalid decision"})
                return
            if memory_decision_match is not None:
                if isinstance(exc, ProposalNotFound146):
                    self._send(404, {"ok": False, "error": "proposal not found"})
                elif isinstance(exc, ProposalConflict146):
                    self._send(409, {"ok": False, "error": "proposal already decided"})
                else:
                    self._send(400, {"ok": False, "error": "invalid decision"})
                return
            if (schedule_create_path or schedule_action_match is not None
                    or notification_ack_match is not None
                    or notification_ack_path):
                if isinstance(exc, ScheduleNotFound141):
                    self._send(404, {"ok": False, "error": str(exc) or "not found"})
                elif isinstance(exc, ScheduleError):
                    safe = message if message in (
                        "unexpected fields", "invalid schedule",
                        "invalid query", "target bot not configured",
                        "dispatch thread unavailable",
                        "schedule not found", "notification not found") else "invalid schedule"
                    self._send(400, {"ok": False, "error": safe})
                else:
                    self._send(400, {"ok": False, "error": "invalid schedule"})
                return
            if message in ("room not found", "thread not found", "folder not found",
                           "parent thread not found"):
                self._send(404, {"ok": False, "error": message})
            elif message in ("cannot post to closed thread",
                             "room archived",
                             "folder already exists",
                             "running thread cannot be closed",
                             "cannot rename closed thread",
                             "cannot set closed thread as main",
                             "delivery_id conflict with different message"):
                self._send(409, {"ok": False, "error": message})
            elif message in ("store missing", "schema incomplete", "store unreadable"):
                self._send(503, {"ok": False, "error":
                                 "rooms unavailable" if (create_room_path or manage_match is not None)
                                 else "threads unavailable" if (create_thread_path or thread_manage_match is not None or create_folder_path)
                                 else "messages unavailable"})
            else:
                self._send(400, {"ok": False, "error": "invalid message"})
            return
        except Exception:
            self._send(500, {"ok": False, "error": "messages failed"})
            return
        # Step 126: announce stored messages on the live stream (references only).
        if room_match is not None:
            result["eventSeq"] = self._announce("room", result)
        elif thread_match is not None:
            result["eventSeq"] = self._announce("thread", result)
        elif create_thread_path and type(result.get("initialMessage")) is dict:
            first = dict(result["initialMessage"], threadId=result.get("threadId"))
            result["eventSeq"] = self._announce("thread", first)
        if self.owner._on_thread_message is not None:
            thread_item = None
            if thread_match is not None and type(result) is dict:
                if result.get("deduped") is not True:
                    thread_item = result
            elif create_thread_path and type(result) is dict and type(
                    result.get("initialMessage")) is dict:
                thread_item = dict(result["initialMessage"],
                                   threadId=result.get("threadId"))
            if thread_item is not None:
                try:
                    self.owner._on_thread_message(self.owner.workspace, dict(thread_item))
                except Exception:
                    pass
        if (room_match is not None and type(result) is dict
                and getattr(self.owner, "_on_room_message", None) is not None):
            try:
                self.owner._on_room_message(self.owner.workspace, dict(result))
            except Exception:
                pass
        self._send(200, result)

    def _method_not_allowed(self):
        if not self._guard():
            return
        self._send(405, {"ok": False, "error": "method not allowed"})

    do_PUT = do_DELETE = do_PATCH = do_OPTIONS = do_HEAD = _method_not_allowed


class EventApi93:
    """Loopback bearer-authenticated JSON + SSE endpoint over one workspace."""

    def __init__(self, *, log, workspace, token=None, host="127.0.0.1", port=0,
                 poll_interval=0.2, max_streams=8, heartbeat_interval=15.0,
                 state_provider=None, state_readers=None, rooms_path=None, authenticate=None,
                 allow_writes=False, owner_reads=True, owner_manages=False,
                 on_thread_message=None,
                 on_room_message=None,
                 durable_reply_owner=None, durable_reply_bot=None,
                 owner_approval=None, dispatch_service=None,
                 schedule_service=None, memory_write=None):
        if not isinstance(log, EventLog92):
            raise ValueError("EventLog92 required")
        self.log = log
        self.workspace = _identity(workspace)
        if host != "127.0.0.1":
            raise ValueError("loopback host required")
        if type(port) is not int or not 0 <= port <= 65535:
            raise ValueError("invalid port")
        if authenticate is not None and not callable(authenticate):
            raise ValueError("authenticate must be callable")
        if authenticate is None:
            if type(token) is not str or not _TOKEN_RE.fullmatch(token):
                raise ValueError("invalid api token")
            self._token_bytes = token.encode("utf-8")
        else:
            if token is not None:
                raise ValueError("token or authenticate, not both")
            self._token_bytes = None
        self._authenticate = authenticate
        if (type(poll_interval) not in (int, float) or isinstance(poll_interval, bool)
                or not isfinite(poll_interval) or not 0.01 <= poll_interval <= 5.0):
            raise ValueError("invalid poll interval")
        if type(max_streams) is not int or not 1 <= max_streams <= 64:
            raise ValueError("invalid stream limit")
        if heartbeat_interval is not None and (
                type(heartbeat_interval) not in (int, float)
                or isinstance(heartbeat_interval, bool)
                or not isfinite(heartbeat_interval)
                or not 0.05 <= heartbeat_interval <= 300):
            raise ValueError("invalid heartbeat interval")
        if state_provider is not None and not callable(state_provider):
            raise ValueError("state_provider must be callable")
        if rooms_path is not None:
            rooms_path = _db_path(rooms_path)
        if type(allow_writes) is not bool:
            raise ValueError("allow_writes must be boolean")
        if type(owner_reads) is not bool:
            raise ValueError("owner_reads must be boolean")
        if type(owner_manages) is not bool:
            raise ValueError("owner_manages must be boolean")
        if on_thread_message is not None and not callable(on_thread_message):
            raise ValueError("on_thread_message must be callable")
        if on_room_message is not None and not callable(on_room_message):
            raise ValueError("on_room_message must be callable")
        if on_thread_message is not None:
            bound = getattr(on_thread_message, "__self__", None)
            candidate = getattr(bound, "durable_owner_id", None)
            if (type(candidate) is str
                    and getattr(on_thread_message, "__name__", "") == "offer"
                    and callable(getattr(bound, "offer", None))):
                if durable_reply_owner is None:
                    durable_reply_owner = candidate
                if durable_reply_bot is None:
                    durable_reply_bot = getattr(bound, "durable_bot_id", None)
        if durable_reply_owner is not None:
            durable_reply_owner = sender_id(durable_reply_owner)
        if durable_reply_bot is not None:
            durable_reply_bot = sender_id(durable_reply_bot)
        if owner_approval is not None:
            if getattr(owner_approval, "workspace", None) != self.workspace:
                raise ValueError("owner approval workspace mismatch")
            for name in ("list_approvals", "get_approval", "decide",
                         "result", "thread_usage"):
                if not callable(getattr(owner_approval, name, None)):
                    raise ValueError("owner approval module required")
        if dispatch_service is not None:
            if getattr(dispatch_service, "workspace", None) != self.workspace:
                raise ValueError("dispatch service workspace mismatch")
            for name in ("create_dispatch", "list_dispatches", "get_dispatch"):
                if not callable(getattr(dispatch_service, name, None)):
                    raise ValueError("dispatch service required")
        if schedule_service is not None:
            if getattr(schedule_service, "workspace", None) != self.workspace:
                raise ValueError("schedule service workspace mismatch")
            for name in ("create_schedule", "get_schedule", "list_schedules",
                         "pause_schedule", "resume_schedule",
                         "list_notifications", "ack_notification"):
                if not callable(getattr(schedule_service, name, None)):
                    raise ValueError("schedule service required")
        if memory_write is not None:
            if getattr(memory_write, "workspace", None) != self.workspace:
                raise ValueError("memory write workspace mismatch")
            for name in ("list_proposals", "get_proposal", "decide_proposal"):
                if not callable(getattr(memory_write, name, None)):
                    raise ValueError("memory write module required")
        if allow_writes and authenticate is None:
            raise ValueError("authenticate required for writes")
        if allow_writes and rooms_path is None:
            raise ValueError("rooms_path required for writes")
        self.host = host
        self._requested_port = port
        self._poll_interval = float(poll_interval)
        self._max_streams = max_streams
        self._heartbeat = None if heartbeat_interval is None else float(heartbeat_interval)
        self._state_readers = None
        if state_readers is not None:
            if authenticate is None or state_provider is None or type(state_readers) not in (list, tuple):
                raise ValueError("state readers require authenticated state")
            self._state_readers = frozenset(_identity(bot) for bot in state_readers)
            if not self._state_readers or len(self._state_readers) != len(state_readers):
                raise ValueError("empty or duplicate state readers")
        self._state_provider = state_provider
        self._rooms_path = rooms_path
        self._allow_writes = allow_writes
        self._owner_reads = owner_reads
        self._owner_manages = owner_manages
        self._on_thread_message = on_thread_message
        self._on_room_message = on_room_message
        self._durable_reply_owner = durable_reply_owner
        self._durable_reply_bot = durable_reply_bot
        self._owner_approval = owner_approval
        self._dispatch_service = dispatch_service
        self._schedule_service = schedule_service
        self._memory_write = memory_write
        self._allowed_hosts = frozenset()
        self._httpd = None
        self._thread = None
        self._lock = threading.Lock()
        self._port = None
        self._stop = threading.Event()
        self._cond = threading.Condition()
        self._active_streams = 0

    @property
    def port(self):
        return self._port

    @property
    def base_url(self):
        if self._port is None:
            raise RuntimeError("server not started")
        return f"http://127.0.0.1:{self._port}"

    def _acquire_stream(self):
        with self._cond:
            if self._active_streams >= self._max_streams:
                return False
            self._active_streams += 1
            return True

    def _release_stream(self):
        with self._cond:
            if self._active_streams > 0:
                self._active_streams -= 1
            self._cond.notify_all()

    def start(self):
        with self._lock:
            if self._httpd is not None:
                return self
            self._stop.clear()
            httpd = _EventHTTPServer((self.host, self._requested_port), _EventHandler)
            httpd.owner = self
            port = httpd.server_address[1]
            self._allowed_hosts = frozenset({
                "127.0.0.1", f"127.0.0.1:{port}",
                "localhost", f"localhost:{port}",
            })
            self._port = port
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            self._httpd = httpd
            self._thread = thread
            thread.start()
            return self

    def close(self):
        with self._lock:
            httpd, thread = self._httpd, self._thread
            self._httpd = None
            self._thread = None
            self._port = None
        self._stop.set()
        notify_wake()
        if httpd is not None:
            try:
                httpd.shutdown()
            finally:
                httpd.server_close()
        if thread is not None and thread.is_alive():
            thread.join(timeout=5.0)
        deadline = time.monotonic() + 3.0
        with self._cond:
            while self._active_streams and time.monotonic() < deadline:
                self._cond.wait(timeout=0.05)

    def attach_dispatch(self, service):
        if getattr(service, "workspace", None) != self.workspace:
            raise ValueError("dispatch service workspace mismatch")
        for name in ("create_dispatch", "list_dispatches", "get_dispatch"):
            if not callable(getattr(service, name, None)):
                raise ValueError("dispatch service required")
        with self._lock:
            self._dispatch_service = service
        return self

    def attach_schedule(self, service):
        if getattr(service, "workspace", None) != self.workspace:
            raise ValueError("schedule service workspace mismatch")
        for name in ("create_schedule", "get_schedule", "list_schedules",
                     "pause_schedule", "resume_schedule",
                     "list_notifications", "ack_notification"):
            if not callable(getattr(service, name, None)):
                raise ValueError("schedule service required")
        with self._lock:
            self._schedule_service = service
        return self

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False
