"""Headless daemon host, persistent notifications, and crash recovery (Step 75).

Pure Python standard library + existing FishHub modules. No UI, no HTML.
All SQLite connections explicitly enforce PRAGMA journal_mode=PERSIST.
"""

from contextlib import closing, contextmanager
from datetime import datetime, timezone
import hmac
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sqlite3
import threading
import time
from urllib.parse import unquote, urlsplit
import uuid

from admin52 import bind
from collab68 import contains_secret, validate_db_path
from core import Hub
from host_auth72 import HostLogins
from idle_backoff156 import (
    IdleBackoff156,
    drop_wake_event,
    new_wake_event,
    notify_wake,
)
from results57 import Results
from toolwaits60 import CHECK_BACK_GRACE, Waits60
from triggers64 import TriggerStore
from worker53 import run_once

_LOGIN_UNAVAILABLE = "login unavailable"
_MAX_BODY_BYTES = 1048576
_DEFAULT_POLL_INTERVAL = 0.05


def _connect_persist(path, *, timeout=30.0):
    """Open a file-backed SQLite connection explicitly enforcing PERSIST journal mode."""
    validated = validate_db_path(path)
    db = sqlite3.connect(str(validated), timeout=timeout, isolation_level=None)
    try:
        db.execute("PRAGMA busy_timeout=30000")
        mode = db.execute("PRAGMA journal_mode=PERSIST").fetchone()[0]
        if str(mode).lower() != "persist":
            raise RuntimeError("SQLite database requires PERSIST journal mode")
        return db
    except Exception:
        db.close()
        raise


def _ensure_hub_persist(hub):
    """Enforce PERSIST journal mode and busy timeout on a Hub SQLite connection."""
    hub.db.execute("PRAGMA busy_timeout=30000")
    mode = hub.db.execute("PRAGMA journal_mode=PERSIST").fetchone()[0]
    if str(mode).lower() not in ("persist", "memory"):
        raise RuntimeError("Hub database requires PERSIST journal mode")


def _req_str(value, field, *, max_len=256):
    if type(value) is not str or not value.strip() or "\x00" in value or len(value) > max_len:
        raise ValueError(f"invalid {field}")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError(f"invalid {field}") from None
    return value


def _opt_str(value, field, *, max_len=32768):
    if type(value) is not str or "\x00" in value or len(value) > max_len:
        raise ValueError(f"invalid {field}")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError(f"invalid {field}") from None
    return value


def _utc_now(clock=None):
    dt = clock() if clock is not None else datetime.now(timezone.utc)
    if type(dt) is not datetime or dt.utcoffset() is None:
        raise ValueError("clock must return an aware datetime")
    return dt.astimezone(timezone.utc)


def _utc_iso(dt):
    return dt.isoformat(timespec="microseconds")


def _scan_value_for_secrets(value, field):
    if type(value) is str:
        if contains_secret(value):
            raise ValueError(f"credential rejected in {field}")
        return
    if isinstance(value, dict):
        for k, v in value.items():
            if type(k) is not str:
                raise ValueError(f"invalid {field} key")
            if contains_secret(k):
                raise ValueError(f"credential rejected in {field}")
            if type(v) is str and contains_secret(f"{k}: {v}"):
                raise ValueError(f"credential rejected in {field}")
            _scan_value_for_secrets(v, field)
        return
    if isinstance(value, (list, tuple)):
        for item in value:
            _scan_value_for_secrets(item, field)


class HostLogins75(HostLogins):
    """HostLogins adapter that explicitly sets PRAGMA journal_mode=PERSIST on connect."""

    @staticmethod
    def _connect(path):
        return _connect_persist(path)


class NotificationStore75:
    """Persistent SQLite PERSIST notification store with (workspace, dedup_id) idempotency."""

    def __init__(self, path, *, clock=None):
        self._path = validate_db_path(path)
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable")
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._init_schema()

    def _connect(self):
        return _connect_persist(self._path)

    @contextmanager
    def _transaction(self):
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise
            else:
                db.execute("COMMIT")

    def _init_schema(self):
        with self._transaction() as db:
            db.execute(
                """CREATE TABLE IF NOT EXISTS fish_notifications75 (
                    id TEXT PRIMARY KEY,
                    workspace TEXT NOT NULL,
                    bot_id TEXT NOT NULL,
                    dedup_id TEXT NOT NULL,
                    source TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    title TEXT NOT NULL,
                    body TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    read_at TEXT,
                    UNIQUE(workspace, dedup_id)
                )"""
            )
            db.execute(
                """CREATE INDEX IF NOT EXISTS fish_notifications75_unread
                   ON fish_notifications75(workspace, bot_id, read_at)"""
            )

    @staticmethod
    def _row_to_dict(row, *, created=None):
        nid, ws, bot_id, dedup_id, source, kind, title, body, payload_s, created_at, read_at = row
        item = {
            "id": nid,
            "workspace": ws,
            "bot_id": bot_id,
            "dedup_id": dedup_id,
            "source": source,
            "kind": kind,
            "title": title,
            "body": body,
            "payload": json.loads(payload_s),
            "created_at": created_at,
            "read_at": read_at,
        }
        if created is not None:
            item["created"] = created
        return item

    def record(
        self,
        workspace,
        bot_id,
        dedup_id,
        source,
        kind,
        title,
        body="",
        payload=None,
    ):
        ws = _req_str(workspace, "workspace", max_len=128)
        bot = _req_str(bot_id, "bot_id", max_len=128)
        did = _req_str(dedup_id, "dedup_id", max_len=256)
        src = _req_str(source, "source", max_len=64)
        knd = _req_str(kind, "kind", max_len=64)
        ttl = _req_str(title, "title", max_len=500)
        bdy = _opt_str(body, "body", max_len=32768)
        if payload is None:
            payload_obj = {}
        elif type(payload) is dict:
            payload_obj = payload
        else:
            raise ValueError("payload must be a dict")
        payload_s = json.dumps(payload_obj, sort_keys=True, ensure_ascii=False)

        for field, val in (
            ("workspace", ws),
            ("bot_id", bot),
            ("dedup_id", did),
            ("source", src),
            ("kind", knd),
            ("title", ttl),
            ("body", bdy),
            ("payload", payload_obj),
            ("payload_json", payload_s),
        ):
            _scan_value_for_secrets(val, field)

        nid = "notif_" + uuid.uuid4().hex[:16]
        now_s = _utc_iso(_utc_now(self._clock))
        with self._transaction() as db:
            cur = db.execute(
                """INSERT INTO fish_notifications75 (
                       id, workspace, bot_id, dedup_id, source, kind, title, body,
                       payload_json, created_at, read_at
                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
                   ON CONFLICT(workspace, dedup_id) DO NOTHING""",
                (nid, ws, bot, did, src, knd, ttl, bdy, payload_s, now_s),
            )
            inserted = cur.rowcount == 1
            row = db.execute(
                """SELECT id, workspace, bot_id, dedup_id, source, kind, title, body,
                          payload_json, created_at, read_at
                   FROM fish_notifications75
                   WHERE workspace=? AND dedup_id=?""",
                (ws, did),
            ).fetchone()
        return self._row_to_dict(row, created=inserted)

    def record_trigger_fire(self, trig, prompt, fire_key, *, payload=None):
        if type(trig) is not dict:
            raise ValueError("invalid trigger metadata")
        meta = {
            "trigger_id": trig["id"],
            "trigger_kind": trig["kind"],
            "fire_key": fire_key,
        }
        if payload is not None:
            if type(payload) is not dict:
                raise ValueError("payload must be a dict")
            meta.update(payload)
        return self.record(
            workspace=trig["workspace"],
            bot_id=trig["botId"],
            dedup_id=f"trigger:{trig['id']}:{fire_key}",
            source="trigger",
            kind=trig["kind"],
            title=trig["name"],
            body=prompt,
            payload=meta,
        )

    def record_wait_notice(self, workspace, notice):
        if type(notice) is not dict:
            raise ValueError("invalid wait notice")
        body = notice.get("note") or notice.get("follow_up") or notice.get("if") or notice["label"]
        meta = {
            "wait_id": notice["id"],
            "conversation": notice["conversation"],
            "type": notice["type"],
            "note": notice.get("note"),
            "if": notice.get("if"),
            "follow_up": notice.get("follow_up"),
        }
        return self.record(
            workspace=workspace,
            bot_id=notice["person"],
            dedup_id=f"wait:{notice['id']}",
            source="waits60",
            kind=notice["type"],
            title=notice["label"],
            body=body,
            payload=meta,
        )

    def list_unread(self, workspace, bot_id, *, limit=100):
        ws = _req_str(workspace, "workspace", max_len=128)
        bot = _req_str(bot_id, "bot_id", max_len=128)
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("invalid limit")
        with closing(self._connect()) as db:
            rows = db.execute(
                """SELECT id, workspace, bot_id, dedup_id, source, kind, title, body,
                          payload_json, created_at, read_at
                   FROM fish_notifications75
                   WHERE workspace=? AND bot_id=? AND read_at IS NULL
                   ORDER BY rowid ASC
                   LIMIT ?""",
                (ws, bot, limit),
            ).fetchall()
        return [self._row_to_dict(r) for r in rows]

    def list_notifications(self, workspace, *, bot_id=None, unread_only=False,
                           limit=100):
        ws = _req_str(workspace, "workspace", max_len=128)
        if bot_id is not None:
            bot_id = _req_str(bot_id, "bot_id", max_len=128)
        if type(unread_only) is not bool:
            raise ValueError("unread must be boolean")
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("invalid limit")
        clauses = ["workspace=?"]
        args = [ws]
        if bot_id is not None:
            clauses.append("bot_id=?")
            args.append(bot_id)
        if unread_only:
            clauses.append("read_at IS NULL")
        args.append(limit)
        with closing(self._connect()) as db:
            rows = db.execute(
                """SELECT id, workspace, bot_id, dedup_id, source, kind, title, body,
                          payload_json, created_at, read_at
                   FROM fish_notifications75
                   WHERE """ + " AND ".join(clauses) +
                " ORDER BY rowid ASC LIMIT ?", tuple(args)).fetchall()
        return [self._row_to_dict(r) for r in rows]

    def ack_workspace(self, workspace, notification_id):
        ws = _req_str(workspace, "workspace", max_len=128)
        nid = _req_str(notification_id, "notification_id", max_len=128)
        now_s = _utc_iso(_utc_now(self._clock))
        with self._transaction() as db:
            cur = db.execute(
                """UPDATE fish_notifications75
                   SET read_at=?
                   WHERE id=? AND workspace=? AND read_at IS NULL""",
                (now_s, nid, ws),
            )
            return cur.rowcount == 1

    def get_notification(self, workspace, notification_id):
        ws = _req_str(workspace, "workspace", max_len=128)
        nid = _req_str(notification_id, "notification_id", max_len=128)
        with closing(self._connect()) as db:
            row = db.execute(
                """SELECT id, workspace, bot_id, dedup_id, source, kind, title, body,
                          payload_json, created_at, read_at
                   FROM fish_notifications75
                   WHERE workspace=? AND id=?""", (ws, nid)).fetchone()
        return None if row is None else self._row_to_dict(row)

    def get_notification_by_dedup(self, workspace, dedup_id):
        ws = _req_str(workspace, "workspace", max_len=128)
        did = _req_str(dedup_id, "dedup_id", max_len=256)
        with closing(self._connect()) as db:
            row = db.execute(
                """SELECT id, workspace, bot_id, dedup_id, source, kind, title, body,
                          payload_json, created_at, read_at
                   FROM fish_notifications75
                   WHERE workspace=? AND dedup_id=?""", (ws, did)).fetchone()
        return None if row is None else self._row_to_dict(row)

    def ack(self, workspace, bot_id, notification_id):
        ws = _req_str(workspace, "workspace", max_len=128)
        bot = _req_str(bot_id, "bot_id", max_len=128)
        nid = _req_str(notification_id, "notification_id", max_len=128)
        now_s = _utc_iso(_utc_now(self._clock))
        with self._transaction() as db:
            cur = db.execute(
                """UPDATE fish_notifications75
                   SET read_at=?
                   WHERE id=? AND workspace=? AND bot_id=? AND read_at IS NULL""",
                (now_s, nid, ws, bot),
            )
            return cur.rowcount == 1


class CrashRecoveryCoordinator75:
    """Single-workspace crash reconciliation using admin52.bind + Results.verifier."""

    def __init__(self, hub, results, *, is_worker_stopped):
        if not isinstance(hub, Hub):
            raise TypeError("hub must be a Hub instance")
        if not isinstance(results, Results) or results.db is not hub.db:
            raise ValueError("results must belong to this hub")
        if not callable(is_worker_stopped):
            raise TypeError("is_worker_stopped must be callable")
        _ensure_hub_persist(hub)
        self._hub = hub
        self._results = results
        self._is_worker_stopped = is_worker_stopped
        self._capability = object()
        self._last_outcomes = {}
        self._admin = bind(hub, self._capability, review=self._build_review())

    def _build_review(self):
        last_probe = {}

        def _stopped_flag(job, worker, attempt):
            probe = self._is_worker_stopped(job, worker, attempt)
            last_probe[(job, worker, attempt)] = probe
            return probe is True

        verifier = self._results.verifier(_stopped_flag)

        def _review(job, worker, attempt):
            outcome = verifier(job, worker, attempt)
            if outcome is None and last_probe.get((job, worker, attempt)) == "never_started":
                if self._results.read(job, worker, attempt) is None:
                    outcome = "never_started"
                else:
                    outcome = "confirmed"
            self._last_outcomes[(job, worker, attempt)] = outcome
            return outcome

        return _review

    def reconcile_interrupted(self):
        rows = self._hub.db.execute(
            """SELECT id, owner, state, version
               FROM jobs
               WHERE state IN ('busy', 'unknown')
               ORDER BY rowid ASC"""
        ).fetchall()
        summary = {
            "scanned": len(rows),
            "confirmed": [],
            "uncertain": [],
            "never_started": [],
            "live_or_skipped": [],
            "details": [],
        }
        for job_id, worker, prev_state, version in rows:
            if type(worker) is not str or not worker or type(version) is not int or version < 0:
                summary["live_or_skipped"].append(job_id)
                summary["details"].append(
                    {
                        "job": job_id,
                        "worker": worker,
                        "version": version,
                        "previous_state": prev_state,
                        "new_state": prev_state,
                        "outcome": None,
                        "changed": False,
                    }
                )
                continue
            self._last_outcomes.pop((job_id, worker, version), None)
            changed = self._admin(
                self._capability,
                "review",
                job=job_id,
                worker=worker,
                version=version,
            )
            outcome = self._last_outcomes.pop((job_id, worker, version), None)
            new_row = self._hub.db.execute(
                "SELECT state FROM jobs WHERE id=? AND version=?",
                (job_id, version),
            ).fetchone()
            new_state = new_row[0] if new_row else prev_state
            if outcome == "confirmed" and new_state == "done":
                summary["confirmed"].append(job_id)
            elif outcome == "uncertain" and new_state == "unknown":
                summary["uncertain"].append(job_id)
            elif outcome == "never_started" and new_state == "ready":
                summary["never_started"].append(job_id)
            else:
                summary["live_or_skipped"].append(job_id)
            summary["details"].append(
                {
                    "job": job_id,
                    "worker": worker,
                    "version": version,
                    "previous_state": prev_state,
                    "new_state": new_state,
                    "outcome": outcome,
                    "changed": bool(changed),
                }
            )
        return summary


class _LoopbackHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = False
    block_on_close = True


class HeadlessDaemon75:
    """Loopback JSON-only HTTP host + real-clock background pump."""

    def __init__(
        self,
        *,
        host="127.0.0.1",
        port=0,
        authenticate,
        notification_store,
        trigger_store=None,
        workspaces=None,
        hub_path=None,
        workspace="default",
        adapters=None,
        worker=None,
        execute=None,
        services=None,
        conditions=None,
        check_back_grace=CHECK_BACK_GRACE,
        script_runner=None,
        poll_interval=_DEFAULT_POLL_INTERVAL,
        clock=None,
        utc_clock=None,
        reconcile_on_start=False,
        is_worker_stopped=None,
        on_error=None,
    ):
        if host != "127.0.0.1":
            raise ValueError("HeadlessDaemon75 only binds 127.0.0.1")
        if type(port) is not int or not 0 <= port <= 65535:
            raise ValueError("invalid port")
        if not callable(authenticate):
            raise TypeError("authenticate must be callable")
        if type(poll_interval) not in (int, float) or not 0 < poll_interval <= 60:
            raise ValueError("invalid poll_interval")
        if clock is not None and not callable(clock):
            raise TypeError("clock must be callable")
        if utc_clock is not None and not callable(utc_clock):
            raise TypeError("utc_clock must be callable")
        if on_error is not None and not callable(on_error):
            raise TypeError("on_error must be callable")

        self._host = host
        self._requested_port = port
        self._authenticate = authenticate
        self._poll_interval = float(poll_interval)
        self._clock = clock or time.time
        self._utc_clock = utc_clock or (lambda: datetime.now(timezone.utc))
        self._script_runner = script_runner
        self._reconcile_on_start = bool(reconcile_on_start)
        self._is_worker_stopped = is_worker_stopped
        self._on_error = on_error

        if isinstance(notification_store, NotificationStore75):
            self._notifications = notification_store
        else:
            self._notifications = NotificationStore75(notification_store, clock=self._utc_clock)

        if trigger_store is None:
            self._triggers = None
        elif isinstance(trigger_store, TriggerStore):
            self._triggers = trigger_store
            with closing(_connect_persist(self._triggers._path)):
                pass
        else:
            self._triggers = TriggerStore(trigger_store)
            with closing(_connect_persist(self._triggers._path)):
                pass

        self._workspace_specs = self._normalize_workspaces(
            workspaces=workspaces,
            hub_path=hub_path,
            workspace=workspace,
            adapters=adapters,
            worker=worker,
            execute=execute,
            services=services,
            conditions=conditions,
            check_back_grace=check_back_grace,
            is_worker_stopped=is_worker_stopped,
        )

        self._stop_event = threading.Event()
        self._pump_ready = threading.Event()
        self._startup_error = None
        self._errors_lock = threading.Lock()
        self._background_errors = []
        self._server = None
        self._http_thread = None
        self._pump_thread = None
        self.port = None
        self.base_url = None

    @staticmethod
    def _normalize_workspaces(
        *,
        workspaces,
        hub_path,
        workspace,
        adapters,
        worker,
        execute,
        services,
        conditions,
        check_back_grace,
        is_worker_stopped,
    ):
        specs = {}
        if workspaces is not None:
            if type(workspaces) is not dict or not workspaces:
                raise ValueError("workspaces must be a non-empty dict")
            items = workspaces.items()
        elif hub_path is not None:
            items = [
                (
                    workspace,
                    {
                        "hub_path": hub_path,
                        "adapters": adapters,
                        "worker": worker,
                        "execute": execute,
                        "services": services,
                        "conditions": conditions,
                        "check_back_grace": check_back_grace,
                        "is_worker_stopped": is_worker_stopped,
                    },
                )
            ]
        else:
            return specs

        for ws_name, raw_cfg in items:
            ws = _req_str(ws_name, "workspace", max_len=128)
            if isinstance(raw_cfg, (str, Path)):
                cfg = {"hub_path": raw_cfg}
            elif type(raw_cfg) is dict:
                cfg = dict(raw_cfg)
            else:
                raise ValueError(f"invalid workspace config for {ws}")
            if "hub_path" not in cfg:
                raise ValueError(f"hub_path required for {ws}")
            hpath = validate_db_path(cfg["hub_path"])
            ws_worker = cfg.get("worker", worker)
            ws_execute = cfg.get("execute", execute)
            ws_adapters = cfg.get("adapters", adapters)
            if ws_adapters is None:
                if ws_worker is not None:
                    ws_adapters = {ws_worker: lambda _: True}
                else:
                    ws_adapters = {}
            specs[ws] = {
                "hub_path": hpath,
                "adapters": dict(ws_adapters),
                "worker": ws_worker,
                "execute": ws_execute,
                "services": cfg.get("services", services),
                "conditions": dict(cfg.get("conditions", conditions) or {}),
                "check_back_grace": cfg.get("check_back_grace", check_back_grace),
                "is_worker_stopped": cfg.get("is_worker_stopped", is_worker_stopped),
            }
        return specs

    @property
    def background_errors(self):
        with self._errors_lock:
            return list(self._background_errors)

    def _record_error(self, exc):
        with self._errors_lock:
            self._background_errors.append(exc)
        if self._on_error is not None:
            try:
                self._on_error(exc)
            except Exception:
                pass

    def _verify_webhook_token(self, workspace, token):
        if self._triggers is None or type(token) is not str or not token:
            return False
        with closing(_connect_persist(self._triggers._path)) as db:
            rows = db.execute(
                """SELECT webhook_token
                   FROM fish_triggers64
                   WHERE workspace=? AND enabled=1 AND kind='webhook'""",
                (workspace,),
            ).fetchall()
        matched = False
        for (stored,) in rows:
            if type(stored) is str and stored and hmac.compare_digest(stored, token):
                matched = True
        return matched

    def _authenticate_bearer(self, auth_header):
        if type(auth_header) is not str:
            raise PermissionError(_LOGIN_UNAVAILABLE)
        parts = auth_header.split(" ", 1)
        if len(parts) != 2 or parts[0].lower() != "bearer":
            raise PermissionError(_LOGIN_UNAVAILABLE)
        token = parts[1]
        if not token or any(ch.isspace() for ch in token):
            raise PermissionError(_LOGIN_UNAVAILABLE)
        try:
            identity = self._authenticate(token)
        except Exception:
            raise PermissionError(_LOGIN_UNAVAILABLE) from None
        if type(identity) is not tuple or len(identity) != 2:
            raise PermissionError(_LOGIN_UNAVAILABLE)
        ws, bot = identity
        if type(ws) is not str or not ws.strip() or type(bot) is not str or not bot.strip():
            raise PermissionError(_LOGIN_UNAVAILABLE)
        return ws, bot

    def _make_handler_class(self):
        daemon = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.0"

            def log_message(self, format, *args):
                return

            def send_error(self, code, message=None, explain=None):
                self._send_json(int(code), {"error": "request error"})

            def _send_json(self, status, payload):
                raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(int(status))
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(raw)

            def _read_json_dict(self, *, error_msg):
                raw_len = self.headers.get("Content-Length")
                if raw_len is None or not raw_len.strip().isdecimal():
                    return None, (HTTPStatus.BAD_REQUEST, {"error": error_msg})
                length = int(raw_len.strip())
                if length < 0 or length > _MAX_BODY_BYTES:
                    return None, (HTTPStatus.BAD_REQUEST, {"error": error_msg})
                body_bytes = self.rfile.read(length)
                if len(body_bytes) != length:
                    return None, (HTTPStatus.BAD_REQUEST, {"error": error_msg})
                try:
                    decoded = json.loads(body_bytes.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    return None, (HTTPStatus.BAD_REQUEST, {"error": error_msg})
                if type(decoded) is not dict:
                    return None, (HTTPStatus.BAD_REQUEST, {"error": error_msg})
                return decoded, None

            def do_GET(self):
                try:
                    path = urlsplit(self.path).path
                    if path == "/health":
                        self._send_json(HTTPStatus.OK, {"ok": True, "running": True})
                        return
                    if path == "/notifications":
                        try:
                            ws, bot = daemon._authenticate_bearer(self.headers.get("Authorization"))
                        except PermissionError:
                            self._send_json(HTTPStatus.UNAUTHORIZED, {"error": _LOGIN_UNAVAILABLE})
                            return
                        items = daemon._notifications.list_unread(ws, bot)
                        self._send_json(
                            HTTPStatus.OK,
                            {
                                "ok": True,
                                "workspace": ws,
                                "bot_id": bot,
                                "notifications": items,
                            },
                        )
                        return
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
                except Exception:
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "internal error"})

            def do_POST(self):
                try:
                    path = urlsplit(self.path).path
                    if path == "/notifications/ack":
                        try:
                            ws, bot = daemon._authenticate_bearer(self.headers.get("Authorization"))
                        except PermissionError:
                            self._send_json(HTTPStatus.UNAUTHORIZED, {"error": _LOGIN_UNAVAILABLE})
                            return
                        body, err = self._read_json_dict(error_msg="invalid ack request")
                        if err is not None:
                            self._send_json(*err)
                            return
                        if set(body.keys()) != {"notification_id"}:
                            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid ack request"})
                            return
                        try:
                            nid = _req_str(body.get("notification_id"), "notification_id", max_len=128)
                        except ValueError:
                            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid ack request"})
                            return
                        acked = daemon._notifications.ack(ws, bot, nid)
                        if not acked:
                            self._send_json(
                                HTTPStatus.NOT_FOUND,
                                {"ok": False, "acked": False, "error": "notification not found"},
                            )
                            return
                        self._send_json(
                            HTTPStatus.OK,
                            {"ok": True, "acked": True, "notification_id": nid},
                        )
                        return

                    if path.startswith("/webhooks/"):
                        suffix = path[len("/webhooks/"):]
                        if not suffix or "/" in suffix:
                            self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
                            return
                        ws_raw = unquote(suffix)
                        try:
                            ws = _req_str(ws_raw, "workspace", max_len=128)
                        except ValueError:
                            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid webhook request"})
                            return

                        token = self.headers.get("X-Webhook-Token")
                        if type(token) is not str or not token.strip() or not daemon._verify_webhook_token(ws, token):
                            self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"})
                            return

                        delivery_id = self.headers.get("X-Delivery-Id")
                        try:
                            delivery_id = _req_str(delivery_id, "X-Delivery-Id", max_len=256)
                        except ValueError:
                            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid webhook request"})
                            return

                        body, err = self._read_json_dict(error_msg="invalid webhook request")
                        if err is not None:
                            self._send_json(*err)
                            return

                        try:
                            _scan_value_for_secrets(body, "payload")
                        except ValueError:
                            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid webhook request"})
                            return

                        event_type = (
                            self.headers.get("X-Webhook-Event")
                            or self.headers.get("X-Event-Type")
                            or (body.get("event_type") if type(body.get("event_type")) is str and body.get("event_type").strip() else None)
                            or (body.get("event") if type(body.get("event")) is str and body.get("event").strip() else None)
                            or "webhook"
                        )
                        try:
                            event_type = _req_str(event_type, "event_type", max_len=128)
                        except ValueError:
                            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid webhook request"})
                            return

                        created_ids = []

                        def _dispatch(trig, prompt, fire_key):
                            rec = daemon._notifications.record_trigger_fire(
                                trig,
                                prompt,
                                fire_key,
                                payload={"delivery_id": delivery_id, "event_type": event_type},
                            )
                            created_ids.append(rec["id"])

                        runs = daemon._triggers.ingest_webhook(
                            workspace=ws,
                            webhook_token=token,
                            event_type=event_type,
                            payload=body,
                            delivery_id=delivery_id,
                            now=_utc_now(daemon._utc_clock),
                            dispatch=_dispatch,
                            script_runner=daemon._script_runner,
                        )
                        if any(r.get("status") == "failed" for r in runs):
                            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid webhook request"})
                            return
                        self._send_json(
                            HTTPStatus.OK,
                            {
                                "ok": True,
                                "workspace": ws,
                                "delivery_id": delivery_id,
                                "fired": len(runs),
                                "notifications": created_ids,
                            },
                        )
                        return

                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
                except Exception:
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "internal error"})

            def _method_not_allowed(self):
                self._send_json(HTTPStatus.METHOD_NOT_ALLOWED, {"error": "method not allowed"})

            do_PUT = _method_not_allowed
            do_DELETE = _method_not_allowed
            do_PATCH = _method_not_allowed
            do_HEAD = _method_not_allowed
            do_OPTIONS = _method_not_allowed

        return _Handler

    def _pump_loop(self):
        runtimes = []
        try:
            for ws_name, spec in self._workspace_specs.items():
                hub = Hub(str(spec["hub_path"]), spec["adapters"])
                try:
                    _ensure_hub_persist(hub)
                    if self._reconcile_on_start and spec["is_worker_stopped"] is not None:
                        results = Results(hub)
                        CrashRecoveryCoordinator75(
                            hub,
                            results,
                            is_worker_stopped=spec["is_worker_stopped"],
                        ).reconcile_interrupted()
                    waits = Waits60(
                        hub,
                        services=spec["services"],
                        clock=self._clock,
                        check_back_grace=spec["check_back_grace"],
                    )
                    for cname, cfn in spec["conditions"].items():
                        waits.register(cname, cfn)
                except BaseException:
                    hub.db.close()
                    raise
                runtimes.append((ws_name, hub, waits, spec["worker"], spec["execute"]))
        except BaseException as exc:
            for _, hub, _, _, _ in runtimes:
                try:
                    hub.db.close()
                except Exception:
                    pass
            self._startup_error = exc
            self._pump_ready.set()
            return

        self._pump_ready.set()

        wake = new_wake_event()
        backoff = IdleBackoff156(self._poll_interval)
        try:
            while not self._stop_event.is_set():
                wake.clear()
                progressed = False
                if self._triggers is not None and not self._stop_event.is_set():
                    try:
                        now_dt = _utc_now(self._utc_clock)

                        def _sched_dispatch(trig, prompt, fire_key):
                            self._notifications.record_trigger_fire(trig, prompt, fire_key)

                        runs = self._triggers.poll(
                            now=now_dt,
                            dispatch=_sched_dispatch,
                            script_runner=self._script_runner,
                        )
                        if runs:
                            progressed = True
                    except Exception as exc:
                        self._record_error(exc)

                for ws_name, hub, waits, worker, execute in runtimes:
                    if self._stop_event.is_set():
                        break
                    try:
                        fired = waits.poll(self._clock())
                        if fired:
                            progressed = True
                        for notice in waits.notices():
                            self._notifications.record_wait_notice(ws_name, notice)
                            waits.ack(notice["id"])
                            progressed = True
                    except Exception as exc:
                        self._record_error(exc)

                    if worker and callable(execute) and not self._stop_event.is_set():
                        try:
                            res = run_once(
                                hub,
                                worker,
                                execute,
                                stop=self._stop_event,
                                isolate=True,
                            )
                            if res is not None:
                                progressed = True
                        except Exception as exc:
                            self._record_error(exc)

                if self._stop_event.is_set():
                    break
                if progressed:
                    backoff.reset()
                    continue
                delay = backoff.next_delay(active=False)
                if wake.wait(delay):
                    backoff.reset()
        except BaseException as exc:
            self._record_error(exc)
        finally:
            drop_wake_event(wake)
            for _, hub, _, _, _ in runtimes:
                try:
                    if hub.db.in_transaction:
                        hub.db.rollback()
                    hub.db.close()
                except Exception as exc:
                    self._record_error(exc)

    def start(self):
        if self._server is not None:
            raise RuntimeError("daemon already started")
        self._stop_event.clear()
        self._pump_ready.clear()
        self._startup_error = None
        server = _LoopbackHTTPServer((self._host, self._requested_port), self._make_handler_class())
        self._server = server
        self.port = server.server_address[1]
        self.base_url = f"http://{self._host}:{self.port}"
        try:
            self._http_thread = threading.Thread(
                target=server.serve_forever,
                kwargs={"poll_interval": 0.05},
                name="HeadlessDaemon75-HTTP",
            )
            self._pump_thread = threading.Thread(
                target=self._pump_loop,
                name="HeadlessDaemon75-Pump",
            )
            self._http_thread.start()
            self._pump_thread.start()
            self._pump_ready.wait(timeout=10.0)
            if self._startup_error is not None:
                raise self._startup_error
        except BaseException:
            self.stop()
            raise
        return self

    def stop(self):
        self._stop_event.set()
        notify_wake()
        server = self._server
        if server is not None:
            try:
                if self._http_thread is not None and self._http_thread.is_alive():
                    server.shutdown()
            finally:
                server.server_close()
            self._server = None
        if self._http_thread is not None:
            if self._http_thread.ident is not None:
                self._http_thread.join(timeout=10.0)
            if self._http_thread.is_alive():
                raise RuntimeError("HTTP thread did not stop cleanly")
            self._http_thread = None
        if self._pump_thread is not None:
            if self._pump_thread.ident is not None:
                self._pump_thread.join(timeout=10.0)
            if self._pump_thread.is_alive():
                raise RuntimeError("pump thread did not stop cleanly")
            self._pump_thread = None

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.stop()
        return False
