"""Minimal admin fallback API for #40 FishHub (Step 91).

Loopback-only JSON endpoints for diagnostics and emergency host callbacks when
#41 Home is unavailable. Read-only SQLite snapshots of jobs, model-delivery
steps and today's UTC usage (plus, since Step 127, each thread's latest prompt
size kept apart from the totals); secrets are redacted from every returned string.
Every /admin/* request requires a strong bearer token and a literal loopback
Host header (defeats DNS rebinding). Request logs are suppressed and tokens are
never included in responses, errors or snapshots.
"""
from contextlib import closing
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from math import isfinite
import hmac
import json
import re
import sqlite3
import threading
import time
import urllib.parse

from live_model74 import _safe_redact, _to_utc_datetime
from usage_host82 import _identity
from usage_context127 import largest_contexts
from usage_ledger63 import _db_path, _timestamp

MAX_BODY = 4096
MAX_ITEMS = 500
_TOKEN_RE = re.compile(r"[A-Za-z0-9._~+/=-]{16,512}")
_JOB_RE = re.compile(r"[a-zA-Z0-9_-]{1,80}")


def _store_path(value):
    return _db_path(getattr(value, "_path", value))


def _safe_text(value, limit=200):
    if type(value) is not str:
        return ""
    text = _safe_redact(value)
    if any(ord(ch) < 32 for ch in text):
        text = "".join(ch if ord(ch) >= 32 else " " for ch in text)
    return text[:limit]


def _sanitize(value, depth=0):
    if depth > 4:
        return "[TRUNCATED]"
    if value is None or type(value) in (bool, int):
        return value
    if type(value) is float:
        return value if isfinite(value) else None
    if type(value) is str:
        return _safe_text(value, 500)
    if type(value) is list:
        return [_sanitize(item, depth + 1) for item in value[:50]]
    if type(value) is dict:
        out = {}
        for key, item in list(value.items())[:50]:
            if type(key) is not str:
                continue
            out[_safe_text(key, 80)] = _sanitize(item, depth + 1)
        return out
    return "[UNSUPPORTED]"


def _read_only(path):
    return sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)


def _tables(db):
    return {row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}


def _jobs_snapshot(hub_path):
    path = _db_path(hub_path)
    if not path.is_file():
        raise ValueError("hub store missing")
    try:
        with closing(_read_only(path)) as db:
            tables = _tables(db)
            if not {"jobs", "audit"}.issubset(tables):
                raise ValueError("hub schema incomplete")
            rows = db.execute("""SELECT id,owner,state,progress,version
                FROM jobs ORDER BY rowid""").fetchall()
    except sqlite3.Error:
        raise ValueError("hub store unreadable") from None
    counts = {}
    items = []
    for job, owner, state, progress, version in rows[:MAX_ITEMS]:
        state_text = _safe_text(state, 32)
        counts[state_text] = counts.get(state_text, 0) + 1
        items.append({
            "id": _safe_text(job, 80),
            "owner": _safe_text(owner, 80),
            "state": state_text,
            "progress": _safe_text(progress, 200),
            "version": version if type(version) is int else None,
        })
    for job, owner, state, progress, version in rows[MAX_ITEMS:]:
        state_text = _safe_text(state, 32)
        counts[state_text] = counts.get(state_text, 0) + 1
    return {
        "total": len(rows),
        "truncated": len(rows) > MAX_ITEMS,
        "counts": counts,
        "items": items,
    }


def _steps_snapshot(steps_path):
    if steps_path is None:
        return {"available": False, "error": "not configured", "items": []}
    try:
        path = _store_path(steps_path)
    except ValueError:
        return {"available": False, "error": "invalid path", "items": []}
    if not path.is_file():
        return {"available": False, "error": "missing", "items": []}
    try:
        with closing(_read_only(path)) as db:
            if "fish_steps51" not in _tables(db):
                return {"available": False, "error": "schema incomplete", "items": []}
            total = db.execute("SELECT COUNT(*) FROM fish_steps51").fetchone()[0]
            rows = db.execute("""SELECT task,step,done FROM fish_steps51
                ORDER BY rowid LIMIT ?""", (MAX_ITEMS,)).fetchall()
    except sqlite3.Error:
        return {"available": False, "error": "unreadable", "items": []}
    items = [{
        "task": _safe_text(task, 80),
        "step": _safe_text(step, 80),
        "done": bool(done) if done in (0, 1) else None,
    } for task, step, done in rows]
    return {
        "available": True,
        "total": total,
        "truncated": total > MAX_ITEMS,
        "items": items,
    }


def _usage_snapshot(ledger_path, workspace, now):
    if ledger_path is None:
        return {"available": False, "error": "not configured", "period": "today",
                "timeZone": "UTC", "byMember": []}
    try:
        path = _store_path(ledger_path)
    except ValueError:
        return {"available": False, "error": "invalid path", "period": "today",
                "timeZone": "UTC", "byMember": []}
    if not path.is_file():
        return {"available": False, "error": "missing", "period": "today",
                "timeZone": "UTC", "byMember": []}
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    end = start + timedelta(days=1)
    try:
        with closing(_read_only(path)) as db:
            if "fish_usage63" not in _tables(db):
                return {"available": False, "error": "schema incomplete",
                        "period": "today", "timeZone": "UTC", "byMember": []}
            rows = db.execute("""SELECT member,COUNT(*),COALESCE(SUM(input),0),
                COALESCE(SUM(output),0),COALESCE(SUM(cached_input),0),
                COALESCE(SUM(bar_tokens),0),COALESCE(SUM(cost_usd),0),
                COALESCE(SUM(not_billed_usd),0),
                COALESCE(SUM(CASE WHEN cost_usd IS NULL AND not_billed_usd IS NULL
                    THEN 1 ELSE 0 END),0)
                FROM fish_usage63 WHERE workspace=? AND occurred>=? AND occurred<?
                GROUP BY member ORDER BY member""",
                (workspace, _timestamp(start), _timestamp(end))).fetchall()
            contexts, context_total = largest_contexts(db, workspace)
    except (sqlite3.Error, ValueError, TypeError):
        return {"available": False, "error": "unreadable", "period": "today",
                "timeZone": "UTC", "byMember": []}
    by_member = []
    totals = {"turns": 0, "input": 0, "output": 0, "cachedInput": 0,
              "barTokens": 0, "costUsd": 0.0, "notBilledUsd": 0.0,
              "unpricedTurns": 0}
    for member, turns, inp, outp, cached, bar, cost, waived, unpriced in rows:
        entry = {
            "member": _safe_text(member, 200),
            "turns": int(turns),
            "input": int(inp),
            "output": int(outp),
            "cachedInput": int(cached),
            "barTokens": int(bar),
            "costUsd": float(cost) if type(cost) in (int, float) and isfinite(cost) else 0.0,
            "notBilledUsd": float(waived) if type(waived) in (int, float) and isfinite(waived) else 0.0,
            "unpricedTurns": int(unpriced),
        }
        by_member.append(entry)
        for key in ("turns", "input", "output", "cachedInput", "barTokens", "unpricedTurns"):
            totals[key] += entry[key]
        totals["costUsd"] += entry["costUsd"]
        totals["notBilledUsd"] += entry["notBilledUsd"]
    return {
        "available": True,
        "period": "today",
        "timeZone": "UTC",
        "from": _timestamp(start),
        "to": _timestamp(end),
        "totals": totals,
        "byMember": by_member,
        # Step 127: each thread's latest prompt size, apart from today's totals.
        "currentContexts": {
            "items": [{
                "member": _safe_text(item["member"], 200),
                "thread": _safe_text(item["thread"], 200),
                "occurredAt": _safe_text(item["occurredAt"], 64),
                "promptTokens": item["promptTokens"],
                "cachedPromptTokens": item["cachedPromptTokens"],
                "outputTokens": item["outputTokens"],
            } for item in contexts],
            "total": context_total,
            "truncated": context_total > len(contexts),
        },
    }


def admin_snapshot(*, hub_path, workspace, steps_path=None, ledger_path=None,
                   modules=(), hub_version="unknown", clock=time.time):
    ws = _identity(workspace)
    if not callable(clock):
        raise ValueError("clock must be callable")
    now = _to_utc_datetime(clock(), field="clock")
    if isinstance(modules, (str, bytes)):
        raise ValueError("modules list required")
    mods = []
    for item in modules:
        if type(item) is not str:
            raise ValueError("invalid module name")
        _identity(item)
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,80}", item):
            raise ValueError("invalid module name")
        mods.append(item)
    mods = sorted(set(mods))
    version = _safe_text(hub_version, 64) or "unknown"
    return {
        "apiVersion": 1,
        "hubVersion": version,
        "workspace": ws,
        "generatedAt": _timestamp(now),
        "modules": mods,
        "jobs": _jobs_snapshot(hub_path),
        "steps": _steps_snapshot(steps_path),
        "usage": _usage_snapshot(ledger_path, ws, now),
    }


class _AdminHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


class _AdminHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "FishHubAdmin/1"
    sys_version = ""
    timeout = 10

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
        if not raw_len.isascii() or not raw_len.isdigit():
            return
        length = int(raw_len)
        if not 0 < length <= MAX_BODY:
            return
        try:
            self.rfile.read(length)
        except Exception:
            return

    def _host_ok(self):
        values = self.headers.get_all("Host") or []
        if len(values) != 1 or len(values[0]) > 128:
            return False
        return values[0].strip().lower() in self.owner._allowed_hosts

    def _authorized(self):
        values = self.headers.get_all("Authorization") or []
        if len(values) != 1 or not values[0].startswith("Bearer "):
            return False
        candidate = values[0][len("Bearer "):]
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

    def _path(self):
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.query or parsed.fragment:
            return None
        return parsed.path

    def _json_body(self, allow_empty=False):
        values = self.headers.get_all("Content-Length") or []
        if len(values) != 1:
            self._send(400, {"ok": False, "error": "invalid content length"})
            return None
        raw_len = values[0].strip()
        if not raw_len.isascii() or not raw_len.isdigit():
            self._send(400, {"ok": False, "error": "invalid content length"})
            return None
        length = int(raw_len)
        if length > MAX_BODY:
            self._send(413, {"ok": False, "error": "body too large"})
            return None
        if length == 0:
            self._body_read = True
            if allow_empty:
                return {}
            self._send(400, {"ok": False, "error": "invalid JSON body"})
            return None
        self._body_read = True
        body = self.rfile.read(length)
        try:
            data = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            self._send(400, {"ok": False, "error": "invalid JSON body"})
            return None
        if type(data) is not dict:
            self._send(400, {"ok": False, "error": "JSON object required"})
            return None
        return data

    def _run_snapshot(self):
        data = self.owner._snapshot()
        if type(data) is not dict:
            raise ValueError("invalid snapshot")
        return data

    def do_GET(self):
        if not self._guard():
            return
        path = self._path()
        if path not in ("/admin/v1/health", "/admin/v1/snapshot"):
            self._send(404, {"ok": False, "error": "not found"})
            return
        try:
            data = self._run_snapshot()
            if path == "/admin/v1/health":
                self._send(200, {
                    "ok": True,
                    "apiVersion": data.get("apiVersion", 1),
                    "hubVersion": _safe_text(data.get("hubVersion"), 64),
                    "modules": _sanitize(data.get("modules", [])),
                })
            elif path == "/admin/v1/snapshot":
                self._send(200, {"ok": True, "snapshot": _sanitize(data)})
        except Exception:
            self._send(500, {"ok": False, "error": "snapshot failed"})

    def do_POST(self):
        if not self._guard():
            return
        path = self._path()
        if path == "/admin/v1/reload":
            data = self._json_body(allow_empty=True)
            if data is None:
                return
            if data:
                self._send(400, {"ok": False, "error": "unexpected fields"})
                return
            if self.owner._reload is None:
                self._send(501, {"ok": False, "error": "reload unavailable"})
                return
            try:
                result = self.owner._reload()
            except Exception:
                self._send(500, {"ok": False, "error": "reload failed"})
                return
            self._send(200, {"ok": True, "result": _sanitize(result)})
        elif path == "/admin/v1/abort":
            data = self._json_body(allow_empty=True)
            if data is None:
                return
            if set(data) != {"job"}:
                self._send(400, {"ok": False, "error": "job required"})
                return
            job = data.get("job")
            if type(job) is not str or not _JOB_RE.fullmatch(job):
                self._send(400, {"ok": False, "error": "invalid job"})
                return
            if self.owner._abort is None:
                self._send(501, {"ok": False, "error": "abort unavailable"})
                return
            try:
                result = self.owner._abort(job)
            except Exception:
                self._send(500, {"ok": False, "error": "abort failed"})
                return
            if result is True:
                self._send(200, {"ok": True, "job": job})
            elif result is False or result is None:
                self._send(409, {"ok": False, "error": "abort refused", "job": job})
            else:
                self._send(500, {"ok": False, "error": "abort failed"})
        else:
            self._send(404, {"ok": False, "error": "not found"})

    def _method_not_allowed(self):
        if not self._guard():
            return
        self._send(405, {"ok": False, "error": "method not allowed"})

    do_PUT = do_DELETE = do_PATCH = do_OPTIONS = do_HEAD = _method_not_allowed


class AdminFallbackServer:
    """Loopback-only bearer-authenticated admin fallback JSON server."""

    def __init__(self, *, token, snapshot, reload=None, abort=None,
                 host="127.0.0.1", port=0):
        if host != "127.0.0.1":
            raise ValueError("loopback host required")
        if type(port) is not int or not 0 <= port <= 65535:
            raise ValueError("invalid port")
        if type(token) is not str or not _TOKEN_RE.fullmatch(token):
            raise ValueError("invalid admin token")
        if not callable(snapshot):
            raise ValueError("snapshot provider required")
        if reload is not None and not callable(reload):
            raise ValueError("reload must be callable")
        if abort is not None and not callable(abort):
            raise ValueError("abort must be callable")
        self.host = host
        self._requested_port = port
        self._token_bytes = token.encode("utf-8")
        self._snapshot = snapshot
        self._reload = reload
        self._abort = abort
        self._allowed_hosts = frozenset()
        self._httpd = None
        self._thread = None
        self._lock = threading.Lock()
        self._port = None

    @property
    def port(self):
        return self._port

    @property
    def base_url(self):
        if self._port is None:
            raise RuntimeError("server not started")
        return f"http://127.0.0.1:{self._port}"

    def start(self):
        with self._lock:
            if self._httpd is not None:
                return self
            httpd = _AdminHTTPServer((self.host, self._requested_port), _AdminHandler)
            httpd.owner = self
            port = httpd.server_address[1]
            self._allowed_hosts = frozenset({
                "127.0.0.1", f"127.0.0.1:{port}",
                "localhost", f"localhost:{port}",
            })
            self._httpd = httpd
            try:
                self._thread = threading.Thread(target=httpd.serve_forever,
                    kwargs={"poll_interval": 0.05}, daemon=True)
                self._thread.start()
            except BaseException:
                self._close_locked()
                raise
            self._port = port
            return self

    def close(self):
        with self._lock:
            self._close_locked()

    def _close_locked(self):
        if self._httpd is not None:
            if self._thread is not None and self._thread.is_alive():
                self._httpd.shutdown()
                self._thread.join(timeout=5.0)
                if self._thread.is_alive():
                    raise RuntimeError("admin thread did not stop")
            self._httpd.server_close()
        self._httpd = self._thread = self._port = None

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False
