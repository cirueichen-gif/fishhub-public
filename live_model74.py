"""Live model & quota adapter (Step 74) for FishHub.

Pure standard-library, headless/UI-less integration for:
- Parsing `agy.exe usage` TSV output into `quota62` / `triggers64` snapshots
- Reading live quota with `AgyQuotaReader` in a neutral empty temp `cwd`
- Splitting `agy` model IDs into `(base_model, thought_level)` for ACP
- Providing `LocalAgyLoopbackServer` (OpenAI-compatible `POST /v1/chat/completions`)
  backed by warm-started `agy.exe acp` with `-p` fallback or an injected offline runner
- Binding `quota62.subscription_executor` with `usage_ledger63.UsageLedger.record`
"""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from math import isfinite
import os
from pathlib import Path
import queue
import re
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.parse
import uuid

from collab68 import contains_secret
from providers29 import LOOPBACK_HOSTS, looks_like_secret, redact_secrets
from quota62 import subscription_executor

DEFAULT_AGY_EXE = r"C:\Users\cirue\AppData\Local\agy\bin\agy.exe"

_THOUGHT_LEVELS = ("xhigh", "high", "medium", "low")
_GROUP_TO_ENGINE = {
    "gemini models": "agy-gemini-pro",
    "claude and gpt models": "agy-claude-gpt",
}
_WINDOW_ALIASES = {
    "weekly limit remaining": "weekly",
    "five hour limit remaining": "five_hour",
}
_ALL_ENGINES = ("agy-hydrogen", "agy-gemini-pro", "agy-claude-gpt")
_PERCENT_RE = re.compile(r"^\s*([+-]?(?:\d+(?:\.\d+)?))\s*%\s*$")
_MAX_HTTP_BODY = 2_000_000


def _has_secret(text):
    if type(text) is not str or not text:
        return False
    return contains_secret(text) or looks_like_secret(text)


def _safe_redact(text):
    redacted = redact_secrets(str(text or ""))
    if _has_secret(redacted):
        return "[REDACTED]"
    return redacted


def _validate_account(account):
    if type(account) is not str or not account.strip() or "\x00" in account:
        raise ValueError("invalid account identifier")
    if _has_secret(account):
        raise ValueError("credential rejected in account")
    return account.strip()


def _to_utc_datetime(value, *, field="timestamp"):
    if type(value) is datetime:
        try:
            if value.utcoffset() is None:
                raise ValueError(f"{field} must be timezone-aware")
            return value.astimezone(timezone.utc)
        except (OverflowError, ValueError) as exc:
            raise ValueError(f"invalid {field}") from exc
    if type(value) in (int, float):
        if not isfinite(value) or not -1e12 < value < 1e12:
            raise ValueError(f"invalid {field}")
        try:
            return datetime.fromtimestamp(float(value), tz=timezone.utc)
        except (OverflowError, OSError, ValueError) as exc:
            raise ValueError(f"invalid {field}") from exc
    if type(value) is str:
        raw = value.strip()
        if not raw or _has_secret(raw):
            raise ValueError(f"invalid {field}")
        norm = raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw
        try:
            dt = datetime.fromisoformat(norm)
        except ValueError as exc:
            raise ValueError(f"invalid {field}") from exc
        if dt.utcoffset() is None:
            raise ValueError(f"{field} must include timezone")
        return dt.astimezone(timezone.utc)
    raise ValueError(f"invalid {field}")


def _iso_utc(dt):
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _unavailable_accounts(account, checked_iso):
    return {
        "accounts": [
            {
                "engine": eng,
                "account": account,
                "status": "unavailable",
                "checkedAt": checked_iso,
                "windows": [],
            }
            for eng in _ALL_ENGINES
        ]
    }


def _parse_remaining_percent(token):
    match = _PERCENT_RE.fullmatch(token)
    if not match:
        return None
    val = float(match.group(1))
    if not isfinite(val) or not 0.0 <= val <= 100.0:
        return None
    used = 100.0 - val
    if used.is_integer():
        return int(used)
    return round(used, 4)


def parse_agy_usage(raw_text, *, checked_at, account="local"):
    """Parse `agy.exe usage` TSV into a de-identified subscription snapshot.

    Produces `{"accounts": [...]}` compatible with `quota62.py` and
    `triggers64.TriggerStore.poll_limit_resets`.
    Never echoes secrets or malformed raw text; marks affected/all accounts
    `status="unavailable"` on secret matches or malformed output.
    """
    acct = _validate_account(account)
    checked_dt = _to_utc_datetime(checked_at, field="checked_at")
    checked_iso = _iso_utc(checked_dt)

    if type(raw_text) is not str or not raw_text.strip() or "\x00" in raw_text:
        return _unavailable_accounts(acct, checked_iso)
    if _has_secret(raw_text):
        return _unavailable_accounts(acct, checked_iso)

    grouped_windows = {
        "agy-gemini-pro": [],
        "agy-claude-gpt": [],
    }
    group_broken = {
        "agy-gemini-pro": False,
        "agy-claude-gpt": False,
    }
    saw_known_group = False

    for line in raw_text.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        if len(parts) < 3 or len(parts) > 4:
            return _unavailable_accounts(acct, checked_iso)

        group_raw = parts[0].strip().lower()
        engine = _GROUP_TO_ENGINE.get(group_raw)
        if engine is None:
            return _unavailable_accounts(acct, checked_iso)
        saw_known_group = True

        win_raw = parts[1].strip().lower()
        win_name = _WINDOW_ALIASES.get(win_raw)
        if win_name is None:
            if not win_raw or len(win_raw) > 64 or not re.fullmatch(r"[a-z0-9 _-]+", win_raw):
                group_broken[engine] = True
                continue
            win_name = re.sub(r"[^a-z0-9]+", "_", win_raw).strip("_")

        val_raw = parts[2].strip()
        reset_raw = parts[3].strip() if len(parts) == 4 else ""

        if val_raw.lower() == "disabled":
            if reset_raw:
                group_broken[engine] = True
            continue

        used_pct = _parse_remaining_percent(val_raw)
        if used_pct is None or not reset_raw:
            group_broken[engine] = True
            continue
        try:
            reset_dt = _to_utc_datetime(reset_raw, field="resetsAt")
        except ValueError:
            group_broken[engine] = True
            continue

        grouped_windows[engine].append(
            {
                "name": win_name,
                "usedPercent": used_pct,
                "resetsAt": _iso_utc(reset_dt),
            }
        )

    if not saw_known_group:
        return _unavailable_accounts(acct, checked_iso)

    future_resets = [
        w["resetsAt"]
        for wins in grouped_windows.values()
        for w in wins
        if _to_utc_datetime(w["resetsAt"]) > checked_dt
    ]
    hydrogen_reset = max(future_resets) if future_resets else _iso_utc(checked_dt + timedelta(days=7))

    accounts = [
        {
            "engine": "agy-hydrogen",
            "account": acct,
            "status": "ok",
            "checkedAt": checked_iso,
            "windows": [
                {
                    "name": "always_available",
                    "usedPercent": 0,
                    "resetsAt": hydrogen_reset,
                }
            ],
        }
    ]
    for eng in ("agy-gemini-pro", "agy-claude-gpt"):
        wins = grouped_windows[eng]
        if group_broken[eng] or not wins:
            accounts.append(
                {
                    "engine": eng,
                    "account": acct,
                    "status": "unavailable",
                    "checkedAt": checked_iso,
                    "windows": [],
                }
            )
        else:
            accounts.append(
                {
                    "engine": eng,
                    "account": acct,
                    "status": "ok",
                    "checkedAt": checked_iso,
                    "windows": wins,
                }
            )
    return {"accounts": accounts}


@contextmanager
def _neutral_temp_cwd(prefix="fishhub_agy_"):
    base = Path(tempfile.gettempdir()).resolve()
    neutral_dir = Path(tempfile.mkdtemp(prefix=prefix, dir=str(base)))
    try:
        yield str(neutral_dir)
    finally:
        shutil.rmtree(neutral_dir, ignore_errors=True)


class AgyQuotaReader:
    """Callable subscription quota reader backed by `agy.exe usage`."""

    def __init__(self, exe_path=DEFAULT_AGY_EXE, *, account="local", clock=time.time, runner=None, timeout=15.0):
        if isinstance(exe_path, os.PathLike):
            exe_str = os.fspath(exe_path)
        elif type(exe_path) is str:
            exe_str = exe_path
        else:
            raise ValueError("invalid exe_path")
        if not exe_str.strip() or "\x00" in exe_str:
            raise ValueError("invalid exe_path")
        if not callable(clock):
            raise ValueError("clock must be callable")
        if runner is not None and not callable(runner):
            raise ValueError("runner must be callable")
        if type(timeout) not in (int, float) or not isfinite(timeout) or not 0 < timeout <= 300:
            raise ValueError("invalid timeout")

        self.exe_path = exe_str
        self.account = _validate_account(account)
        self.clock = clock
        self.runner = runner
        self.timeout = float(timeout)

    def _run_usage(self, cwd):
        cmd = [self.exe_path, "usage"]
        if self.runner is not None:
            result = self.runner(cmd, cwd=cwd)
            if type(result) is str:
                return result
            if hasattr(result, "returncode") and hasattr(result, "stdout"):
                if result.returncode != 0:
                    raise OSError("quota command failed")
                return result.stdout if type(result.stdout) is str else ""
            raise ValueError("invalid quota runner output")

        proc = subprocess.run(
            cmd,
            cwd=cwd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=self.timeout,
        )
        if proc.returncode != 0:
            raise OSError("quota command failed")
        return proc.stdout

    def read(self, *, scope="subscription"):
        if type(scope) is not str or scope != "subscription":
            raise ValueError("invalid quota scope")
        now_val = self.clock()
        checked_dt = _to_utc_datetime(now_val, field="clock")
        checked_iso = _iso_utc(checked_dt)
        try:
            with _neutral_temp_cwd("fishhub_agy_usage_") as neutral_cwd:
                raw_text = self._run_usage(neutral_cwd)
        except (OSError, subprocess.SubprocessError, ValueError):
            return _unavailable_accounts(self.account, checked_iso)
        return parse_agy_usage(raw_text, checked_at=checked_dt, account=self.account)

    def __call__(self, *, scope="subscription"):
        return self.read(scope=scope)


def parse_agy_model_id(model_str):
    """Split `<base>-<thought_level>` into `(base_model, thought_level)`.

    Example: `gemini-4-hydrogen-high` -> `('gemini-4-hydrogen', 'high')`.
    Models without a recognized thought-level suffix return `(model_str, None)`.
    """
    if type(model_str) is not str or not model_str.strip() or "\x00" in model_str:
        raise ValueError("invalid model_str")
    cleaned = model_str.strip()
    if any(ch.isspace() for ch in cleaned) or _has_secret(cleaned):
        raise ValueError("invalid model_str")
    for level in _THOUGHT_LEVELS:
        suffix = "-" + level
        if cleaned.endswith(suffix) and len(cleaned) > len(suffix):
            return cleaned[: -len(suffix)], level
    return cleaned, None


def _extract_prompt_from_messages(messages):
    if type(messages) is not list or not messages:
        raise ValueError("messages must be a non-empty list")
    parts = []
    for item in messages:
        if type(item) is not dict:
            raise ValueError("invalid message entry")
        content = item.get("content")
        if type(content) is not str or not content.strip():
            raise ValueError("message content must be a non-empty string")
        role = str(item.get("role") or "user").strip().lower()
        if len(messages) == 1 and role == "user":
            parts.append(content)
        else:
            parts.append(f"[{role}] {content}")
    return "\n".join(parts)


class _DefaultAgyRunner:
    """Warm-started `agy.exe acp` runner with `agy.exe -p` fallback."""

    def __init__(self, *, exe_path=DEFAULT_AGY_EXE, timeout=120.0):
        self.exe_path = str(exe_path)
        self.timeout = float(timeout)
        self._lock = threading.Lock()
        self._proc = None
        self._cwd = None
        self._line_queue = None
        self._reader_thread = None
        self._next_id = 1
        self._initialized = False
        self.permission_requests_cancelled = 0
        self.fallback_invocations = 0

    def _ensure_cwd(self):
        if self._cwd is None or not os.path.isdir(self._cwd):
            base = Path(tempfile.gettempdir()).resolve()
            self._cwd = tempfile.mkdtemp(prefix="fishhub_acp_", dir=str(base))
        return self._cwd

    def _stop_proc(self):
        proc = self._proc
        self._proc = None
        self._initialized = False
        self._line_queue = None
        if proc is not None:
            if proc.stdin is not None:
                try:
                    proc.stdin.close()
                except OSError:
                    pass
            try:
                if proc.poll() is None:
                    proc.terminate()
                    proc.wait(timeout=3.0)
            except (OSError, subprocess.TimeoutExpired):
                try:
                    proc.kill()
                    proc.wait(timeout=2.0)
                except (OSError, subprocess.TimeoutExpired):
                    pass
            if self._reader_thread is not None and self._reader_thread.is_alive():
                self._reader_thread.join(timeout=1.0)
            for stream in (proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
        self._reader_thread = None

    def close(self):
        with self._lock:
            self._stop_proc()
            if self._cwd is not None:
                shutil.rmtree(self._cwd, ignore_errors=True)
                self._cwd = None

    def _pump_stdout(self, proc, q):
        try:
            assert proc.stdout is not None
            for line in proc.stdout:
                q.put(line)
        except (OSError, ValueError):
            pass
        finally:
            q.put(None)

    def _send_json(self, obj):
        if self._proc is None or self._proc.stdin is None:
            raise OSError("ACP process stdin unavailable")
        payload = json.dumps(obj, ensure_ascii=False) + "\n"
        self._proc.stdin.write(payload)
        self._proc.stdin.flush()

    def _rpc(self, method, params, timeout):
        if self._proc is None or self._proc.poll() is not None or self._line_queue is None:
            raise OSError("ACP process is not running")
        req_id = self._next_id
        self._next_id += 1
        self._send_json({"jsonrpc": "2.0", "id": req_id, "method": method, "params": params})

        deadline = time.monotonic() + timeout
        chunks = []
        while True:
            rem = deadline - time.monotonic()
            if rem <= 0:
                raise TimeoutError(f"ACP {method} timed out")
            try:
                line = self._line_queue.get(timeout=rem)
            except queue.Empty as exc:
                raise TimeoutError(f"ACP {method} timed out") from exc
            if line is None:
                raise OSError(f"ACP closed stdout during {method}")
            text = line.strip()
            if not text:
                continue
            try:
                msg = json.loads(text)
            except ValueError:
                continue
            if type(msg) is not dict:
                continue

            if "id" in msg and "method" in msg:
                if msg["method"] == "session/request_permission":
                    self.permission_requests_cancelled += 1
                    self._send_json(
                        {
                            "jsonrpc": "2.0",
                            "id": msg["id"],
                            "result": {"outcome": {"outcome": "cancelled"}},
                        }
                    )
                else:
                    self._send_json(
                        {
                            "jsonrpc": "2.0",
                            "id": msg["id"],
                            "error": {"code": -32601, "message": "method rejected"},
                        }
                    )
                continue

            if msg.get("method") == "session/update" and "id" not in msg:
                upd = (msg.get("params") or {}).get("update") or {}
                if upd.get("sessionUpdate") == "agent_message_chunk":
                    content = upd.get("content") or {}
                    if content.get("type") == "text" and type(content.get("text")) is str:
                        chunks.append(content["text"])
                continue

            if msg.get("id") == req_id:
                if "error" in msg:
                    raise RuntimeError(_safe_redact(json.dumps(msg["error"], ensure_ascii=False)))
                return msg.get("result") or {}, "".join(chunks)

    def _start_acp_locked(self):
        if self._proc is not None and self._proc.poll() is None and self._initialized:
            return
        self._stop_proc()
        cwd = self._ensure_cwd()
        self._next_id = 1
        self._proc = subprocess.Popen(
            [self.exe_path, "acp", "--sandbox", "--disable-telemetry"],
            cwd=cwd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        self._line_queue = queue.Queue()
        self._reader_thread = threading.Thread(
            target=self._pump_stdout, args=(self._proc, self._line_queue), daemon=True
        )
        self._reader_thread.start()
        self._rpc(
            "initialize",
            {
                "protocolVersion": 1,
                "clientCapabilities": {},
                "clientInfo": {"name": "fishhub-live74", "version": "1.0"},
            },
            timeout=min(self.timeout, 30.0),
        )
        self._initialized = True

    def warm_start(self):
        with self._lock:
            try:
                self._start_acp_locked()
                return True
            except Exception:
                self._stop_proc()
                return False

    def _run_acp(self, model_str, prompt):
        base_model, thought_level = parse_agy_model_id(model_str)
        self._start_acp_locked()
        sess, _ = self._rpc(
            "session/new",
            {"cwd": self._ensure_cwd(), "mcpServers": []},
            timeout=min(self.timeout, 30.0),
        )
        sid = sess.get("sessionId")
        if not sid:
            raise RuntimeError("ACP session/new returned no sessionId")
        self._rpc(
            "session/set_config_option",
            {"sessionId": sid, "configId": "model", "value": base_model},
            timeout=min(self.timeout, 15.0),
        )
        if thought_level is not None:
            self._rpc(
                "session/set_config_option",
                {"sessionId": sid, "configId": "thought_level", "value": thought_level},
                timeout=min(self.timeout, 15.0),
            )
        res, reply = self._rpc(
            "session/prompt",
            {"sessionId": sid, "prompt": [{"type": "text", "text": prompt}]},
            timeout=self.timeout,
        )
        if not reply.strip():
            raise RuntimeError("ACP returned empty response")
        raw_usage = res.get("usage") if type(res) is dict else None
        usage = None
        if type(raw_usage) is dict:
            inp = int(raw_usage.get("inputTokens") or 0)
            out = int(raw_usage.get("outputTokens") or 0)
            cached = int(raw_usage.get("cachedReadTokens") or 0)
            usage = {
                "prompt_tokens": inp,
                "completion_tokens": out,
                "input_tokens": inp,
                "output_tokens": out,
                "cache_read_input_tokens": cached,
                "total_tokens": inp + out,
            }
        return {"reply": reply, "model": model_str, "usage": usage, "transport": "acp"}

    def _run_print_fallback(self, model_str, prompt):
        self.fallback_invocations += 1
        with _neutral_temp_cwd("fishhub_agy_p_") as cwd:
            proc = subprocess.run(
                [
                    self.exe_path,
                    "-p",
                    prompt,
                    "--model",
                    model_str,
                    "--disable-slash-commands",
                    "--sandbox",
                    "--output-format",
                    "json",
                ],
                cwd=cwd,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=self.timeout,
            )
        if proc.returncode != 0:
            err_msg = _safe_redact((proc.stderr or proc.stdout or "agy -p failed")[:300])
            low = err_msg.lower()
            if "429" in low or "rate limit" in low or "resource_exhausted" in low or "quota" in low:
                return {"status": 429, "retry_after": "60", "error": err_msg}
            return {"status": 502, "error": err_msg}

        out_text = (proc.stdout or "").strip()
        try:
            data = json.loads(out_text)
        except ValueError:
            data = None

        if type(data) is dict and type(data.get("response")) is str and data["response"].strip():
            raw_usage = data.get("usage")
            usage = None
            if type(raw_usage) is dict:
                inp = int(raw_usage.get("input_tokens") or 0)
                out = int(raw_usage.get("output_tokens") or 0)
                cached = int(raw_usage.get("cache_read_tokens") or 0)
                usage = {
                    "prompt_tokens": inp,
                    "completion_tokens": out,
                    "input_tokens": inp,
                    "output_tokens": out,
                    "cache_read_input_tokens": cached,
                    "total_tokens": inp + out,
                }
            return {"reply": data["response"], "model": model_str, "usage": usage, "transport": "print-fallback"}

        if out_text:
            return {"reply": out_text, "model": model_str, "usage": None, "transport": "print-fallback"}
        return {"status": 502, "error": "empty print fallback output"}

    def __call__(self, model_str, messages):
        prompt = _extract_prompt_from_messages(messages)
        with self._lock:
            try:
                return self._run_acp(model_str, prompt)
            except Exception as acp_exc:
                self._stop_proc()
                acp_err = _safe_redact(str(acp_exc))
                fb = self._run_print_fallback(model_str, prompt)
                if type(fb) is dict and fb.get("status", 200) != 200 and not fb.get("error"):
                    fb["error"] = acp_err
                return fb


class _LoopbackHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


class LocalAgyLoopbackServer:
    """Loopback OpenAI-compatible HTTP server (`127.0.0.1:0` -> `POST /v1/chat/completions`)."""

    def __init__(
        self,
        runner=None,
        *,
        exe_path=DEFAULT_AGY_EXE,
        host="127.0.0.1",
        port=0,
        timeout=120.0,
        warm_start=True,
    ):
        if host not in LOOPBACK_HOSTS:
            raise ValueError("loopback host required")
        if type(port) is not int or not 0 <= port <= 65535:
            raise ValueError("invalid port")
        if runner is not None and not callable(runner):
            raise ValueError("runner must be callable")
        self.host = host
        self._requested_port = port
        self.port = None
        self.warm_start = bool(warm_start)
        self._custom_runner = runner is not None
        self._runner = runner if runner is not None else _DefaultAgyRunner(exe_path=exe_path, timeout=timeout)
        self._httpd = None
        self._thread = None
        self._lock = threading.Lock()

    @property
    def base_url(self):
        if self.port is None:
            raise RuntimeError("server not started")
        return f"http://{self.host}:{self.port}/v1"

    @property
    def endpoint_url(self):
        return f"{self.base_url}/chat/completions"

    @property
    def runner(self):
        return self._runner

    def _invoke_runner(self, model_str, messages):
        try:
            res = self._runner(model_str, messages)
        except Exception as exc:
            msg = _safe_redact(f"{type(exc).__name__}: {exc}")
            low = msg.lower()
            status = 429 if ("429" in low or "rate limit" in low or "resource_exhausted" in low) else 500
            headers = {"Retry-After": "60"} if status == 429 else {}
            return status, headers, {"error": {"message": msg}}

        if type(res) is str:
            res = {"reply": res}
        if type(res) is not dict:
            return 500, {}, {"error": {"message": "invalid runner response"}}

        status = res.get("status", 200)
        if type(status) is not int or not 100 <= status <= 599:
            return 500, {}, {"error": {"message": "invalid runner status"}}

        headers = {}
        if res.get("retry_after") is not None:
            headers["Retry-After"] = _safe_redact(str(res["retry_after"]))

        if status != 200:
            err = _safe_redact(res.get("error") or f"HTTP {status}")
            return status, headers, {"error": {"message": err}}

        if "choices" in res:
            payload = dict(res)
            payload.pop("status", None)
            payload.pop("retry_after", None)
            payload.setdefault("model", model_str)
            return 200, headers, payload

        reply = str(res.get("reply") if res.get("reply") is not None else (res.get("content") or res.get("text") or ""))
        reply = _safe_redact(reply)
        reported_model = res.get("model", model_str)
        if type(reported_model) is not str or _has_secret(reported_model):
            reported_model = model_str

        payload = {
            "id": f"chatcmpl-{uuid.uuid4().hex[:12]}",
            "object": "chat.completion",
            "created": int(time.time()),
            "model": reported_model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": reply},
                    "finish_reason": "stop",
                }
            ],
        }
        if type(res.get("usage")) is dict:
            payload["usage"] = dict(res["usage"])
        return 200, headers, payload

    def start(self):
        with self._lock:
            if self._httpd is not None:
                return self
            owner = self

            class Handler(BaseHTTPRequestHandler):
                protocol_version = "HTTP/1.1"

                def log_message(self, format, *args):
                    return

                def _send_json(self, code, obj, extra_headers=None):
                    raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
                    self.send_response(code)
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                    self.send_header("Content-Length", str(len(raw)))
                    if extra_headers:
                        for hk, hv in extra_headers.items():
                            self.send_header(hk, hv)
                    self.end_headers()
                    self.wfile.write(raw)

                def do_POST(self):
                    path = urllib.parse.urlparse(self.path).path
                    if path not in ("/v1/chat/completions", "/chat/completions"):
                        self._send_json(404, {"error": {"message": "not found"}})
                        return
                    try:
                        length = int(self.headers.get("Content-Length", "0"))
                    except ValueError:
                        self._send_json(400, {"error": {"message": "invalid content-length"}})
                        return
                    if length <= 0 or length > _MAX_HTTP_BODY:
                        self._send_json(400, {"error": {"message": "invalid request size"}})
                        return
                    body_bytes = self.rfile.read(length)
                    try:
                        req = json.loads(body_bytes.decode("utf-8"))
                    except (UnicodeDecodeError, ValueError):
                        self._send_json(400, {"error": {"message": "invalid JSON body"}})
                        return
                    if type(req) is not dict:
                        self._send_json(400, {"error": {"message": "JSON object required"}})
                        return
                    model_str = req.get("model")
                    messages = req.get("messages")
                    try:
                        parse_agy_model_id(model_str)
                        _extract_prompt_from_messages(messages)
                    except ValueError as exc:
                        self._send_json(400, {"error": {"message": _safe_redact(str(exc))}})
                        return
                    status, extra_headers, payload = owner._invoke_runner(model_str, messages)
                    self._send_json(status, payload, extra_headers)

            self._httpd = _LoopbackHTTPServer((self.host, self._requested_port), Handler)
            self.port = self._httpd.server_address[1]
            self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
            self._thread.start()
            if not self._custom_runner and self.warm_start and hasattr(self._runner, "warm_start"):
                self._runner.warm_start()
            return self

    def close(self):
        with self._lock:
            httpd = self._httpd
            thread = self._thread
            self._httpd = None
            self._thread = None
            self.port = None
        if httpd is not None:
            try:
                httpd.shutdown()
            finally:
                httpd.server_close()
        if thread is not None and thread.is_alive():
            thread.join(timeout=5.0)
        if hasattr(self._runner, "close"):
            self._runner.close()

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False


def _extract_usage_counts(receipt):
    usage = receipt.get("usage") if type(receipt) is dict else None
    if type(usage) is not dict:
        return 0, 0, 0

    def _nonneg_int(val):
        return val if type(val) is int and val >= 0 else 0

    inp = _nonneg_int(usage.get("input_tokens")) or _nonneg_int(usage.get("prompt_tokens"))
    out = _nonneg_int(usage.get("output_tokens")) or _nonneg_int(usage.get("completion_tokens"))
    cached = (
        _nonneg_int(usage.get("cache_read_input_tokens"))
        or _nonneg_int(usage.get("prompt_cache_hit_tokens"))
        or _nonneg_int((usage.get("input_tokens_details") or {}).get("cached_tokens"))
        or _nonneg_int((usage.get("prompt_tokens_details") or {}).get("cached_tokens"))
    )
    if cached > inp:
        cached = inp
    return inp, out, cached


_TIMEOUT_PATCH_LOCK = threading.Lock()
_TIMEOUT_PATCH_DEPTH = 0
_ORIG_CALL_CHAT_ENDPOINT = None
_ACTIVE_LOOPBACK_TIMEOUT = 0.0


@contextmanager
def _loopback_timeout_floor(min_timeout):
    if min_timeout is None or min_timeout <= 5.0:
        yield
        return
    import providers29

    global _TIMEOUT_PATCH_DEPTH, _ORIG_CALL_CHAT_ENDPOINT, _ACTIVE_LOOPBACK_TIMEOUT
    with _TIMEOUT_PATCH_LOCK:
        if _TIMEOUT_PATCH_DEPTH == 0:
            _ORIG_CALL_CHAT_ENDPOINT = providers29._call_chat_endpoint
            _ACTIVE_LOOPBACK_TIMEOUT = float(min_timeout)

            def _wrapped_call_chat(profile, messages, timeout=5.0, allow_remote=False,
                                   resolved_secrets=None, policy=None):
                parsed = urllib.parse.urlparse(str(profile.get("base_url") or ""))
                eff_timeout = timeout
                if (parsed.hostname or "") in LOOPBACK_HOSTS:
                    eff_timeout = max(float(timeout), _ACTIVE_LOOPBACK_TIMEOUT)
                kwargs = dict(
                    timeout=eff_timeout,
                    allow_remote=allow_remote,
                    resolved_secrets=resolved_secrets,
                )
                if policy is not None:
                    kwargs["policy"] = policy
                return _ORIG_CALL_CHAT_ENDPOINT(profile, messages, **kwargs)

            providers29._call_chat_endpoint = _wrapped_call_chat
        else:
            _ACTIVE_LOOPBACK_TIMEOUT = max(_ACTIVE_LOOPBACK_TIMEOUT, float(min_timeout))
        _TIMEOUT_PATCH_DEPTH += 1
    try:
        yield
    finally:
        with _TIMEOUT_PATCH_LOCK:
            _TIMEOUT_PATCH_DEPTH -= 1
            if _TIMEOUT_PATCH_DEPTH == 0:
                providers29._call_chat_endpoint = _ORIG_CALL_CHAT_ENDPOINT
                _ORIG_CALL_CHAT_ENDPOINT = None
                _ACTIVE_LOOPBACK_TIMEOUT = 0.0


def bind_live_model_worker(
    registry,
    steps_ledger,
    quota_reader,
    bindings,
    resolve,
    deliver,
    *,
    usage_ledger=None,
    workspace=None,
    clock=time.time,
    ttl=300,
    request_timeout=120.0,
):
    """Bind `quota62.subscription_executor` with `usage_ledger63.UsageLedger.record`.

    Records confirmed deliveries into `usage_ledger` using an aware UTC
    `datetime` derived from `clock()` and idempotent `event_id` per `(job, version)`.
    """
    if not callable(resolve) or not callable(deliver):
        raise ValueError("resolve and deliver must be callable")
    if usage_ledger is not None:
        if not hasattr(usage_ledger, "record") or not callable(usage_ledger.record):
            raise ValueError("invalid usage_ledger")
        if workspace is not None:
            if type(workspace) is not str or not workspace.strip() or _has_secret(workspace):
                raise ValueError("invalid workspace")
            ws_name = workspace
        else:
            ws_name = "default"
    else:
        ws_name = workspace

    def wrapped_deliver(job, version, receipt):
        confirmed = deliver(job, version, receipt)
        if confirmed is not True:
            return confirmed
        if usage_ledger is not None:
            occurred_at = _to_utc_datetime(clock(), field="clock")
            inp, out, cached = _extract_usage_counts(receipt)
            provider_id = str(receipt.get("provider_id") or "live-worker")
            usage_ledger.record(
                workspace=ws_name,
                member=provider_id,
                thread=str(job),
                event_id=f"{job}:v{version}:{provider_id}",
                occurred_at=occurred_at,
                input_tokens=inp,
                output_tokens=out,
                cached_input=cached,
            )
        return True

    inner_execute = subscription_executor(
        registry,
        steps_ledger,
        quota_reader,
        bindings,
        resolve,
        wrapped_deliver,
        clock=clock,
        ttl=ttl,
    )

    def execute(job, version):
        with _loopback_timeout_floor(request_timeout):
            return inner_execute(job, version)

    return execute
