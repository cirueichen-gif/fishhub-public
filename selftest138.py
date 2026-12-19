#!/usr/bin/env python3
"""One-click offline self-test for the FishHub standalone host (Step 138).

Spawns a fake loopback model process and FishHub host processes, then runs:
init -> check -> start -> duplicate-start refusal -> login -> send -> approval
-> reply -> usage -> normal stop -> restart readback -> stop.
Only temporary local data and fake model responses are used; the temporary
directory is left in place for inspection and never contains the owner
passphrase.
"""
import http.client
from datetime import datetime, timedelta, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import queue
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parent
CLI = ROOT / "fishhub138.py"
ADMIN_ENV = "FISHHUB138_ADMIN_TOKEN"
PROVIDER_ENV = "FISHHUB138_SELFTEST_PROVIDER_KEY"
WORKSPACE = "home"
OWNER = "cmeow"
BOT = "miki-local"
BOT_NAME = "本地未晞"
SECOND = "worker-2"
SECOND_NAME = "第二小幫手"
OWNER_NAME = "吸貓"


def _force_utf8_stdio():
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        if stream is not None and hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8", errors="strict")
            except Exception:
                pass


def _child_env(extra=None):
    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    if extra:
        env.update(extra)
    return env


def _python_cmd(*args):
    return [sys.executable, "-X", "utf8", "-B"] + [str(arg) for arg in args]


def _http(base_url, method, path, token=None, body=None, timeout=10):
    hostport = base_url.split("://", 1)[1]
    host, port = hostport.split(":", 1)
    headers = {}
    if token is not None:
        headers["Authorization"] = "Bearer " + token
    raw = None
    if body is not None:
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
        headers["Content-Length"] = str(len(raw))
    conn = http.client.HTTPConnection(host, int(port), timeout=timeout)
    try:
        conn.request(method, path, raw, headers)
        with conn.getresponse() as resp:
            data = resp.read()
            return (resp.status,
                    json.loads(data.decode("utf-8")) if data else None)
    finally:
        conn.close()


def _find_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _wait_port(port, proc, timeout=8):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("fake model process exited early")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("fake model process did not start")


class _FakeModel:
    """Separate-process fake OpenAI-compatible loopback model."""

    @staticmethod
    def serve(port, role="primary"):
        state = {"retry_429_seen": 0}

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                return

            def _send(self, code, payload, headers=None):
                raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Connection", "close")
                for key, value in (headers or {}).items():
                    self.send_header(key, str(value))
                self.end_headers()
                self.wfile.write(raw)
                self.close_connection = True

            def _send_stream(self, content, usage, model):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                pieces = [content[i:i + 4]
                          for i in range(0, len(content), 4)] or [""]
                for piece in pieces:
                    chunk = {
                        "id": "chatcmpl-selftest",
                        "object": "chat.completion.chunk",
                        "model": model,
                        "choices": [{"index": 0,
                                     "delta": {"content": piece},
                                     "finish_reason": None}],
                    }
                    self.wfile.write(("data: " + json.dumps(
                        chunk, ensure_ascii=False) + "\n\n").encode("utf-8"))
                    self.wfile.flush()
                final = {
                    "id": "chatcmpl-selftest",
                    "object": "chat.completion.chunk",
                    "model": model,
                    "choices": [{"index": 0, "delta": {},
                                 "finish_reason": "stop"}],
                    "usage": usage,
                }
                self.wfile.write(("data: " + json.dumps(
                    final, ensure_ascii=False) + "\n\n").encode("utf-8"))
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()

            def do_POST(self):
                path = self.path.split("?", 1)[0]
                if path not in ("/v1/chat/completions", "/chat/completions"):
                    self._send(404, {"error": {"message": "not found"}})
                    return
                try:
                    length = int(self.headers.get("Content-Length", "0"))
                    if not 0 < length <= 2000000:
                        raise ValueError
                    req = json.loads(self.rfile.read(length).decode("utf-8"))
                    messages = req.get("messages")
                    last = messages[-1].get("content", "") if type(messages) is list and messages else ""
                except Exception:
                    self._send(400, {"error": {"message": "bad request"}})
                    return
                if role == "worker":
                    if last.startswith("[TOOL_RESULT]"):
                        try:
                            payload = json.loads(last[len("[TOOL_RESULT] "):])
                            raw = json.loads(payload.get("preview") or "{}")
                            parts = ["%s|%s|%s" % (
                                r.get("source"), r.get("date"), r.get("text"))
                                for r in raw.get("results", [])]
                            content = "記憶查詢結果：" + " ; ".join(parts)
                        except Exception:
                            content = "記憶查詢失敗。"
                        usage = {"prompt_tokens": 5, "completion_tokens": 2}
                    elif "查記憶142" in last:
                        content = json.dumps({
                            "type": "tool_call", "tool": "memory_search",
                            "args": {"query": "SELFTEST_142"},
                        }, ensure_ascii=False)
                        usage = {"prompt_tokens": 6, "completion_tokens": 2}
                    elif "[APPROVED_TOOL_RESULT]" in last:
                        content = "審批後完成：第二小幫手已處理。"
                        usage = {"prompt_tokens": 16, "completion_tokens": 6,
                                 "prompt_cache_hit_tokens": 1}
                    elif "[HUMAN_DECISION]" in last:
                        content = "已拒絕，未處理。"
                        usage = {"prompt_tokens": 10, "completion_tokens": 3}
                    elif "需要審批" in last:
                        content = json.dumps({
                            "type": "tool_call", "tool": "create_options_card",
                            "args": {"title": "離線自測審批",
                                     "options": ["核准", "拒絕"],
                                     "detail": "本機假資料選項卡"},
                        }, ensure_ascii=False)
                        usage = {"prompt_tokens": 12, "completion_tokens": 3,
                                 "prompt_cache_hit_tokens": 0}
                    elif "[指派給 第二小幫手]" in last:
                        content = "第二小幫手已完成：工作狀態良好。"
                        usage = {"prompt_tokens": 14, "completion_tokens": 5,
                                 "prompt_cache_hit_tokens": 0}
                    else:
                        content = "第二小幫手一般回覆。"
                        usage = {"prompt_tokens": 7, "completion_tokens": 2}
                else:
                    if last.startswith("[TOOL_RESULT]"):
                        try:
                            payload = json.loads(last[len("[TOOL_RESULT] "):])
                            raw = json.loads(payload.get("preview") or "{}")
                            tool_name = payload.get("tool")
                            if (payload.get("ok") is True
                                    and tool_name == "memory_update"):
                                content = json.dumps({
                                    "type": "tool_call", "tool": "memory_log",
                                    "args": {
                                        "text": "DIARY_WRITE_SELFTEST_146：主要 bot 日誌自測",
                                    },
                                }, ensure_ascii=False)
                            elif (payload.get("ok") is True
                                    and tool_name == "memory_log"):
                                content = json.dumps({
                                    "type": "tool_call",
                                    "tool": "propose_team_memory",
                                    "args": {
                                        "kind": "decision",
                                        "name": "離線共用提案146",
                                        "detail": "SHARED_PROPOSAL_SELFTEST_146：待主人核准的共用內容",
                                        "key": "selftest-shared-146",
                                    },
                                }, ensure_ascii=False)
                            elif (payload.get("ok") is True
                                    and tool_name == "propose_team_memory"):
                                content = (
                                    "記憶寫入自測完成146："
                                    + str(raw.get("status"))
                                    + " deduped=" + str(raw.get("deduped")))
                            elif (payload.get("ok") is True
                                    and tool_name == "file_receive"):
                                content = "已收取附件：" + str(raw.get("id"))
                            elif (payload.get("ok") is True
                                    and tool_name == "file_list"):
                                content = "附件列表：%d" % len(
                                    raw.get("files", []))
                            elif (payload.get("ok") is True
                                    and tool_name == "file_info"):
                                content = "附件資訊：" + str(raw.get("name"))
                            else:
                                parts = ["%s|%s|%s" % (
                                    r.get("source"), r.get("date"), r.get("text"))
                                    for r in raw.get("results", [])]
                                content = "記憶查詢結果：" + " ; ".join(parts)
                        except Exception:
                            content = "記憶查詢失敗。"
                        usage = {"prompt_tokens": 5, "completion_tokens": 2}
                    elif "附件收取自測144" in last:
                        content = json.dumps({
                            "type": "tool_call", "tool": "file_receive",
                            "args": {"name": "selftest144.txt"},
                        }, ensure_ascii=False)
                        usage = {"prompt_tokens": 6, "completion_tokens": 2}
                    elif "附件回傳自測144" in last:
                        fid = "missing"
                        for m in messages:
                            text = m.get("content", "") if type(m) is dict else ""
                            if type(text) is str and "已收取附件：" in text:
                                fid = text.rsplit(
                                    "已收取附件：", 1)[1].strip()
                        content = json.dumps({
                            "type": "tool_call", "tool": "file_send",
                            "args": {"id": fid},
                        }, ensure_ascii=False)
                        usage = {"prompt_tokens": 6, "completion_tokens": 2}
                    elif "記憶寫入自測146" in last:
                        content = json.dumps({
                            "type": "tool_call", "tool": "memory_update",
                            "args": {
                                "action": "append",
                                "text": "PRIVATE_WRITE_SELFTEST_146：主要 bot 個人記憶自測",
                            },
                        }, ensure_ascii=False)
                        usage = {"prompt_tokens": 6, "completion_tokens": 2}
                    elif "查記憶146" in last:
                        content = json.dumps({
                            "type": "tool_call", "tool": "memory_search",
                            "args": {"query": "SELFTEST_146"},
                        }, ensure_ascii=False)
                        usage = {"prompt_tokens": 6, "completion_tokens": 2}
                    elif "查記憶142" in last:
                        content = json.dumps({
                            "type": "tool_call", "tool": "memory_search",
                            "args": {"query": "SELFTEST_142"},
                        }, ensure_ascii=False)
                        usage = {"prompt_tokens": 6, "completion_tokens": 2}
                    elif "[APPROVED_TOOL_RESULT]" in last:
                        approved_payload = {}
                        try:
                            approved_payload = json.loads(
                                last.split("[APPROVED_TOOL_RESULT]", 1)[1].strip())
                        except Exception:
                            approved_payload = {}
                        if (approved_payload.get("ok") is True
                                and approved_payload.get("tool")
                                == "file_receive"):
                            try:
                                approved_raw = json.loads(
                                    approved_payload.get("preview") or "{}")
                                content = "已收取附件：" + str(
                                    approved_raw.get("id"))
                            except Exception:
                                content = "已收取附件：unknown"
                            usage = {"prompt_tokens": 15,
                                     "completion_tokens": 4}
                        else:
                            content = "已收到主人核准，工作完成。"
                            usage = {"prompt_tokens": 30,
                                     "completion_tokens": 8,
                                     "prompt_cache_hit_tokens": 2}
                    elif "[HUMAN_DECISION]" in last:
                        content = "已收到主人拒絕，未執行工作。"
                        usage = {"prompt_tokens": 20, "completion_tokens": 5}
                    elif "審批" in last:
                        content = json.dumps({
                            "type": "tool_call",
                            "tool": "create_options_card",
                            "args": {"title": "離線自測審批",
                                     "options": ["核准", "拒絕"],
                                     "detail": "本機假資料選項卡"},
                        }, ensure_ascii=False)
                        usage = {"prompt_tokens": 20, "completion_tokens": 4,
                                 "prompt_cache_hit_tokens": 1}
                    elif "[指派給 第二小幫手]" in last:
                        content = "錯誤路由：primary 模型收到 worker 任務"
                        usage = {"prompt_tokens": 5, "completion_tokens": 2}
                    else:
                        content = "重開後仍可對話"
                        usage = {"prompt_tokens": 5, "completion_tokens": 2}
                if "串流重試自測145" in last:
                    state["retry_429_seen"] += 1
                    if state["retry_429_seen"] == 1:
                        self._send(429, {"error": {"message": "simulated 429"}},
                                   {"Retry-After": "0.05"})
                        return
                    content = "串流重試完成145。"
                    usage = {"prompt_tokens": 13, "completion_tokens": 4}
                model = req.get("model", "fake-model-high")
                if req.get("stream") is True:
                    self._send_stream(content, usage, model)
                    return
                self._send(200, {
                    "id": "chatcmpl-selftest",
                    "object": "chat.completion",
                    "model": model,
                    "choices": [{"index": 0, "finish_reason": "stop",
                                 "message": {"role": "assistant",
                                             "content": content}}],
                    "usage": usage,
                })

        server = ThreadingHTTPServer(("127.0.0.1", int(port)), Handler)
        try:
            server.serve_forever(poll_interval=0.05)
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
        return 0


class _LineReader(threading.Thread):
    def __init__(self, stream, lines, ready_queue=None):
        super().__init__(daemon=True)
        self.stream = stream
        self.lines = lines
        self.ready_queue = ready_queue
        self.error = None

    def run(self):
        try:
            for line in self.stream:
                self.lines.append(line)
                if self.ready_queue is not None:
                    self.ready_queue.put(line)
        except UnicodeDecodeError:
            self.error = "utf8_decode"
            if self.ready_queue is not None:
                self.ready_queue.put(None)
        except Exception:
            self.error = "read_failed"
            if self.ready_queue is not None:
                self.ready_queue.put(None)


def _wait_started(proc, stdout_lines, ready_queue, timeout=15, reader=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            line = ready_queue.get(timeout=0.2)
        except queue.Empty:
            if reader is not None and reader.error is not None:
                raise RuntimeError("host output " + reader.error)
            if proc.poll() is not None:
                break
            continue
        if line is None:
            raise RuntimeError("host output " + (
                reader.error if reader is not None and reader.error else "read_failed"))
        try:
            event = json.loads(line)
        except Exception:
            continue
        if event.get("event") == "started" and event.get("ok") is True:
            return event
    raise RuntimeError("host did not report started")


def _scan_for_secret(directory, secret):
    data = secret.encode("utf-8")
    for path in sorted(Path(directory).rglob("*")):
        if path.is_file() and data in path.read_bytes():
            return True
    return False


def _assert(condition, message):
    if not condition:
        raise AssertionError(message)


def _wait_pending(base_url, token, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status, page = _http(base_url, "GET", "/api/v1/approvals?status=pending", token)
        if status == 200 and page.get("count", 0) >= 1:
            return page["approvals"][0]
        time.sleep(0.1)
    raise AssertionError("pending approval did not appear")


def _wait_messages(base_url, token, tid, count, timeout=10):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        status, page = _http(
            base_url, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=100" % tid, token)
        if status == 200:
            last = page
            if len(page.get("messages", [])) >= count:
                return page["messages"]
        time.sleep(0.1)
    raise AssertionError("expected thread messages did not arrive: %r" % (last,))


def _wait_room_reply(base_url, token, room_id, bot_id, timeout=10):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        status, page = _http(
            base_url, "GET",
            "/api/v1/rooms/%s/messages?after=0&limit=100" % room_id, token)
        if status == 200:
            last = page
            for message in page.get("messages", []):
                if (message.get("senderKind") == "bot"
                        and message.get("senderId") == bot_id):
                    return message
        time.sleep(0.1)
    raise AssertionError("expected room reply did not arrive: %r" % (last,))


def _wait_dispatch(base_url, token, dispatch_id, timeout=10):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        status, out = _http(
            base_url, "GET", "/api/v1/dispatches/%s" % dispatch_id, token)
        if status == 200:
            last = out
            if out.get("status") in ("completed", "failed"):
                return out
        time.sleep(0.1)
    raise AssertionError("dispatch did not finish: %r" % (last,))


def _make_work_dir():
    candidates = []
    configured = os.environ.get("FISHHUB138_SELFTEST_TMP")
    if configured:
        candidates.append(Path(configured))
    candidates.extend([Path(tempfile.gettempdir()), Path.cwd(), ROOT])
    seen = set()
    for base in candidates:
        try:
            key = str(base.resolve())
        except Exception:
            key = str(base)
        if key in seen:
            continue
        seen.add(key)
        candidate = base / ("fishhub138_selftest_" + secrets.token_hex(6))
        try:
            os.mkdir(candidate)
            probe = candidate / ".write-probe"
            with open(probe, "x", encoding="utf-8") as handle:
                handle.write("ok\n")
            return candidate
        except OSError:
            continue
    raise RuntimeError("no writable directory for self-test")


def run_selftest():
    fake_primary_port = _find_free_port()
    fake_worker_port = _find_free_port()
    data_root = _make_work_dir()
    data_dir = data_root / "data"
    models_path = data_root / "models.json"
    owner_pass = secrets.token_urlsafe(24)
    admin_token = secrets.token_hex(24)
    provider_token = secrets.token_hex(24)
    models_path.write_text(json.dumps([
        {"id": "primary-model",
         "baseUrl": "http://127.0.0.1:%d/v1" % fake_primary_port,
         "model": "fake-primary-high", "priority": 1,
         "tier": "standard", "keyRef": "env:" + PROVIDER_ENV},
        {"id": "worker-model",
         "baseUrl": "http://127.0.0.1:%d/v1" % fake_worker_port,
         "model": "fake-worker-high", "priority": 2,
         "tier": "standard", "keyRef": "env:" + PROVIDER_ENV},
    ], ensure_ascii=False), encoding="utf-8")
    memory_source = data_dir / "state" / "memory.db"
    steps = []
    processes = []
    try:
        fake_primary = subprocess.Popen(
            _python_cmd(Path(__file__).resolve(), "--fake-model",
                        fake_primary_port, "--role", "primary"),
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, cwd=str(ROOT), env=_child_env())
        fake_worker = subprocess.Popen(
            _python_cmd(Path(__file__).resolve(), "--fake-model",
                        fake_worker_port, "--role", "worker"),
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, cwd=str(ROOT), env=_child_env())
        processes.extend([fake_primary, fake_worker])
        _wait_port(fake_primary_port, fake_primary)
        _wait_port(fake_worker_port, fake_worker)
        steps.append("fake-model-started")

        def cli(args, *, input_text=None, env=None, timeout=60):
            child_env = _child_env(env)
            try:
                proc = subprocess.run(
                    _python_cmd(CLI, *args), input=input_text,
                    text=True, encoding="utf-8", errors="strict",
                    capture_output=True, cwd=str(ROOT), env=child_env,
                    timeout=timeout)
            except UnicodeDecodeError:
                raise RuntimeError(
                    "child output UTF-8 decode failed during " + str(args[:1])) from None
            if proc.stdout is None or proc.stderr is None:
                raise RuntimeError("child output pipe missing")
            return proc

        bad = cli(["check", "--data-dir", str(data_dir)])
        _assert(bad.returncode != 0, "check before init must fail")
        steps.append("check-before-init-refused")

        init = cli([
            "init", "--data-dir", str(data_dir),
            "--workspace", WORKSPACE,
            "--owner-id", OWNER, "--owner-name", OWNER_NAME,
            "--bot-id", BOT, "--bot-name", BOT_NAME,
            "--extra-bot", SECOND + "=" + SECOND_NAME,
            "--bot-model", BOT + "=primary-model",
            "--bot-model", SECOND + "=worker-model",
            "--models", str(models_path), "--port", "0",
            "--memory-write",
            "--attachments",
        ], input_text=owner_pass + "\n" + owner_pass + "\n")
        _assert(init.returncode == 0, "init failed: " + init.stderr[:300])
        init_out = json.loads(init.stdout.strip().splitlines()[-1])
        _assert(init_out.get("event") == "initialized", "init result invalid")
        _assert(init_out.get("memorySearchEnabled") is True,
                "memory source not mounted at init")
        _assert(init_out.get("memoryWriteEnabled") is True,
                "memory write not enabled at init")
        _assert(init_out.get("attachmentsEnabled") is True,
                "attachments not enabled at init")
        _assert([b["id"] for b in init_out.get("bots", [])] == [BOT, SECOND],
                "second bot not initialized")
        _assert(owner_pass not in init.stdout + init.stderr,
                "owner passphrase leaked in init output")
        _assert(admin_token not in init.stdout + init.stderr,
                "admin token leaked in init output")
        _assert(provider_token not in init.stdout + init.stderr,
                "provider token leaked in init output")
        _assert(not _scan_for_secret(data_dir, owner_pass),
                "owner passphrase written to disk")
        steps.append("init-owner-safe-input-no-disk-or-log-secret")

        # Step 146: seed synthetic Step 142 read fixtures into the isolated
        # writable store created by init; 146 writes later integrate with the
        # Step 142 read-only search mount over this same store.
        from memory_search66 import MemorySearchStore
        memory_fixture = MemorySearchStore(
            memory_source, clock=lambda: datetime.now(timezone.utc))
        memory_fixture.memory_update(
            workspace=WORKSPACE, bot_id=BOT, action="append",
            text="PRIMARY_MEM_SELFTEST_142：主要 bot 自建假資料")
        memory_fixture.memory_update(
            workspace=WORKSPACE, bot_id=SECOND, action="append",
            text="SECOND_MEM_SELFTEST_142：第二 bot 不可見假資料")
        memory_fixture.memory_update(
            workspace=WORKSPACE, bot_id=BOT, action="prefer",
            scope="everywhere", text="SHARED_PREF_SELFTEST_142：共用偏好假資料")
        memory_fixture.propose_team_memory(
            workspace=WORKSPACE, bot_id=BOT, kind="decision",
            name="離線共用決策", detail="SHARED_MEM_SELFTEST_142：核准共用假資料",
            key="selftest-shared-142")
        memory_source_hash = hashlib.sha256(
            memory_source.read_bytes()).hexdigest()

        checked = cli(["check", "--data-dir", str(data_dir)])
        _assert(checked.returncode == 0, "check failed: " + checked.stderr[:300])
        check_out = json.loads(checked.stdout.strip().splitlines()[-1])
        _assert(check_out.get("ok") is True and check_out.get("ownerLoginConfigured") is True,
                "check result invalid")
        _assert(check_out.get("security", {}).get("allowRemote") is False,
                "standalone default must be loopback only")
        _assert([b["id"] for b in check_out.get("bots", [])] == [BOT, SECOND],
                "configured bots missing in check")
        _assert(check_out.get("workDispatch") is True,
                "work dispatch not reported mounted")
        _assert(check_out.get("perBotModels") is True
                and check_out["botModelBindings"][BOT]["profileId"] == "primary-model"
                and check_out["botModelBindings"][SECOND]["profileId"] == "worker-model",
                "per-bot model bindings missing in check")
        _assert(check_out.get("memorySearchEnabled") is True
                and check_out.get("memorySearchReadOnly") is True
                and check_out.get("memoryWriteEnabled") is True
                and str(memory_source) not in checked.stdout,
                "read-only memory source check mismatch")
        _assert(check_out.get("attachmentsEnabled") is True,
                "attachments check mismatch")
        _assert(check_out.get("providerMode") == "http"
                and check_out.get("streaming") is True
                and check_out["provider"]["maxRetries"] == 2,
                "provider connection check mismatch")
        steps.append("config-and-store-check")

        from threads65 import ThreadRoomStore
        room_store = ThreadRoomStore(data_dir / "state" / "rooms.db")
        room_id = room_store.manage_room(
            workspace=WORKSPACE, bot_id=BOT, action="create",
            name="離線房間自測", member_bot_ids=[BOT, SECOND],
            is_chief=True)["roomId"]
        attachment_inbox = data_dir / "attachments" / "vault" / "inbox"
        attachment_inbox.mkdir(parents=True, exist_ok=True)
        (attachment_inbox / "selftest144.txt").write_text(
            "離線附件內容144\n第二行", encoding="utf-8")

        status0 = cli(["status", "--data-dir", str(data_dir)])
        _assert(status0.returncode == 0, "status failed")
        _assert(json.loads(status0.stdout)["running"] is False,
                "fresh data dir must be stopped")
        steps.append("status-stopped")

        env = _child_env({ADMIN_ENV: admin_token,
                          PROVIDER_ENV: provider_token})

        def start_host(tag):
            proc = subprocess.Popen(
                _python_cmd(CLI, "start", "--data-dir", data_dir),
                stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True, encoding="utf-8",
                errors="strict", cwd=str(ROOT), env=env, bufsize=1)
            processes.append(proc)
            out_lines, err_lines = [], []
            ready = queue.Queue()
            stdout_reader = _LineReader(proc.stdout, out_lines, ready)
            stdout_reader.start()
            _LineReader(proc.stderr, err_lines).start()
            event = _wait_started(proc, out_lines, ready, reader=stdout_reader)
            _assert(event["baseUrl"].startswith("http://127.0.0.1:"),
                    "host must listen on loopback only")
            _assert(event["host"] == "127.0.0.1", "host is not loopback")
            return proc, event, out_lines, err_lines

        def stop_host(proc, out_lines, err_lines, port):
            stopped = cli(["stop", "--data-dir", str(data_dir),
                           "--timeout", "15"], timeout=25)
            _assert(stopped.returncode == 0,
                    "stop CLI failed: " + stopped.stderr[:300])
            stop_event = json.loads(stopped.stdout.strip().splitlines()[-1])
            _assert(stop_event.get("state") == "stopped", "stop state invalid")
            try:
                rc = proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.terminate()
                raise AssertionError("host did not exit after stop")
            _assert(rc == 0, "host exit code %r" % rc)
            _assert(not _scan_for_secret(data_dir, owner_pass),
                    "owner passphrase written to disk")
            for text in out_lines + err_lines:
                _assert(owner_pass not in text, "owner passphrase leaked in output")
                _assert(admin_token not in text, "admin token leaked in output")
                _assert(provider_token not in text,
                        "provider token leaked in output")
            final_status = cli(["status", "--data-dir", str(data_dir)])
            _assert(final_status.returncode == 0, "final status failed")
            _assert(json.loads(final_status.stdout)["running"] is False,
                    "host still reports running after stop")
            _assert(not _scan_for_secret(data_dir, admin_token),
                    "admin token written to disk")
            _assert(not _scan_for_secret(data_dir, provider_token),
                    "provider token written to disk")
            return stop_event

        proc1, started1, out1, err1 = start_host("first")
        base1 = started1["baseUrl"]
        steps.append("start-loopback")

        # Admin fallback HTTP is opt-in via environment token and reuses admin91.
        status, health = _http(started1["adminBaseUrl"], "GET",
                               "/admin/v1/health", admin_token)
        _assert(status == 200 and health.get("ok") is True,
                "admin health failed")
        _assert("owner-approval" in health.get("modules", []),
                "admin modules missing")
        status, snap = _http(started1["adminBaseUrl"], "GET",
                             "/admin/v1/snapshot", admin_token)
        _assert(status == 200 and snap.get("ok") is True,
                "admin snapshot failed")
        _assert(owner_pass not in json.dumps(snap, ensure_ascii=False),
                "owner passphrase in admin snapshot")
        steps.append("admin-fallback-health-snapshot")

        # Same-database duplicate start must refuse and leave the first service intact.
        run_before = (data_dir / "run.json").read_bytes()
        duplicate = cli(["start", "--data-dir", str(data_dir)],
                        input_text="", env=env, timeout=15)
        _assert(duplicate.returncode != 0, "duplicate start must fail")
        _assert("workspace busy" in (duplicate.stdout + duplicate.stderr).lower(),
                "duplicate start did not report busy")
        _assert(proc1.poll() is None, "first host exited after duplicate start")
        _assert((data_dir / "run.json").read_bytes() == run_before,
                "duplicate start changed running state")
        status, still = _http(base1, "GET", "/api/v1/approvals", token=None)
        _assert(status == 401, "first host stopped answering after duplicate start")
        steps.append("duplicate-start-refused-original-intact")

        status, login = _http(
            base1, "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": owner_pass})
        _assert(status == 200 and login.get("token"), "owner login failed")
        owner_token = login["token"]
        steps.append("owner-login")

        status, opened = _http(
            base1, "POST", "/api/v1/threads", owner_token,
            {"botId": BOT, "title": "離線自測", "message": "請建立審批選項卡"})
        _assert(status == 200, "open thread failed: %r" % (opened,))
        tid = opened["threadId"]
        approval = _wait_pending(base1, owner_token)
        aid = approval["approvalId"]
        _assert(approval["threadId"] == tid, "approval thread mismatch")
        _assert(approval["kind"] == "options_card"
                and approval["tool"] == "create_options_card",
                "unexpected approval kind")
        _assert(approval["status"] == "pending"
                and approval["jobStatus"] == "paused", "approval not paused")
        pre_messages = _wait_messages(base1, owner_token, tid, 1)
        _assert([m["message"] for m in pre_messages] == ["請建立審批選項卡"],
                "unexpected pre-approval messages")
        steps.append("send-and-pending-approval")

        status, decided = _http(
            base1, "POST", "/api/v1/approvals/%s/decision" % aid, owner_token,
            {"decision": "approved", "selectedOption": "核准",
             "note": "離線自測同意"})
        _assert(status == 200 and decided.get("ok") is True,
                "approval decision failed: %r" % (decided,))
        _assert(decided["approval"]["status"] == "approved",
                "approval not approved")
        _assert(decided["result"]["status"] == "completed",
                "approved turn not completed")
        _assert(decided["result"]["reply"] == "已收到主人核准，工作完成。",
                "unexpected final reply")
        _assert(decided["result"]["toolExecuted"] is True
                and decided["result"]["toolOutput"]["selectedOption"] == "核准",
                "approved options card result missing")
        _assert(decided["job"]["status"] == "done"
                and decided["job"]["deliveryStatus"] == "delivered",
                "job not delivered after approval")
        messages = _wait_messages(base1, owner_token, tid, 2)
        _assert([m["message"] for m in messages] == [
            "請建立審批選項卡", "已收到主人核准，工作完成。"],
            "reply not stored in original thread")
        steps.append("approve-and-reply-in-thread")

        usage = decided["usage"]
        _assert(usage is not None and len(usage["calls"]) == 2,
                "expected two usage calls")
        _assert(usage["currentContext"]["promptTokens"] == 30
                and usage["currentContext"]["cachedPromptTokens"] == 2
                and usage["currentContext"]["outputTokens"] == 8,
                "current context mismatch")
        totals = usage["totals"]
        _assert((totals["turns"], totals["input"], totals["output"],
                 totals["cachedInput"], totals["barTokens"]) == (2, 50, 12, 3, 59),
                "usage totals mismatch: %r" % (totals,))
        status, result_view = _http(
            base1, "GET", "/api/v1/approvals/%s/result" % aid, owner_token)
        _assert(status == 200 and result_view["result"]["reply"]
                == "已收到主人核准，工作完成。", "result view mismatch")
        status, thread_usage = _http(
            base1, "GET", "/api/v1/threads/%s/usage" % tid, owner_token)
        _assert(status == 200 and len(thread_usage["usage"]["calls"]) == 2,
                "thread usage endpoint mismatch")
        _assert(thread_usage["usage"]["totals"]["input"] == 50,
                "thread usage totals mismatch")
        steps.append("result-and-thread-usage")

        stop_host(proc1, out1, err1, started1["port"])
        processes.remove(proc1)
        steps.append("normal-stop")

        proc2, started2, out2, err2 = start_host("reopened")
        _assert(started2["runId"] != started1["runId"], "run id reused")
        base2 = started2["baseUrl"]
        status, login2 = _http(
            base2, "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": owner_pass})
        _assert(status == 200 and login2.get("token"), "login after restart failed")
        owner2 = login2["token"]
        status, messages2 = _http(
            base2, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=100" % tid, owner2)
        _assert(status == 200 and [m["message"] for m in messages2["messages"]] == [
            "請建立審批選項卡", "已收到主人核准，工作完成。"],
            "thread not preserved after restart")
        status, result2 = _http(
            base2, "GET", "/api/v1/approvals/%s/result" % aid, owner2)
        _assert(status == 200 and result2["approval"]["status"] == "approved"
                and result2["result"]["reply"] == "已收到主人核准，工作完成。",
                "approval/result not preserved after restart")
        _assert(result2["usage"]["totals"]["input"] == 50
                and len(result2["usage"]["calls"]) == 2,
                "usage not preserved after restart")
        status, usage2 = _http(
            base2, "GET", "/api/v1/threads/%s/usage" % tid, owner2)
        _assert(status == 200 and usage2["usage"]["totals"]["cachedInput"] == 3,
                "thread usage not preserved after restart")
        steps.append("restart-readback-approval-reply-usage")

        status, follow = _http(
            base2, "POST", "/api/v1/threads/%s/messages" % tid, owner2,
            {"message": "重開後問題", "deliveryId": "selftest-restart-1"})
        _assert(status == 200, "message after restart failed")
        messages3 = _wait_messages(base2, owner2, tid, 4)
        _assert([m["message"] for m in messages3] == [
            "請建立審批選項卡", "已收到主人核准，工作完成。",
            "重開後問題", "重開後仍可對話"], "conversation after restart mismatch")
        status, usage3 = _http(
            base2, "GET", "/api/v1/threads/%s/usage" % tid, owner2)
        _assert(status == 200 and len(usage3["usage"]["calls"]) == 3
                and usage3["usage"]["totals"]["input"] == 55
                and usage3["usage"]["totals"]["output"] == 14,
                "usage after restart mismatch")
        steps.append("reopened-host-replies-and-accounts")

        status, created = _http(
            base2, "POST", "/api/v1/dispatches", owner2,
            {"botId": SECOND, "threadId": tid, "title": "離線派工",
             "message": "請回報工作狀態", "dedupKey": "selftest-dispatch-1"})
        _assert(status == 200 and created.get("ok") is True,
                "create dispatch failed: %r" % (created,))
        dispatch_id = created["dispatchId"]
        dispatch_tid = created["threadId"]
        _assert(created["targetBotId"] == SECOND
                and created["sourceThreadId"] == tid
                and created["workThreadId"] == dispatch_tid
                and created["isolated"] is True
                and dispatch_tid and dispatch_tid != tid,
                "cross-bot dispatch target/thread invalid")
        _assert(created.get("deduped") is False, "fresh dispatch marked deduped")
        finished = _wait_dispatch(base2, owner2, dispatch_id)
        _assert(finished["status"] == "completed", finished)
        view = finished["dispatch"]
        _assert(view["reply"] == "第二小幫手已完成：工作狀態良好。",
                "dispatch reply mismatch")
        _assert(view["targetBotId"] == SECOND
                and view["sourceThreadId"] == tid
                and view["workThreadId"] == dispatch_tid
                and view["sourceDeliveryStatus"] == "delivered"
                and view["assignmentStatus"] == "completed"
                and view["job"]["status"] == "done"
                and view["job"]["deliveryStatus"] == "delivered"
                and view["approvalId"] is None,
                "dispatch metadata mismatch")
        _assert(view["workflowPrompt"].startswith("[指派給 第二小幫手] ")
                and "請回報工作狀態" in view["workflowPrompt"],
                "dispatch workflow prompt mismatch")
        status, dispatch_messages = _http(
            base2, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=100" % dispatch_tid,
            owner2)
        _assert(status == 200 and [m["message"] for m in
                                   dispatch_messages["messages"]] == [
            view["workflowPrompt"], "第二小幫手已完成：工作狀態良好。"],
            "cross-bot isolated work thread mismatch")
        _assert("請建立審批選項卡" not in "\n".join(
            m["message"] for m in dispatch_messages["messages"]),
            "source history leaked into isolated work thread")
        status, source_messages = _http(
            base2, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=100" % tid, owner2)
        _assert(status == 200 and len(source_messages["messages"]) == 5,
                "source thread bridge missing")
        bridge = source_messages["messages"][4]
        _assert(bridge["senderKind"] == "bot"
                and bridge["senderId"] == SECOND
                and bridge.get("bridge", {}).get("dispatchId") == dispatch_id
                and bridge.get("bridge", {}).get("sourceThreadId") == tid
                and bridge.get("bridge", {}).get("workThreadId") == dispatch_tid
                and bridge.get("bridge", {}).get("fromBot") == SECOND
                and bridge.get("bridge", {}).get("deliveredBy") == "host"
                and "dispatchId: " + dispatch_id in bridge["message"]
                and "sourceThreadId: " + tid in bridge["message"]
                and "workThreadId: " + dispatch_tid in bridge["message"]
                and "第二小幫手已完成：工作狀態良好。" in bridge["message"],
                "source bridge attribution/dispatch id mismatch")
        status, dispatch_usage = _http(
            base2, "GET", "/api/v1/threads/%s/usage" % dispatch_tid, owner2)
        _assert(status == 200 and dispatch_usage["member"] == SECOND
                and len(dispatch_usage["usage"]["calls"]) == 1
                and dispatch_usage["usage"]["calls"][0]["model"]
                == "fake-worker-high",
                "dispatch usage mismatch")
        _assert(dispatch_usage["usage"]["totals"]["input"] == 14
                and dispatch_usage["usage"]["totals"]["output"] == 5
                and dispatch_usage["usage"]["totals"]["cachedInput"] == 0,
                "dispatch usage totals mismatch")
        status, usage_source = _http(
            base2, "GET", "/api/v1/threads/%s/usage" % tid, owner2)
        _assert(status == 200 and len(usage_source["usage"]["calls"]) == 3
                and usage_source["usage"]["totals"]["input"] == 55
                and all(c["model"] == "fake-primary-high"
                        for c in usage_source["usage"]["calls"]),
                "source usage attribution/double count mismatch")
        steps.append("dispatch-second-bot-result-in-original-thread")
        steps.append("cross-bot-isolated-source-bridge")

        status, resent = _http(
            base2, "POST", "/api/v1/dispatches", owner2,
            {"botId": SECOND, "threadId": tid, "title": "離線派工",
             "message": "請回報工作狀態", "dedupKey": "selftest-dispatch-1"})
        _assert(status == 200 and resent.get("deduped") is True
                and resent["dispatchId"] == dispatch_id
                and resent["threadId"] == dispatch_tid
                and resent["sourceThreadId"] == tid,
                "dispatch resend not idempotent")
        status, conflict = _http(
            base2, "POST", "/api/v1/dispatches", owner2,
            {"botId": SECOND, "title": "離線派工",
             "message": "不同的派工內容", "dedupKey": "selftest-dispatch-1"})
        _assert(status == 409
                and conflict.get("error") == "dispatch dedup key conflict",
                "dispatch dedup conflict not rejected: %r" % (conflict,))
        status, _bad_target = _http(
            base2, "POST", "/api/v1/dispatches", owner2,
            {"botId": "not-configured", "message": "不應建立"})
        _assert(status == 400
                and _bad_target.get("error") == "target bot not configured",
                "unconfigured target not rejected")
        status, _noauth = _http(base2, "GET", "/api/v1/dispatches")
        _assert(status == 401, "dispatch list without token must be 401")
        status, _noauth_post = _http(
            base2, "POST", "/api/v1/dispatches",
            body={"botId": SECOND, "message": "不應建立"})
        _assert(status == 401, "dispatch create without token must be 401")
        status, dispatch_messages_after = _http(
            base2, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=100" % dispatch_tid,
            owner2)
        _assert(len(dispatch_messages_after["messages"]) == 2,
                "dispatch resend created another message")
        status, source_messages_after = _http(
            base2, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=100" % tid, owner2)
        _assert(len(source_messages_after["messages"]) == 5,
                "dispatch resend created another source bridge")
        status, dispatch_usage_after = _http(
            base2, "GET", "/api/v1/threads/%s/usage" % dispatch_tid, owner2)
        _assert(len(dispatch_usage_after["usage"]["calls"]) == 1,
                "dispatch resend reran model")
        status, listed = _http(
            base2, "GET", "/api/v1/dispatches?status=completed", owner2)
        _assert(status == 200 and listed["count"] == 1
                and listed["dispatches"][0]["dispatchId"] == dispatch_id,
                "dispatch list mismatch")
        steps.append("dispatch-resend-conflict-workflow-permissions")

        stop_host(proc2, out2, err2, started2["port"])
        processes.remove(proc2)
        steps.append("second-normal-stop")

        proc3, started3, out3, err3 = start_host("dispatch-reopened")
        base3 = started3["baseUrl"]
        status, login3 = _http(
            base3, "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": owner_pass})
        _assert(status == 200 and login3.get("token"), "third login failed")
        owner3 = login3["token"]
        status, reopened = _http(
            base3, "GET", "/api/v1/dispatches/%s" % dispatch_id, owner3)
        _assert(status == 200 and reopened["status"] == "completed"
                and reopened["reply"] == "第二小幫手已完成：工作狀態良好。"
                and reopened["threadId"] == dispatch_tid
                and reopened["sourceThreadId"] == tid
                and reopened["sourceDeliveryStatus"] == "delivered",
                "dispatch not preserved after restart")
        status, messages4 = _http(
            base3, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=100" % dispatch_tid,
            owner3)
        _assert(status == 200 and len(messages4["messages"]) == 2
                and messages4["messages"][1]["message"]
                == "第二小幫手已完成：工作狀態良好。",
                "dispatch thread not preserved after restart")
        status, messages_source4 = _http(
            base3, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=100" % tid, owner3)
        _assert(status == 200 and len(messages_source4["messages"]) == 5,
                "source bridge not preserved after restart")
        status, dispatch_usage4 = _http(
            base3, "GET", "/api/v1/threads/%s/usage" % dispatch_tid, owner3)
        _assert(status == 200 and len(dispatch_usage4["usage"]["calls"]) == 1,
                "dispatch usage not preserved after restart")
        status, resent2 = _http(
            base3, "POST", "/api/v1/dispatches", owner3,
            {"botId": SECOND, "threadId": tid, "title": "離線派工",
             "message": "請回報工作狀態", "dedupKey": "selftest-dispatch-1"})
        _assert(status == 200 and resent2.get("deduped") is True
                and resent2["dispatchId"] == dispatch_id,
                "dispatch resend after restart not idempotent")
        steps.append("dispatch-restart-readback")
        steps.append("cross-bot-dispatch-restart-source-bridge")

        # Step 141: owner schedules (timezone cron + one-shot) fire a bot work
        # item back to the specified thread with queryable notifications.
        status, cron_sched = _http(
            base3, "POST", "/api/v1/schedules", owner3,
            {"botId": SECOND, "threadId": tid, "name": "離線 cron 排程",
             "message": "cron 不應在暫停時觸發",
             "schedule": {"type": "cron", "expression": "0 9 * * *",
                          "timeZone": "Asia/Taipei"}})
        _assert(status == 200 and cron_sched.get("scheduleId")
                and cron_sched.get("enabled") is True
                and cron_sched.get("threadId") == tid
                and cron_sched.get("nextRunAt"),
                "create cron schedule failed: %r" % (cron_sched,))
        cron_id = cron_sched["scheduleId"]
        status, paused_sched = _http(
            base3, "POST",
            "/api/v1/schedules/%s/pause" % cron_id, owner3, {})
        _assert(status == 200 and paused_sched.get("enabled") is False
                and paused_sched.get("nextRunAt") is None,
                "pause schedule failed: %r" % (paused_sched,))
        status, resumed_sched = _http(
            base3, "POST",
            "/api/v1/schedules/%s/resume" % cron_id, owner3, {})
        _assert(status == 200 and resumed_sched.get("enabled") is True
                and resumed_sched.get("nextRunAt"),
                "resume schedule failed: %r" % (resumed_sched,))
        status, paused_again = _http(
            base3, "POST",
            "/api/v1/schedules/%s/pause" % cron_id, owner3, {})
        _assert(status == 200 and paused_again.get("enabled") is False,
                "second schedule pause failed")
        status, schedules_list = _http(
            base3, "GET", "/api/v1/schedules", owner3)
        _assert(status == 200 and schedules_list.get("count") == 1
                and schedules_list["schedules"][0]["scheduleId"] == cron_id,
                "schedule list mismatch: %r" % (schedules_list,))
        due_at = (datetime.now(timezone.utc) + timedelta(seconds=1.5)
                  ).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        status, once_sched = _http(
            base3, "POST", "/api/v1/schedules", owner3,
            {"botId": SECOND, "threadId": tid, "name": "離線一次性排程",
             "message": "請回報排程工作",
             "schedule": {"type": "once", "at": due_at}})
        _assert(status == 200 and once_sched.get("scheduleId")
                and once_sched.get("enabled") is True,
                "create once schedule failed: %r" % (once_sched,))
        once_id = once_sched["scheduleId"]
        steps.append("owner-schedule-cron-once-pause-resume")
        deadline = time.monotonic() + 12
        schedule_result = None
        schedule_dispatch_id = None
        while time.monotonic() < deadline:
            status, notes = _http(
                base3, "GET", "/api/v1/notifications?limit=200", owner3)
            if status == 200:
                for note in notes.get("notifications", []):
                    payload = note.get("payload") or {}
                    if (payload.get("triggerId") == once_id
                            and note.get("kind") == "result"):
                        schedule_result = note
                        schedule_dispatch_id = payload.get("dispatchId")
                        break
            if schedule_result is not None:
                break
            time.sleep(0.15)
        _assert(schedule_result is not None and schedule_dispatch_id,
                "one-shot schedule result notification missing")
        status, schedule_dispatch = _http(
            base3, "GET", "/api/v1/dispatches/%s" % schedule_dispatch_id,
            owner3)
        _assert(status == 200
                and schedule_dispatch.get("status") == "completed"
                and schedule_dispatch.get("targetBotId") == SECOND
                and schedule_dispatch.get("sourceThreadId") == tid
                and schedule_dispatch.get("sourceDeliveryStatus") == "delivered"
                and schedule_dispatch.get("reply")
                == "第二小幫手已完成：工作狀態良好。",
                "schedule dispatch mismatch: %r" % (schedule_dispatch,))
        status, schedule_notes = _http(
            base3, "GET", "/api/v1/notifications?triggerId=" + once_id,
            owner3)
        _assert(status == 200 and len(schedule_notes["notifications"]) == 2
                and {n["kind"] for n in schedule_notes["notifications"]}
                == {"schedule_fired", "result"}
                and all(n["payload"]["dispatchId"] == schedule_dispatch_id
                        and n["payload"]["threadId"] == tid
                        and n["payload"]["botId"] == SECOND
                        for n in schedule_notes["notifications"])
                and schedule_result.get("body")
                == "第二小幫手已完成：工作狀態良好。",
                "schedule notifications mismatch: %r" % (schedule_notes,))
        status, once_after = _http(
            base3, "GET", "/api/v1/schedules/%s" % once_id, owner3)
        _assert(status == 200 and once_after.get("enabled") is False
                and once_after.get("nextRunAt") is None,
                "one-shot schedule not disabled after fire")
        status, cron_after = _http(
            base3, "GET", "/api/v1/schedules/%s" % cron_id, owner3)
        _assert(status == 200 and cron_after.get("enabled") is False,
                "paused cron schedule became enabled")
        status, messages_source5 = _http(
            base3, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=100" % tid, owner3)
        _assert(status == 200 and len(messages_source5["messages"]) == 6
                and messages_source5["messages"][5].get("bridge", {}).get(
                    "dispatchId") == schedule_dispatch_id,
                "schedule result not returned to specified thread once")
        status, usage_source5 = _http(
            base3, "GET", "/api/v1/threads/%s/usage" % tid, owner3)
        _assert(status == 200 and len(usage_source5["usage"]["calls"]) == 3,
                "schedule result double-counted source usage")
        status, schedule_usage = _http(
            base3, "GET",
            "/api/v1/threads/%s/usage"
            % schedule_dispatch["workThreadId"], owner3)
        _assert(status == 200 and schedule_usage["member"] == SECOND
                and len(schedule_usage["usage"]["calls"]) == 1,
                "schedule work usage mismatch")
        steps.append("schedule-fire-result-notification-thread")

        # Step 142: mounted read-only memory source; model calls the tool and
        # replies with source/date, private chat sees self + approved shared only.
        status, mem_posted = _http(
            base3, "POST", "/api/v1/threads/%s/messages" % tid, owner3,
            {"message": "查記憶142"})
        _assert(status == 200, "memory test message failed: %r" % (mem_posted,))
        messages_source6 = _wait_messages(base3, owner3, tid, 8)
        memory_reply = messages_source6[-1]["message"]
        _assert(messages_source6[-1]["senderKind"] == "bot"
                and "PRIMARY_MEM_SELFTEST_142" in memory_reply
                and "SHARED_MEM_SELFTEST_142" in memory_reply
                and "SHARED_PREF_SELFTEST_142" in memory_reply
                and "SECOND_MEM_SELFTEST_142" not in memory_reply
                and "memory|" in memory_reply and "team_memory|" in memory_reply,
                "memory tool reply/source/policy mismatch: %r" % (memory_reply,))
        _assert(hashlib.sha256(memory_source.read_bytes()).hexdigest()
                == memory_source_hash,
                "read-only memory source was modified")
        steps.append("memory-source-tool-private-shared-restart")

        # Step 143: owner explicitly mentions the joined bot in a room; the
        # bot replies in-room with room context and approved shared memory only.
        status, room_posted = _http(
            base3, "POST", "/api/v1/rooms/%s/messages" % room_id, owner3,
            {"message": "查記憶142", "mentionIds": [BOT]})
        _assert(status == 200, "room mention failed: %r" % (room_posted,))
        room_reply = _wait_room_reply(base3, owner3, room_id, BOT)
        room_text = room_reply.get("message", "")
        _assert("SHARED_MEM_SELFTEST_142" in room_text
                and "SHARED_PREF_SELFTEST_142" in room_text
                and "PRIMARY_MEM_SELFTEST_142" not in room_text
                and "SECOND_MEM_SELFTEST_142" not in room_text
                and "team_memory|" in room_text,
                "room reply/memory policy mismatch: %r" % (room_text,))
        steps.append("room-explicit-mention-shared-reply")

        # Step 146: private memory/diary writes, shared proposal owner review,
        # and Step 142 search sees shared content only after approval.
        status, m146_open = _http(
            base3, "POST", "/api/v1/threads", owner3,
            {"botId": BOT, "title": "離線記憶寫入自測146",
             "message": "記憶寫入自測146"})
        _assert(status == 200, "memory write thread open failed: %r" % (m146_open,))
        memory_write_tid_146 = m146_open["threadId"]
        m146_msgs = _wait_messages(base3, owner3, memory_write_tid_146, 2)
        m146_reply = m146_msgs[-1].get("message", "")
        _assert("記憶寫入自測完成146" in m146_reply
                and "pending" in m146_reply and "deduped=False" in m146_reply,
                "memory write chain reply mismatch: %r" % (m146_reply,))
        status, m146_q1 = _http(
            base3, "POST",
            "/api/v1/threads/%s/messages" % memory_write_tid_146, owner3,
            {"message": "查記憶146"})
        _assert(status == 200, "memory write query failed: %r" % (m146_q1,))
        m146_msgs2 = _wait_messages(base3, owner3, memory_write_tid_146, 4)
        m146_pre = m146_msgs2[-1].get("message", "")
        _assert("PRIVATE_WRITE_SELFTEST_146" in m146_pre
                and "DIARY_WRITE_SELFTEST_146" in m146_pre
                and "SHARED_PROPOSAL_SELFTEST_146" not in m146_pre
                and "memory|" in m146_pre and "memory_log|" in m146_pre,
                "pre-approval memory search mismatch: %r" % (m146_pre,))
        status, m146_pending = _http(
            base3, "GET", "/api/v1/memory-proposals?status=pending", owner3)
        _assert(status == 200 and m146_pending.get("count", 0) == 1,
                "pending memory proposal card missing: %r" % (m146_pending,))
        m146_card = m146_pending["proposals"][0]
        _assert(m146_card.get("detail")
                == "SHARED_PROPOSAL_SELFTEST_146：待主人核准的共用內容"
                and m146_card.get("proposerBotId") == BOT
                and m146_card.get("status") == "pending",
                "pending memory proposal card mismatch: %r" % (m146_card,))
        memory_proposal_id_146 = m146_card["proposalId"]
        _assert(str(data_dir) not in json.dumps(
            m146_pending, ensure_ascii=False),
            "memory proposal card leaked host path")
        status, m146_decided = _http(
            base3, "POST",
            "/api/v1/memory-proposals/%s/decision" % memory_proposal_id_146,
            owner3, {"decision": "approve", "note": "離線自測核准146"})
        _assert(status == 200
                and m146_decided["proposal"]["status"] == "approved",
                "memory proposal approval failed: %r" % (m146_decided,))
        status, m146_q2 = _http(
            base3, "POST",
            "/api/v1/threads/%s/messages" % memory_write_tid_146, owner3,
            {"message": "查記憶146"})
        _assert(status == 200, "approved memory query failed: %r" % (m146_q2,))
        m146_msgs3 = _wait_messages(base3, owner3, memory_write_tid_146, 6)
        m146_post = m146_msgs3[-1].get("message", "")
        _assert("PRIVATE_WRITE_SELFTEST_146" in m146_post
                and "DIARY_WRITE_SELFTEST_146" in m146_post
                and "SHARED_PROPOSAL_SELFTEST_146" in m146_post
                and "team_memory|" in m146_post,
                "post-approval memory search mismatch: %r" % (m146_post,))
        steps.append("memory-write-proposal-approval-search-146")

        # Step 144: owner private attachment tools (receive/list/info/return).
        status, at_open = _http(
            base3, "POST", "/api/v1/threads", owner3,
            {"botId": BOT, "title": "離線附件自測",
             "message": "附件收取自測144"})
        _assert(status == 200, "attachment thread open failed: %r" % (at_open,))
        attachment_tid = at_open["threadId"]
        at_receive = _wait_pending(base3, owner3)
        _assert(at_receive.get("tool") == "file_receive"
                and at_receive.get("args") == {"name": "selftest144.txt"}
                and at_receive.get("threadId") == attachment_tid,
                "attachment receive approval mismatch: %r" % (at_receive,))
        status, at_receive_decided = _http(
            base3, "POST",
            "/api/v1/approvals/%s/decision" % at_receive["approvalId"],
            owner3, {"decision": "approved"})
        _assert(status == 200
                and at_receive_decided.get("result", {}).get("status")
                == "completed",
                "attachment receive decision failed: %r"
                % (at_receive_decided,))
        at_messages = _wait_messages(base3, owner3, attachment_tid, 2)
        at_reply = at_messages[-1].get("message", "")
        _assert(at_reply.startswith("已收取附件：")
                and len(at_reply.split("已收取附件：", 1)[1].strip()) >= 8,
                "attachment receive reply mismatch: %r" % (at_reply,))
        attachment_id = at_reply.split("已收取附件：", 1)[1].strip()
        status, at_posted = _http(
            base3, "POST", "/api/v1/threads/%s/messages" % attachment_tid,
            owner3, {"message": "附件回傳自測144"})
        _assert(status == 200, "attachment return message failed")
        at_approval = _wait_pending(base3, owner3)
        _assert(at_approval.get("tool") == "file_send"
                and at_approval.get("args") == {"id": attachment_id}
                and at_approval.get("threadId") == attachment_tid,
                "attachment approval mismatch: %r" % (at_approval,))
        status, at_decided = _http(
            base3, "POST",
            "/api/v1/approvals/%s/decision" % at_approval["approvalId"],
            owner3, {"decision": "approved"})
        _assert(status == 200
                and at_decided.get("result", {}).get("status") == "completed"
                and at_decided["result"].get("reply")
                == "已收到主人核准，工作完成。",
                "attachment approval decision failed: %r" % (at_decided,))
        at_msgs = _wait_messages(base3, owner3, attachment_tid, 5)
        attached_msgs = [m for m in at_msgs if m.get("attachments")]
        _assert(len(attached_msgs) == 1
                and len(attached_msgs[0]["attachments"]) == 1
                and attached_msgs[0]["attachments"][0]["id"] == attachment_id
                and attached_msgs[0]["attachments"][0]["name"]
                == "selftest144.txt",
                "attachment return not in original thread once: %r" % (at_msgs,))
        _assert(sum(1 for m in at_msgs
                    if m.get("message") == "已收到主人核准，工作完成。") == 1,
                "attachment final reply duplicated")
        _assert(str(data_dir) not in json.dumps(
            {"approval": at_approval, "decision": at_decided, "messages": at_msgs},
            ensure_ascii=False),
            "attachment host path leaked")
        steps.append("attachments-owner-private-approval-return")

        # Step 145: streamed reply, bounded retry after 429, single usage row,
        # and the environment credential never leaves the request header.
        status, st_open = _http(
            base3, "POST", "/api/v1/threads", owner3,
            {"botId": BOT, "title": "串流重試自測",
             "message": "串流重試自測145"})
        _assert(status == 200, "streaming thread open failed: %r" % (st_open,))
        streaming_tid = st_open["threadId"]
        st_messages = _wait_messages(base3, owner3, streaming_tid, 2)
        _assert([m["message"] for m in st_messages]
                == ["串流重試自測145", "串流重試完成145。"],
                "streaming reply mismatch: %r" % (st_messages,))
        _assert(sum(1 for m in st_messages if m["senderKind"] == "bot") == 1,
                "streaming reply duplicated")
        status, st_usage = _http(
            base3, "GET", "/api/v1/threads/%s/usage" % streaming_tid, owner3)
        _assert(status == 200 and len(st_usage["usage"]["calls"]) == 1
                and st_usage["usage"]["calls"][0]["providerId"]
                == "primary-model"
                and st_usage["usage"]["totals"]["input"] == 13
                and st_usage["usage"]["totals"]["output"] == 4,
                "streaming retry usage mismatch: %r" % (st_usage,))
        status, st_events = _http(
            base3, "GET", "/api/v1/events?after=0&limit=500", owner3)
        _assert(status == 200 and provider_token not in json.dumps(
            {"messages": st_messages, "usage": st_usage, "events": st_events},
            ensure_ascii=False),
            "provider token leaked in API payload")
        steps.append("streaming-retry-provider-secret-145")

        stop_host(proc3, out3, err3, started3["port"])
        processes.remove(proc3)
        steps.append("third-normal-stop")

        summary = {
            "ok": True,
            "selftest": "step138-offline",
            "steps": steps,
            "dataDir": str(data_root),
            "fakeModel": "http://127.0.0.1:%d/v1" % fake_primary_port,
            "fakeModels": {
                "primary": "http://127.0.0.1:%d/v1" % fake_primary_port,
                "worker": "http://127.0.0.1:%d/v1" % fake_worker_port,
            },
            "threadId": tid,
            "approvalId": aid,
            "dispatchId": dispatch_id,
            "dispatchThreadId": dispatch_tid,
            "dispatchSourceThreadId": tid,
            "scheduleCronId": cron_id,
            "scheduleOnceId": once_id,
            "scheduleDispatchId": schedule_dispatch_id,
            "memorySourceEnabled": True,
            "memoryWriteEnabled": True,
            "memoryWriteThreadId": memory_write_tid_146,
            "memoryProposalId": memory_proposal_id_146,
            "roomId": room_id,
            "attachmentsEnabled": True,
            "attachmentThreadId": attachment_tid,
            "attachmentId": attachment_id,
            "streamingThreadId": streaming_tid,
            "providerStreaming": True,
        }
        print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
        return 0
    except Exception as exc:
        print(json.dumps({
            "ok": False,
            "error": type(exc).__name__ + ": " + str(exc)[:500],
            "steps": steps,
            "dataDir": str(data_root),
        }, ensure_ascii=False, sort_keys=True), file=sys.stderr)
        return 1
    finally:
        for proc in processes:
            if proc.poll() is None:
                try:
                    proc.terminate()
                    proc.wait(timeout=5)
                except Exception:
                    try:
                        proc.kill()
                    except Exception:
                        pass
def main(argv=None):
    _force_utf8_stdio()
    args = sys.argv[1:] if argv is None else list(argv)
    if len(args) == 2 and args[0] == "--fake-model":
        return _FakeModel.serve(int(args[1]))
    if (len(args) == 4 and args[0] == "--fake-model"
            and args[2] == "--role"):
        return _FakeModel.serve(int(args[1]), args[3])
    return run_selftest()


if __name__ == "__main__":
    sys.exit(main())
