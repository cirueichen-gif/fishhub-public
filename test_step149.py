"""Step 149: foreground supervisor for the standalone FishHub #40 host.

Only local fake data, loopback fake HTTP models and temporary directories are
used. No system service/task is installed or registered and no external
network connection is made.
"""
from contextlib import closing
from datetime import datetime, timezone
import ctypes
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import queue
import signal
import subprocess
import sys
import threading
import time
import uuid
from unittest import TestCase

from fishhub_standalone138 import (
    _lock_is_held,
    initialize_data_dir,
    load_config,
    read_run,
    state_paths,
    write_run,
)
from startup89 import WorkspaceBusy
from supervisor149 import (
    SUPERVISOR_LOG_NAME,
    SUPERVISOR_STATE_NAME,
    SUPERVISOR_VERSION,
    Supervisor149,
    SupervisorLog149,
    SupervisorOptions149,
    health_check149,
)

ROOT = Path(__file__).resolve().parent
CLI = ROOT / "fishhub138.py"
WS = "home"
OWNER = "cmeow"
BOT = "miki-local"
PASSPHRASE = "correct-horse-battery-pass"
PRIVATE_TEXT = "PRIVATE_CHAT_149_不可寫入監督日誌"
ADMIN_TOKEN = "smoke-admin-token-149-should-not-leak"
PROVIDER_TOKEN = "smoke-provider-token-149-should-not-leak"
ADMIN_ENV = "FISHHUB138_ADMIN_TOKEN"
PROVIDER_ENV = "FISHHUB_TEST149_PROVIDER_KEY"


def _child_env(extra=None):
    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    if extra:
        env.update(extra)
    return env


def _python_cmd(*args):
    return [sys.executable, "-X", "utf8", "-B", *[str(a) for a in args]]


def _http(base_url, method, path, token=None, body=None, timeout=10):
    hostport = base_url.split("://", 1)[1]
    host, port = hostport.split(":", 1)
    headers = {"Accept": "application/json"}
    if token is not None:
        headers["Authorization"] = "Bearer " + token
    raw = None
    if body is not None:
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
        headers["Content-Length"] = str(len(raw))
    with closing(http.client.HTTPConnection(host, int(port), timeout=timeout)) as conn:
        conn.request(method, path, raw, headers)
        with conn.getresponse() as resp:
            payload = resp.read()
            try:
                parsed = json.loads(payload.decode("utf-8")) if payload else None
            except Exception:
                parsed = payload.decode("utf-8", "replace")
            return resp.status, parsed


class _FakeProvider149:
    """Loopback OpenAI-compatible JSON provider with scripted replies."""

    def __init__(self):
        self.requests = []
        self.lock = threading.Lock()
        self._httpd = None
        self._thread = None
        self.port = None

    def start(self):
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                return

            def do_POST(self):
                try:
                    length = int(self.headers.get("Content-Length", "0"))
                except ValueError:
                    length = -1
                raw = self.rfile.read(length) if 0 < length <= 4_000_000 else b""
                try:
                    body = json.loads(raw.decode("utf-8"))
                except Exception:
                    body = None
                messages = (body or {}).get("messages") or []
                last = ""
                for item in reversed(messages):
                    if isinstance(item, dict) and isinstance(item.get("content"), str):
                        last = item["content"]
                        break
                with owner.lock:
                    owner.requests.append({"body": body, "last": last})
                if last.startswith("[TOOL_RESULT]"):
                    reply = "工具已執行。"
                    usage = {"prompt_tokens": 5, "completion_tokens": 2}
                elif "[APPROVED_TOOL_RESULT]" in last:
                    reply = "已收到主人核准，工作完成。"
                    usage = {"prompt_tokens": 30, "completion_tokens": 8}
                elif "需要審批" in last:
                    reply = json.dumps({
                        "type": "tool_call",
                        "tool": "create_options_card",
                        "args": {
                            "title": "監督測試審批",
                            "options": ["核准", "拒絕"],
                            "detail": "本機假資料選項卡",
                        },
                    }, ensure_ascii=False)
                    usage = {"prompt_tokens": 12, "completion_tokens": 3}
                else:
                    reply = "監督測試一般回覆。"
                    usage = {"prompt_tokens": 5, "completion_tokens": 2}
                payload = {
                    "id": "chatcmpl-test149",
                    "object": "chat.completion",
                    "model": (body or {}).get("model", "fake-primary-model"),
                    "choices": [{
                        "index": 0,
                        "finish_reason": "stop",
                        "message": {"role": "assistant", "content": reply},
                    }],
                    "usage": usage,
                }
                raw_out = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(raw_out)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                self.wfile.write(raw_out)
                self.wfile.flush()

        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._httpd.daemon_threads = True
        self.port = self._httpd.server_address[1]
        self._thread = threading.Thread(
            target=self._httpd.serve_forever, kwargs={"poll_interval": 0.02},
            daemon=True)
        self._thread.start()
        return self

    @property
    def base_url(self):
        return "http://127.0.0.1:%d/v1" % self.port

    def close(self):
        httpd = self._httpd
        self._httpd = None
        if httpd is not None:
            try:
                httpd.shutdown()
            finally:
                httpd.server_close()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=3)

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False


class _Launch149:
    """Run a CLI process and collect JSON event lines asynchronously."""

    def __init__(self, args, *, env=None, timeout=45, new_group=False):
        kwargs = {}
        if new_group:
            if os.name == "nt":
                kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
            else:
                kwargs["start_new_session"] = True
        self.proc = subprocess.Popen(
            _python_cmd(CLI, *args), stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            encoding="utf-8", errors="strict", cwd=str(ROOT),
            env=env or _child_env(), bufsize=1, **kwargs)
        self.out_lines = []
        self.err_lines = []
        self.events = []
        self._cond = threading.Condition()
        self._threads = []
        for stream, target in ((self.proc.stdout, self.out_lines),
                               (self.proc.stderr, self.err_lines)):
            thread = threading.Thread(
                target=self._reader, args=(stream, target), daemon=True)
            thread.start()
            self._threads.append(thread)

    def _reader(self, stream, target):
        try:
            for line in stream:
                with self._cond:
                    target.append(line)
                    if target is self.out_lines:
                        try:
                            parsed = json.loads(line)
                        except Exception:
                            parsed = None
                        if isinstance(parsed, dict):
                            self.events.append(parsed)
                    self._cond.notify_all()
        except Exception:
            pass

    def wait_event(self, name, count=1, timeout=25, predicate=None):
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                matches = [
                    e for e in self.events
                    if e.get("event") == name
                    and (predicate is None or predicate(e))
                ]
                if len(matches) >= count:
                    return matches[count - 1]
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise AssertionError(
                        "event %s count %d not seen; events=%r stderr=%r" % (
                            name, count, self.events, "".join(self.err_lines)[:500]))
                self._cond.wait(min(0.1, remaining))

    def wait_exit(self, timeout=20):
        return self.proc.wait(timeout=timeout)

    def all_output(self):
        with self._cond:
            return "".join(self.out_lines) + "".join(self.err_lines)

    def close(self):
        for stream in (self.proc.stdout, self.proc.stderr):
            try:
                if stream is not None:
                    stream.close()
            except Exception:
                pass


class FakeProc149:
    def __init__(self, pid):
        self.pid = pid
        self.returncode = None
        self.terminated = False
        self.killed = False

    def poll(self):
        return self.returncode

    def wait(self, timeout=None):
        if self.returncode is not None:
            return self.returncode
        raise subprocess.TimeoutExpired("fake", timeout)

    def terminate(self):
        self.terminated = True
        self.returncode = 143

    def kill(self):
        self.killed = True
        self.returncode = 137


class Step149Tests(TestCase):
    def setUp(self):
        candidates = []
        configured = os.environ.get("FISHHUB_TEST_TMPDIR")
        if configured:
            candidates.append(Path(configured))
        candidates.extend([ROOT.parent / "tmp_step149",
                           Path.cwd() / "tmp_step149"])
        self.root = None
        for base in candidates:
            try:
                base.mkdir(parents=True, exist_ok=True)
                path = base / ("step149_" + uuid.uuid4().hex[:12])
                path.mkdir()
                (path / "probe.txt").write_text("ok", encoding="utf-8")
                self.root = path
                break
            except OSError:
                continue
        if self.root is None:
            self.fail("no writable test temp directory")
        self.launches = []

    def tearDown(self):
        for launch in self.launches:
            data_dir = getattr(launch, "data_dir", None)
            try:
                if launch.proc.poll() is None:
                    if data_dir is not None:
                        self._cli(["stop", "--data-dir", str(data_dir),
                                   "--timeout", "3"], timeout=8)
                    try:
                        launch.proc.wait(timeout=8)
                    except subprocess.TimeoutExpired:
                        launch.proc.terminate()
                        try:
                            launch.proc.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            launch.proc.kill()
                if data_dir is not None:
                    run = read_run(data_dir) or {}
                    pid = run.get("pid")
                    if (run.get("state") == "running"
                            and type(pid) is int and _lock_is_held(data_dir)):
                        try:
                            self._kill_pid(pid)
                        except OSError:
                            pass
            except Exception:
                pass
            launch.close()

    def _cli(self, args, *, input_text=None, env=None, timeout=45):
        return subprocess.run(
            _python_cmd(CLI, *args), input=input_text, text=True,
            encoding="utf-8", errors="strict", capture_output=True,
            cwd=str(ROOT), env=env or _child_env(), timeout=timeout)

    def _init_offline(self, name="data"):
        data_dir = self.root / name
        result = initialize_data_dir(
            data_dir=data_dir, workspace=WS, owner_id=OWNER,
            owner_name="吸貓", bot_id=BOT, bot_name="本地未晞",
            passphrase=PASSPHRASE, port=0)
        self.assertTrue(result["ok"])
        return data_dir

    def _init_http(self, name="data_http"):
        provider = _FakeProvider149().start()
        self.addCleanup(provider.close)
        models = self.root / ("models_%s.json" % uuid.uuid4().hex[:8])
        models.write_text(json.dumps([{
            "id": "primary-prof", "baseUrl": provider.base_url,
            "model": "fake-primary-model", "priority": 1,
            "tier": "standard", "keyRef": "",
        }], ensure_ascii=False), encoding="utf-8")
        data_dir = self.root / name
        result = initialize_data_dir(
            data_dir=data_dir, workspace=WS, owner_id=OWNER,
            owner_name="吸貓", bot_id=BOT, bot_name="本地未晞",
            models_path=str(models), passphrase=PASSPHRASE, port=0,
            provider_stream=False, provider_max_retries=0,
            provider_backoff_seconds=0.01, provider_max_backoff_seconds=0.05,
            provider_timeout_seconds=2.0, provider_cooldown_seconds=0.1)
        self.assertTrue(result["ok"])
        return data_dir, provider

    def _start_supervisor(self, data_dir, extra=None, env=None, timeout=30):
        args = ["supervise", "--data-dir", str(data_dir), *(
            extra or [
                "--health-interval", "0.2", "--health-timeout", "0.5",
                "--backoff-seconds", "0.1", "--max-backoff-seconds", "0.4",
                "--stop-timeout", "5",
            ])]
        launch = _Launch149(args, env=env)
        launch.data_dir = data_dir
        self.launches.append(launch)
        event = launch.wait_event("child_started", timeout=timeout)
        return launch, event

    def _start_plain_host(self, data_dir):
        launch = _Launch149(["start", "--data-dir", str(data_dir),
                             "--no-stdin-control"])
        launch.data_dir = data_dir
        self.launches.append(launch)
        event = launch.wait_event("started", timeout=25)
        return launch, event

    def _login(self, base_url):
        status, out = _http(
            base_url, "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": PASSPHRASE})
        self.assertEqual(status, 200, out)
        self.assertTrue(out.get("token"))
        return out["token"]

    def _wait_messages(self, base_url, token, tid, count, timeout=10):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, page = _http(
                base_url, "GET",
                "/api/v1/threads/%s/messages?after=0&limit=200" % tid,
                token)
            if status == 200:
                last = page.get("messages", [])
                if len(last) >= count:
                    return last
            time.sleep(0.03)
        self.fail("messages did not arrive: %r" % (last,))

    def _wait_pending(self, base_url, token, timeout=10):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, page = _http(base_url, "GET",
                                 "/api/v1/approvals?status=pending", token)
            if status == 200:
                last = page.get("approvals", [])
                if last:
                    return last[0]
            time.sleep(0.03)
        self.fail("pending approval did not arrive: %r" % (last,))

    @staticmethod
    def _kill_pid(pid):
        if os.name == "nt":
            kernel32 = ctypes.windll.kernel32
            handle = kernel32.OpenProcess(0x0001, False, int(pid))
            if not handle:
                raise PermissionError("OpenProcess failed for child")
            try:
                if not kernel32.TerminateProcess(handle, 15):
                    raise OSError("TerminateProcess failed for child")
            finally:
                kernel32.CloseHandle(handle)
        else:
            os.kill(pid, signal.SIGKILL)

    @staticmethod
    def _scan_tree(directory, needles):
        found = []
        for path in Path(directory).rglob("*"):
            if not path.is_file():
                continue
            try:
                raw = path.read_bytes()
            except OSError:
                continue
            for needle in needles:
                if needle.encode("utf-8") in raw:
                    found.append((str(path), needle))
        return found

    def test_supervise_health_stop_lock_log_rotation_and_hygiene(self):
        data_dir = self._init_offline()
        env = _child_env({ADMIN_ENV: ADMIN_TOKEN,
                          PROVIDER_ENV: PROVIDER_TOKEN})
        launch, started = self._start_supervisor(
            data_dir,
            ["--health-interval", "0.2", "--health-timeout", "0.5",
             "--backoff-seconds", "0.1", "--max-backoff-seconds", "0.4",
             "--stop-timeout", "5", "--log-max-bytes", "600",
             "--log-backups", "2"],
            env=env)
        self.assertNotEqual(started["pid"], launch.proc.pid)
        self.assertEqual(started["baseUrl"],
                         "http://127.0.0.1:%d" % started["port"])
        self.assertEqual(health_check149(started["port"], 1.0),
                         (True, "ok"))
        run = read_run(data_dir)
        self.assertEqual(run["state"], "running")
        self.assertEqual(run["pid"], started["pid"])
        self.assertEqual(run["port"], started["port"])
        state = json.loads((data_dir / SUPERVISOR_STATE_NAME).read_text(
            encoding="utf-8"))
        self.assertEqual(state["state"], "running")
        self.assertEqual(state["phase"], "child_running")
        self.assertEqual(state["childPid"], started["pid"])
        self.assertEqual(state["pid"], launch.proc.pid)
        self.assertEqual(state["supervisorVersion"], SUPERVISOR_VERSION)

        run_before = (data_dir / "run.json").read_bytes()
        duplicate_supervisor = self._cli(
            ["supervise", "--data-dir", str(data_dir)])
        self.assertEqual(duplicate_supervisor.returncode, 3,
                         duplicate_supervisor.stdout + duplicate_supervisor.stderr)
        self.assertIn("WORKSPACE_BUSY",
                      duplicate_supervisor.stdout + duplicate_supervisor.stderr)
        duplicate_start = self._cli(["start", "--data-dir", str(data_dir),
                                     "--no-stdin-control"])
        self.assertEqual(duplicate_start.returncode, 3,
                         duplicate_start.stdout + duplicate_start.stderr)
        self.assertEqual((data_dir / "run.json").read_bytes(), run_before)
        self.assertEqual(health_check149(started["port"], 1.0),
                         (True, "ok"))
        self.assertEqual(launch.proc.poll(), None)

        token = self._login(started["baseUrl"])
        status, opened = _http(
            started["baseUrl"], "POST", "/api/v1/threads", token,
            {"botId": BOT, "title": "監督日誌衛生",
             "message": PRIVATE_TEXT})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        messages = self._wait_messages(started["baseUrl"], token, tid, 2)
        self.assertEqual([m["message"] for m in messages],
                         [PRIVATE_TEXT, "離線假模型已回覆。"])

        stopped = self._cli(["stop", "--data-dir", str(data_dir),
                             "--timeout", "15"], timeout=25)
        self.assertEqual(stopped.returncode, 0, stopped.stderr)
        self.assertEqual(launch.wait_exit(timeout=20), 0)
        self.assertIn("supervisor_stopped", launch.all_output())
        state = json.loads((data_dir / SUPERVISOR_STATE_NAME).read_text(
            encoding="utf-8"))
        self.assertEqual(state["state"], "stopped")
        self.assertEqual(state["reason"], "child_exited_zero")
        self.assertEqual(read_run(data_dir)["state"], "stopped")
        self.assertFalse(_lock_is_held(data_dir))

        log_dir = data_dir / "logs"
        logs = sorted(log_dir.glob(SUPERVISOR_LOG_NAME + "*"))
        self.assertGreaterEqual(len(logs), 2, "log was not rotated")
        self.assertLessEqual(len(logs), 3)
        for path in logs:
            self.assertLessEqual(path.stat().st_size, 600, path.name)
            for line in path.read_text(encoding="utf-8").splitlines():
                record = json.loads(line)
                self.assertEqual(record["component"], SUPERVISOR_VERSION)
                self.assertIsInstance(record["event"], str)
                self.assertNotIn("message", record)
        log_text = "\n".join(p.read_text(encoding="utf-8") for p in logs)
        self.assertIn("child_ready", log_text)
        for needle in (ADMIN_TOKEN, PROVIDER_TOKEN, PASSPHRASE, PRIVATE_TEXT,
                       "不可寫入監督日誌"):
            self.assertNotIn(needle, log_text)
            self.assertNotIn(needle, launch.all_output())
            self.assertNotIn(needle, (data_dir / SUPERVISOR_STATE_NAME).read_text(
                encoding="utf-8"))
        leaks = self._scan_tree(data_dir, [ADMIN_TOKEN, PROVIDER_TOKEN,
                                           PASSPHRASE])
        self.assertEqual(leaks, [], leaks)

    def test_crash_restart_backoff_cap_and_give_up_reason(self):
        data_dir = self._init_offline()
        launch, first = self._start_supervisor(
            data_dir,
            ["--max-restarts", "2", "--backoff-seconds", "0.1",
             "--max-backoff-seconds", "0.15", "--health-interval", "0.2",
             "--health-timeout", "0.5", "--stop-timeout", "5",
             "--startup-timeout", "15", "--stable-seconds", "60",
             "--log-max-bytes", "200000"])
        killed_at = time.monotonic()
        self._kill_pid(first["pid"])
        second = launch.wait_event("child_started", count=2, timeout=25)
        first_restart_elapsed = time.monotonic() - killed_at
        self.assertGreaterEqual(first_restart_elapsed, 0.08)
        self.assertNotEqual(second["pid"], first["pid"])
        self.assertEqual(second["port"], first["port"])
        self.assertEqual(second["totalRestarts"], 1)
        state = json.loads((data_dir / SUPERVISOR_STATE_NAME).read_text(
            encoding="utf-8"))
        self.assertEqual(state["totalRestarts"], 1)
        self.assertEqual(state["consecutiveFailures"], 1)
        self.assertEqual(state["childRuns"], 2)
        self.assertEqual(state["port"], first["port"])

        killed_at = time.monotonic()
        self._kill_pid(second["pid"])
        third = launch.wait_event("child_started", count=3, timeout=25)
        second_restart_elapsed = time.monotonic() - killed_at
        self.assertGreaterEqual(second_restart_elapsed, 0.12)
        self.assertNotEqual(third["pid"], second["pid"])
        self.assertEqual(third["port"], first["port"])
        self.assertEqual(third["totalRestarts"], 2)

        self._kill_pid(third["pid"])
        failed = launch.wait_event("supervisor_failed", timeout=25)
        self.assertEqual(failed["reason"], "max_restarts_exceeded")
        self.assertEqual(failed["lastFailureReason"], "child_exit")
        self.assertEqual(launch.wait_exit(timeout=20), 1)
        state = json.loads((data_dir / SUPERVISOR_STATE_NAME).read_text(
            encoding="utf-8"))
        self.assertEqual(state["state"], "failed")
        self.assertEqual(state["reason"], "max_restarts_exceeded")
        self.assertEqual(state["lastFailureReason"], "child_exit")
        self.assertEqual(state["consecutiveFailures"], 3)
        self.assertEqual(state["totalRestarts"], 2)
        self.assertEqual(state["childRuns"], 3)
        self.assertNotEqual(state["lastExitCode"], 0)
        status = self._cli(["status", "--data-dir", str(data_dir)])
        self.assertEqual(status.returncode, 0, status.stderr)
        self.assertFalse(json.loads(status.stdout)["running"])

        log_text = "\n".join(
            p.read_text(encoding="utf-8")
            for p in (data_dir / "logs").glob(SUPERVISOR_LOG_NAME + "*"))
        restarts = [json.loads(line) for line in log_text.splitlines()
                    if '"event": "restart_scheduled"' in line]
        self.assertEqual([r["attempt"] for r in restarts], [1, 2])
        self.assertEqual([r["delaySeconds"] for r in restarts], [0.1, 0.15])
        self.assertIn("restart_limit_reached", log_text)
        self.assertIn('"reason": "max_restarts_exceeded"', log_text)

    def test_health_failure_restarts_then_stops_with_reason(self):
        data_dir = self._init_offline()
        created = []
        probe_state = {"calls": 0}

        def spawn(directory, port_override):
            pid = 41000 + len(created) + 1
            proc = FakeProc149(pid)
            created.append(proc)
            probe_state["calls"] = 0
            write_run(directory, {
                "apiVersion": 1, "state": "running",
                "runId": uuid.uuid4().hex, "pid": pid, "port": 18080,
                "host": "127.0.0.1",
                "baseUrl": "http://127.0.0.1:18080",
                "workspace": WS,
                "startedAt": datetime.now(timezone.utc).isoformat(),
            })
            return proc

        def probe(port, timeout):
            calls = probe_state["calls"]
            probe_state["calls"] = calls + 1
            return (calls == 0, "ok" if calls == 0 else "health_unreachable")

        events = []
        options = SupervisorOptions149(
            max_restarts=1, backoff_seconds=0.02, max_backoff_seconds=0.02,
            stable_seconds=60, health_interval=0.05, health_timeout=0.2,
            health_failure_threshold=1, startup_timeout=2.0,
            stop_timeout=0.5, log_max_bytes=100000, log_backups=2)
        supervisor = Supervisor149(
            data_dir, options, emit=events.append, spawn=spawn,
            health_probe=probe)
        exit_code = supervisor.run()
        self.assertEqual(exit_code, 1)
        self.assertEqual(len(created), 2)
        self.assertTrue(all(p.terminated for p in created))
        state = json.loads((data_dir / SUPERVISOR_STATE_NAME).read_text(
            encoding="utf-8"))
        self.assertEqual(state["state"], "failed")
        self.assertEqual(state["reason"], "max_restarts_exceeded")
        self.assertEqual(state["lastFailureReason"], "health_check_failed")
        self.assertEqual(state["childRuns"], 2)
        self.assertEqual(state["totalRestarts"], 1)
        self.assertEqual(state["consecutiveFailures"], 2)
        self.assertTrue(any(
            e.get("event") == "supervisor_failed"
            and e.get("lastFailureReason") == "health_check_failed"
            for e in events))
        log_text = "\n".join(
            p.read_text(encoding="utf-8")
            for p in (data_dir / "logs").glob(SUPERVISOR_LOG_NAME + "*"))
        self.assertIn("health_check_failed", log_text)
        self.assertIn("health_restart", log_text)
        self.assertIn("child_terminate", log_text)
        self.assertIn("health_check_failed", log_text)
        self.assertIn('"reason": "health_check_failed"', log_text)

    def test_crash_restart_preserves_pending_approval_without_duplicates(self):
        data_dir, provider = self._init_http()
        launch, first = self._start_supervisor(
            data_dir,
            ["--max-restarts", "3", "--backoff-seconds", "0.1",
             "--max-backoff-seconds", "0.3", "--health-interval", "0.2",
             "--health-timeout", "0.5", "--stop-timeout", "5",
             "--startup-timeout", "20", "--stable-seconds", "60",
             "--log-max-bytes", "200000"])
        token = self._login(first["baseUrl"])
        status, opened = _http(
            first["baseUrl"], "POST", "/api/v1/threads", token,
            {"botId": BOT, "title": "監督重啟", "message": "需要審批的工作"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        approval = self._wait_pending(first["baseUrl"], token)
        aid = approval["approvalId"]
        self.assertEqual(approval["threadId"], tid)
        self.assertEqual(approval["tool"], "create_options_card")
        self.assertEqual(approval["status"], "pending")
        self.assertEqual(approval["jobStatus"], "paused")
        pre = self._wait_messages(first["baseUrl"], token, tid, 1)
        self.assertEqual([m["message"] for m in pre], ["需要審批的工作"])

        self._kill_pid(first["pid"])
        second = launch.wait_event("child_started", count=2, timeout=30)
        self.assertNotEqual(second["pid"], first["pid"])
        self.assertEqual(second["port"], first["port"])
        token2 = self._login(second["baseUrl"])
        status, pending = _http(
            second["baseUrl"], "GET", "/api/v1/approvals?status=pending", token2)
        self.assertEqual(status, 200, pending)
        rows = pending.get("approvals", [])
        self.assertEqual(len(rows), 1, rows)
        self.assertEqual(rows[0]["approvalId"], aid)
        self.assertEqual(rows[0]["status"], "pending")
        self.assertEqual(rows[0]["jobStatus"], "paused")
        status, still = _http(
            second["baseUrl"], "GET",
            "/api/v1/threads/%s/messages?after=0&limit=200" % tid, token2)
        self.assertEqual(status, 200, still)
        self.assertEqual([m["message"] for m in still["messages"]],
                         ["需要審批的工作"])

        status, decided = _http(
            second["baseUrl"], "POST",
            "/api/v1/approvals/%s/decision" % aid, token2,
            {"decision": "approved", "selectedOption": "核准",
             "note": "監督測試同意"})
        self.assertEqual(status, 200, decided)
        self.assertTrue(decided.get("ok"))
        self.assertEqual(decided["approval"]["status"], "approved")
        self.assertEqual(decided["result"]["status"], "completed")
        self.assertEqual(decided["result"]["reply"], "已收到主人核准，工作完成。")
        messages = self._wait_messages(second["baseUrl"], token2, tid, 2)
        self.assertEqual([m["message"] for m in messages],
                         ["需要審批的工作", "已收到主人核准，工作完成。"])
        self.assertEqual(len(decided["usage"]["calls"]), 2)
        status, usage = _http(
            second["baseUrl"], "GET", "/api/v1/threads/%s/usage" % tid, token2)
        self.assertEqual(status, 200, usage)
        self.assertEqual(len(usage["usage"]["calls"]), 2)

        for _ in range(2):
            status, reply = _http(
                second["baseUrl"], "POST",
                "/api/v1/threads/%s/messages" % tid, token2,
                {"message": "監督測試補充", "deliveryId": "sup149-dedup-1"})
            self.assertEqual(status, 200, reply)
        messages = self._wait_messages(second["baseUrl"], token2, tid, 4)
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            status, page = _http(
                second["baseUrl"], "GET",
                "/api/v1/threads/%s/messages?after=0&limit=200" % tid, token2)
            messages = page["messages"]
            if len(messages) >= 4:
                break
            time.sleep(0.05)
        time.sleep(0.5)
        status, page = _http(
            second["baseUrl"], "GET",
            "/api/v1/threads/%s/messages?after=0&limit=200" % tid, token2)
        self.assertEqual(
            [m["message"] for m in page["messages"]],
            ["需要審批的工作", "已收到主人核准，工作完成。",
             "監督測試補充", "監督測試一般回覆。"])

        stopped = self._cli(["stop", "--data-dir", str(data_dir),
                             "--timeout", "15"], timeout=25)
        self.assertEqual(stopped.returncode, 0, stopped.stderr)
        self.assertEqual(launch.wait_exit(timeout=20), 0)
        self.assertGreaterEqual(len(provider.requests), 2)

        third = _Launch149(["supervise", "--data-dir", str(data_dir),
                            "--health-interval", "0.2",
                            "--health-timeout", "0.5",
                            "--stop-timeout", "5"])
        third.data_dir = data_dir
        self.launches.append(third)
        started3 = third.wait_event("child_started", timeout=30)
        token3 = self._login(started3["baseUrl"])
        status, page = _http(
            started3["baseUrl"], "GET",
            "/api/v1/threads/%s/messages?after=0&limit=200" % tid, token3)
        self.assertEqual(status, 200, page)
        self.assertEqual(
            [m["message"] for m in page["messages"]],
            ["需要審批的工作", "已收到主人核准，工作完成。",
             "監督測試補充", "監督測試一般回覆。"])
        status, result = _http(
            started3["baseUrl"], "GET",
            "/api/v1/approvals/%s/result" % aid, token3)
        self.assertEqual(status, 200, result)
        self.assertEqual(result["approval"]["status"], "approved")
        self.assertEqual(result["result"]["reply"], "已收到主人核准，工作完成。")
        status, pending = _http(
            started3["baseUrl"], "GET", "/api/v1/approvals?status=pending", token3)
        self.assertEqual(status, 200, pending)
        self.assertEqual(pending.get("approvals", []), [])
        status, usage3 = _http(
            started3["baseUrl"], "GET", "/api/v1/threads/%s/usage" % tid, token3)
        self.assertEqual(status, 200, usage3)
        self.assertEqual(len(usage3["usage"]["calls"]), 3)
        stopped = self._cli(["stop", "--data-dir", str(data_dir),
                             "--timeout", "15"], timeout=25)
        self.assertEqual(stopped.returncode, 0, stopped.stderr)
        self.assertEqual(third.wait_exit(timeout=20), 0)

    def test_supervisor_refuses_when_host_lock_is_held(self):
        data_dir = self._init_offline()
        host, started = self._start_plain_host(data_dir)
        result = self._cli(["supervise", "--data-dir", str(data_dir)])
        self.assertEqual(result.returncode, 3,
                         result.stdout + result.stderr)
        self.assertIn("WORKSPACE_BUSY", result.stdout + result.stderr)
        self.assertEqual(health_check149(started["port"], 1.0), (True, "ok"))
        self.assertIsNone(host.proc.poll())
        state = json.loads((data_dir / SUPERVISOR_STATE_NAME).read_text(
            encoding="utf-8"))
        self.assertEqual(state["state"], "failed")
        self.assertEqual(state["reason"], "workspace_busy")
        stopped = self._cli(["stop", "--data-dir", str(data_dir),
                             "--timeout", "15"], timeout=25)
        self.assertEqual(stopped.returncode, 0, stopped.stderr)
        self.assertEqual(host.wait_exit(timeout=20), 0)
        self.assertFalse(_lock_is_held(data_dir))

    def test_signal_stops_child_and_supervisor_gracefully(self):
        data_dir = self._init_offline("signal")
        launch = _Launch149(
            ["supervise", "--data-dir", str(data_dir),
             "--health-interval", "0.2", "--health-timeout", "0.5",
             "--stop-timeout", "5"],
            new_group=True)
        launch.data_dir = data_dir
        self.launches.append(launch)
        started = launch.wait_event("child_started", timeout=30)
        self.assertEqual(health_check149(started["port"], 1.0), (True, "ok"))
        if os.name == "nt":
            os.kill(launch.proc.pid, signal.CTRL_BREAK_EVENT)
        else:
            os.kill(launch.proc.pid, signal.SIGTERM)
        self.assertEqual(launch.wait_exit(timeout=25), 0)
        state = json.loads((data_dir / SUPERVISOR_STATE_NAME).read_text(
            encoding="utf-8"))
        self.assertEqual(state["state"], "stopped")
        self.assertTrue(
            state["reason"].startswith("signal_"),
            state["reason"])
        self.assertEqual(read_run(data_dir)["state"], "stopped")
        self.assertFalse(_lock_is_held(data_dir))
        self.assertIn("supervisor_stopped", launch.all_output())

    def test_options_log_validation_and_cli_invalid_values(self):
        with self.assertRaises(ValueError):
            SupervisorOptions149(max_restarts=-1)
        with self.assertRaises(ValueError):
            SupervisorOptions149(backoff_seconds=2.0, max_backoff_seconds=1.0)
        with self.assertRaises(ValueError):
            SupervisorOptions149(health_interval=0)
        with self.assertRaises(ValueError):
            SupervisorOptions149(log_max_bytes=100)
        with self.assertRaises(ValueError):
            SupervisorOptions149(log_backups=0)
        log = SupervisorLog149(self.root / "logcheck", max_bytes=1024, backups=2)
        log.append("custom_event", reason="safe_reason", attempt=1)
        with self.assertRaises(ValueError):
            log.append("custom_event", message="private")
        with self.assertRaises(ValueError):
            log.append("custom_event", reason="私聊內容")
        data_dir = self._init_offline("invalid")
        bad = self._cli(["supervise", "--data-dir", str(data_dir),
                         "--max-restarts", "99"])
        self.assertEqual(bad.returncode, 2, bad.stdout + bad.stderr)
        self.assertIn("INVALID_CONFIG", bad.stdout + bad.stderr)
