"""Foreground supervisor for the standalone FishHub #40 host (Step 149).

This module only manages a locally spawned ``fishhub138.py start`` child:
health checks, bounded exponential restart backoff, graceful stop on signals
or the existing ``stop`` CLI, a single-instance lock built on ``WorkspaceLock``
and size-bounded rotating logs. It never installs, registers or modifies a
Windows service, scheduled task or any other system setting.

Log records contain only fixed event names, fixed reason codes and numeric
fields. Child stdout/stderr, request bodies, chat text, environment variables,
passphrases and tokens are never read into or written to the log.
"""
from datetime import datetime, timezone
import http.client
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import threading
import time
import uuid

from fishhub_standalone138 import (
    _lock_is_held,
    _stop_requested,
    load_config,
    read_run,
    run_path,
    stop_path,
    write_run,
)
from startup89 import WorkspaceBusy, WorkspaceLock

SUPERVISOR_VERSION = "fishhub-supervisor-v1.0"
SUPERVISOR_STATE_NAME = "supervisor.json"
SUPERVISOR_LOCK_NAME = "supervisor.lock"
SUPERVISOR_LOG_DIR = "logs"
SUPERVISOR_LOG_NAME = "supervisor.log"

DEFAULT_MAX_RESTARTS = 5
DEFAULT_BACKOFF_SECONDS = 1.0
DEFAULT_MAX_BACKOFF_SECONDS = 30.0
DEFAULT_STABLE_SECONDS = 60.0
DEFAULT_HEALTH_INTERVAL = 5.0
DEFAULT_HEALTH_TIMEOUT = 2.0
DEFAULT_HEALTH_FAILURE_THRESHOLD = 3
DEFAULT_STARTUP_TIMEOUT = 20.0
DEFAULT_STOP_TIMEOUT = 15.0
DEFAULT_LOG_MAX_BYTES = 512 * 1024
DEFAULT_LOG_BACKUPS = 3

_SAFE_TOKEN = re.compile(r"^[A-Za-z0-9_.:-]{1,120}$")
_LOG_FIELDS = frozenset({
    "pid", "childPid", "port", "exitCode", "expected", "attempt",
    "delaySeconds", "consecutiveFailures", "totalRestarts", "childRuns",
    "failures", "durationMs", "maxRestarts", "maxBackoffSeconds",
    "backoffSeconds", "healthInterval", "logMaxBytes", "logBackups",
})
_LOG_STR_FIELDS = frozenset({"reason", "state", "runId"})


def utc_iso149():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _atomic_json_retry149(path, data):
    """Atomic JSON write with short Windows sharing-violation retries."""
    path = Path(path)
    text = json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    last_error = None
    for attempt in range(20):
        temp = path.with_name(path.name + ".tmp." + uuid.uuid4().hex[:8])
        try:
            with open(temp, "x", encoding="utf-8", newline="\n") as handle:
                handle.write(text)
                handle.flush()
                try:
                    os.fsync(handle.fileno())
                except OSError:
                    pass
            os.replace(temp, path)
            return
        except PermissionError as exc:
            last_error = exc
            try:
                if temp.exists():
                    os.unlink(temp)
            except OSError:
                pass
            if attempt == 19:
                break
            time.sleep(0.05)
    raise last_error


def _require_number(value, field, minimum, maximum):
    if (type(value) not in (int, float) or isinstance(value, bool)
            or not minimum <= float(value) <= maximum):
        raise ValueError("invalid " + field)
    return float(value)


def _require_int(value, field, minimum, maximum):
    if (type(value) is not int or isinstance(value, bool)
            or not minimum <= value <= maximum):
        raise ValueError("invalid " + field)
    return value


class SupervisorOptions149:
    """Validated supervisor policy. Defaults are conservative and loopback-only."""

    def __init__(self, *, max_restarts=DEFAULT_MAX_RESTARTS,
                 backoff_seconds=DEFAULT_BACKOFF_SECONDS,
                 max_backoff_seconds=DEFAULT_MAX_BACKOFF_SECONDS,
                 stable_seconds=DEFAULT_STABLE_SECONDS,
                 health_interval=DEFAULT_HEALTH_INTERVAL,
                 health_timeout=DEFAULT_HEALTH_TIMEOUT,
                 health_failure_threshold=DEFAULT_HEALTH_FAILURE_THRESHOLD,
                 startup_timeout=DEFAULT_STARTUP_TIMEOUT,
                 stop_timeout=DEFAULT_STOP_TIMEOUT,
                 log_max_bytes=DEFAULT_LOG_MAX_BYTES,
                 log_backups=DEFAULT_LOG_BACKUPS,
                 python_executable=None, child_script=None):
        self.max_restarts = _require_int(max_restarts, "max_restarts", 0, 20)
        self.backoff_seconds = _require_number(
            backoff_seconds, "backoff_seconds", 0.0, 300.0)
        self.max_backoff_seconds = _require_number(
            max_backoff_seconds, "max_backoff_seconds", 0.0, 3600.0)
        if self.max_backoff_seconds < self.backoff_seconds:
            raise ValueError("max_backoff_seconds must be >= backoff_seconds")
        self.stable_seconds = _require_number(
            stable_seconds, "stable_seconds", 0.0, 86400.0)
        self.health_interval = _require_number(
            health_interval, "health_interval", 0.05, 3600.0)
        self.health_timeout = _require_number(
            health_timeout, "health_timeout", 0.05, 120.0)
        self.health_failure_threshold = _require_int(
            health_failure_threshold, "health_failure_threshold", 1, 20)
        self.startup_timeout = _require_number(
            startup_timeout, "startup_timeout", 0.5, 300.0)
        self.stop_timeout = _require_number(
            stop_timeout, "stop_timeout", 0.5, 120.0)
        self.log_max_bytes = _require_int(
            log_max_bytes, "log_max_bytes", 256, 100 * 1024 * 1024)
        self.log_backups = _require_int(log_backups, "log_backups", 1, 20)
        self.python_executable = str(python_executable or sys.executable)
        self.child_script = Path(
            child_script or Path(__file__).resolve().with_name("fishhub138.py"))
        if not self.python_executable or not self.child_script.is_file():
            raise ValueError("invalid supervisor child runtime")

    def summary(self):
        return {
            "version": SUPERVISOR_VERSION,
            "maxRestarts": self.max_restarts,
            "backoffSeconds": self.backoff_seconds,
            "maxBackoffSeconds": self.max_backoff_seconds,
            "stableSeconds": self.stable_seconds,
            "healthInterval": self.health_interval,
            "healthTimeout": self.health_timeout,
            "healthFailureThreshold": self.health_failure_threshold,
            "startupTimeout": self.startup_timeout,
            "stopTimeout": self.stop_timeout,
            "logMaxBytes": self.log_max_bytes,
            "logBackups": self.log_backups,
        }


class SupervisorLog149:
    """Append-only JSON-lines log with size-bounded rotation and strict fields."""

    def __init__(self, data_dir, *, max_bytes, backups):
        self.directory = Path(data_dir) / SUPERVISOR_LOG_DIR
        self.path = self.directory / SUPERVISOR_LOG_NAME
        self.max_bytes = max_bytes
        self.backups = backups
        self._lock = threading.Lock()

    def _safe_value(self, key, value):
        if key in _LOG_STR_FIELDS:
            if type(value) is not str or not _SAFE_TOKEN.match(value):
                raise ValueError("unsafe log field")
            return value
        if key not in _LOG_FIELDS:
            raise ValueError("unknown log field")
        if value is None:
            return None
        if type(value) is bool:
            return value
        if type(value) is int:
            return value
        if type(value) is float and value == value and abs(value) != float("inf"):
            return round(value, 3)
        raise ValueError("unsafe log field")

    def _rotate_if_needed(self, incoming):
        if not self.path.exists():
            return
        try:
            size = self.path.stat().st_size
        except OSError:
            return
        if size == 0 or size + incoming <= self.max_bytes:
            return
        for index in range(self.backups, 0, -1):
            source = (self.path if index == 1 else self.path.with_name(
                self.path.name + ".%d" % (index - 1)))
            target = self.path.with_name(self.path.name + ".%d" % index)
            if source.exists():
                for attempt in range(10):
                    try:
                        os.replace(source, target)
                        break
                    except PermissionError:
                        if attempt == 9:
                            raise
                        time.sleep(0.02)

    def append(self, event, **fields):
        if type(event) is not str or not _SAFE_TOKEN.match(event):
            raise ValueError("unsafe log event")
        record = {
            "ts": utc_iso149(),
            "component": SUPERVISOR_VERSION,
            "event": event,
        }
        for key in fields:
            record[key] = self._safe_value(key, fields[key])
        line = json.dumps(record, ensure_ascii=True, sort_keys=True) + "\n"
        raw = line.encode("ascii")
        with self._lock:
            self.directory.mkdir(parents=True, exist_ok=True)
            self._rotate_if_needed(len(raw))
            with open(self.path, "a", encoding="ascii", newline="\n") as handle:
                handle.write(line)
                handle.flush()


def health_check149(port, timeout):
    """Loopback-only readiness probe for the host's ``GET /health``."""
    if type(port) is not int or not 1 <= port <= 65535:
        return False, "invalid_port"
    connection = None
    try:
        connection = http.client.HTTPConnection("127.0.0.1", port,
                                                timeout=timeout)
        connection.request("GET", "/health", headers={
            "Host": "127.0.0.1:%d" % port,
            "Accept": "application/json",
            "Connection": "close",
        })
        response = connection.getresponse()
        raw = response.read(4096)
        if response.status != 200:
            return False, "health_status"
        try:
            data = json.loads(raw.decode("utf-8"))
        except Exception:
            return False, "health_invalid_json"
        if (type(data) is not dict or data.get("ok") is not True
                or data.get("running") is not True):
            return False, "health_unhealthy"
        return True, "ok"
    except TimeoutError:
        return False, "health_timeout"
    except OSError:
        return False, "health_unreachable"
    except Exception:
        return False, "health_error"
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass


class Supervisor149:
    """Supervise one standalone host child in the foreground."""

    def __init__(self, data_dir, options=None, *, emit=None, spawn=None,
                 health_probe=None, clock=None, log=None):
        if options is None:
            options = SupervisorOptions149()
        if not isinstance(options, SupervisorOptions149):
            raise ValueError("options must be SupervisorOptions149")
        self.data_dir = Path(data_dir)
        self.options = options
        self._emit_cb = emit
        self._spawn_cb = spawn
        self._probe = health_probe or health_check149
        self._clock = clock or time.monotonic
        self._log = log
        self._stop_event = threading.Event()
        self._stop_reason = None
        self._lock = None

    def request_stop(self, reason="signal"):
        if type(reason) is not str or not _SAFE_TOKEN.match(reason):
            reason = "signal"
        if self._stop_reason is None:
            self._stop_reason = reason
        self._stop_event.set()

    def _emit(self, payload):
        if self._emit_cb is not None:
            try:
                self._emit_cb(payload)
            except Exception:
                pass

    def _log_event(self, event, **fields):
        if self._log is not None:
            self._log.append(event, **fields)

    def _state_payload(self, *, state, phase, reason, child_pid=None,
                       child_runs=0, total_restarts=0, consecutive_failures=0,
                       last_exit_code=None, port=None, started_at=None,
                       stopped_at=None, last_failure_reason=None):
        return {
            "apiVersion": 1,
            "supervisorVersion": SUPERVISOR_VERSION,
            "state": state,
            "phase": phase,
            "pid": os.getpid(),
            "childPid": child_pid,
            "childRuns": child_runs,
            "totalRestarts": total_restarts,
            "consecutiveFailures": consecutive_failures,
            "maxRestarts": self.options.max_restarts,
            "lastExitCode": last_exit_code,
            "port": port,
            "startedAt": started_at,
            "updatedAt": utc_iso149(),
            "stoppedAt": stopped_at,
            "reason": reason,
            "lastFailureReason": last_failure_reason,
            "options": self.options.summary(),
        }

    def _write_state(self, payload):
        _atomic_json_retry149(self.data_dir / SUPERVISOR_STATE_NAME, payload)

    def _default_spawn(self, directory, port_override):
        command = [
            self.options.python_executable, "-X", "utf8", "-B",
            str(self.options.child_script), "start",
            "--data-dir", str(directory), "--no-stdin-control",
        ]
        if port_override is not None:
            command.extend(["--port", str(int(port_override))])
        env = os.environ.copy()
        env["PYTHONUTF8"] = "1"
        env["PYTHONIOENCODING"] = "utf-8"
        return subprocess.Popen(
            command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, cwd=str(self.options.child_script.parent),
            env=env, close_fds=True)

    def _spawn_child(self, directory, port_override):
        if self._spawn_cb is not None:
            return self._spawn_cb(directory, port_override)
        return self._default_spawn(directory, port_override)

    def _wait_ready(self, proc, timeout):
        deadline = self._clock() + timeout
        while True:
            if self._stop_event.is_set():
                return None, "stop_requested"
            if proc.poll() is not None:
                return None, "child_exited"
            run = read_run(self.data_dir) or {}
            port = run.get("port")
            if (run.get("state") == "running"
                    and run.get("pid") == getattr(proc, "pid", None)
                    and type(run.get("runId")) is str
                    and type(port) is int and 1 <= port <= 65535):
                ok, _why = self._probe(port, self.options.health_timeout)
                if ok:
                    return run, "ready"
            if self._clock() >= deadline:
                return None, "startup_timeout"
            self._stop_event.wait(0.05)

    def _write_stop_request(self, run_id):
        if type(run_id) is not str or not run_id:
            return False
        try:
            _atomic_json_retry149(stop_path(self.data_dir), {
                "runId": run_id,
                "requestedAt": utc_iso149(),
                "requestedBy": "supervisor149",
            })
            return True
        except OSError:
            return False

    def _stop_child(self, proc, run_id, timeout):
        """Ask the child to stop through the existing stop.request, then wait."""
        if proc is None:
            return None
        if proc.poll() is not None:
            return proc.poll()
        if run_id is not None:
            self._write_stop_request(run_id)
        try:
            return proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            pass
        self._log_event("child_terminate", childPid=getattr(proc, "pid", None))
        try:
            proc.terminate()
        except Exception:
            pass
        try:
            return proc.wait(timeout=min(5.0, max(0.5, timeout)))
        except subprocess.TimeoutExpired:
            pass
        self._log_event("child_kill", childPid=getattr(proc, "pid", None))
        try:
            proc.kill()
        except Exception:
            pass
        try:
            return proc.wait(timeout=5.0)
        except Exception:
            return proc.poll()

    def run(self):
        directory = self.data_dir.expanduser().resolve()
        # Same WorkspaceLock mechanism as the host; separate file so the child
        # can keep holding the existing fishhub.lock exactly as before.
        lock = WorkspaceLock(directory / SUPERVISOR_LOCK_NAME).acquire()
        self._lock = lock
        try:
            _directory, _config = load_config(directory)
            self._log = SupervisorLog149(
                directory, max_bytes=self.options.log_max_bytes,
                backups=self.options.log_backups)
            started_at = utc_iso149()
            child_runs = 0
            total_restarts = 0
            consecutive_failures = 0
            last_exit_code = None
            last_port = None
            self._log_event(
                "supervisor_started", pid=os.getpid(),
                maxRestarts=self.options.max_restarts,
                backoffSeconds=self.options.backoff_seconds,
                maxBackoffSeconds=self.options.max_backoff_seconds,
                healthInterval=self.options.health_interval,
                logMaxBytes=self.options.log_max_bytes,
                logBackups=self.options.log_backups)
            self._emit({
                "event": "supervisor_started", "ok": True,
                "pid": os.getpid(), "dataDir": str(directory),
                "version": SUPERVISOR_VERSION,
            })
            self._write_state(self._state_payload(
                state="running", phase="starting", reason=None,
                child_runs=0, total_restarts=0, consecutive_failures=0,
                started_at=started_at))

            def finish(state, phase, reason, exit_code):
                stopped_at = utc_iso149()
                payload = self._state_payload(
                    state=state, phase=phase, reason=reason,
                    child_pid=None, child_runs=child_runs,
                    total_restarts=total_restarts,
                    consecutive_failures=consecutive_failures,
                    last_exit_code=last_exit_code, port=last_port,
                    started_at=started_at, stopped_at=stopped_at)
                payload["exitCode"] = exit_code
                self._write_state(payload)
                self._emit({
                    "event": "supervisor_stopped" if state == "stopped"
                    else "supervisor_failed",
                    "ok": state == "stopped", "state": state,
                    "reason": reason, "exitCode": exit_code,
                    "totalRestarts": total_restarts,
                    "consecutiveFailures": consecutive_failures,
                })
                return payload

            def fail(reason, exit_code=1):
                self._log_event("supervisor_failed", reason=reason,
                                exitCode=exit_code,
                                totalRestarts=total_restarts,
                                consecutiveFailures=consecutive_failures)
                finish("failed", "failed", reason, exit_code)
                return exit_code

            if _lock_is_held(directory):
                self._log_event("supervisor_failed", reason="workspace_busy",
                                exitCode=3)
                finish("failed", "failed", "workspace_busy", 3)
                raise WorkspaceBusy("workspace busy: " + str(
                    directory / "fishhub.lock"))

            while True:
                if self._stop_event.is_set():
                    reason = self._stop_reason or "stop_requested"
                    self._log_event("supervisor_stop", reason=reason)
                    finish("stopped", "stopped", reason, 0)
                    return 0

                if _lock_is_held(directory):
                    fail("workspace_busy", 3)
                    raise WorkspaceBusy("workspace busy: " + str(
                        directory / "fishhub.lock"))

                port_override = None
                try:
                    _, latest_config = load_config(directory)
                    if (latest_config["server"]["port"] == 0
                            and last_port is not None):
                        port_override = last_port
                except Exception:
                    port_override = None
                try:
                    proc = self._spawn_child(directory, port_override)
                except Exception:
                    proc = None
                child_runs += 1
                if proc is None:
                    self._log_event("child_spawn_failed",
                                    reason="spawn_failed",
                                    childRuns=child_runs)
                    ready_info = None
                    ready_reason = "spawn_failed"
                    exit_code = None
                else:
                    child_pid = getattr(proc, "pid", None)
                    self._log_event("child_spawned", childPid=child_pid,
                                    childRuns=child_runs,
                                    port=port_override)
                    self._write_state(self._state_payload(
                        state="running", phase="child_starting", reason=None,
                        child_pid=child_pid, child_runs=child_runs,
                        total_restarts=total_restarts,
                        consecutive_failures=consecutive_failures,
                        last_exit_code=last_exit_code, port=last_port,
                        started_at=started_at))
                    ready_info, ready_reason = self._wait_ready(
                        proc, self.options.startup_timeout)
                    exit_code = proc.poll()

                pending_failure_reason = None
                child_run_id = None
                port = None
                ready_at = None

                def current_run_id():
                    run = read_run(directory) or {}
                    if (run.get("state") == "running"
                            and proc is not None
                            and run.get("pid") == getattr(proc, "pid", None)
                            and type(run.get("runId")) is str):
                        return run.get("runId")
                    return None

                if ready_info is not None:
                    child_run_id = ready_info.get("runId")
                    port = ready_info.get("port")
                    last_port = port
                    ready_at = self._clock()
                    self._log_event(
                        "child_ready", childPid=getattr(proc, "pid", None),
                        port=port, runId=child_run_id)
                    self._write_state(self._state_payload(
                        state="running", phase="child_running", reason=None,
                        child_pid=getattr(proc, "pid", None),
                        child_runs=child_runs,
                        total_restarts=total_restarts,
                        consecutive_failures=consecutive_failures,
                        last_exit_code=last_exit_code, port=port,
                        started_at=started_at))
                    self._emit({
                        "event": "child_started", "ok": True,
                        "pid": getattr(proc, "pid", None), "port": port,
                        "baseUrl": "http://127.0.0.1:%d" % port,
                        "runId": child_run_id,
                        "childRuns": child_runs,
                        "totalRestarts": total_restarts,
                    })
                elif self._stop_event.is_set():
                    pass
                elif proc is not None and ready_reason == "startup_timeout":
                    self._log_event(
                        "startup_timeout",
                        childPid=getattr(proc, "pid", None))
                    exit_code = self._stop_child(
                        proc, current_run_id(), self.options.stop_timeout)
                    pending_failure_reason = "startup_timeout"
                elif proc is not None and ready_reason == "child_exited":
                    pending_failure_reason = "child_exit"
                elif proc is None:
                    pending_failure_reason = "spawn_failed"

                # Running loop (only when the child became ready).
                health_failures = 0
                health_down = False
                next_health = (self._clock() + self.options.health_interval
                               if ready_info is not None else None)
                while (ready_info is not None and proc is not None
                       and not self._stop_event.is_set()):
                    exit_code = proc.poll()
                    if exit_code is not None:
                        break
                    now = self._clock()
                    if next_health is not None and now >= next_health:
                        ok, why = self._probe(port, self.options.health_timeout)
                        if ok:
                            if health_down:
                                self._log_event(
                                    "health_recovered",
                                    childPid=getattr(proc, "pid", None))
                            health_failures = 0
                            health_down = False
                        else:
                            health_failures += 1
                            if not health_down:
                                self._log_event(
                                    "health_check_failed",
                                    childPid=getattr(proc, "pid", None),
                                    failures=health_failures, reason=why)
                                health_down = True
                            if (health_failures
                                    >= self.options.health_failure_threshold):
                                pending_failure_reason = "health_check_failed"
                                self._log_event(
                                    "health_restart",
                                    childPid=getattr(proc, "pid", None),
                                    failures=health_failures)
                                self._write_state(self._state_payload(
                                    state="running",
                                    phase="child_stopping", reason=why,
                                    child_pid=getattr(proc, "pid", None),
                                    child_runs=child_runs,
                                    total_restarts=total_restarts,
                                    consecutive_failures=consecutive_failures,
                                    last_exit_code=last_exit_code, port=port,
                                    started_at=started_at))
                                exit_code = self._stop_child(
                                    proc, child_run_id,
                                    self.options.stop_timeout)
                                break
                        next_health = self._clock() + self.options.health_interval
                    wait_for = 0.05
                    if next_health is not None:
                        wait_for = max(0.01, min(0.05, next_health - self._clock()))
                    self._stop_event.wait(wait_for)

                if self._stop_event.is_set():
                    reason = self._stop_reason or "stop_requested"
                    if child_run_id is None and proc is not None:
                        child_run_id = current_run_id()
                    self._log_event("stop_requested", reason=reason,
                                    childPid=getattr(proc, "pid", None)
                                    if proc is not None else None)
                    if proc is not None and proc.poll() is None:
                        exit_code = self._stop_child(
                            proc, child_run_id, self.options.stop_timeout)
                    elif proc is not None:
                        exit_code = proc.poll()
                    last_exit_code = exit_code
                    self._log_event(
                        "child_exit",
                        childPid=getattr(proc, "pid", None)
                        if proc is not None else None,
                        exitCode=exit_code, expected=1)
                    finish("stopped", "stopped", reason, 0)
                    return 0

                if proc is None:
                    child_pid = None
                else:
                    child_pid = getattr(proc, "pid", None)
                if exit_code is None and proc is not None:
                    exit_code = proc.poll()
                last_exit_code = exit_code

                was_healthy = (
                    ready_at is not None
                    and (self._clock() - ready_at)
                    >= self.options.stable_seconds)
                if was_healthy:
                    consecutive_failures = 0

                if (pending_failure_reason is None and exit_code == 0):
                    self._log_event(
                        "child_exit", childPid=child_pid, exitCode=0,
                        expected=1)
                    reason = "child_exited_zero"
                    self._log_event("supervisor_stop", reason=reason)
                    finish("stopped", "stopped", reason, 0)
                    return 0

                failure_reason = pending_failure_reason or "child_exit"
                consecutive_failures += 1
                self._log_event(
                    "child_exit", childPid=child_pid,
                    exitCode=exit_code if exit_code is not None else -1,
                    expected=0, reason=failure_reason)
                if consecutive_failures > self.options.max_restarts:
                    self._log_event(
                        "restart_limit_reached",
                        consecutiveFailures=consecutive_failures,
                        maxRestarts=self.options.max_restarts,
                        reason=failure_reason)
                    self._write_state(self._state_payload(
                        state="failed", phase="failed",
                        reason="max_restarts_exceeded",
                        child_pid=None, child_runs=child_runs,
                        total_restarts=total_restarts,
                        consecutive_failures=consecutive_failures,
                        last_exit_code=last_exit_code, port=last_port,
                        started_at=started_at, stopped_at=utc_iso149(),
                        last_failure_reason=failure_reason))
                    self._emit({
                        "event": "supervisor_failed", "ok": False,
                        "state": "failed",
                        "reason": "max_restarts_exceeded",
                        "lastFailureReason": failure_reason,
                        "exitCode": 1,
                        "totalRestarts": total_restarts,
                        "consecutiveFailures": consecutive_failures,
                    })
                    self._log_event(
                        "supervisor_failed",
                        reason="max_restarts_exceeded",
                        exitCode=1, totalRestarts=total_restarts,
                        consecutiveFailures=consecutive_failures)
                    return 1

                delay = min(
                    self.options.backoff_seconds
                    * (2 ** (consecutive_failures - 1)),
                    self.options.max_backoff_seconds)
                total_restarts += 1
                self._log_event(
                    "restart_scheduled", attempt=consecutive_failures,
                    delaySeconds=delay,
                    consecutiveFailures=consecutive_failures,
                    totalRestarts=total_restarts,
                    childPid=child_pid,
                    exitCode=exit_code if exit_code is not None else -1)
                self._emit({
                    "event": "restart_scheduled",
                    "attempt": consecutive_failures,
                    "delaySeconds": round(delay, 3),
                    "totalRestarts": total_restarts,
                })
                self._write_state(self._state_payload(
                    state="running", phase="restart_backoff",
                    reason=failure_reason,
                    child_pid=None, child_runs=child_runs,
                    total_restarts=total_restarts,
                    consecutive_failures=consecutive_failures,
                    last_exit_code=last_exit_code, port=last_port,
                    started_at=started_at))
                if self._stop_event.wait(delay):
                    reason = self._stop_reason or "stop_requested"
                    self._log_event("supervisor_stop", reason=reason)
                    finish("stopped", "stopped", reason, 0)
                    return 0
                self._log_event(
                    "child_restarting", attempt=consecutive_failures,
                    totalRestarts=total_restarts)
        finally:
            try:
                lock.release()
            except Exception:
                pass
            self._lock = None


def run_cli149(args):
    """CLI adapter for ``fishhub138.py supervise``."""
    option_names = (
        "max_restarts", "backoff_seconds", "max_backoff_seconds",
        "stable_seconds", "health_interval", "health_timeout",
        "health_failure_threshold", "startup_timeout", "stop_timeout",
        "log_max_bytes", "log_backups",
    )
    kwargs = {}
    for name in option_names:
        value = getattr(args, name, None)
        if value is not None:
            kwargs[name] = value
    options = SupervisorOptions149(**kwargs)

    def emit(payload):
        try:
            print(json.dumps(payload, ensure_ascii=False, sort_keys=True),
                  flush=True)
        except Exception:
            pass

    supervisor = Supervisor149(args.data_dir, options, emit=emit)
    previous = {}

    def handle_signal(signum, frame):
        name = getattr(signal.Signals(signum), "name", "signal")
        supervisor.request_stop("signal_" + name)

    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, name, None)
        if sig is None:
            continue
        try:
            previous[sig] = signal.signal(sig, handle_signal)
        except Exception:
            pass
    try:
        return supervisor.run()
    finally:
        for sig, old in previous.items():
            try:
                signal.signal(sig, old)
            except Exception:
                pass
