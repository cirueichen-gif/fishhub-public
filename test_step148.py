"""Step 148: advanced schedules (interval, limit_reset, precheck, update/delete)
and opt-in local fake-webhook notification push with retries, quiet hours and
restart dedup.

All data, models and webhook endpoints are local fakes; nothing external.
"""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from unittest import TestCase

from collab68 import CollabStore
from daemon_host75 import NotificationStore75
from fishhub_standalone138 import (
    WorkDispatch139,
    build_registry,
    check_data_dir,
    initialize_data_dir,
    load_config,
    state_paths,
    validate_config,
)
from host_assembly135 import assemble_thread_host135
from host_auth72 import HostLogins
from live_model74 import LocalAgyLoopbackServer
from notify_push148 import (
    LocalFakeWebhook148,
    NotifyPush148,
    PushConfigError148,
    QuietHours148,
    build_notify_push148,
    normalize_push_config148,
)
from schedule_ext148 import ScheduleService148
from team_gov67 import TeamGovStore
from workflow_host71 import WorkflowHost

ROOT = Path(__file__).resolve().parent
WS = "home"
OWNER = "cmeow"
PRIMARY = "miki-local"
SECOND = "worker-2"
SECOND_NAME = "第二小幫手"
PASSPHRASE = "correct-horse-battery-pass"


class FakeClock:
    def __init__(self, value):
        self.value = value

    def __call__(self):
        return self.value

    def set(self, value):
        self.value = value

    def advance(self, **kw):
        self.value = self.value + timedelta(**kw)


class _WebhookHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def handle_error(self, request, client_address):
        return


class FakeWebhookServer148:
    def __init__(self, statuses=None):
        self.statuses = list(statuses or [])
        self.requests = []
        self.lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            server_version = "FakeWebhook148/1"

            def log_message(self, format, *args):
                return

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                with outer.lock:
                    status = outer.statuses.pop(0) if outer.statuses else 200
                    outer.requests.append({
                        "path": self.path,
                        "headers": dict(self.headers.items()),
                        "raw": raw,
                        "json": json.loads(raw.decode("utf-8")),
                    })
                body = b"ok"
                self.send_response(status)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(body)
                self.close_connection = True

        self.httpd = _WebhookHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.httpd.server_address[1]
        self.url = "http://127.0.0.1:%d/hook" % self.port
        self.thread = threading.Thread(
            target=self.httpd.serve_forever, daemon=True,
            name="FakeWebhook148")
        self.started = False

    def start(self):
        if not self.started:
            self.thread.start()
            self.started = True
        return self

    def close(self):
        if self.started:
            self.httpd.shutdown()
            self.httpd.server_close()
            self.thread.join(timeout=5)

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False


class Step148Tests(TestCase):
    def setUp(self):
        self.model_calls = []

    def _runner(self):
        calls = self.model_calls

        def runner(model_str, messages):
            last = messages[-1]["content"]
            calls.append({"last": last})
            if "原始時段任務" in last:
                return {"reply": "原始時段已完成。", "model": "fake-primary",
                        "usage": {"prompt_tokens": 3, "completion_tokens": 1}}
            if "改時段任務" in last:
                return {"reply": "改時段已完成。", "model": "fake-primary",
                        "usage": {"prompt_tokens": 4, "completion_tokens": 2}}
            if "前置檢查任務" in last:
                return {"reply": "前置檢查已執行。", "model": "fake-primary",
                        "usage": {"prompt_tokens": 5, "completion_tokens": 2}}
            if "限額重置任務" in last:
                return {"reply": "限額重置已完成。", "model": "fake-primary",
                        "usage": {"prompt_tokens": 6, "completion_tokens": 2}}
            if "私密行程：看醫生" in last:
                return {"reply": "私密回覆：在醫院。", "model": "fake-primary",
                        "usage": {"prompt_tokens": 7, "completion_tokens": 3}}
            return {"reply": "主要初始回覆。", "model": "fake-primary",
                    "usage": {"prompt_tokens": 5, "completion_tokens": 1}}
        return runner

    def _build(self, data_dir, clock, quota_snapshot_provider=None):
        directory, config = load_config(data_dir)
        paths = state_paths(directory)
        ws = config["workspace"]
        bot_ids = [e["id"] for e in config["bots"]]
        logins = HostLogins({ws: paths["team"]})
        registry, policy = build_registry(config)
        runtime = assemble_thread_host135(
            workspace=ws, owner_id=config["owner"]["id"],
            owner_name=config["owner"]["name"],
            bot_id=None if len(bot_ids) > 1 else config["bot"]["id"],
            bot_ids=bot_ids if len(bot_ids) > 1 else None,
            logins=logins, registry=registry, allow_remote=False,
            allowed_remote_destinations=[],
            rooms_path=paths["rooms"], agent_path=paths["agent"],
            events_path=paths["events"],
            notifications_path=paths["notifications"],
            usage_path=paths["usage"], journal_path=paths["journal"],
            allow_writes=True, owner_reads=True, mount_owner_approval=True,
            host_options={"port": 0, "poll_interval": 0.05})
        allowed = frozenset(bot_ids)

        def auth(context):
            if type(context) is not str or context not in allowed:
                raise PermissionError("workflow access denied")
            return (ws, context)

        workflow_host = WorkflowHost({ws: paths["team"]}, auth)
        team = TeamGovStore(paths["team"])
        collab = CollabStore(paths["collab"])
        dispatch = WorkDispatch139(
            workspace=ws, owner_id=config["owner"]["id"],
            target_bots={e["id"]: e["name"] for e in config["bots"]},
            team_store=team, collab_store=collab,
            workflow_host=workflow_host, store=runtime.store,
            worker=runtime.worker, gate=runtime.runner.store,
            dispatch_path=paths["dispatch"], log=runtime.log)
        runtime.attach_dispatch(dispatch)
        push_service = build_notify_push148(
            paths["notifications"], config.get("push"), clock=clock)
        schedules = ScheduleService148(
            workspace=ws, owner_id=config["owner"]["id"], bot_ids=bot_ids,
            dispatch=dispatch, trigger_path=paths["triggers"],
            notifications_path=paths["notifications"], clock=clock,
            quota_snapshot_provider=quota_snapshot_provider,
            push=push_service)
        runtime.attach_schedule(schedules)
        runtime.start()
        dispatch.start()
        self.addCleanup(schedules.stop)
        self.addCleanup(dispatch.stop)
        self.addCleanup(runtime.stop)
        return {
            "root": directory.parent, "directory": directory, "config": config,
            "paths": paths, "runtime": runtime, "dispatch": dispatch,
            "schedules": schedules, "logins": logins, "push": push_service,
        }

    def _make_env(self, srv, clock, data_dir=None, quota_snapshot_provider=None,
                  push=None):
        if data_dir is not None:
            return self._build(data_dir, clock, quota_snapshot_provider)
        root = Path(tempfile.mkdtemp(prefix="step148_"))
        models = root / "models.json"
        models.write_text(json.dumps([{
            "id": "main", "baseUrl": srv.base_url, "model": "fake-model-high",
            "priority": 1, "tier": "standard", "keyRef": "",
        }], ensure_ascii=False), encoding="utf-8")
        data_dir = root / "data"
        initialize_data_dir(
            data_dir=data_dir, workspace=WS, owner_id=OWNER,
            owner_name="吸貓", bot_id=PRIMARY, bot_name="本地未晞",
            extra_bots=[{"id": SECOND, "name": SECOND_NAME}],
            models_path=models, passphrase=PASSPHRASE, port=0, push=push)
        return self._build(data_dir, clock, quota_snapshot_provider)

    def _call(self, runtime, method, path, token=None, body=None, timeout=8):
        headers = {}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        raw = None
        if body is not None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(raw))
        with closing(http.client.HTTPConnection(
                "127.0.0.1", runtime.host.port, timeout=timeout)) as conn:
            conn.request(method, path, raw, headers)
            with conn.getresponse() as resp:
                payload = resp.read()
                return resp.status, (json.loads(payload.decode("utf-8"))
                                     if payload else None)

    def _login(self, runtime):
        status, out = self._call(
            runtime, "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": PASSPHRASE})
        self.assertEqual(status, 200, out)
        return out["token"]

    def _messages(self, runtime, token, tid):
        status, page = self._call(
            runtime, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=200" % tid, token)
        self.assertEqual(status, 200, page)
        return page["messages"]

    def _open_primary(self, runtime, owner):
        status, opened = self._call(
            runtime, "POST", "/api/v1/threads", owner,
            {"botId": PRIMARY, "title": "排程指定串", "message": "初始訊息"})
        self.assertEqual(status, 200, opened)
        tid = opened["threadId"]
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            messages = self._messages(runtime, owner, tid)
            if len(messages) >= 2:
                return tid, messages
            time.sleep(0.03)
        self.fail("primary thread did not receive first reply")

    def _dispatches(self, runtime, token):
        status, out = self._call(
            runtime, "GET", "/api/v1/dispatches?status=all", token)
        self.assertEqual(status, 200, out)
        return [d for d in out["dispatches"]
                if (d.get("dedupKey") or "").startswith("schedule141:")]

    def _wait_dispatch(self, runtime, token, did, statuses, timeout=10):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, out = self._call(
                runtime, "GET", "/api/v1/dispatches/%s" % did, token)
            if status == 200:
                last = out
                if out["status"] in statuses:
                    return out
            time.sleep(0.04)
        self.fail("dispatch did not reach %r: %r" % (statuses, last))

    def _notifications(self, runtime, token, query=""):
        status, out = self._call(
            runtime, "GET", "/api/v1/notifications" + query, token)
        self.assertEqual(status, 200, out)
        return out["notifications"]

    def _usage_count(self, runtime, token, tid):
        status, out = self._call(
            runtime, "GET", "/api/v1/threads/%s/usage" % tid, token)
        self.assertEqual(status, 200, out)
        return len(out["usage"]["calls"])

    def _next(self, view):
        return datetime.fromisoformat(view["nextRunAt"]).astimezone(
            timezone.utc)

    def test_interval_update_pause_resume_delete_run_and_catchup_once(self):
        clock = FakeClock(datetime(2026, 12, 18, 0, 0, tzinfo=timezone.utc))
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv, clock)
            runtime = env["runtime"]
            owner = self._login(runtime)
            tid, messages = self._open_primary(runtime, owner)
            self.assertEqual(len(messages), 2)
            self.assertEqual(len(self.model_calls), 1)

            status, created = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                {"botId": SECOND, "threadId": tid, "name": "每五分鐘",
                 "message": "原始時段任務",
                 "schedule": {"type": "interval", "every_minutes": 5}})
            self.assertEqual(status, 200, created)
            sid = created["scheduleId"]
            self.assertEqual(created["when"], "schedule")
            self.assertEqual(created["schedule"]["type"], "interval")
            self.assertTrue(created["enabled"])
            self.assertEqual(self._next(created),
                             datetime(2026, 12, 18, 0, 5,
                                      tzinfo=timezone.utc))

            # Strict validation for interval fields and legacy rejection.
            base = {"botId": SECOND, "threadId": tid, "name": "x",
                    "message": "x"}
            bad_schedules = [
                {"type": "interval"},
                {"type": "interval", "every_minutes": 0},
                {"type": "interval", "every_minutes": "5"},
                {"type": "interval", "every_minutes": True},
                {"type": "interval", "every_minutes": 1.5},
                {"type": "interval", "every_minutes": 525601},
                {"type": "interval", "every_minutes": 5, "extra": 1},
                {"type": "daily", "time": "09:00", "timeZone": "Asia/Taipei"},
                {"type": "weekly", "time": "09:00",
                 "timeZone": "Asia/Taipei", "weekdays": ["monday"]},
                {"type": "limit_reset"},
                {"type": "limit_reset", "engine": ""},
                {"type": "limit_reset", "engine": "codex", "repeat": "bad"},
            ]
            for sched in bad_schedules:
                status, out = self._call(
                    runtime, "POST", "/api/v1/schedules", owner,
                    dict(base, schedule=sched))
                self.assertEqual(status, 400, (sched, out))
            status, listed = self._call(
                runtime, "GET", "/api/v1/schedules", owner)
            self.assertEqual((status, listed["count"]), (200, 1))

            clock.set(datetime(2026, 12, 18, 0, 4, 59, tzinfo=timezone.utc))
            self.assertEqual(env["schedules"].tick(), [])
            clock.set(datetime(2026, 12, 18, 0, 5, 0, tzinfo=timezone.utc))
            runs = env["schedules"].tick()
            self.assertEqual(len(runs), 1)
            items = self._dispatches(runtime, owner)
            self.assertEqual(len(items), 1)
            done = self._wait_dispatch(
                runtime, owner, items[0]["dispatchId"], ("completed",))
            self.assertEqual(done["reply"], "原始時段已完成。")
            self.assertEqual(len(self.model_calls), 2)
            env["schedules"].tick()
            self.assertEqual(len(self._notifications(runtime, owner)), 2)

            # Downtime from 00:05 to 00:22: one catch-up only, next at 00:25.
            env["dispatch"].stop()
            runtime.stop()
            clock.set(datetime(2026, 12, 18, 0, 22, tzinfo=timezone.utc))
            env2 = self._make_env(srv, clock, data_dir=env["directory"])
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            runs = env2["schedules"].tick()
            self.assertEqual(len(runs), 1)
            items = self._dispatches(runtime2, owner2)
            self.assertEqual(len(items), 2)
            self._wait_dispatch(
                runtime2, owner2, items[1]["dispatchId"], ("completed",))
            status, after = self._call(
                runtime2, "GET", "/api/v1/schedules/%s" % sid, owner2)
            self.assertEqual(status, 200, after)
            self.assertEqual(self._next(after),
                             datetime(2026, 12, 18, 0, 25,
                                      tzinfo=timezone.utc))
            self.assertEqual(env2["schedules"].tick(), [])
            self.assertEqual(len(self._dispatches(runtime2, owner2)), 2)

            # Owner-only update/delete/run permission isolation.
            bot_token = env2["logins"].issue(WS, SECOND)
            env2["logins"].register_person(WS, "guest-1", "訪客", is_owner=False)
            guest = env2["logins"].issue_person(WS, "guest-1")
            for token in (None, bot_token, guest):
                status, _ = self._call(
                    runtime2, "POST", "/api/v1/schedules/%s/update" % sid,
                    token, {"name": "不應成功"})
                self.assertEqual(status, 401 if token is None else 403)
                status, _ = self._call(
                    runtime2, "POST", "/api/v1/schedules/%s/delete" % sid,
                    token, {})
                self.assertEqual(status, 401 if token is None else 403)
                status, _ = self._call(
                    runtime2, "POST", "/api/v1/schedules/%s/run" % sid,
                    token, {})
                self.assertEqual(status, 401 if token is None else 403)

            # Strict update validation.
            for bad in (
                    {"ownerId": OWNER},
                    {"name": "x", "message": "a", "instructions": "b"},
                    {"name": ""},
                    {"schedule": {"type": "interval", "every_minutes": 0}},
                    {"schedule": {"type": "cron", "expression": "0 9 * * *",
                                  "timeZone": "UTC+8"}},
                    {"schedule": {"type": "once",
                                  "at": "2026-12-18T00:00:00Z"}},
                    {"script": "always_send", "scriptArgs": {"name": "x"}},
                    {"script": "os.system('echo hi')"},
                    {"script": "flag_file_nonempty",
                     "scriptArgs": {"name": "../escape"}},
                    {"scriptArgs": {"name": "go.flag"}},
                    {}):
                status, out = self._call(
                    runtime2, "POST", "/api/v1/schedules/%s/update" % sid,
                    owner2, bad)
                self.assertEqual(status, 400, (bad, out))

            # Update interval to 10 minutes + name/message.
            status, updated = self._call(
                runtime2, "POST", "/api/v1/schedules/%s/update" % sid,
                owner2, {"name": "改名十分鐘", "message": "改時段任務",
                         "schedule": {"type": "interval",
                                      "every_minutes": 10}})
            self.assertEqual(status, 200, updated)
            self.assertEqual(updated["name"], "改名十分鐘")
            self.assertEqual(updated["message"], "改時段任務")
            self.assertEqual(updated["schedule"]["every_minutes"], 10)
            self.assertEqual(self._next(updated),
                             datetime(2026, 12, 18, 0, 30,
                                      tzinfo=timezone.utc))
            clock.set(datetime(2026, 12, 18, 0, 25, tzinfo=timezone.utc))
            self.assertEqual(env2["schedules"].tick(), [])
            clock.set(datetime(2026, 12, 18, 0, 30, tzinfo=timezone.utc))
            self.assertEqual(len(env2["schedules"].tick()), 1)
            items = self._dispatches(runtime2, owner2)
            self.assertEqual(len(items), 3)
            done = self._wait_dispatch(
                runtime2, owner2, items[2]["dispatchId"], ("completed",))
            self.assertEqual(done["reply"], "改時段已完成。")
            self.assertEqual(len(self.model_calls), 4)
            env2["schedules"].tick()
            # Manual run-now works while paused and is owner-only; body must be {}.
            status, paused = self._call(
                runtime2, "POST", "/api/v1/schedules/%s/pause" % sid,
                owner2, {})
            self.assertEqual(status, 200, paused)
            self.assertFalse(paused["enabled"])
            status, bad_run = self._call(
                runtime2, "POST", "/api/v1/schedules/%s/run" % sid,
                owner2, {"extra": 1})
            self.assertEqual(status, 400, bad_run)
            status, manual = self._call(
                runtime2, "POST", "/api/v1/schedules/%s/run" % sid,
                owner2, {})
            self.assertEqual(status, 200, manual)
            self.assertTrue(manual["ran"])
            self.assertEqual(manual["run"]["status"], "completed")
            self.assertEqual(len(self._dispatches(runtime2, owner2)), 4)
            # Paused interval does not fire on due time.
            clock.set(datetime(2026, 12, 18, 0, 40, tzinfo=timezone.utc))
            self.assertEqual(env2["schedules"].tick(), [])
            # Resume recomputes next slot (00:41 -> 00:50), then delete.
            clock.set(datetime(2026, 12, 18, 0, 41, tzinfo=timezone.utc))
            status, resumed = self._call(
                runtime2, "POST", "/api/v1/schedules/%s/resume" % sid,
                owner2, {})
            self.assertEqual(status, 200, resumed)
            self.assertTrue(resumed["enabled"])
            self.assertEqual(self._next(resumed),
                             datetime(2026, 12, 18, 0, 50,
                                      tzinfo=timezone.utc))
            status, deleted = self._call(
                runtime2, "POST", "/api/v1/schedules/%s/delete" % sid,
                owner2, {})
            self.assertEqual(status, 200, deleted)
            self.assertTrue(deleted["deleted"])
            self.assertEqual(deleted["scheduleId"], sid)
            status, gone = self._call(
                runtime2, "GET", "/api/v1/schedules/%s" % sid, owner2)
            self.assertEqual(status, 404)
            status, _ = self._call(
                runtime2, "POST", "/api/v1/schedules/%s/delete" % sid,
                owner2, {})
            self.assertEqual(status, 404)
            status, _ = self._call(
                runtime2, "POST", "/api/v1/schedules/%s/update" % sid,
                owner2, {"name": "x"})
            self.assertEqual(status, 404)
            clock.set(datetime(2026, 12, 18, 0, 50, tzinfo=timezone.utc))
            self.assertEqual(env2["schedules"].tick(), [])
            self.assertEqual(len(self._dispatches(runtime2, owner2)), 4)
            # Update also changes once/cron times; delete works for both.
            status, once = self._call(
                runtime2, "POST", "/api/v1/schedules", owner2,
                {"botId": SECOND, "threadId": tid, "name": "一次性改時",
                 "message": "原始時段任務",
                 "schedule": {"type": "once",
                              "at": "2026-12-18T02:00:00Z"}})
            self.assertEqual(status, 200, once)
            status, once2 = self._call(
                runtime2, "POST",
                "/api/v1/schedules/%s/update" % once["scheduleId"], owner2,
                {"schedule": {"type": "once",
                              "at": "2026-12-18T03:00:00Z"}})
            self.assertEqual(status, 200, once2)
            self.assertEqual(self._next(once2),
                             datetime(2026, 12, 18, 3, 0,
                                      tzinfo=timezone.utc))
            status, cron = self._call(
                runtime2, "POST", "/api/v1/schedules", owner2,
                {"botId": SECOND, "threadId": tid, "name": "cron 改時",
                 "message": "原始時段任務",
                 "schedule": {"type": "cron", "expression": "0 9 * * *",
                              "timeZone": "Asia/Taipei"}})
            self.assertEqual(status, 200, cron)
            status, cron2 = self._call(
                runtime2, "POST",
                "/api/v1/schedules/%s/update" % cron["scheduleId"], owner2,
                {"schedule": {"type": "cron", "expression": "0 10 * * *",
                              "timeZone": "Asia/Taipei"}})
            self.assertEqual(status, 200, cron2)
            self.assertEqual(self._next(cron2),
                             datetime(2026, 12, 18, 2, 0,
                                      tzinfo=timezone.utc))
            for item in (once2, cron2):
                status, _ = self._call(
                    runtime2, "POST",
                    "/api/v1/schedules/%s/delete" % item["scheduleId"],
                    owner2, {})
                self.assertEqual(status, 200)
            status, listed = self._call(
                runtime2, "GET", "/api/v1/schedules", owner2)
            self.assertEqual((status, listed["count"]), (200, 0))

    def test_limit_reset_builtin_precheck_noop_and_no_model_or_usage(self):
        clock = FakeClock(datetime(2026, 12, 18, 0, 0, tzinfo=timezone.utc))
        quota_state = {"snap": None}
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(
                srv, clock,
                quota_snapshot_provider=lambda now: quota_state["snap"])
            runtime = env["runtime"]
            owner = self._login(runtime)
            tid, _ = self._open_primary(runtime, owner)
            usage_before = self._usage_count(runtime, owner, tid)
            calls_before = len(self.model_calls)
            self.assertEqual(usage_before, 1)
            second_usage_before = len(runtime.usage_calls(member=SECOND))
            self.assertEqual(second_usage_before, 0)
            precheck_dir = env["directory"] / "state" / "precheck"

            # Create interval with built-in precheck.
            status, sched = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                {"botId": SECOND, "threadId": tid, "name": "前置檢查排程",
                 "message": "前置檢查任務",
                 "schedule": {"type": "interval", "every_minutes": 1},
                 "script": "flag_file_nonempty",
                 "scriptArgs": {"name": "go.flag"}})
            self.assertEqual(status, 200, sched)
            sid = sched["scheduleId"]
            self.assertEqual(sched["script"], "flag_file_nonempty")
            self.assertEqual(sched["scriptArgs"], {"name": "go.flag"})

            # Arbitrary or malformed scripts are rejected at create time.
            base = {"botId": SECOND, "threadId": tid, "name": "x",
                    "message": "x", "schedule": {"type": "interval",
                                                 "every_minutes": 1}}
            for extra in (
                    {"script": "os.system('echo pwned')"},
                    {"script": "__import__('subprocess')"},
                    {"script": 123},
                    {"script": "flag_file_nonempty",
                     "scriptArgs": {"name": "../escape"}},
                    {"script": "flag_file_nonempty",
                     "scriptArgs": {"name": "a/b"}},
                    {"script": "flag_file_nonempty", "scriptArgs": {}},
                    {"script": "flag_file_nonempty",
                     "scriptArgs": {"name": "go.flag", "extra": 1}},
                    {"script": "always_send", "scriptArgs": {"x": 1}},
                    {"scriptArgs": {"name": "go.flag"}}):
                status, out = self._call(
                    runtime, "POST", "/api/v1/schedules", owner,
                    dict(base, **extra))
                self.assertEqual(status, 400, (extra, out))

            # Missing file -> precheck returns no wakeup: no dispatch/model/usage.
            clock.set(datetime(2026, 12, 18, 0, 1, tzinfo=timezone.utc))
            runs = env["schedules"].tick()
            self.assertEqual(len(runs), 1)
            self.assertEqual(runs[0]["status"], "noop")
            self.assertEqual(self._dispatches(runtime, owner), [])
            self.assertEqual(len(self.model_calls), calls_before)
            self.assertEqual(self._usage_count(runtime, owner, tid), usage_before)
            self.assertEqual(self._notifications(runtime, owner), [])
            status, after = self._call(
                runtime, "GET", "/api/v1/schedules/%s" % sid, owner)
            self.assertEqual(status, 200)
            self.assertEqual(self._next(after),
                             datetime(2026, 12, 18, 0, 2,
                                      tzinfo=timezone.utc))

            # Empty flag still no wakeup.
            precheck_dir.mkdir(parents=True, exist_ok=True)
            (precheck_dir / "go.flag").write_text("  \n", encoding="utf-8")
            clock.set(datetime(2026, 12, 18, 0, 2, tzinfo=timezone.utc))
            runs = env["schedules"].tick()
            self.assertEqual(runs[0]["status"], "noop")
            self.assertEqual(self._dispatches(runtime, owner), [])
            self.assertEqual(len(self.model_calls), calls_before)
            self.assertEqual(self._usage_count(runtime, owner, tid), usage_before)

            # Non-empty flag allows dispatch/model/usage exactly once for this fire.
            (precheck_dir / "go.flag").write_text("go\n", encoding="utf-8")
            clock.set(datetime(2026, 12, 18, 0, 3, tzinfo=timezone.utc))
            runs = env["schedules"].tick()
            self.assertEqual(len(runs), 1)
            items = self._dispatches(runtime, owner)
            self.assertEqual(len(items), 1)
            done = self._wait_dispatch(
                runtime, owner, items[0]["dispatchId"], ("completed",))
            self.assertEqual(done["reply"], "前置檢查已執行。")
            self.assertEqual(len(self.model_calls), calls_before + 1)
            self.assertEqual(self._usage_count(runtime, owner, tid),
                             usage_before)
            self.assertEqual(len(runtime.usage_calls(member=SECOND)),
                             second_usage_before + 1)
            env["schedules"].tick()
            notes = self._notifications(runtime, owner)
            self.assertEqual(len(notes), 2)
            self.assertTrue(all(n["payload"]["triggerId"] == sid for n in notes))

            # Clear precheck via update (script: null) and confirm always fires.
            status, cleared = self._call(
                runtime, "POST", "/api/v1/schedules/%s/update" % sid,
                owner, {"script": None})
            self.assertEqual(status, 200, cleared)
            self.assertIsNone(cleared["script"])
            clock.set(datetime(2026, 12, 18, 0, 4, tzinfo=timezone.utc))
            self.assertEqual(len(env["schedules"].tick()), 1)
            items = self._dispatches(runtime, owner)
            self.assertEqual(len(items), 2)
            self._wait_dispatch(
                runtime, owner, items[1]["dispatchId"], ("completed",))
            self.assertEqual(len(self.model_calls), calls_before + 2)
            self.assertEqual(len(runtime.usage_calls(member=SECOND)),
                             second_usage_before + 2)

            # Pause the interval to isolate limit_reset tests.
            status, _ = self._call(
                runtime, "POST", "/api/v1/schedules/%s/pause" % sid,
                owner, {})
            self.assertEqual(status, 200)

            # Defense in depth: unknown script fails closed without executing.
            with self.assertRaises(ValueError):
                env["schedules"]._run_precheck148(
                    "os.system('echo nope')", {}, {"instructions": "x"})

            # Create limit_reset via schedule.type and via top-level when alias.
            status, once = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                {"botId": SECOND, "threadId": tid, "name": "限額重置一次",
                 "message": "限額重置任務",
                 "schedule": {"type": "limit_reset", "engine": "codex",
                              "account": "acc-1", "repeat": "once"}})
            self.assertEqual(status, 200, once)
            once_id = once["scheduleId"]
            self.assertEqual(once["when"], "limit_reset")
            self.assertEqual(once["schedule"]["type"], "limit_reset")
            self.assertEqual(once["schedule"]["engine"], "codex")
            self.assertEqual(once["schedule"]["repeat"], "once")
            self.assertIsNone(once["nextRunAt"])
            self.assertTrue(once["enabled"])
            status, every = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                {"botId": SECOND, "threadId": tid, "name": "限額重置每次",
                 "message": "限額重置任務", "when": "limit_reset",
                 "engine": "claude", "account": "acc-2",
                 "repeat": "every_reset"})
            self.assertEqual(status, 200, every)
            every_id = every["scheduleId"]
            self.assertEqual(every["when"], "limit_reset")
            self.assertEqual(every["schedule"]["repeat"], "every_reset")
            status, listed = self._call(
                runtime, "GET", "/api/v1/schedules", owner)
            self.assertEqual(status, 200)
            self.assertEqual(listed["count"], 3)
            # Limit_reset rejects schedule-kind updates and vice versa.
            status, _ = self._call(
                runtime, "POST", "/api/v1/schedules/%s/update" % once_id,
                owner, {"schedule": {"type": "interval",
                                     "every_minutes": 5}})
            self.assertEqual(status, 400)
            status, updated_once = self._call(
                runtime, "POST", "/api/v1/schedules/%s/update" % once_id,
                owner, {"schedule": {"type": "limit_reset",
                                     "engine": "codex",
                                     "account": "acc-1b",
                                     "repeat": "once"}})
            self.assertEqual(status, 200, updated_once)
            self.assertEqual(updated_once["schedule"]["account"], "acc-1b")
            status, back = self._call(
                runtime, "POST", "/api/v1/schedules/%s/update" % once_id,
                owner, {"schedule": {"type": "limit_reset",
                                     "engine": "codex",
                                     "account": "acc-1",
                                     "repeat": "once"}})
            self.assertEqual(status, 200, back)

            # Exhausted snapshot records cursor only; no run.
            clock.set(datetime(2026, 12, 18, 0, 5, tzinfo=timezone.utc))
            quota_state["snap"] = {"accounts": [{
                "status": "ok", "engine": "codex", "account": "acc-1",
                "checkedAt": "2026-12-18T00:05:00Z",
                "windows": [{"name": "5h", "usedPercent": 100,
                             "resetsAt": "2026-12-18T01:00:00Z"}],
            }, {
                "status": "ok", "engine": "claude", "account": "acc-2",
                "checkedAt": "2026-12-18T00:05:00Z",
                "windows": [{"name": "5h", "usedPercent": 100,
                             "resetsAt": "2026-12-18T01:00:00Z"}],
            }]}
            self.assertEqual(env["schedules"].tick(), [])
            self.assertEqual(env["schedules"].tick(), [])
            self.assertEqual(len(self._dispatches(runtime, owner)), 2)

            # Reset clears exhaustion -> both fire; once disables, every_reset stays.
            quota_state["snap"] = {"accounts": [{
                "status": "ok", "engine": "codex", "account": "acc-1",
                "checkedAt": "2026-12-18T00:06:00Z",
                "windows": [{"name": "5h", "usedPercent": 0,
                             "resetsAt": "2026-12-18T01:00:00Z"}],
            }, {
                "status": "ok", "engine": "claude", "account": "acc-2",
                "checkedAt": "2026-12-18T00:06:00Z",
                "windows": [{"name": "5h", "usedPercent": 0,
                             "resetsAt": "2026-12-18T01:00:00Z"}],
            }]}
            clock.set(datetime(2026, 12, 18, 0, 6, tzinfo=timezone.utc))
            runs = env["schedules"].tick()
            self.assertEqual(len(runs), 2)
            items = self._dispatches(runtime, owner)
            self.assertEqual(len(items), 4)
            for item in items[2:]:
                self._wait_dispatch(
                    runtime, owner, item["dispatchId"], ("completed",))
            self.assertEqual(len(self.model_calls), calls_before + 4)
            self.assertEqual(self._usage_count(runtime, owner, tid),
                             usage_before)
            self.assertEqual(len(runtime.usage_calls(member=SECOND)),
                             second_usage_before + 4)
            status, once_after = self._call(
                runtime, "GET", "/api/v1/schedules/%s" % once_id, owner)
            self.assertFalse(once_after["enabled"])
            status, every_after = self._call(
                runtime, "GET", "/api/v1/schedules/%s" % every_id, owner)
            self.assertTrue(every_after["enabled"])
            self.assertEqual(env["schedules"].tick(), [])
            self.assertEqual(len(self._dispatches(runtime, owner)), 4)

            # Second reset cycle fires every_reset again.
            quota_state["snap"]["accounts"][1]["windows"][0].update({
                "usedPercent": 100, "resetsAt": "2026-12-18T02:00:00Z"})
            clock.set(datetime(2026, 12, 18, 0, 7, tzinfo=timezone.utc))
            self.assertEqual(env["schedules"].tick(), [])
            quota_state["snap"]["accounts"][1]["windows"][0].update({
                "usedPercent": 0, "resetsAt": "2026-12-18T02:00:00Z"})
            clock.set(datetime(2026, 12, 18, 0, 8, tzinfo=timezone.utc))
            runs = env["schedules"].tick()
            self.assertEqual(len(runs), 1)
            items = self._dispatches(runtime, owner)
            self.assertEqual(len(items), 5)
            self._wait_dispatch(
                runtime, owner, items[4]["dispatchId"], ("completed",))
            self.assertEqual(len(runtime.usage_calls(member=SECOND)),
                             second_usage_before + 5)

    def test_push_local_webhook_retry_backoff_quiet_restart_and_sanitize(self):
        root = Path(tempfile.mkdtemp(prefix="step148_push_"))
        store_path = root / "notifications.db"
        clock = FakeClock(datetime(2026, 12, 18, 0, 0, tzinfo=timezone.utc))
        store = NotificationStore75(store_path, clock=clock)
        note = store.record(
            workspace=WS, bot_id=PRIMARY, dedup_id="schedule141:fire:t:1",
            source="schedule", kind="schedule_fired",
            title="排程：秘密名稱", body="私聊內文：不應外洩的內容",
            payload={"message": "私聊內文：不應外洩的內容",
                     "token": "[REDACTED]"})

        with FakeWebhookServer148([500, 500, 200]) as srv:
            cfg = {
                "enabled": True, "channel": "fake-webhook", "url": srv.url,
                "maxAttempts": 3, "backoffSeconds": 0.5,
                "maxBackoffSeconds": 1.0, "timeoutSeconds": 2.0,
                "quietHours": None,
            }
            push = NotifyPush148(
                notifications_path=store_path, config=cfg, clock=clock)
            t0 = clock.value

            # 1st failure -> retry with backoff 0.5s.
            out = push.drain()
            self.assertEqual(out["failed"], 1)
            self.assertEqual(len(srv.requests), 1)
            state = push.list_states(workspace=WS)[0]
            self.assertEqual(state["status"], "retry")
            self.assertEqual(state["attempts"], 1)
            self.assertEqual(
                datetime.fromisoformat(state["nextAttemptAt"]).astimezone(
                    timezone.utc),
                t0 + timedelta(seconds=0.5))
            # Before due: no request.
            clock.set(t0 + timedelta(seconds=0.2))
            self.assertEqual(push.drain()["skipped"], 1)
            self.assertEqual(len(srv.requests), 1)
            # 2nd failure -> exponential backoff capped 1.0s (due t0+1.5).
            clock.set(t0 + timedelta(seconds=0.5))
            out = push.drain()
            self.assertEqual(out["failed"], 1)
            self.assertEqual(len(srv.requests), 2)
            state = push.list_states(workspace=WS)[0]
            self.assertEqual(state["attempts"], 2)
            self.assertEqual(
                datetime.fromisoformat(state["nextAttemptAt"]).astimezone(
                    timezone.utc),
                t0 + timedelta(seconds=1.5))
            clock.set(t0 + timedelta(seconds=1.4))
            self.assertEqual(push.drain()["skipped"], 1)
            self.assertEqual(len(srv.requests), 2)
            # 3rd attempt succeeds.
            clock.set(t0 + timedelta(seconds=1.5))
            out = push.drain()
            self.assertEqual(out["sent"], 1)
            self.assertEqual(len(srv.requests), 3)
            state = push.list_states(workspace=WS)[0]
            self.assertEqual((state["status"], state["attempts"]), ("sent", 3))
            # Payload is minimal projection; private text/title never forwarded.
            sent = srv.requests[0]
            self.assertEqual(sent["path"], "/hook")
            self.assertEqual(set(sent["json"]), {
                "type", "notificationId", "kind", "title", "botId",
                "createdAt"})
            self.assertEqual(sent["json"]["notificationId"], note["id"])
            self.assertEqual(sent["json"]["title"], "排程已觸發")
            raw_all = b"\n".join(r["raw"] for r in srv.requests).decode("utf-8")
            self.assertNotIn("私聊內文", raw_all)
            self.assertNotIn("秘密名稱", raw_all)
            self.assertNotIn("token", raw_all)
            # Same instance and reopened/restarted instance do not resend.
            self.assertEqual(push.drain()["skipped"], 1)
            self.assertEqual(len(srv.requests), 3)
            push2 = NotifyPush148(
                notifications_path=store_path, config=cfg, clock=clock)
            self.assertEqual(push2.drain()["skipped"], 1)
            self.assertEqual(len(srv.requests), 3)

            # Bounded retries exhaust to dead, never resend after restart.
            store.record(
                workspace=WS, bot_id=PRIMARY, dedup_id="result:2",
                source="schedule", kind="result", title="結果",
                body="私聊內文二", payload={})
            srv.statuses.extend([500, 500])
            cfg2 = dict(cfg, maxAttempts=2, backoffSeconds=0.25,
                        maxBackoffSeconds=1.0)
            push3 = NotifyPush148(
                notifications_path=store_path, config=cfg2, clock=clock)
            now2 = clock.value + timedelta(seconds=2)
            clock.set(now2)
            before_req = len(srv.requests)
            out = push3.drain()
            self.assertEqual(out["failed"], 1)
            self.assertEqual(len(srv.requests), before_req + 1)
            clock.set(now2 + timedelta(seconds=0.24))
            self.assertEqual(push3.drain()["skipped"] >= 1, True)
            self.assertEqual(len(srv.requests), before_req + 1)
            clock.set(now2 + timedelta(seconds=0.25))
            out = push3.drain()
            self.assertEqual(out["dead"], 1)
            self.assertEqual(len(srv.requests), before_req + 2)
            clock.set(now2 + timedelta(hours=1))
            self.assertEqual(push3.drain()["skipped"] >= 2, True)
            self.assertEqual(len(srv.requests), before_req + 2)
            push3_restart = NotifyPush148(
                notifications_path=store_path, config=cfg2, clock=clock)
            self.assertEqual(push3_restart.drain()["skipped"] >= 2, True)
            self.assertEqual(len(srv.requests), before_req + 2)

            # Quiet hours in Asia/Taipei (01:00-06:00) defer without attempts.
            store.record(
                workspace=WS, bot_id=PRIMARY, dedup_id="quiet:3",
                source="schedule", kind="approval_pending",
                title="審批", body="私聊內文三", payload={})
            quiet_cfg = dict(cfg, maxAttempts=1, backoffSeconds=0.1,
                             maxBackoffSeconds=1.0,
                             quietHours={"timeZone": "Asia/Taipei",
                                         "start": "01:00", "end": "06:00"})
            push_q = NotifyPush148(
                notifications_path=store_path, config=quiet_cfg, clock=clock)
            before_q = len(srv.requests)
            clock.set(datetime(2026, 12, 18, 17, 0, tzinfo=timezone.utc))
            self.assertEqual(push_q.drain()["quiet"], 1)
            clock.set(datetime(2026, 12, 18, 21, 59, tzinfo=timezone.utc))
            self.assertEqual(push_q.drain()["quiet"], 1)
            self.assertEqual(len(srv.requests), before_q)
            states = {s["status"]: s for s in push_q.list_states(
                workspace=WS)}
            self.assertIn("quiet", states)
            self.assertEqual(states["quiet"]["attempts"], 0)
            clock.set(datetime(2026, 12, 18, 22, 0, tzinfo=timezone.utc))
            out = push_q.drain()
            self.assertEqual(out["sent"], 1)
            self.assertEqual(len(srv.requests), before_q + 1)
            sent_quiet = srv.requests[-1]["json"]
            self.assertEqual(sent_quiet["title"], "有待審批項目")

            # Overnight quiet range helper.
            overnight = QuietHours148(
                timeZone="Asia/Taipei", start="22:00", end="06:00")
            self.assertTrue(overnight.is_quiet(
                datetime(2026, 12, 18, 15, 0, tzinfo=timezone.utc)))
            self.assertTrue(overnight.is_quiet(
                datetime(2026, 12, 18, 21, 30, tzinfo=timezone.utc)))
            self.assertFalse(overnight.is_quiet(
                datetime(2026, 12, 18, 22, 0, tzinfo=timezone.utc)))

            # Legacy/unsanitized DB row with secret-like content never reaches
            # outbound payload because push reads only safe columns.
            secret = "sk-LEGACYSECRETABCDEFGHIJKLMNOPQRSTUV"
            with closing(sqlite3.connect(str(store_path))) as db:
                db.execute(
                    """INSERT INTO fish_notifications75(
                           id, workspace, bot_id, dedup_id, source, kind,
                           title, body, payload_json, created_at, read_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?,NULL)""",
                    ("notif_legacy148", WS, PRIMARY, "legacy:148",
                     "schedule", "result", "標題_" + secret,
                     "私聊內文 " + secret,
                     json.dumps({"token": secret}), "2026-12-19T00:00:00Z"))
                db.commit()
            clock.set(datetime(2026, 12, 18, 22, 5, tzinfo=timezone.utc))
            push_q.drain()
            legacy_sent = srv.requests[-1]
            legacy_raw = legacy_sent["raw"].decode("utf-8")
            self.assertNotIn(secret, legacy_raw)
            self.assertNotIn("私聊內文", legacy_raw)
            self.assertNotIn("標題_", legacy_raw)
            self.assertEqual(legacy_sent["json"]["title"], "排程工作結果")
            self.assertEqual(legacy_sent["json"]["notificationId"],
                             "notif_legacy148")

        # Default off, URL restrictions, config validation.
        default_cfg = normalize_push_config148(None)
        self.assertFalse(default_cfg["enabled"])
        self.assertIsNone(build_notify_push148(store_path, None))
        with self.assertRaises(PushConfigError148):
            NotifyPush148(notifications_path=store_path,
                          config={"enabled": False})
        for bad_url in ("http://example.com/hook",
                        "https://127.0.0.1:123/hook",
                        "http://user:pass@127.0.0.1:123/hook",
                        "http://127.0.0.1.evil.com:123/hook",
                        "http://127.0.0.1:0/hook",
                        "http://127.0.0.1:123/hook#frag"):
            with self.assertRaises(PushConfigError148, msg=bad_url):
                LocalFakeWebhook148(bad_url)
        for bad_cfg in (
                {"enabled": True, "url": "http://example.com/x"},
                {"enabled": True, "channel": "email", "url": "http://127.0.0.1:1/x"},
                {"enabled": True, "url": "http://127.0.0.1:1/x",
                 "maxAttempts": 0},
                {"enabled": True, "url": "http://127.0.0.1:1/x",
                 "maxAttempts": 9},
                {"enabled": True, "url": "http://127.0.0.1:1/x",
                 "quietHours": {"timeZone": "UTC+8",
                                "start": "01:00", "end": "06:00"}},
                {"enabled": True, "url": "http://127.0.0.1:1/x",
                 "quietHours": {"timeZone": "Asia/Taipei",
                                "start": "06:00", "end": "06:00"}},
                {"enabled": "true", "url": "http://127.0.0.1:1/x"},
                {"enabled": True, "url": "http://127.0.0.1:1/x",
                 "extra": 1}):
            with self.assertRaises((PushConfigError148, ValueError), msg=bad_cfg):
                normalize_push_config148(bad_cfg)

    def test_standalone_push_config_integration_quiet_and_sanitized(self):
        clock = FakeClock(datetime(2026, 12, 18, 17, 30, tzinfo=timezone.utc))
        with LocalAgyLoopbackServer(runner=self._runner()) as srv, \
                FakeWebhookServer148() as hook:
            push_cfg = {
                "enabled": True, "channel": "fake-webhook", "url": hook.url,
                "maxAttempts": 2, "backoffSeconds": 0.2,
                "maxBackoffSeconds": 1.0, "timeoutSeconds": 2.0,
                "quietHours": {"timeZone": "Asia/Taipei",
                               "start": "01:00", "end": "06:00"},
            }
            env = self._make_env(srv, clock, push=push_cfg)
            config = env["config"]
            self.assertTrue(config["push"]["enabled"])
            self.assertEqual(config["push"]["quietHours"]["start"], "01:00")
            checked = check_data_dir(env["directory"])
            self.assertTrue(checked["pushEnabled"])
            self.assertEqual(checked["push"]["quietHours"]["timeZone"],
                             "Asia/Taipei")
            self.assertNotIn("url", checked["push"])
            runtime = env["runtime"]
            owner = self._login(runtime)
            tid, _ = self._open_primary(runtime, owner)
            # 17:30 UTC == 01:30 Asia/Taipei: quiet window.
            status, created = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                {"botId": SECOND, "threadId": tid, "name": "安靜時段",
                 "message": "私密行程：看醫生",
                 "schedule": {"type": "once",
                              "at": "2026-12-18T17:31:00Z"}})
            self.assertEqual(status, 200, created)
            sid = created["scheduleId"]
            clock.set(datetime(2026, 12, 18, 17, 31, tzinfo=timezone.utc))
            self.assertEqual(len(env["schedules"].tick()), 1)
            items = self._dispatches(runtime, owner)
            self.assertEqual(len(items), 1)
            done = self._wait_dispatch(
                runtime, owner, items[0]["dispatchId"], ("completed",))
            self.assertEqual(done["reply"], "私密回覆：在醫院。")
            env["schedules"].tick()
            notes = self._notifications(runtime, owner)
            self.assertEqual(len(notes), 2)
            # Quiet window deferred both notifications; no request yet.
            self.assertEqual(hook.requests, [])
            states = env["push"].list_states(workspace=WS)
            self.assertTrue(all(s["status"] == "quiet" and s["attempts"] == 0
                                for s in states))
            # 22:00 UTC == 06:00 Asia/Taipei: quiet ends, both are pushed.
            clock.set(datetime(2026, 12, 18, 22, 0, tzinfo=timezone.utc))
            env["schedules"].tick()
            self.assertEqual(len(hook.requests), 2)
            raw_all = b"\n".join(r["raw"] for r in hook.requests).decode("utf-8")
            self.assertNotIn("私密行程", raw_all)
            self.assertNotIn("看醫生", raw_all)
            self.assertNotIn("私密回覆", raw_all)
            self.assertNotIn("安靜時段", raw_all)
            kinds = sorted(r["json"]["kind"] for r in hook.requests)
            self.assertEqual(kinds, ["result", "schedule_fired"])
            for req in hook.requests:
                self.assertEqual(set(req["json"]), {
                    "type", "notificationId", "kind", "title", "botId",
                    "createdAt"})
            # No resend on later ticks/restart of service object.
            env["schedules"].tick()
            self.assertEqual(len(hook.requests), 2)
            status, got = self._call(
                runtime, "GET", "/api/v1/schedules/%s" % sid, owner)
            self.assertEqual(status, 200)
            self.assertFalse(got["enabled"])
            # Config rejects remote push URL and keeps default off otherwise.
            raw = json.loads((env["directory"] / "config.json").read_text(
                encoding="utf-8"))
            tampered = json.loads(json.dumps(raw))
            tampered["push"]["url"] = "http://example.com/hook"
            with self.assertRaises(ValueError):
                validate_config(tampered)
            tampered2 = json.loads(json.dumps(raw))
            tampered2["push"]["enabled"] = True
            tampered2["push"]["url"] = "https://127.0.0.1:99/hook"
            with self.assertRaises(ValueError):
                validate_config(tampered2)
            # Default config without push remains disabled.
            clean_root = Path(tempfile.mkdtemp(prefix="step148_nopush_"))
            models = clean_root / "models.json"
            models.write_text(json.dumps([{
                "id": "main", "baseUrl": srv.base_url,
                "model": "fake-model-high", "priority": 1,
                "tier": "standard", "keyRef": "",
            }], ensure_ascii=False), encoding="utf-8")
            clean_dir = clean_root / "data"
            init_out = initialize_data_dir(
                data_dir=clean_dir, workspace=WS, owner_id=OWNER,
                owner_name="吸貓", bot_id=PRIMARY, bot_name="本地未晞",
                models_path=models, passphrase=PASSPHRASE, port=0)
            self.assertFalse(init_out["pushEnabled"])
            _, clean_cfg = load_config(clean_dir)
            self.assertNotIn("push", clean_cfg)
            self.assertIsNone(build_notify_push148(
                state_paths(clean_dir)["notifications"], clean_cfg.get("push")))
            # CLI init supports local fake webhook + quiet hours.
            cli_dir = clean_root / "cli_push"
            proc = subprocess.run(
                [sys.executable, "-B", "-X", "utf8", str(ROOT / "fishhub138.py"),
                 "init", "--data-dir", str(cli_dir), "--workspace", WS,
                 "--owner-id", OWNER, "--owner-name", "吸貓",
                 "--bot-id", PRIMARY, "--bot-name", "本地未晞",
                 "--push-webhook", hook.url,
                 "--push-quiet-start", "01:00",
                 "--push-quiet-end", "06:00",
                 "--push-max-attempts", "3"],
                cwd=str(ROOT), input=PASSPHRASE + "\n" + PASSPHRASE + "\n",
                capture_output=True, text=True, encoding="utf-8", timeout=30)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            cli_out = json.loads(proc.stdout.strip().splitlines()[-1])
            self.assertTrue(cli_out["pushEnabled"])
            _, cli_cfg = load_config(cli_dir)
            self.assertEqual(cli_cfg["push"]["quietHours"],
                             {"timeZone": "Asia/Taipei",
                              "start": "01:00", "end": "06:00"})
            self.assertEqual(cli_cfg["push"]["maxAttempts"], 3)
            self.assertEqual(cli_cfg["push"]["url"], hook.url)


if __name__ == "__main__":
    import unittest
    unittest.main()
