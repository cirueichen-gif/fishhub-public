"""Step 141: owner schedules (one-shot + timezone cron) and notifications.

Uses a mutable fake clock and isolated loopback fake model/workspaces.
"""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import http.client
import json
from pathlib import Path
import tempfile
import time
from unittest import TestCase

from collab68 import CollabStore
from fishhub_standalone138 import (
    WorkDispatch139,
    build_registry,
    initialize_data_dir,
    load_config,
    state_paths,
)
from host_assembly135 import assemble_thread_host135
from host_auth72 import HostLogins
from live_model74 import LocalAgyLoopbackServer
from schedules141 import ScheduleService141
from team_gov67 import TeamGovStore
from workflow_host71 import WorkflowHost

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


class Step141Tests(TestCase):
    def setUp(self):
        self.model_calls = []

    def _runner(self):
        calls = self.model_calls

        def runner(model_str, messages):
            last = messages[-1]["content"]
            calls.append({"last": last})
            if "[APPROVED_TOOL_RESULT]" in last:
                return {"reply": "排程審批後完成。", "model": "fake-final",
                        "usage": {"prompt_tokens": 9, "completion_tokens": 3}}
            if "[HUMAN_DECISION]" in last:
                return {"reply": "排程已拒絕。", "model": "fake-denied",
                        "usage": {"prompt_tokens": 8, "completion_tokens": 2}}
            if "需要審批" in last:
                return {"reply": json.dumps({
                    "type": "tool_call", "tool": "create_options_card",
                    "args": {"title": "排程審批", "options": ["核准", "拒絕"]},
                }, ensure_ascii=False), "model": "fake-tool",
                    "usage": {"prompt_tokens": 7, "completion_tokens": 2}}
            if "[指派給 第二小幫手]" in last:
                return {"reply": "排程工作已完成。", "model": "fake-worker",
                        "usage": {"prompt_tokens": 4, "completion_tokens": 2}}
            if "同 bot 排程" in last:
                return {"reply": "同 bot 排程完成。", "model": "fake-primary",
                        "usage": {"prompt_tokens": 3, "completion_tokens": 1}}
            return {"reply": "主要初始回覆。", "model": "fake-primary",
                    "usage": {"prompt_tokens": 5, "completion_tokens": 1}}
        return runner

    def _build(self, srv, data_dir, clock):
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
        schedules = ScheduleService141(
            workspace=ws, owner_id=config["owner"]["id"], bot_ids=bot_ids,
            dispatch=dispatch, trigger_path=paths["triggers"],
            notifications_path=paths["notifications"], clock=clock)
        runtime.attach_schedule(schedules)
        runtime.start()
        dispatch.start()
        self.addCleanup(schedules.stop)
        self.addCleanup(dispatch.stop)
        self.addCleanup(runtime.stop)
        return {
            "root": directory.parent, "directory": directory, "config": config,
            "paths": paths, "runtime": runtime, "dispatch": dispatch,
            "schedules": schedules, "logins": logins,
        }

    def _make_env(self, srv, clock, data_dir=None):
        root = data_dir.parent if data_dir is not None else Path(
            tempfile.mkdtemp(prefix="step141_"))
        if data_dir is None:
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
                models_path=models, passphrase=PASSPHRASE, port=0)
        return self._build(srv, data_dir, clock)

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

    def _schedule_dispatches(self, runtime, token):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            items = self._dispatches(runtime, token)
            if items:
                return items
            time.sleep(0.03)
        self.fail("schedule dispatch not created")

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

    def _tick_until_dispatch(self, runtime):
        return env["schedules"].tick()

    def test_cron_timezone_once_pause_resume_approval_restart_and_notifications(self):
        clock = FakeClock(datetime(2026, 12, 18, 0, 0, tzinfo=timezone.utc))
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv, clock)
            runtime = env["runtime"]
            owner = self._login(runtime)
            tid_a, messages = self._open_primary(runtime, owner)
            self.assertEqual(len(messages), 2)
            self.assertEqual(len(self.model_calls), 1)

            # Cron in Asia/Taipei at 09:00 == 01:00 UTC.
            status, cron = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                {"botId": SECOND, "threadId": tid_a,
                 "name": "台北九點晨報", "message": "排程任務：請回報",
                 "schedule": {"type": "cron", "expression": "0 9 * * *",
                              "timeZone": "Asia/Taipei"}})
            self.assertEqual(status, 200, cron)
            cron_id = cron["scheduleId"]
            self.assertEqual(cron_id, cron["id"])
            self.assertEqual(cron["threadId"], tid_a)
            self.assertEqual(cron["botId"], SECOND)
            self.assertTrue(cron["enabled"])
            next_dt = datetime.fromisoformat(cron["nextRunAt"]).astimezone(timezone.utc)
            self.assertEqual(next_dt, datetime(2026, 12, 18, 1, 0,
                                               tzinfo=timezone.utc))
            status, listed = self._call(
                runtime, "GET", "/api/v1/schedules", owner)
            self.assertEqual(status, 200)
            self.assertEqual(listed["count"], 1)
            status, got = self._call(
                runtime, "GET", "/api/v1/schedules/%s" % cron_id, owner)
            self.assertEqual(status, 200)
            self.assertEqual(got["scheduleId"], cron_id)
            status, bot_filtered = self._call(
                runtime, "GET", "/api/v1/schedules?botId=" + SECOND, owner)
            self.assertEqual((status, bot_filtered["count"]), (200, 1))
            status, primary_filtered = self._call(
                runtime, "GET", "/api/v1/schedules?botId=" + PRIMARY, owner)
            self.assertEqual((status, primary_filtered["count"]), (200, 0))
            status, _ = self._call(
                runtime, "GET", "/api/v1/schedules?enabled=maybe", owner)
            self.assertEqual(status, 400)
            status, _ = self._call(
                runtime, "GET", "/api/v1/schedules/sch_missing", owner)
            self.assertEqual(status, 404)

            # Permission isolation on read/write schedule/notification routes.
            bot_token = env["logins"].issue(WS, SECOND)
            env["logins"].register_person(WS, "guest-1", "訪客", is_owner=False)
            guest_token = env["logins"].issue_person(WS, "guest-1")
            for token in (None, bot_token, guest_token):
                status, _ = self._call(
                    runtime, "GET", "/api/v1/schedules", token)
                self.assertEqual(status, 401 if token is None else 403)
                status, _ = self._call(
                    runtime, "POST", "/api/v1/schedules", token,
                    {"botId": SECOND, "threadId": tid_a, "name": "x",
                     "message": "x",
                     "schedule": {"type": "once",
                                  "at": "2026-12-18T02:00:00Z"}})
                self.assertEqual(status, 401 if token is None else 403)
                status, _ = self._call(
                    runtime, "GET", "/api/v1/notifications", token)
                self.assertEqual(status, 401 if token is None else 403)
                status, _ = self._call(
                    runtime, "POST", "/api/v1/schedules/%s/pause" % cron_id,
                    token, {})
                self.assertEqual(status, 401 if token is None else 403)

            # Before due time no fire.
            clock.set(datetime(2026, 12, 18, 0, 59, 59, tzinfo=timezone.utc))
            self.assertEqual(env["schedules"].tick(), [])
            self.assertEqual(self._dispatches(runtime, owner), [])
            self.assertEqual(self._notifications(runtime, owner), [])

            # At due time fire once and return result to specified thread A.
            clock.set(datetime(2026, 12, 18, 1, 0, 0, tzinfo=timezone.utc))
            runs = env["schedules"].tick()
            self.assertEqual(len(runs), 1)
            items = self._schedule_dispatches(runtime, owner)
            self.assertEqual(len(items), 1)
            did = items[0]["dispatchId"]
            done = self._wait_dispatch(runtime, owner, did, ("completed",))
            self.assertEqual(done["targetBotId"], SECOND)
            self.assertEqual(done["sourceThreadId"], tid_a)
            self.assertEqual(done["isolated"], True)
            self.assertEqual(done["reply"], "排程工作已完成。")
            self.assertEqual(done["sourceDeliveryStatus"], "delivered")
            env["schedules"].tick()
            notes = self._notifications(runtime, owner)
            self.assertEqual(len(notes), 2)
            by_kind = {n["kind"]: n for n in notes}
            self.assertIn("schedule_fired", by_kind)
            self.assertIn("result", by_kind)
            for note in notes:
                self.assertEqual(note["payload"]["triggerId"], cron_id)
                self.assertEqual(note["payload"]["dispatchId"], did)
                self.assertEqual(note["payload"]["threadId"], tid_a)
                self.assertEqual(note["payload"]["sourceThreadId"], tid_a)
                self.assertEqual(note["payload"]["botId"], SECOND)
            self.assertEqual(by_kind["result"]["title"], "台北九點晨報：已完成")
            self.assertEqual(by_kind["result"]["body"], "排程工作已完成。")
            self.assertEqual(by_kind["result"]["payload"]["status"], "completed")
            a_messages = self._messages(runtime, owner, tid_a)
            self.assertEqual(len(a_messages), 3)
            self.assertEqual(a_messages[2]["senderId"], SECOND)
            self.assertIn("排程工作已完成。", a_messages[2]["message"])
            self.assertEqual(a_messages[2]["bridge"]["dispatchId"], did)
            self.assertEqual(a_messages[2]["bridge"]["sourceThreadId"], tid_a)
            self.assertEqual(len(self.model_calls), 2)
            # Next cron occurrence is next day 09:00 Taipei.
            status, next_cron = self._call(
                runtime, "GET", "/api/v1/schedules/%s" % cron_id, owner)
            self.assertEqual(status, 200)
            next_dt = datetime.fromisoformat(
                next_cron["nextRunAt"]).astimezone(timezone.utc)
            self.assertEqual(next_dt, datetime(2026, 12, 19, 1, 0,
                                               tzinfo=timezone.utc))
            # Same tick / restart dedup.
            env["schedules"].tick()
            self.assertEqual(len(self._dispatches(runtime, owner)), 1)
            self.assertEqual(len(self._notifications(runtime, owner)), 2)
            env["dispatch"].stop()
            runtime.stop()
            env2 = self._make_env(srv, clock, data_dir=env["directory"])
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            env2["schedules"].tick()
            self.assertEqual(len(self._dispatches(runtime2, owner2)), 1)
            self.assertEqual(len(self._notifications(runtime2, owner2)), 2)
            self.assertEqual(len(self.model_calls), 2)

            # One-shot: create, pause (no trigger), resume, fire once, no repeat.
            status, once = self._call(
                runtime2, "POST", "/api/v1/schedules", owner2,
                {"botId": SECOND, "threadId": tid_a, "name": "一次性任務",
                 "message": "排程一次性任務",
                 "schedule": {"type": "once",
                              "at": "2026-12-18T02:00:00Z"}})
            self.assertEqual(status, 200, once)
            once_id = once["scheduleId"]
            self.assertTrue(once["enabled"])
            status, paused = self._call(
                runtime2, "POST", "/api/v1/schedules/%s/pause" % once_id,
                owner2, {})
            self.assertEqual(status, 200, paused)
            self.assertFalse(paused["enabled"])
            self.assertIsNone(paused["nextRunAt"])
            self.assertTrue(paused["paused"])
            clock.set(datetime(2026, 12, 18, 2, 0, 0, tzinfo=timezone.utc))
            env2["schedules"].tick()
            self.assertEqual(len(self._dispatches(runtime2, owner2)), 1)
            self.assertEqual(len(self._notifications(runtime2, owner2)), 2)
            # Resume before due time then advance past due.
            clock.set(datetime(2026, 12, 18, 1, 30, 0, tzinfo=timezone.utc))
            status, resumed = self._call(
                runtime2, "POST", "/api/v1/schedules/%s/resume" % once_id,
                owner2, {})
            self.assertEqual(status, 200, resumed)
            self.assertTrue(resumed["enabled"])
            self.assertEqual(
                datetime.fromisoformat(resumed["nextRunAt"]).astimezone(timezone.utc),
                datetime(2026, 12, 18, 2, 0, tzinfo=timezone.utc))
            clock.set(datetime(2026, 12, 18, 2, 0, 1, tzinfo=timezone.utc))
            self.assertEqual(len(env2["schedules"].tick()), 1)
            once_items = self._dispatches(runtime2, owner2)
            self.assertEqual(len(once_items), 2)
            once_done = self._wait_dispatch(
                runtime2, owner2, once_items[1]["dispatchId"], ("completed",))
            self.assertEqual(once_done["reply"], "排程工作已完成。")
            env2["schedules"].tick()
            status, once_after = self._call(
                runtime2, "GET", "/api/v1/schedules/%s" % once_id, owner2)
            self.assertEqual(status, 200)
            self.assertFalse(once_after["enabled"])
            self.assertIsNone(once_after["nextRunAt"])
            self.assertEqual(len(self._notifications(runtime2, owner2)), 4)
            clock.advance(minutes=5)
            env2["schedules"].tick()
            self.assertEqual(len(self._dispatches(runtime2, owner2)), 2)
            self.assertEqual(len(self._notifications(runtime2, owner2)), 4)
            self.assertEqual(len(self.model_calls), 3)

            # Pause active cron: next day due does not fire; resume computes next.
            status, paused_cron = self._call(
                runtime2, "POST", "/api/v1/schedules/%s/pause" % cron_id,
                owner2, {})
            self.assertEqual(status, 200, paused_cron)
            self.assertFalse(paused_cron["enabled"])
            clock.set(datetime(2026, 12, 19, 1, 0, 1, tzinfo=timezone.utc))
            env2["schedules"].tick()
            self.assertEqual(len(self._dispatches(runtime2, owner2)), 2)
            self.assertEqual(len(self._notifications(runtime2, owner2)), 4)
            status, resumed_cron = self._call(
                runtime2, "POST", "/api/v1/schedules/%s/resume" % cron_id,
                owner2, {})
            self.assertEqual(status, 200, resumed_cron)
            self.assertTrue(resumed_cron["enabled"])
            self.assertEqual(
                datetime.fromisoformat(resumed_cron["nextRunAt"]).astimezone(
                    timezone.utc),
                datetime(2026, 12, 20, 1, 0, tzinfo=timezone.utc))

            # Approval notification + decide + result notification + restart.
            status, approval_sched = self._call(
                runtime2, "POST", "/api/v1/schedules", owner2,
                {"botId": SECOND, "threadId": tid_a, "name": "審批排程",
                 "message": "需要審批",
                 "schedule": {"type": "once",
                              "at": "2026-12-19T03:00:00Z"}})
            self.assertEqual(status, 200, approval_sched)
            clock.set(datetime(2026, 12, 19, 3, 0, 0, tzinfo=timezone.utc))
            self.assertEqual(len(env2["schedules"].tick()), 1)
            items = self._dispatches(runtime2, owner2)
            self.assertEqual(len(items), 3)
            did3 = items[2]["dispatchId"]
            paused_dispatch = self._wait_dispatch(
                runtime2, owner2, did3, ("paused",))
            aid = paused_dispatch["dispatch"]["approvalId"]
            self.assertTrue(aid)
            env2["schedules"].tick()
            notes = self._notifications(runtime2, owner2)
            self.assertEqual(len(notes), 6)
            ap = [n for n in notes if n["kind"] == "approval_pending"]
            self.assertEqual(len(ap), 1)
            self.assertEqual(ap[0]["payload"]["approvalId"], aid)
            self.assertEqual(ap[0]["payload"]["dispatchId"], did3)
            self.assertEqual(ap[0]["payload"]["triggerId"],
                             approval_sched["scheduleId"])
            # Restart while schedule dispatch is paused/pending approval.
            env2["dispatch"].stop()
            runtime2.stop()
            env3 = self._make_env(srv, clock, data_dir=env["directory"])
            runtime3 = env3["runtime"]
            owner3 = self._login(runtime3)
            env3["schedules"].tick()
            notes = self._notifications(runtime3, owner3)
            self.assertEqual(len(notes), 6)
            status, reopened_paused = self._call(
                runtime3, "GET", "/api/v1/dispatches/%s" % did3, owner3)
            self.assertEqual(status, 200)
            self.assertEqual(reopened_paused["status"], "paused")
            self.assertEqual(
                reopened_paused["dispatch"]["approvalId"], aid)
            self.assertEqual(len(self.model_calls), 4)
            status, decisions = self._call(
                runtime3, "GET", "/api/v1/approvals?status=pending", owner3)
            self.assertEqual(status, 200, decisions)
            self.assertEqual(len(decisions["approvals"]), 1)
            status, decided = self._call(
                runtime3, "POST", "/api/v1/approvals/%s/decision" % aid,
                owner3, {"decision": "approved", "selectedOption": "核准"})
            self.assertEqual(status, 200, decided)
            self.assertEqual(decided["result"]["reply"], "排程審批後完成。")
            done3 = self._wait_dispatch(runtime3, owner3, did3, ("completed",))
            self.assertEqual(done3["reply"], "排程審批後完成。")
            env3["schedules"].tick()
            notes = self._notifications(runtime3, owner3)
            self.assertEqual(len(notes), 7)
            result3 = [n for n in notes
                       if n["kind"] == "result"
                       and n["payload"]["dispatchId"] == did3]
            self.assertEqual(len(result3), 1)
            self.assertEqual(result3[0]["body"], "排程審批後完成。")
            self.assertEqual(result3[0]["payload"]["approvalId"], aid)
            self.assertEqual(result3[0]["payload"]["threadId"], tid_a)
            self.assertEqual(len(self.model_calls), 5)
            self.assertEqual(len(self._notifications(
                runtime3, owner3, "?kind=result")), 3)
            self.assertEqual(len(self._notifications(
                runtime3, owner3, "?triggerId="
                + approval_sched["scheduleId"])), 3)
            # Restart readback: no duplicate fires, notifications or model calls.
            env3["dispatch"].stop()
            runtime3.stop()
            env4 = self._make_env(srv, clock, data_dir=env["directory"])
            runtime4 = env4["runtime"]
            owner4 = self._login(runtime4)
            env4["schedules"].tick()
            self.assertEqual(len(self._dispatches(runtime4, owner4)), 3)
            self.assertEqual(len(self._notifications(runtime4, owner4)), 7)
            self.assertEqual(len(self.model_calls), 5)

    def test_same_bot_once_validation_notifications_ack_and_mount_isolation(self):
        clock = FakeClock(datetime(2026, 12, 18, 5, 0, tzinfo=timezone.utc))
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv, clock)
            runtime = env["runtime"]
            owner = self._login(runtime)
            tid_a, _ = self._open_primary(runtime, owner)
            self.assertEqual(len(self.model_calls), 1)
            base = {"botId": PRIMARY, "threadId": tid_a,
                    "name": "同 bot 排程", "message": "同 bot 排程任務",
                    "schedule": {"type": "once",
                                 "at": "2026-12-18T05:01:00Z"}}
            # Validation failures are strict 400s and create nothing.
            bad_bodies = [
                dict(base, ownerId=OWNER),
                dict(base, botId="unknown-bot"),
                dict(base, threadId="thr_missing"),
                dict(base, schedule={"type": "once",
                                     "at": "2026-12-18T04:00:00Z"}),
                dict(base, schedule={"type": "cron",
                                     "expression": "0 9 * * *"}),
                dict(base, schedule={"type": "cron",
                                     "expression": "not cron",
                                     "timeZone": "Asia/Taipei"}),
                dict(base, schedule={"type": "cron",
                                     "expression": "0 9 * * *",
                                     "timeZone": "UTC+8"}),
                dict(base, schedule={"type": "daily", "time": "09:00",
                                     "timeZone": "Asia/Taipei"}),
                dict(base, message="x" * 12001),
            ]
            for bad in bad_bodies:
                status, out = self._call(
                    runtime, "POST", "/api/v1/schedules", owner, bad)
                self.assertEqual(status, 400, out)
            status, out = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                {k: v for k, v in base.items() if k != "schedule"})
            self.assertEqual(status, 400, out)
            status, out = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                dict(base, message="x", instructions="y"))
            self.assertEqual(status, 400, out)
            status, listed = self._call(
                runtime, "GET", "/api/v1/schedules", owner)
            self.assertEqual((status, listed["count"]), (200, 0))
            status, _ = self._call(
                runtime, "POST", "/api/v1/schedules/sch_missing/pause",
                owner, {})
            self.assertEqual(status, 404)
            status, _ = self._call(
                runtime, "POST", "/api/v1/schedules/sch_missing/resume",
                owner, {})
            self.assertEqual(status, 404)

            # Create one-shot same-bot schedule on the primary bot's own thread.
            status, created = self._call(
                runtime, "POST", "/api/v1/schedules", owner, base)
            self.assertEqual(status, 200, created)
            sid = created["scheduleId"]
            self.assertEqual(
                datetime.fromisoformat(created["nextRunAt"]).astimezone(timezone.utc),
                datetime(2026, 12, 18, 5, 1, tzinfo=timezone.utc))
            clock.set(datetime(2026, 12, 18, 5, 1, 0, tzinfo=timezone.utc))
            self.assertEqual(len(env["schedules"].tick()), 1)
            items = self._schedule_dispatches(runtime, owner)
            self.assertEqual(len(items), 1)
            did = items[0]["dispatchId"]
            done = self._wait_dispatch(runtime, owner, did, ("completed",))
            self.assertEqual(done["targetBotId"], PRIMARY)
            self.assertEqual(done["threadId"], tid_a)
            self.assertEqual(done["sourceThreadId"], None)
            self.assertEqual(done["isolated"], False)
            self.assertEqual(done["reply"], "同 bot 排程完成。")
            env["schedules"].tick()
            messages = self._messages(runtime, owner, tid_a)
            self.assertEqual(len(messages), 4)
            self.assertEqual(messages[2]["message"],
                             done["dispatch"]["workflowPrompt"])
            self.assertIn("同 bot 排程任務", messages[2]["message"])
            self.assertEqual(messages[3]["message"], "同 bot 排程完成。")
            self.assertEqual(len(self.model_calls), 2)
            status, usage = self._call(
                runtime, "GET", "/api/v1/threads/%s/usage" % tid_a, owner)
            self.assertEqual(status, 200)
            self.assertEqual(len(usage["usage"]["calls"]), 2)
            self.assertEqual(usage["member"], PRIMARY)
            notes = self._notifications(runtime, owner)
            self.assertEqual(len(notes), 2)
            fired = next(n for n in notes if n["kind"] == "schedule_fired")
            result = next(n for n in notes if n["kind"] == "result")
            self.assertEqual(result["body"], "同 bot 排程完成。")
            self.assertEqual(result["payload"]["threadId"], tid_a)
            self.assertEqual(result["payload"]["workThreadId"], tid_a)
            self.assertIsNone(result["payload"]["sourceThreadId"])
            self.assertEqual(fired["payload"]["dispatchId"], did)
            # Ack both ack forms; unread filtering; already-read idempotent.
            status, acked = self._call(
                runtime, "POST", "/api/v1/notifications/%s/ack" % result["id"],
                owner, {})
            self.assertEqual(status, 200, acked)
            self.assertTrue(acked["acked"])
            status, acked2 = self._call(
                runtime, "POST", "/api/v1/notifications/ack", owner,
                {"notificationId": fired["id"]})
            self.assertEqual(status, 200, acked2)
            self.assertTrue(acked2["acked"])
            status, again = self._call(
                runtime, "POST", "/api/v1/notifications/ack", owner,
                {"notificationId": fired["id"]})
            self.assertEqual(status, 200)
            self.assertFalse(again["acked"])
            self.assertTrue(again["alreadyRead"])
            self.assertEqual(self._notifications(runtime, owner, "?unread=true"), [])
            status, _ = self._call(
                runtime, "POST", "/api/v1/notifications/not_missing/ack",
                owner, {})
            self.assertEqual(status, 404)
            status, _ = self._call(
                runtime, "POST", "/api/v1/notifications/ack", owner,
                {"notificationId": fired["id"], "extra": True})
            self.assertEqual(status, 400)
            # Bot / guest / no-token permission on ack and schedules.
            bot_token = env["logins"].issue(WS, PRIMARY)
            env["logins"].register_person(WS, "guest-2", "訪客二", is_owner=False)
            guest = env["logins"].issue_person(WS, "guest-2")
            for token in (bot_token, guest, None):
                status, _ = self._call(
                    runtime, "POST", "/api/v1/notifications/ack", token,
                    {"notificationId": fired["id"]})
                self.assertEqual(status, 401 if token is None else 403)
                status, _ = self._call(
                    runtime, "GET", "/api/v1/notifications?unread=false", token)
                self.assertEqual(status, 401 if token is None else 403)
            # Restart dedup: no new dispatch/message/notification/model call.
            env["dispatch"].stop()
            runtime.stop()
            env2 = self._make_env(srv, clock, data_dir=env["directory"])
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            env2["schedules"].tick()
            self.assertEqual(len(self._schedule_dispatches(runtime2, owner2)), 1)
            self.assertEqual(len(self._messages(runtime2, owner2, tid_a)), 4)
            self.assertEqual(len(self._notifications(runtime2, owner2)), 2)
            self.assertEqual(len(self.model_calls), 2)
            status, once_done = self._call(
                runtime2, "GET", "/api/v1/schedules/%s" % sid, owner2)
            self.assertEqual(status, 200)
            self.assertFalse(once_done["enabled"])
            self.assertIsNone(once_done["nextRunAt"])
            clock.advance(hours=1)
            env2["schedules"].tick()
            self.assertEqual(len(self._schedule_dispatches(runtime2, owner2)), 1)
            self.assertEqual(len(self.model_calls), 2)

    def test_downtime_reopen_catchup_once_no_backfill_semantics(self):
        """Stop 2026-12-18 00:00 UTC; reopen 2026-12-20 02:00 UTC.

        Both due schedules fire once (missed rounds are not backfilled), the
        one-shot disables, the daily Asia/Taipei 09:00 schedule advances to
        2026-12-21 09:00 local (01:00 UTC), and two further rounds fire 0.
        """
        clock = FakeClock(datetime(2026, 12, 18, 0, 0, tzinfo=timezone.utc))
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            env = self._make_env(srv, clock)
            runtime = env["runtime"]
            owner = self._login(runtime)
            tid_a, _ = self._open_primary(runtime, owner)
            status, once = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                {"botId": SECOND, "threadId": tid_a, "name": "停機一次性",
                 "message": "停機一次性任務",
                 "schedule": {"type": "once",
                              "at": "2026-12-18T01:00:00Z"}})
            self.assertEqual(status, 200, once)
            once_id = once["scheduleId"]
            self.assertEqual(
                datetime.fromisoformat(once["nextRunAt"]).astimezone(timezone.utc),
                datetime(2026, 12, 18, 1, 0, tzinfo=timezone.utc))
            status, cron = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                {"botId": SECOND, "threadId": tid_a, "name": "停機每日九點",
                 "message": "停機每日任務",
                 "schedule": {"type": "cron", "expression": "0 9 * * *",
                              "timeZone": "Asia/Taipei"}})
            self.assertEqual(status, 200, cron)
            cron_id = cron["scheduleId"]
            self.assertEqual(
                datetime.fromisoformat(cron["nextRunAt"]).astimezone(timezone.utc),
                datetime(2026, 12, 18, 1, 0, tzinfo=timezone.utc))
            # Simulate host stopped from 12/18 00:00 UTC until 12/20 02:00 UTC:
            # no poll/tick happens in between.
            env["dispatch"].stop()
            runtime.stop()
            clock.set(datetime(2026, 12, 20, 2, 0, tzinfo=timezone.utc))
            env2 = self._make_env(srv, clock, data_dir=env["directory"])
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            # First poll after reopen fires each due schedule exactly once.
            self.assertEqual(len(env2["schedules"].tick()), 2)
            items = self._dispatches(runtime2, owner2)
            self.assertEqual(len(items), 2)
            for item in items:
                self.assertEqual(
                    self._wait_dispatch(
                        runtime2, owner2, item["dispatchId"], ("completed",))["status"],
                    "completed")
            env2["schedules"].tick()
            self.assertEqual(len(self._dispatches(runtime2, owner2)), 2)
            status, once_after = self._call(
                runtime2, "GET", "/api/v1/schedules/%s" % once_id, owner2)
            self.assertEqual(status, 200)
            self.assertFalse(once_after["enabled"])
            self.assertIsNone(once_after["nextRunAt"])
            status, cron_after = self._call(
                runtime2, "GET", "/api/v1/schedules/%s" % cron_id, owner2)
            self.assertEqual(status, 200)
            self.assertTrue(cron_after["enabled"])
            self.assertEqual(
                datetime.fromisoformat(cron_after["nextRunAt"]).astimezone(
                    timezone.utc),
                datetime(2026, 12, 21, 1, 0, tzinfo=timezone.utc))
            # Two later rounds (even the same-day 12/20 09:00 Taipei slot): 0.
            clock.set(datetime(2026, 12, 20, 2, 5, tzinfo=timezone.utc))
            self.assertEqual(env2["schedules"].tick(), [])
            clock.set(datetime(2026, 12, 20, 9, 0, tzinfo=timezone.utc))
            self.assertEqual(env2["schedules"].tick(), [])
            self.assertEqual(len(self._dispatches(runtime2, owner2)), 2)
            self.assertEqual(len(self._notifications(runtime2, owner2)), 4)
            self.assertEqual(len(self.model_calls), 3)
            # Restart readback preserves the advanced state and no backfill.
            env2["dispatch"].stop()
            runtime2.stop()
            env3 = self._make_env(srv, clock, data_dir=env["directory"])
            runtime3 = env3["runtime"]
            owner3 = self._login(runtime3)
            self.assertEqual(env3["schedules"].tick(), [])
            self.assertEqual(len(self._dispatches(runtime3, owner3)), 2)
            self.assertEqual(len(self.model_calls), 3)


if __name__ == "__main__":
    import unittest
    unittest.main()
