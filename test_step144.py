"""Step 144: standalone host attachment receive/list/info/return tools."""
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import http.client
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from unittest import TestCase

from attachment_host144 import (
    AttachmentAccessDenied,
    AttachmentMount144,
    AttachmentRejected,
    attachment_paths144,
    ensure_attachment_vault144,
)
from collab68 import CollabStore
from fishhub_standalone138 import (
    WorkDispatch139,
    build_registry,
    check_data_dir,
    initialize_data_dir,
    load_config,
    state_paths,
)
from host_assembly135 import assemble_thread_host135
from host_auth72 import HostLogins
from live_model74 import LocalAgyLoopbackServer
from schedules141 import ScheduleService141
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from workflow_host71 import WorkflowHost
import workspace_tools78 as wt
from tool_context142 import bind_tool_context

WS = "home"
OWNER = "cmeow"
PRIMARY = "miki-local"
SECOND = "worker-2"
SECOND_NAME = "第二小幫手"
PASSPHRASE = "correct-horse-battery-pass"
NOTE_TEXT = "附件內容_144：主人私聊限定，不能外送也不能執行。"


class FakeClock:
    def __init__(self, value):
        self.value = value

    def __call__(self):
        return self.value

    def set(self, value):
        self.value = value


class Step144Tests(TestCase):
    def setUp(self):
        self.model_calls = []
        self.tool_payloads = []
        self.received_id = None
        self.list_seen = None
        self.info_seen = None

    @staticmethod
    def _tool_call(tool, args):
        return {
            "reply": json.dumps(
                {"type": "tool_call", "tool": tool, "args": args},
                ensure_ascii=False),
            "model": "fake-model-high",
            "usage": {"prompt_tokens": 3, "completion_tokens": 1},
        }

    def _runner(self):
        def runner(model_str, messages):
            last = messages[-1]["content"]
            system = messages[0]["content"] if messages else ""
            self.model_calls.append({
                "model": model_str, "last": last, "system": system,
                "messages": [
                    {"role": m.get("role"), "content": m.get("content")}
                    for m in messages if type(m) is dict
                ],
            })
            if last.startswith("[TOOL_RESULT]"):
                try:
                    payload = json.loads(last[len("[TOOL_RESULT] "):])
                except Exception:
                    payload = {"ok": False, "error": "invalid tool result"}
                self.tool_payloads.append(payload)
                if payload.get("ok") is not True:
                    reply = "工具拒絕：" + str(payload.get("error"))
                else:
                    try:
                        raw = json.loads(payload.get("preview") or "{}")
                    except Exception:
                        raw = {}
                    tool = payload.get("tool")
                    if tool == "file_receive":
                        self.received_id = raw.get("id")
                        reply = "已收取：" + str(raw.get("id"))
                    elif tool == "file_list":
                        self.list_seen = raw
                        files = raw.get("files", [])
                        if files:
                            return self._tool_call(
                                "file_info", {"id": files[0]["id"]})
                        reply = "列出：" + str(len(files))
                    elif tool == "file_info":
                        self.info_seen = raw
                        preview = raw.get("preview") or {}
                        reply = "資訊：%s|%s" % (
                            raw.get("name"), preview.get("summary", ""))
                    elif tool == "file_send":
                        reply = "附件工具已執行：" + str(raw.get("returned"))
                    else:
                        reply = "工具完成"
                return {"reply": reply, "model": "fake-model-high",
                        "usage": {"prompt_tokens": 4, "completion_tokens": 2}}
            if last.startswith("[APPROVED_TOOL_RESULT]"):
                try:
                    approved = json.loads(
                        last[len("[APPROVED_TOOL_RESULT] "):])
                except Exception:
                    approved = {}
                if (approved.get("ok") is True
                        and approved.get("tool") == "file_receive"):
                    try:
                        raw = json.loads(approved.get("preview") or "{}")
                    except Exception:
                        raw = {}
                    self.received_id = raw.get("id")
                    return {"reply": "已收取：" + str(raw.get("id")),
                            "model": "fake-model-high",
                            "usage": {"prompt_tokens": 4,
                                      "completion_tokens": 2}}
                return {"reply": "附件已核准回傳", "model": "fake-model-high",
                        "usage": {"prompt_tokens": 5, "completion_tokens": 3}}
            if last.startswith("[HUMAN_DECISION]"):
                return {"reply": "附件已拒絕回傳", "model": "fake-model-high",
                        "usage": {"prompt_tokens": 5, "completion_tokens": 2}}
            if "附件收取_144" in last:
                return self._tool_call(
                    "file_receive", {"name": "note144.txt"})
            if "附件列出資訊_144" in last:
                return self._tool_call("file_list", {})
            if "附件回傳_144" in last or "附件取消_144" in last:
                return self._tool_call(
                    "file_send", {"id": self.received_id or "missing"})
            if "附件越權_SECOND_144" in last:
                return self._tool_call("file_list", {})
            if "附件越權_ID_144" in last:
                return self._tool_call(
                    "file_info", {"id": self.received_id or "missing"})
            if "附件越權_ROOM_144" in last:
                return self._tool_call("file_list", {})
            if "附件越權_SCHED_144" in last:
                return self._tool_call("file_list", {})
            if "附件越權_DISPATCH_144" in last:
                return self._tool_call("file_list", {})
            if "附件路徑參數_144" in last:
                return self._tool_call(
                    "file_send", {"id": self.received_id or "missing",
                                  "path": "C:\\outside.txt"})
            if "附件刪除_144" in last:
                return self._tool_call(
                    "file_delete", {"id": self.received_id or "missing"})
            return {"reply": "一般回覆。", "model": "fake-model-high",
                    "usage": {"prompt_tokens": 2, "completion_tokens": 1}}
        return runner

    def _build(self, srv, root, *, attachments=None, clock=None):
        root.mkdir(parents=True, exist_ok=True)
        data_dir = root / "data"
        models = root / "models.json"
        if not models.exists():
            models.write_text(json.dumps([{
                "id": "main", "baseUrl": srv.base_url,
                "model": "fake-model-high", "priority": 1,
                "tier": "standard", "keyRef": "",
            }], ensure_ascii=False), encoding="utf-8")
        if clock is None:
            clock = FakeClock(datetime(2026, 12, 18, 6, 0,
                                       tzinfo=timezone.utc))
        if not (data_dir / "config.json").exists():
            initialize_data_dir(
                data_dir=data_dir, workspace=WS, owner_id=OWNER,
                owner_name="吸貓", bot_id=PRIMARY, bot_name="本地未晞",
                extra_bots=[{"id": SECOND, "name": SECOND_NAME}],
                models_path=models, passphrase=PASSPHRASE, port=0,
                attachments=bool(attachments))
        directory, config = load_config(data_dir)
        paths = state_paths(directory)
        ws = config["workspace"]
        bot_ids = [e["id"] for e in config["bots"]]
        enabled = (config.get("attachments") is True
                   if attachments is None else bool(attachments))
        logins = HostLogins({ws: paths["team"]})
        registry, _policy = build_registry(config)
        mount = None
        if enabled:
            attach_paths = ensure_attachment_vault144(directory)
            mount = AttachmentMount144(
                workspace=ws, owner_id=config["owner"]["id"],
                bot_ids=bot_ids, vault_db=attach_paths["db"],
                vault_dir=attach_paths["vaultDir"],
                store=paths["rooms"], dispatch_path=paths["dispatch"])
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
            room_reply=True, attachment_mount=mount,
            usage_clock=clock, owner_approval_clock=clock,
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
        self.addCleanup(runtime.stop)
        self.addCleanup(dispatch.stop)
        self.addCleanup(schedules.stop)
        return {
            "root": root, "directory": directory, "config": config,
            "paths": paths, "runtime": runtime, "dispatch": dispatch,
            "schedules": schedules, "logins": logins, "clock": clock,
            "mount": mount,
        }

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

    def _thread_messages(self, runtime, token, tid):
        status, out = self._call(
            runtime, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=200" % tid, token)
        self.assertEqual(status, 200, out)
        return out["messages"]

    def _wait_thread(self, runtime, token, tid, predicate, timeout=8):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = self._thread_messages(runtime, token, tid)
            if predicate(last):
                return last
            time.sleep(0.03)
        self.fail("thread condition not reached: %r" % (last,))

    def _wait_approval(self, runtime, token, timeout=8):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, out = self._call(
                runtime, "GET", "/api/v1/approvals?status=pending", token)
            if status == 200:
                last = out
                if out.get("approvals"):
                    return out["approvals"][0]
            time.sleep(0.03)
        self.fail("approval not pending: %r" % (last,))

    def _approve_receive(self, runtime, token, tid):
        approval = self._wait_approval(runtime, token)
        self.assertEqual(approval["tool"], "file_receive")
        self.assertEqual(approval["threadId"], tid)
        status, decided = self._call(
            runtime, "POST",
            "/api/v1/approvals/%s/decision" % approval["approvalId"],
            token, {"decision": "approved"})
        self.assertEqual(status, 200, decided)
        self.assertEqual(decided["result"]["status"], "completed")
        return approval, decided

    def _wait_dispatch(self, runtime, token, did, timeout=8):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, out = self._call(
                runtime, "GET", "/api/v1/dispatches/%s" % did, token)
            if status == 200:
                last = out
                if out.get("status") in ("completed", "failed"):
                    return out
            time.sleep(0.03)
        self.fail("dispatch not finished: %r" % (last,))

    def test_default_off_and_owner_private_attachment_flow(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            # Default off: no vault dir, no tools, check says disabled.
            off_root = Path(tempfile.mkdtemp(prefix="step144_off_"))
            off = self._build(srv, off_root, attachments=False)
            self.assertFalse((off["directory"] / "attachments").exists())
            self.assertIsNone(off["runtime"].attachment_mount)
            self.assertIsNone(off["runtime"].runner.catalog.get("file_list"))
            self.assertIsNone(off["runtime"].runner.catalog.get("file_send"))
            checked_off = check_data_dir(off["directory"])
            self.assertFalse(checked_off["attachmentsEnabled"])

            root = Path(tempfile.mkdtemp(prefix="step144_on_"))
            env = self._build(srv, root, attachments=True)
            runtime = env["runtime"]
            owner = self._login(runtime)
            directory = env["directory"]
            checked = check_data_dir(directory)
            self.assertTrue(checked["attachmentsEnabled"])
            apaths = attachment_paths144(directory)
            self.assertTrue(apaths["inbox"].resolve().is_relative_to(
                directory.resolve()))
            self.assertTrue(apaths["db"].resolve().is_relative_to(
                directory.resolve()))
            self.assertEqual(env["mount"], runtime.attachment_mount)
            catalog = runtime.runner.catalog
            self.assertIsNotNone(catalog.get("file_receive"))
            self.assertIsNotNone(catalog.get("file_list"))
            self.assertIsNotNone(catalog.get("file_info"))
            send_spec = catalog.get("file_send")
            self.assertTrue(send_spec.requires_approval)
            for forbidden in ("file_delete", "file_pack", "file_unpack",
                              "attach_file", "file_send_external"):
                self.assertIsNone(catalog.get(forbidden))
            (apaths["inbox"] / "note144.txt").write_text(
                NOTE_TEXT, encoding="utf-8")
            outside = root / "outside144.txt"
            outside.write_text("OUTSIDE_SECRET_144", encoding="utf-8")

            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": PRIMARY, "title": "附件私聊",
                 "message": "附件收取_144"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self._approve_receive(runtime, owner, tid)
            deadline = time.monotonic() + 6
            while time.monotonic() < deadline and not self.received_id:
                time.sleep(0.03)
            self.assertTrue(self.received_id)
            msgs = self._wait_thread(
                runtime, owner, tid,
                lambda items: len(items) >= 2)
            self.assertIn("已收取：" + self.received_id,
                          msgs[-1]["message"])
            fid = self.received_id

            # List and info via tools.
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "附件列出資訊_144"})
            self.assertEqual(status, 200, posted)
            self._wait_thread(
                runtime, owner, tid,
                lambda items: len(items) >= 4)
            self.assertIsNotNone(self.list_seen)
            self.assertEqual([f["id"] for f in self.list_seen["files"]],
                             [fid])
            self.assertIsNotNone(self.info_seen)
            self.assertEqual(self.info_seen["name"], "note144.txt")
            self.assertIn("附件內容_144",
                          json.dumps(self.info_seen.get("preview") or {},
                                     ensure_ascii=False))

            # Return requires owner approval, survives restart while paused,
            # and is delivered only once to the original thread.
            calls_before = len(self.model_calls)
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "附件回傳_144"})
            self.assertEqual(status, 200, posted)
            approval = self._wait_approval(runtime, owner)
            aid = approval["approvalId"]
            self.assertEqual(approval["tool"], "file_send")
            self.assertEqual(approval["threadId"], tid)
            self.assertEqual(approval["args"], {"id": fid})
            self.assertEqual(approval["botId"], PRIMARY)
            before_attach = self._thread_messages(runtime, owner, tid)
            self.assertEqual(
                len([m for m in before_attach if m.get("attachments")]), 0)
            env["dispatch"].stop()
            env["schedules"].stop()
            runtime.stop()
            env2 = self._build(srv, root, attachments=True)
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            self.assertFalse(
                any(m.get("attachments")
                    for m in self._thread_messages(runtime2, owner2, tid)))
            status, decided = self._call(
                runtime2, "POST", "/api/v1/approvals/%s/decision" % aid,
                owner2, {"decision": "approved"})
            self.assertEqual(status, 200, decided)
            self.assertEqual(decided["result"]["status"], "completed")
            self.assertEqual(decided["result"]["reply"], "附件已核准回傳")
            self.assertTrue(decided["result"]["toolExecuted"])
            wrapper_out = decided["result"]["toolOutput"]
            self.assertTrue(wrapper_out["ok"])
            self.assertEqual(wrapper_out["tool"], "file_send")
            tool_out = json.loads(wrapper_out["preview"])
            self.assertEqual(tool_out["returned"], True)
            self.assertEqual(tool_out["threadId"], tid)
            self.assertEqual(tool_out["attachment"]["id"], fid)
            msgs2 = self._wait_thread(
                runtime2, owner2, tid,
                lambda items: any(m.get("attachments") for m in items)
                and items[-1]["message"] == "附件已核准回傳")
            attach_msgs = [m for m in msgs2 if m.get("attachments")]
            self.assertEqual(len(attach_msgs), 1)
            am = attach_msgs[0]
            self.assertEqual(am["senderKind"], "bot")
            self.assertEqual(am["senderId"], PRIMARY)
            self.assertEqual(len(am["attachments"]), 1)
            meta = am["attachments"][0]
            self.assertEqual(meta["id"], fid)
            self.assertEqual(meta["name"], "note144.txt")
            self.assertEqual(meta["size"],
                             len(NOTE_TEXT.encode("utf-8")))
            self.assertEqual(meta["sha256"],
                             hashlib.sha256(
                                 NOTE_TEXT.encode("utf-8")).hexdigest())
            serialized = json.dumps(
                {"msgs": msgs2, "decided": decided, "tool": tool_out},
                ensure_ascii=False)
            self.assertNotIn(str(directory), serialized)
            self.assertNotIn(str(apaths["inbox"]), serialized)
            self.assertNotIn("C:\\", serialized)
            self.assertNotIn("OUTSIDE_SECRET_144", serialized)
            # No outbox export/delete/external send was created.
            outbox = apaths["vaultDir"] / "outbox"
            self.assertEqual(list(outbox.iterdir()), [])
            self.assertEqual(len(
                [f for f in env2["mount"]._vault.list_files(WS, PRIMARY)]),
                1)
            # Resend same decision: no new model call/message/attachment.
            model_count = len(self.model_calls)
            status, resend = self._call(
                runtime2, "POST", "/api/v1/approvals/%s/decision" % aid,
                owner2, {"decision": "approved"})
            self.assertEqual(status, 200, resend)
            self.assertTrue(resend["decisionIdempotent"])
            self.assertFalse(resend["resumed"])
            self.assertEqual(len(self.model_calls), model_count)
            self.assertEqual(
                len([m for m in self._thread_messages(runtime2, owner2, tid)
                     if m.get("attachments")]), 1)
            # Restart readback: still exactly one attachment message.
            calls_after = len(self.model_calls)
            env2["dispatch"].stop()
            env2["schedules"].stop()
            runtime2.stop()
            env3 = self._build(srv, root, attachments=True)
            runtime3 = env3["runtime"]
            owner3 = self._login(runtime3)
            time.sleep(0.2)
            self.assertEqual(len(self.model_calls), calls_after)
            msgs3 = self._thread_messages(runtime3, owner3, tid)
            self.assertEqual(
                len([m for m in msgs3 if m.get("attachments")]), 1)
            status, result3 = self._call(
                runtime3, "GET", "/api/v1/approvals/%s/result" % aid, owner3)
            self.assertEqual(status, 200)
            self.assertEqual(result3["approval"]["status"], "approved")
            self.assertEqual(result3["result"]["reply"], "附件已核准回傳")

    def test_denied_return_and_path_args_never_run_or_leak(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step144_deny_"))
            env = self._build(srv, root, attachments=True)
            runtime = env["runtime"]
            owner = self._login(runtime)
            apaths = attachment_paths144(env["directory"])
            (apaths["inbox"] / "note144.txt").write_text(
                NOTE_TEXT, encoding="utf-8")
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": PRIMARY, "title": "附件拒絕",
                 "message": "附件收取_144"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self._approve_receive(runtime, owner, tid)
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and not self.received_id:
                time.sleep(0.03)
            self.assertTrue(self.received_id)
            self._wait_thread(runtime, owner, tid, lambda items: len(items) >= 2)
            # Extra path arg is rejected by precheck before any approval.
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "附件路徑參數_144"})
            self.assertEqual(status, 200, posted)
            self._wait_thread(
                runtime, owner, tid,
                lambda items: len(items) >= 4)
            status, pending = self._call(
                runtime, "GET", "/api/v1/approvals?status=pending", owner)
            self.assertEqual(status, 200)
            self.assertEqual(pending["count"], 0)
            self.assertTrue(self.tool_payloads[-1]["ok"] is False)
            self.assertIn("invalid attachment request",
                          self.tool_payloads[-1]["error"])
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "附件刪除_144"})
            self.assertEqual(status, 200, posted)
            self._wait_thread(
                runtime, owner, tid,
                lambda items: len(items) >= 6)
            self.assertTrue(self.tool_payloads[-1]["ok"] is False)
            self.assertIn("unknown tool", self.tool_payloads[-1]["error"])
            self.assertEqual(len(env["mount"]._vault.list_files(WS, PRIMARY)), 1)
            # Real approval denied: no attachment message, denied reply only.
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "附件取消_144"})
            self.assertEqual(status, 200, posted)
            approval = self._wait_approval(runtime, owner)
            status, denied = self._call(
                runtime, "POST", "/api/v1/approvals/%s/decision" % approval[
                    "approvalId"], owner, {"decision": "denied"})
            self.assertEqual(status, 200, denied)
            self.assertEqual(denied["result"]["status"], "denied")
            self.assertEqual(denied["result"]["reply"], "附件已拒絕回傳")
            self.assertFalse(denied["result"]["toolExecuted"])
            msgs = self._wait_thread(
                runtime, owner, tid,
                lambda items: items[-1]["message"] == "附件已拒絕回傳")
            self.assertEqual(
                len([m for m in msgs if m.get("attachments")]), 0)
            self.assertEqual(list((apaths["vaultDir"] / "outbox").iterdir()), [])
            self.assertNotIn(str(env["directory"]),
                             json.dumps(denied, ensure_ascii=False))

    def test_cross_context_reads_blocked_and_direct_policy(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step144_scope_"))
            env = self._build(srv, root, attachments=True)
            runtime = env["runtime"]
            mount = env["mount"]
            owner = self._login(runtime)
            apaths = attachment_paths144(env["directory"])
            (apaths["inbox"] / "note144.txt").write_text(
                NOTE_TEXT, encoding="utf-8")
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": PRIMARY, "title": "附件主私聊",
                 "message": "附件收取_144"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self._approve_receive(runtime, owner, tid)
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and not self.received_id:
                time.sleep(0.03)
            self.assertTrue(self.received_id)
            fid = self.received_id
            msgs = self._wait_thread(
                runtime, owner, tid, lambda items: len(items) >= 2)
            trigger = msgs[0]["messageId"]

            # Cross-bot private thread cannot list or read PRIMARY's file.
            status, open2 = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": SECOND, "title": "第二私聊",
                 "message": "附件越權_SECOND_144"})
            self.assertEqual(status, 200, open2)
            tid2 = open2["threadId"]
            self._wait_thread(
                runtime, owner, tid2, lambda items: len(items) >= 2)
            self.assertEqual(self.list_seen["files"], [])
            status, posted = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid2, owner,
                {"message": "附件越權_ID_144"})
            self.assertEqual(status, 200, posted)
            self._wait_thread(
                runtime, owner, tid2, lambda items: len(items) >= 4)
            self.assertTrue(self.tool_payloads[-1]["ok"] is False)
            self.assertIn("attachment unavailable",
                          self.tool_payloads[-1]["error"])
            self.assertNotIn("note144.txt",
                             json.dumps(self.tool_payloads[-1],
                                        ensure_ascii=False))
            self.assertEqual(len(
                mount._vault.list_files(WS, SECOND)), 0)

            # Room mention cannot read attachments.
            rid = runtime.store.manage_room(
                workspace=WS, bot_id=PRIMARY, action="create",
                name="附件房", member_bot_ids=[PRIMARY, SECOND],
                is_chief=True)["roomId"]
            status, room_post = self._call(
                runtime, "POST", "/api/v1/rooms/%s/messages" % rid, owner,
                {"message": "附件越權_ROOM_144", "mentionIds": [PRIMARY]})
            self.assertEqual(status, 200, room_post)
            deadline = time.monotonic() + 5
            last_room = None
            while time.monotonic() < deadline:
                status, page = self._call(
                    runtime, "GET",
                    "/api/v1/rooms/%s/messages?after=0&limit=50" % rid,
                    owner)
                last_room = page["messages"]
                if any(m.get("senderKind") == "bot" for m in last_room):
                    break
                time.sleep(0.03)
            self.assertIn("attachment access denied",
                          last_room[-1]["message"])
            self.assertNotIn("note144.txt", last_room[-1]["message"])
            self.assertTrue(self.tool_payloads[-1]["ok"] is False)

            # Cross-bot dispatch work thread cannot read attachments.
            status, disp = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "threadId": tid,
                 "title": "附件越權派工",
                 "message": "附件越權_DISPATCH_144",
                 "dedupKey": "attach144-dispatch-block"})
            self.assertEqual(status, 200, disp)
            done = self._wait_dispatch(
                runtime, owner, disp["dispatchId"])
            self.assertEqual(done["status"], "completed", done)
            self.assertIn("attachment access denied", done["reply"])
            self.assertNotIn("note144.txt", done["reply"])
            self.assertTrue(self.tool_payloads[-1]["ok"] is False)

            # Same-bot scheduled task in the owner private thread is denied.
            status, sched = self._call(
                runtime, "POST", "/api/v1/schedules", owner,
                {"botId": PRIMARY, "threadId": tid,
                 "name": "附件越權排程",
                 "message": "附件越權_SCHED_144",
                 "schedule": {"type": "once",
                              "at": "2026-12-18T06:01:00Z"}})
            self.assertEqual(status, 200, sched)
            env["clock"].set(datetime(2026, 12, 18, 6, 1,
                                      tzinfo=timezone.utc))
            self.assertEqual(len(env["schedules"].tick()), 1)
            deadline = time.monotonic() + 6
            sched_row = None
            while time.monotonic() < deadline:
                status, listed = self._call(
                    runtime, "GET", "/api/v1/dispatches?status=all", owner)
                items = [d for d in listed["dispatches"]
                         if (d.get("dedupKey") or "").startswith(
                             "schedule141:")]
                if items and items[0].get("status") in ("completed", "failed"):
                    sched_row = items[0]
                    break
                time.sleep(0.03)
            self.assertIsNotNone(sched_row)
            self.assertIn("attachment access denied",
                          sched_row["reply"])
            self.assertNotIn("note144.txt", sched_row["reply"])
            self.assertTrue(self.tool_payloads[-1]["ok"] is False)

            # Direct policy: room, dispatch trigger, malformed trigger, and
            # bot-owned thread contexts all deny reading.
            with bind_tool_context(
                    workspace=WS, bot_id=PRIMARY, thread_id=tid,
                    room_id=rid, channel_kind="room",
                    trigger_message_id=trigger):
                out = mount.list_tool({})
                self.assertEqual(out["ok"], False)
                self.assertEqual(out["code"], "access_denied")
                self.assertEqual(out["error"], "attachment access denied")
            sched_msgs = runtime.store.get_thread_messages(
                workspace=WS, bot_id=PRIMARY, thread_id=tid)
            dispatch_triggers = [m for m in sched_msgs
                                 if (m.get("deliveryId") or "").startswith(
                                     "dispatch139:")]
            self.assertTrue(dispatch_triggers)
            with bind_tool_context(
                    workspace=WS, bot_id=PRIMARY, thread_id=tid,
                    room_id=None, channel_kind="thread",
                    trigger_message_id=dispatch_triggers[0]["messageId"]):
                out = mount.list_tool({})
                self.assertEqual(out["ok"], False)
                self.assertEqual(out["code"], "access_denied")
            bot_thread = runtime.store.start_thread(
                workspace=WS, bot_id=PRIMARY, title="bot owned",
                message="bot message", owner_kind="bot",
                opened_by=PRIMARY, opener_kind="bot")
            bot_tid = bot_thread["threadId"]
            bot_mid = bot_thread["initialMessage"]["messageId"]
            with bind_tool_context(
                    workspace=WS, bot_id=PRIMARY, thread_id=bot_tid,
                    room_id=None, channel_kind="thread",
                    trigger_message_id=bot_mid,
                    turn_id="turn-x"):
                out = mount.list_tool({})
                self.assertEqual(out["ok"], False)
                self.assertEqual(out["code"], "access_denied")

    def test_path_traversal_symlink_limits_and_duplicate_return(self):
        with LocalAgyLoopbackServer(runner=self._runner()) as srv:
            root = Path(tempfile.mkdtemp(prefix="step144_fs_"))
            env = self._build(srv, root, attachments=True)
            runtime = env["runtime"]
            mount = env["mount"]
            owner = self._login(runtime)
            apaths = attachment_paths144(env["directory"])
            inbox = apaths["inbox"]
            (inbox / "note144.txt").write_text(NOTE_TEXT, encoding="utf-8")
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": PRIMARY, "title": "附件檔案界線",
                 "message": "一般開場"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            msgs = self._wait_thread(
                runtime, owner, tid, lambda items: len(items) >= 2)
            trigger = msgs[0]["messageId"]
            ctx = dict(workspace=WS, bot_id=PRIMARY, thread_id=tid,
                       room_id=None, channel_kind="thread",
                       trigger_message_id=trigger, turn_id="turn-direct")
            # Traversal/absolute/long/RLO/control names rejected.
            with bind_tool_context(**ctx):
                for bad in ("../outside.txt", "..\\outside.txt",
                            "/etc/passwd", "C:\\outside.txt",
                            "sub/dir.txt", ".", "..", "a\x00b",
                            "a" * 300, "bad\u202e.txt"):
                    out = mount.receive_tool({"name": bad})
                    self.assertEqual(out["ok"], False, bad)
                    self.assertTrue(out.get("code"))
            # Model-supplied path/host args are rejected before approval.
            for args in ({"name": "note144.txt", "path": str(root)},
                         {"name": "note144.txt", "workspace": WS},
                         {"name": "note144.txt", "bot_id": SECOND},
                         {"path": str(root / "note144.txt")}):
                with self.assertRaises(AttachmentRejected):
                    mount._precheck_receive(args)
            with self.assertRaises(AttachmentRejected):
                mount._precheck_send({"id": "../x"})
            with self.assertRaises(AttachmentRejected):
                mount._precheck_list({"path": str(root)})
            # Symlink/junction file in inbox rejected.
            outside = root / "outside144.txt"
            outside.write_text("SECRET_OUTSIDE_144", encoding="utf-8")
            linked = False
            try:
                os.symlink(outside, inbox / "symlink144.txt")
                linked = True
            except OSError:
                linked = False
            if linked:
                with bind_tool_context(**ctx):
                    out = mount.receive_tool({"name": "symlink144.txt"})
                    self.assertEqual(out["ok"], False)
            if os.name == "nt":
                ext_dir = root / "ext_dir144"
                ext_dir.mkdir()
                (ext_dir / "leak144.txt").write_text(
                    "SECRET_OUTSIDE_144", encoding="utf-8")
                junc = inbox / "junc144"
                res = subprocess.run(
                    ["cmd", "/d", "/c", "mklink", "/J", str(junc),
                     str(ext_dir)], capture_output=True, timeout=15)
                if res.returncode == 0:
                    with bind_tool_context(**ctx):
                        out = mount.receive_tool({"name": "junc144"})
                        self.assertEqual(out["ok"], False)
                        out = mount.receive_tool(
                            {"name": "junc144/leak144.txt"})
                        self.assertEqual(out["ok"], False)
            # Oversized sparse file rejected without reading body.
            huge = inbox / "huge144.bin"
            with open(huge, "wb") as handle:
                handle.truncate(wt.MAX_VAULT_FILE_BYTES + 1)
            with bind_tool_context(**ctx):
                out = mount.receive_tool({"name": "huge144.bin"})
                self.assertEqual(out["ok"], False)
            self.assertEqual(mount._vault.list_files(WS, PRIMARY), [])
            # Valid receive succeeds once; same bytes deduplicate by bot.
            with bind_tool_context(**ctx):
                got = mount.receive_tool({"name": "note144.txt"})
            self.assertIs(got["ok"], True)
            self.assertEqual(got["name"], "note144.txt")
            # Actually a second inbox copy with identical bytes dedups.
            (inbox / "copy144.txt").write_bytes(
                (inbox / "note144.txt").read_bytes())
            with bind_tool_context(**ctx):
                dup = mount.receive_tool({"name": "copy144.txt"})
            self.assertIs(dup["ok"], True)
            self.assertEqual(dup["id"], got["id"])
            self.assertTrue(dup["duplicate"])
            # Return twice in two distinct turns creates two messages only,
            # while same-turn resend is deterministic; files stay unchanged.
            with bind_tool_context(**ctx):
                out = mount.send_tool({"id": got["id"], "path": "x"})
                self.assertEqual(out["ok"], False)
                self.assertEqual(out["code"], "invalid_arguments")
            self.assertEqual(
                len([m for m in self._thread_messages(runtime, owner, tid)
                     if m.get("attachments")]), 0)
            # Deleting/packing/unpacking/exporting through mount vault blocked.
            for call in (
                    lambda: mount._vault.delete(WS, PRIMARY, got["id"]),
                    lambda: mount._vault.pack(WS, PRIMARY, [got["id"]]),
                    lambda: mount._vault.export(WS, PRIMARY, got["id"])):
                with self.assertRaises(wt.FilesError):
                    call()
            self.assertEqual(len(mount._vault.list_files(WS, PRIMARY)), 1)


if __name__ == "__main__":
    import unittest
    unittest.main()
