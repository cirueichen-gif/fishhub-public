"""Step 140: trusted per-bot model bindings, routing, approval, usage, restart."""
from contextlib import closing
import http.client
import json
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
import time
from unittest import TestCase

from collab68 import CollabStore
from fishhub_standalone138 import (
    WorkDispatch139,
    check_data_dir,
    initialize_data_dir,
    lock_path,
    load_config,
    set_bot_model_data,
    state_paths,
)
from host_assembly135 import assemble_thread_host135
from host_auth72 import HostLogins
from live_model74 import LocalAgyLoopbackServer
from model_security136 import ModelEndpointDenied136
from model_settings140 import build_bot_registries140
from startup89 import WorkspaceBusy, WorkspaceLock
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from workflow_host71 import WorkflowHost

ROOT = Path(__file__).resolve().parent
CLI = ROOT / "fishhub138.py"
WS = "home"
OWNER = "cmeow"
PRIMARY = "miki-local"
SECOND = "worker-2"
SECOND_NAME = "第二小幫手"
PASSPHRASE = "correct-horse-battery-pass"


class Step140Tests(TestCase):
    def _primary_runner(self, calls):
        def runner(model_str, messages):
            last = messages[-1]["content"]
            calls.append({"model": model_str, "last": last})
            if "[APPROVED_TOOL_RESULT]" in last:
                return {"reply": "primary 審批後完成",
                        "model": "fake-primary-high",
                        "usage": {"prompt_tokens": 9, "completion_tokens": 3}}
            if "[HUMAN_DECISION]" in last:
                return {"reply": "primary 已拒絕", "model": "fake-primary-high",
                        "usage": {"prompt_tokens": 8, "completion_tokens": 2}}
            if "主要審批" in last:
                return {"reply": json.dumps({
                    "type": "tool_call", "tool": "create_options_card",
                    "args": {"title": "主要審批", "options": ["核准", "拒絕"]},
                }, ensure_ascii=False), "model": "fake-primary-high",
                    "usage": {"prompt_tokens": 7, "completion_tokens": 2}}
            if "[指派給 第二小幫手]" in last:
                return {"reply": "default-route reply",
                        "model": "fake-primary-high",
                        "usage": {"prompt_tokens": 11, "completion_tokens": 4}}
            return {"reply": "primary 模型回覆。", "model": "fake-primary-high",
                    "usage": {"prompt_tokens": 5, "completion_tokens": 1}}
        return runner

    def _worker_runner(self, calls):
        def runner(model_str, messages):
            last = messages[-1]["content"]
            calls.append({"model": model_str, "last": last})
            if "[APPROVED_TOOL_RESULT]" in last:
                return {"reply": "worker 審批後完成。",
                        "model": "fake-worker-high",
                        "usage": {"prompt_tokens": 16, "completion_tokens": 6,
                                  "prompt_cache_hit_tokens": 1}}
            if "[HUMAN_DECISION]" in last:
                return {"reply": "worker 已拒絕。", "model": "fake-worker-high",
                        "usage": {"prompt_tokens": 10, "completion_tokens": 3}}
            if "需要審批" in last:
                return {"reply": json.dumps({
                    "type": "tool_call", "tool": "create_options_card",
                    "args": {"title": "worker 審批", "options": ["核准", "拒絕"]},
                }, ensure_ascii=False), "model": "fake-worker-high",
                    "usage": {"prompt_tokens": 12, "completion_tokens": 3,
                              "prompt_cache_hit_tokens": 0}}
            if "WORKER-ONLY" in last or "[指派給 第二小幫手]" in last:
                return {"reply": "worker 模型回覆。", "model": "fake-worker-high",
                        "usage": {"prompt_tokens": 14, "completion_tokens": 5,
                                  "prompt_cache_hit_tokens": 0}}
            return {"reply": "worker 一般回覆。", "model": "fake-worker-high",
                    "usage": {"prompt_tokens": 6, "completion_tokens": 2}}
        return runner

    def _write_models(self, root, primary_srv, worker_srv, *, remote=False):
        profiles = [
            {"id": "primary-prof", "baseUrl": primary_srv.base_url,
             "model": "fake-primary-high", "priority": 1, "tier": "standard",
             "keyRef": ""},
            {"id": "worker-prof", "baseUrl": worker_srv.base_url,
             "model": "fake-worker-high", "priority": 2, "tier": "standard",
             "keyRef": ""},
        ]
        if remote:
            profiles.append({
                "id": "remote-prof", "baseUrl": "https://api.example.com/v1",
                "model": "remote-model", "priority": 3, "tier": "standard",
                "keyRef": ""})
        path = root / ("models_" + str(time.monotonic_ns()) + ".json")
        path.write_text(json.dumps(profiles, ensure_ascii=False), encoding="utf-8")
        return path

    def _build_runtime(self, srv_unused, data_dir):
        directory, config = load_config(data_dir)
        paths = state_paths(directory)
        ws = config["workspace"]
        bot_ids = [e["id"] for e in config["bots"]]
        logins = HostLogins({ws: paths["team"]})
        bot_registries, policy, bindings = build_bot_registries140(config)
        runtime = assemble_thread_host135(
            workspace=ws, owner_id=config["owner"]["id"],
            owner_name=config["owner"]["name"],
            bot_id=None if len(bot_ids) > 1 else config["bot"]["id"],
            bot_ids=bot_ids if len(bot_ids) > 1 else None,
            logins=logins, registry=None, bot_registries=bot_registries,
            allow_remote=config["security"]["allowRemote"],
            allowed_remote_destinations=config["security"]["allowedRemoteDestinations"],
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
        runtime.start()
        dispatch.start()
        self.addCleanup(dispatch.stop)
        self.addCleanup(runtime.stop)
        return {"directory": directory, "config": config, "paths": paths,
                "runtime": runtime, "dispatch": dispatch, "bindings": bindings,
                "policy": policy}

    def _make_env(self, primary_srv, worker_srv, *, bot_models="per-bot",
                  data_dir=None):
        root = data_dir.parent if data_dir is not None else Path(
            mkdtemp(prefix="step140_"))
        if data_dir is None:
            models = self._write_models(root, primary_srv, worker_srv)
            if bot_models == "per-bot":
                mapping = {PRIMARY: "primary-prof", SECOND: "worker-prof"}
            else:
                mapping = None
            data_dir = root / "data"
            initialize_data_dir(
                data_dir=data_dir, workspace=WS, owner_id=OWNER,
                owner_name="吸貓", bot_id=PRIMARY, bot_name="本地未晞",
                extra_bots=[{"id": SECOND, "name": SECOND_NAME}],
                models_path=models, passphrase=PASSPHRASE, port=0,
                bot_models=mapping)
        return self._build_runtime(None, data_dir)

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

    def _wait_messages(self, runtime, token, tid, count, timeout=5):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, page = self._call(
                runtime, "GET",
                "/api/v1/threads/%s/messages?after=0&limit=200" % tid, token)
            if status == 200:
                last = page
                if len(page["messages"]) >= count:
                    return page["messages"]
            time.sleep(0.03)
        self.fail("messages did not arrive: %r" % (last,))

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

    def _usage(self, runtime, token, tid):
        status, out = self._call(
            runtime, "GET", "/api/v1/threads/%s/usage" % tid, token)
        self.assertEqual(status, 200, out)
        return out

    def test_per_bot_models_dispatch_approval_restart_usage_and_trusted_setting(self):
        primary_calls, worker_calls = [], []
        with LocalAgyLoopbackServer(
                runner=self._primary_runner(primary_calls)) as primary_srv, \
             LocalAgyLoopbackServer(
                runner=self._worker_runner(worker_calls)) as worker_srv:
            env = self._make_env(primary_srv, worker_srv)
            checked = check_data_dir(env["directory"])
            self.assertTrue(checked["perBotModels"])
            self.assertEqual(
                checked["botModelBindings"][PRIMARY]["profileId"], "primary-prof")
            self.assertEqual(
                checked["botModelBindings"][SECOND]["profileId"], "worker-prof")
            self.assertEqual(
                checked["botModelBindings"][PRIMARY]["candidateIds"],
                ["primary-prof"])
            self.assertEqual(
                checked["botModelBindings"][SECOND]["candidateIds"],
                ["worker-prof"])
            runtime = env["runtime"]
            owner = self._login(runtime)
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": PRIMARY, "title": "主要模型",
                 "message": "PRIMARY_PRIVATE 使用主要模型"})
            self.assertEqual(status, 200, opened)
            tid_a = opened["threadId"]
            messages_a = self._wait_messages(runtime, owner, tid_a, 2)
            self.assertEqual(messages_a[1]["message"], "primary 模型回覆。")
            self.assertEqual(len(primary_calls), 1)
            self.assertEqual(len(worker_calls), 0)
            self.assertEqual(primary_calls[0]["model"], "fake-primary-high")
            usage_a = self._usage(runtime, owner, tid_a)
            self.assertEqual(usage_a["usage"]["calls"][0]["providerId"],
                             "primary-prof")
            self.assertEqual(usage_a["usage"]["calls"][0]["model"],
                             "fake-primary-high")

            # Trusted dispatch to SECOND routes only to worker-profile model.
            status, created = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "threadId": tid_a,
                 "title": "每 bot 模型派工", "message": "WORKER-ONLY 任務",
                 "dedupKey": "model-test-1"})
            self.assertEqual(status, 200, created)
            did = created["dispatchId"]
            tid_w = created["threadId"]
            done = self._wait_dispatch(runtime, owner, did, ("completed",))
            self.assertEqual(done["dispatch"]["reply"], "worker 模型回覆。")
            self.assertEqual(done["sourceDeliveryStatus"], "delivered")
            self.assertEqual(len(worker_calls), 1)
            self.assertEqual(worker_calls[0]["model"], "fake-worker-high")
            self.assertEqual(len(primary_calls), 1)
            self.assertNotIn("WORKER-ONLY", primary_calls[0]["last"])
            usage_w = self._usage(runtime, owner, tid_w)
            self.assertEqual(usage_w["member"], SECOND)
            self.assertEqual(usage_w["usage"]["calls"][0]["providerId"],
                             "worker-prof")
            self.assertEqual(usage_w["usage"]["calls"][0]["model"],
                             "fake-worker-high")
            self.assertEqual(
                (usage_w["usage"]["totals"]["input"],
                 usage_w["usage"]["totals"]["output"]), (14, 5))
            messages_a = self._wait_messages(runtime, owner, tid_a, 3)
            self.assertEqual(messages_a[2]["senderId"], SECOND)

            # HTTP body cannot choose model/profile.
            for extra in ({"modelProfile": "primary-prof"},
                          {"model": "fake-primary-high"},
                          {"profileId": "primary-prof"}):
                status, out = self._call(
                    runtime, "POST", "/api/v1/dispatches", owner,
                    {"botId": SECOND, "threadId": tid_a, "message": "x", **extra})
                self.assertEqual((status, out["error"]),
                                 (400, "unexpected fields"))
            self.assertEqual(len(worker_calls), 1)
            self.assertEqual(len(primary_calls), 1)

            # Approval on SECOND uses worker model and survives restart.
            status, created = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "threadId": tid_a,
                 "title": "worker 審批", "message": "需要審批",
                 "dedupKey": "model-approval-1"})
            self.assertEqual(status, 200, created)
            did2 = created["dispatchId"]
            tid_w2 = created["threadId"]
            paused = self._wait_dispatch(runtime, owner, did2, ("paused",))
            aid = paused["dispatch"]["approvalId"]
            self.assertTrue(aid)
            self.assertEqual(len(worker_calls), 2)
            self.assertEqual(len(primary_calls), 1)
            # set-bot-model requires stopped host.
            held_lock = WorkspaceLock(
                lock_path(env["directory"])).acquire()
            try:
                with self.assertRaises(WorkspaceBusy):
                    set_bot_model_data(env["directory"], PRIMARY, "worker-prof")
            finally:
                held_lock.release()
            env["dispatch"].stop()
            runtime.stop()
            env2 = self._make_env(primary_srv, worker_srv,
                                  data_dir=env["directory"])
            runtime2 = env2["runtime"]
            owner2 = self._login(runtime2)
            status, reopened = self._call(
                runtime2, "GET", "/api/v1/dispatches/%s" % did2, owner2)
            self.assertEqual(status, 200)
            self.assertEqual(reopened["status"], "paused")
            self.assertEqual(reopened["dispatch"]["approvalId"], aid)
            status, decided = self._call(
                runtime2, "POST", "/api/v1/approvals/%s/decision" % aid,
                owner2, {"decision": "approved", "selectedOption": "核准"})
            self.assertEqual(status, 200, decided)
            self.assertEqual(decided["result"]["reply"], "worker 審批後完成。")
            done2 = self._wait_dispatch(runtime2, owner2, did2, ("completed",))
            self.assertEqual(done2["sourceDeliveryStatus"], "delivered")
            self.assertEqual(len(worker_calls), 3)
            self.assertEqual(len(primary_calls), 1)
            self.assertEqual(worker_calls[-1]["model"], "fake-worker-high")
            usage_w2 = self._usage(runtime2, owner2, tid_w2)
            self.assertEqual(len(usage_w2["usage"]["calls"]), 2)
            self.assertEqual({c["providerId"] for c in usage_w2["usage"]["calls"]},
                             {"worker-prof"})
            self.assertEqual(
                (usage_w2["usage"]["totals"]["input"],
                 usage_w2["usage"]["totals"]["output"]), (28, 9))
            self.assertEqual(len(self._usage(
                runtime2, owner2, tid_a)["usage"]["calls"]), 1)
            self.assertEqual(len(self._usage(
                runtime2, owner2, tid_w)["usage"]["calls"]), 1)
            self.assertEqual(len(self._messages_safe(
                runtime2, owner2, tid_a)), 4)

            # Restart readback keeps per-bot binding and no duplicate usage.
            env2["dispatch"].stop()
            runtime2.stop()
            env3 = self._make_env(primary_srv, worker_srv,
                                  data_dir=env["directory"])
            runtime3 = env3["runtime"]
            owner3 = self._login(runtime3)
            status, readback = self._call(
                runtime3, "GET", "/api/v1/dispatches/%s" % did2, owner3)
            self.assertEqual(status, 200)
            self.assertEqual(readback["status"], "completed")
            self.assertEqual(readback["sourceDeliveryStatus"], "delivered")
            self.assertEqual(len(worker_calls), 3)
            self.assertEqual(len(primary_calls), 1)
            self.assertEqual(len(self._usage(
                runtime3, owner3, tid_w2)["usage"]["calls"]), 2)

            # Trusted CLI updates PRIMARY's profile only after stop; restart
            # then routes PRIMARY to worker model (no HTTP model selection).
            env3["dispatch"].stop()
            runtime3.stop()
            proc = subprocess.run(
                [sys.executable, "-B", str(CLI), "set-bot-model",
                 "--data-dir", str(env["directory"]),
                 "--bot-id", PRIMARY, "--model-profile", "worker-prof"],
                cwd=str(ROOT), capture_output=True, text=True, timeout=30)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            out = json.loads(proc.stdout.strip().splitlines()[-1])
            self.assertEqual(out["event"], "bot-model-updated")
            self.assertEqual(out["modelProfile"], "worker-prof")
            self.assertTrue(out["restartRequired"])
            loaded_dir, config = load_config(env["directory"])
            primary_entry = next(b for b in config["bots"]
                                 if b["id"] == PRIMARY)
            self.assertEqual(primary_entry["modelProfile"], "worker-prof")
            env4 = self._make_env(primary_srv, worker_srv,
                                  data_dir=env["directory"])
            runtime4 = env4["runtime"]
            owner4 = self._login(runtime4)
            status, opened2 = self._call(
                runtime4, "POST", "/api/v1/threads", owner4,
                {"botId": PRIMARY, "title": "改綁模型",
                 "message": "改用 worker 模型"})
            self.assertEqual(status, 200, opened2)
            tid_new = opened2["threadId"]
            msgs = self._wait_messages(runtime4, owner4, tid_new, 2)
            self.assertEqual(msgs[1]["message"], "worker 一般回覆。")
            self.assertEqual(len(primary_calls), 1)
            self.assertEqual(len(worker_calls), 4)
            usage_new = self._usage(runtime4, owner4, tid_new)
            self.assertEqual(usage_new["usage"]["calls"][0]["providerId"],
                             "worker-prof")

    def _messages_safe(self, runtime, token, tid):
        status, page = self._call(
            runtime, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=200" % tid, token)
        self.assertEqual(status, 200, page)
        return page["messages"]

    def test_default_compatibility_unknown_profile_and_remote_policy(self):
        primary_calls, worker_calls = [], []
        with LocalAgyLoopbackServer(
                runner=self._primary_runner(primary_calls)) as primary_srv, \
             LocalAgyLoopbackServer(
                runner=self._worker_runner(worker_calls)) as worker_srv:
            env = self._make_env(primary_srv, worker_srv, bot_models="default")
            checked = check_data_dir(env["directory"])
            self.assertTrue(checked["botModelBindings"][PRIMARY]["default"])
            self.assertTrue(checked["botModelBindings"][SECOND]["default"])
            self.assertEqual(
                checked["botModelBindings"][PRIMARY]["candidateIds"],
                ["primary-prof", "worker-prof"])
            self.assertEqual(
                checked["botModelBindings"][SECOND]["candidateIds"],
                ["primary-prof", "worker-prof"])
            runtime = env["runtime"]
            owner = self._login(runtime)
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": PRIMARY, "title": "預設相容",
                 "message": "預設模型路由"})
            self.assertEqual(status, 200, opened)
            self._wait_messages(runtime, owner, opened["threadId"], 2)
            self.assertEqual(len(primary_calls), 1)
            self.assertEqual(len(worker_calls), 0)
            # Default dispatch uses existing global priority order (primary-prof).
            status, created = self._call(
                runtime, "POST", "/api/v1/dispatches", owner,
                {"botId": SECOND, "title": "預設派工",
                 "message": "default-route task", "dedupKey": "default-1"})
            self.assertEqual(status, 200, created)
            done = self._wait_dispatch(runtime, owner, created["dispatchId"],
                                       ("completed",))
            self.assertEqual(done["dispatch"]["reply"], "default-route reply")
            self.assertEqual(len(primary_calls), 2)
            self.assertEqual(len(worker_calls), 0)
            usage = self._usage(runtime, owner, created["threadId"])
            self.assertEqual(usage["usage"]["calls"][0]["providerId"],
                             "primary-prof")

        # Unknown per-bot profile rejected before creating any data directory.
        root = Path(mkdtemp(prefix="step140_bad_"))
        models = root / "models.json"
        models.write_text(json.dumps([{
            "id": "only", "baseUrl": "http://127.0.0.1:9/v1",
            "model": "fake-model",
        }]), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "unknown model profile"):
            initialize_data_dir(
                data_dir=root / "unknown-data", workspace=WS,
                owner_id=OWNER, owner_name="吸貓", bot_id=PRIMARY,
                bot_name="本地未晞", extra_bots=[{"id": SECOND, "name": SECOND_NAME}],
                models_path=models, passphrase=PASSPHRASE,
                bot_models={SECOND: "missing-prof"})
        self.assertFalse((root / "unknown-data").exists())
        # Unknown bot id in bot_models rejected.
        with self.assertRaisesRegex(ValueError, "unknown bot"):
            initialize_data_dir(
                data_dir=root / "unknown-bot-data", workspace=WS,
                owner_id=OWNER, owner_name="吸貓", bot_id=PRIMARY,
                bot_name="本地未晞", models_path=models,
                passphrase=PASSPHRASE,
                bot_models={"not-a-bot": "only"})
        self.assertFalse((root / "unknown-bot-data").exists())
        # Same connection policy applies to per-bot remote profiles.
        remote_models = root / "remote_models.json"
        remote_models.write_text(json.dumps([
            {"id": "local-prof", "baseUrl": "http://127.0.0.1:9/v1",
             "model": "fake-model"},
            {"id": "remote-prof", "baseUrl": "https://api.example.com/v1",
             "model": "remote-model"}], ensure_ascii=False), encoding="utf-8")
        with self.assertRaises(ModelEndpointDenied136):
            initialize_data_dir(
                data_dir=root / "remote-denied", workspace=WS,
                owner_id=OWNER, owner_name="吸貓", bot_id=PRIMARY,
                bot_name="本地未晞", models_path=remote_models,
                passphrase=PASSPHRASE,
                bot_models={PRIMARY: "remote-prof"})
        self.assertFalse((root / "remote-denied").exists())
        with self.assertRaisesRegex(ValueError, "REMOTE_HTTPS_DESTINATIONS_REQUIRED"):
            initialize_data_dir(
                data_dir=root / "remote-no-dest", workspace=WS,
                owner_id=OWNER, owner_name="吸貓", bot_id=PRIMARY,
                bot_name="本地未晞", models_path=remote_models,
                passphrase=PASSPHRASE, allow_remote=True,
                bot_models={PRIMARY: "remote-prof"})
        self.assertFalse((root / "remote-no-dest").exists())
        ok = initialize_data_dir(
            data_dir=root / "remote-allowed", workspace=WS,
            owner_id=OWNER, owner_name="吸貓", bot_id=PRIMARY,
            bot_name="本地未晞", models_path=remote_models,
            passphrase=PASSPHRASE, allow_remote=True,
            allowed_remote_destinations=["https://api.example.com"],
            bot_models={PRIMARY: "remote-prof"})
        self.assertTrue(ok["ok"])
        checked = check_data_dir(root / "remote-allowed")
        self.assertEqual(
            checked["botModelBindings"][PRIMARY]["profileId"], "remote-prof")
        self.assertTrue(checked["security"]["allowRemote"])


if __name__ == "__main__":
    import unittest
    unittest.main()
