"""Unit & integration tests for Step 75: NotificationStore75, CrashRecoveryCoordinator75, HeadlessDaemon75."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest import mock
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from core import Hub
from daemon_host75 import (
    CrashRecoveryCoordinator75,
    HeadlessDaemon75,
    HostLogins75,
    NotificationStore75,
)
from results57 import Results
from tasks import Tasks
from team_gov67 import TeamGovStore
from toolwaits60 import Context, WaitTools, Waits60
from triggers64 import TriggerStore
from workflow_host71 import WorkflowHost


def _http_json(url, *, method="GET", headers=None, body=None):
    data = None if body is None else (body if isinstance(body, bytes) else json.dumps(body).encode("utf-8"))
    hdrs = dict(headers or {})
    if data is not None and "Content-Type" not in hdrs:
        hdrs["Content-Type"] = "application/json"
    req = Request(url, data=data, headers=hdrs, method=method)
    try:
        with urlopen(req, timeout=5.0) as resp:
            raw = resp.read()
            return resp.status, dict(resp.headers), json.loads(raw.decode("utf-8")), raw.decode("utf-8")
    except HTTPError as err:
        raw = err.read()
        text = raw.decode("utf-8", errors="replace")
        return err.code, dict(err.headers), json.loads(text), text


def _until(pred, timeout=4.0, step=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(step)
    return False


class TempWorkspaceMixin:
    def make_temp_dir(self):
        d = Path(tempfile.mkdtemp(prefix="fishhub75_"))
        self.addCleanup(lambda: shutil.rmtree(d, ignore_errors=False))
        return d

    def init_team_workspace(self, db_path, workspace, bots=("alice", "bob")):
        team = TeamGovStore(db_path)
        for b in bots:
            team.register_bot(bot_id=b, name=b.title())
        team.register_engine(instance_id="local", name="Local", models=["m1"])
        WorkflowHost({workspace: db_path}, lambda ctx: ctx)
        return db_path


class NotificationStoreTests(TempWorkspaceMixin, unittest.TestCase):
    def test_persist_mode_and_path_validation(self):
        root = self.make_temp_dir()
        for bad in (":memory:", "file:test?mode=memory", "../escape.db", str(root)):
            with self.assertRaises(ValueError):
                NotificationStore75(bad)

        db_path = root / "notifs.db"
        store = NotificationStore75(db_path)
        with closing(store._connect()) as db:
            mode = db.execute("PRAGMA journal_mode").fetchone()[0]
            self.assertEqual(str(mode).lower(), "persist")

    def test_idempotency_isolation_and_persistence(self):
        root = self.make_temp_dir()
        db_path = root / "notifs.db"
        store = NotificationStore75(db_path)

        first = store.record(
            workspace="east",
            bot_id="alice",
            dedup_id="evt-1",
            source="trigger",
            kind="webhook",
            title="Build Done",
            body="All checks passed",
            payload={"delivery_id": "evt-1"},
        )
        self.assertTrue(first["created"])

        dup = store.record(
            workspace="east",
            bot_id="alice",
            dedup_id="evt-1",
            source="trigger",
            kind="webhook",
            title="Build Done Again",
            body="Duplicate",
        )
        self.assertFalse(dup["created"])
        self.assertEqual(dup["id"], first["id"])

        other_ws = store.record(
            workspace="west",
            bot_id="alice",
            dedup_id="evt-1",
            source="trigger",
            kind="webhook",
            title="West Build",
            body="Separate workspace",
        )
        self.assertTrue(other_ws["created"])
        self.assertNotEqual(other_ws["id"], first["id"])

        other_bot = store.record(
            workspace="east",
            bot_id="bob",
            dedup_id="evt-2",
            source="waits60",
            kind="check_back",
            title="Bob Check",
            body="Ping bob",
        )
        self.assertTrue(other_bot["created"])

        # Reopen store from disk
        reopened = NotificationStore75(db_path)
        alice_east = reopened.list_unread("east", "alice")
        self.assertEqual([n["id"] for n in alice_east], [first["id"]])
        self.assertEqual([n["id"] for n in reopened.list_unread("west", "alice")], [other_ws["id"]])
        self.assertEqual([n["id"] for n in reopened.list_unread("east", "bob")], [other_bot["id"]])

        # Cross-bot and cross-workspace ack MUST fail
        self.assertFalse(reopened.ack("east", "bob", first["id"]))
        self.assertFalse(reopened.ack("west", "alice", first["id"]))
        self.assertEqual(len(reopened.list_unread("east", "alice")), 1)

        # Owner ack succeeds once and is idempotent-false afterwards
        self.assertTrue(reopened.ack("east", "alice", first["id"]))
        self.assertFalse(reopened.ack("east", "alice", first["id"]))
        self.assertEqual(reopened.list_unread("east", "alice"), [])

    def test_secret_scanning_blocks_leaks(self):
        root = self.make_temp_dir()
        db_path = root / "notifs.db"
        store = NotificationStore75(db_path)

        secret_cases = [
            {"title": "sk-live-abcdef1234567890", "body": "ok", "payload": None},
            {"title": "ok", "body": "Bearer eyJhbGciOiJIUzI1NiJ9.abcdef", "payload": None},
            {"title": "ok", "body": "password=hunter2", "payload": None},
            {"title": "ok", "body": "密碼：mysecret99", "payload": None},
            {"title": "ok", "body": "safe", "payload": {"api_key": "secretvalue1234"}},
            {"title": "ok", "body": "safe", "payload": {"nested": ["ghp_1234567890abcdef"]}},
        ]
        for idx, case in enumerate(secret_cases):
            with self.subTest(idx=idx):
                with self.assertRaises(ValueError):
                    store.record(
                        workspace="east",
                        bot_id="alice",
                        dedup_id=f"sec-{idx}",
                        source="trigger",
                        kind="webhook",
                        title=case["title"],
                        body=case["body"],
                        payload=case["payload"],
                    )
        self.assertEqual(store.list_unread("east", "alice"), [])

        # Placeholders must still be allowed
        ok = store.record(
            workspace="east",
            bot_id="alice",
            dedup_id="safe-1",
            source="trigger",
            kind="webhook",
            title="Config",
            body="Using env:OPENAI_API_KEY",
            payload={"token": "[REDACTED]"},
        )
        self.assertTrue(ok["created"])


class CrashRecoveryCoordinatorTests(TempWorkspaceMixin, unittest.TestCase):
    def _open_hub(self, path):
        h = Hub(str(path), {"w1": lambda _: True, "w2": lambda _: True})
        h.db.execute("PRAGMA journal_mode=PERSIST")
        self.addCleanup(h.db.close)
        return h

    def test_reconcile_confirmed_uncertain_live_and_never_started(self):
        root = self.make_temp_dir()
        hub = self._open_hub(root / "hub.db")
        tasks = Tasks(hub)
        results = Results(hub)

        tasks.add("j_conf", "confirmed")
        tasks.add("j_conf_next", "confirmed child", ["j_conf"])
        tasks.add("j_unc", "uncertain")
        tasks.add("j_unc_next", "uncertain child", ["j_unc"])
        tasks.add("j_never", "never started")
        tasks.add("j_live", "still running")

        self.assertTrue(hub.claim("j_conf", "w1"))
        self.assertTrue(results.publish("j_conf", "w1", 1, "committed-text"))
        self.assertTrue(hub.claim("j_unc", "w1"))
        self.assertTrue(hub.claim("j_never", "w1"))
        self.assertTrue(hub.claim("j_live", "w2"))

        def probe(job, worker, attempt):
            if job == "j_live":
                return False
            if job == "j_never":
                return "never_started"
            return True

        coord = CrashRecoveryCoordinator75(hub, results, is_worker_stopped=probe)
        summary = coord.reconcile_interrupted()

        self.assertEqual(summary["confirmed"], ["j_conf"])
        self.assertEqual(summary["uncertain"], ["j_unc"])
        self.assertEqual(summary["never_started"], ["j_never"])
        self.assertEqual(summary["live_or_skipped"], ["j_live"])

        states = {r["id"]: r["state"] for r in tasks.listing()}
        self.assertEqual(states["j_conf"], "done")
        self.assertEqual(states["j_conf_next"], "ready")
        self.assertEqual(states["j_unc"], "unknown")
        self.assertEqual(states["j_unc_next"], "ready")
        self.assertEqual(states["j_never"], "ready")
        self.assertEqual(states["j_live"], "busy")

        # Re-running reconcile_interrupted keeps j_unc as unknown and j_live as busy
        summary2 = coord.reconcile_interrupted()
        self.assertEqual(summary2["uncertain"], ["j_unc"])
        self.assertEqual(summary2["live_or_skipped"], ["j_live"])

        # Downstream of j_conf can run; j_unc_next remains blocked; j_never can retry
        self.assertTrue(hub.claim("j_conf_next", "w2"))
        self.assertFalse(hub.claim("j_unc_next", "w2"))
        self.assertFalse(hub.claim("j_unc", "w2"))
        self.assertTrue(hub.claim("j_never", "w2"))


class HeadlessDaemonTests(TempWorkspaceMixin, unittest.TestCase):
    def test_loopback_validation(self):
        root = self.make_temp_dir()
        notif_path = root / "notifs.db"
        with self.assertRaises(ValueError):
            HeadlessDaemon75(
                host="0.0.0.0",
                authenticate=lambda t: ("east", "alice"),
                notification_store=notif_path,
            )

    def test_webhooks_idempotency_no_echo_and_bearer_isolation(self):
        root = self.make_temp_dir()
        east_db = self.init_team_workspace(root / "east.db", "east", ("alice", "bob"))
        west_db = self.init_team_workspace(root / "west.db", "west", ("alice",))
        notif_db = root / "notifs.db"
        trig_db = root / "triggers.db"

        now = [1000]
        logins = HostLogins75({"east": east_db, "west": west_db}, clock=lambda: now[0])
        alice_token = logins.issue("east", "alice", ttl_seconds=60)
        bob_token = logins.issue("east", "bob", ttl_seconds=60)
        west_token = logins.issue("west", "alice", ttl_seconds=60)

        triggers = TriggerStore(trig_db)
        hook = triggers.create(
            workspace="east",
            bot_id="alice",
            spec={
                "when": "webhook",
                "name": "Deploy Hook",
                "instructions": "Run deploy check",
                "webhook_event_types": ["deploy"],
            },
        )
        hook_token = hook["webhookToken"]

        daemon = HeadlessDaemon75(
            host="127.0.0.1",
            port=0,
            authenticate=logins.authenticate,
            notification_store=notif_db,
            trigger_store=triggers,
            poll_interval=0.03,
        )

        before_threads = {t.ident for t in threading.enumerate()}
        with daemon as d:
            # 1. GET /health (JSON, no HTML)
            status, hdrs, data, raw = _http_json(f"{d.base_url}/health")
            self.assertEqual(status, 200)
            self.assertEqual(data, {"ok": True, "running": True})
            self.assertIn("application/json", hdrs.get("Content-Type", ""))
            self.assertNotIn("<html", raw.lower())

            # Unknown path returns JSON 404 (zero HTML)
            status404, hdrs404, data404, raw404 = _http_json(f"{d.base_url}/does-not-exist")
            self.assertEqual(status404, 404)
            self.assertIn("application/json", hdrs404.get("Content-Type", ""))
            self.assertNotIn("<html", raw404.lower())

            # 2. Webhook bad token -> 401 and zero echo
            bad_tok = "WRONG-SECRET-TOKEN-999"
            st, _, err, raw = _http_json(
                f"{d.base_url}/webhooks/east",
                method="POST",
                headers={"X-Webhook-Token": bad_tok, "X-Delivery-Id": "deliv-bad"},
                body={"event_type": "deploy", "ref": "main"},
            )
            self.assertEqual(st, 401)
            self.assertNotIn(bad_tok, raw)

            # Wrong workspace with valid east token -> 401 and zero echo
            st, _, err, raw = _http_json(
                f"{d.base_url}/webhooks/west",
                method="POST",
                headers={"X-Webhook-Token": hook_token, "X-Delivery-Id": "deliv-wrong-ws"},
                body={"event_type": "deploy"},
            )
            self.assertEqual(st, 401)
            self.assertNotIn(hook_token, raw)

            # Malformed JSON or secret payload -> 400 and zero echo
            st, _, _, raw = _http_json(
                f"{d.base_url}/webhooks/east",
                method="POST",
                headers={"X-Webhook-Token": hook_token, "X-Delivery-Id": "deliv-malformed"},
                body=b"{not-json",
            )
            self.assertEqual(st, 400)
            self.assertNotIn(hook_token, raw)

            st, _, _, raw = _http_json(
                f"{d.base_url}/webhooks/east",
                method="POST",
                headers={"X-Webhook-Token": hook_token, "X-Delivery-Id": "deliv-secret"},
                body={"event_type": "deploy", "token": "sk-live-secret99999999"},
            )
            self.assertEqual(st, 400)
            self.assertNotIn(hook_token, raw)
            self.assertNotIn("sk-live-secret99999999", raw)

            # 3. Valid webhook delivery -> 200 & persisted notification
            st, _, res1, _ = _http_json(
                f"{d.base_url}/webhooks/east",
                method="POST",
                headers={"X-Webhook-Token": hook_token, "X-Delivery-Id": "deliv-1"},
                body={"event_type": "deploy", "sha": "abc123"},
            )
            self.assertEqual(st, 200)
            self.assertEqual(res1["fired"], 1)
            self.assertEqual(len(res1["notifications"]), 1)

            # Idempotent resend with same X-Delivery-Id -> 200, 0 new fires/notifications
            st, _, res2, _ = _http_json(
                f"{d.base_url}/webhooks/east",
                method="POST",
                headers={"X-Webhook-Token": hook_token, "X-Delivery-Id": "deliv-1"},
                body={"event_type": "deploy", "sha": "abc123"},
            )
            self.assertEqual(st, 200)
            self.assertEqual(res2["fired"], 0)
            self.assertEqual(res2["notifications"], [])

            # 4. Bearer token isolation & unauthenticated rejection
            for bad_auth in ({}, {"Authorization": "Basic abc"}, {"Authorization": "Bearer wrong"}):
                st, _, err, _ = _http_json(f"{d.base_url}/notifications", headers=bad_auth)
                self.assertEqual(st, 401)
                self.assertEqual(err, {"error": "login unavailable"})

            # Alice sees 1 notification; Bob & West Alice see 0
            st, _, alice_list, _ = _http_json(
                f"{d.base_url}/notifications",
                headers={"Authorization": f"Bearer {alice_token}"},
            )
            self.assertEqual(st, 200)
            self.assertEqual(len(alice_list["notifications"]), 1)
            nid = alice_list["notifications"][0]["id"]

            for other_tok in (bob_token, west_token):
                st, _, other_list, _ = _http_json(
                    f"{d.base_url}/notifications",
                    headers={"Authorization": f"Bearer {other_tok}"},
                )
                self.assertEqual(st, 200)
                self.assertEqual(other_list["notifications"], [])

                st_ack, _, _, _ = _http_json(
                    f"{d.base_url}/notifications/ack",
                    method="POST",
                    headers={"Authorization": f"Bearer {other_tok}"},
                    body={"notification_id": nid},
                )
                self.assertEqual(st_ack, 404)

            # Alice acks her notification
            st, _, ack_res, _ = _http_json(
                f"{d.base_url}/notifications/ack",
                method="POST",
                headers={"Authorization": f"Bearer {alice_token}"},
                body={"notification_id": nid},
            )
            self.assertEqual(st, 200)
            self.assertTrue(ack_res["acked"])

            # Revoke alice_token -> immediate 401
            self.assertTrue(logins.revoke(alice_token))
            st, _, err, raw = _http_json(
                f"{d.base_url}/notifications",
                headers={"Authorization": f"Bearer {alice_token}"},
            )
            self.assertEqual(st, 401)
            self.assertEqual(err, {"error": "login unavailable"})
            self.assertNotIn(alice_token, raw)

            # Expiry boundary -> immediate 401
            now[0] = 1060
            st, _, err, _ = _http_json(
                f"{d.base_url}/notifications",
                headers={"Authorization": f"Bearer {bob_token}"},
            )
            self.assertEqual(st, 401)
            self.assertEqual(err, {"error": "login unavailable"})

        # Graceful shutdown: 0 background errors, 0 leftover threads
        self.assertEqual(d.background_errors, [])
        after_threads = {t.ident for t in threading.enumerate()}
        self.assertEqual(after_threads - before_threads, set())

    def test_real_clock_schedule_waits60_and_worker_execution(self):
        root = self.make_temp_dir()
        east_db = self.init_team_workspace(root / "east.db", "east", ("alice",))
        notif_db = root / "notifs.db"
        trig_db = root / "triggers.db"

        logins = HostLogins75({"east": east_db})
        alice_token = logins.issue("east", "alice", ttl_seconds=600)

        # Create a real-clock once schedule due ~0.15s from now
        triggers = TriggerStore(trig_db)
        now_utc = datetime.now(timezone.utc)
        due_utc = now_utc + timedelta(seconds=0.15)
        triggers.create(
            workspace="east",
            bot_id="alice",
            spec={
                "when": "schedule",
                "name": "RealClock Once",
                "instructions": "Run scheduled digest",
                "schedule": {"type": "once", "at": due_utc.isoformat()},
            },
            now=now_utc,
        )

        # Create a real-clock Waits60 check_back due ~0.15s from now, blocking downstream job
        hub_setup = Hub(str(east_db), {"worker1": lambda _: True})
        hub_setup.db.execute("PRAGMA journal_mode=PERSIST")
        waits_setup = Waits60(hub_setup)
        tools = WaitTools(waits_setup)
        created_wait = tools.call(
            Context(person="alice", conversation="conv-1"),
            "check_back",
            {"when": "in 0.15 seconds", "note": "Check build status"},
        )
        self.assertTrue(created_wait["ok"])
        gate_id = waits_setup.gate_id(created_wait["id"])
        Tasks(hub_setup).add("after_wait", "Run after wait", [gate_id])
        hub_setup.db.close()

        executed = []

        def worker_exec(job_id, version):
            executed.append((job_id, version))
            return True

        daemon = HeadlessDaemon75(
            host="127.0.0.1",
            port=0,
            authenticate=logins.authenticate,
            notification_store=notif_db,
            trigger_store=triggers,
            workspaces={
                "east": {
                    "hub_path": east_db,
                    "worker": "worker1",
                    "execute": worker_exec,
                }
            },
            poll_interval=0.02,
        )

        with daemon as d:
            def both_arrived():
                st, _, body, _ = _http_json(
                    f"{d.base_url}/notifications",
                    headers={"Authorization": f"Bearer {alice_token}"},
                )
                return st == 200 and len(body["notifications"]) >= 2 and ("after_wait", 1) in executed

            self.assertTrue(_until(both_arrived, timeout=5.0))
            st, _, body, _ = _http_json(
                f"{d.base_url}/notifications",
                headers={"Authorization": f"Bearer {alice_token}"},
            )
            self.assertEqual(st, 200)
            sources = {(n["source"], n["kind"]) for n in body["notifications"]}
            self.assertEqual(sources, {("trigger", "schedule"), ("waits60", "check_back")})
            self.assertEqual(executed, [("after_wait", 1)])
            self.assertEqual(d.background_errors, [])

    def test_modular_compatibility_modes(self):
        root = self.make_temp_dir()
        # Mode A: NotificationStore + HTTP only (no TriggerStore, no Hub)
        notif_db = root / "notif_only.db"
        store_a = NotificationStore75(notif_db)
        store_a.record("solo", "bot1", "d1", "trigger", "manual", "Hello")
        with HeadlessDaemon75(
            authenticate=lambda t: ("solo", "bot1") if t == "tok1" else (_ for _ in ()).throw(PermissionError()),
            notification_store=store_a,
            poll_interval=0.02,
        ) as d:
            st, _, res, _ = _http_json(
                f"{d.base_url}/notifications",
                headers={"Authorization": "Bearer tok1"},
            )
            self.assertEqual(st, 200)
            self.assertEqual(len(res["notifications"]), 1)
            self.assertEqual(d.background_errors, [])

        # Mode B: Hub + Waits60 without worker or TriggerStore
        hub_db = root / "waits_only.db"
        hub = Hub(str(hub_db), {})
        hub.db.execute("PRAGMA journal_mode=PERSIST")
        w = Waits60(hub)
        res_w = WaitTools(w).call(
            Context(person="bot2", conversation="c1"),
            "check_back",
            {"when": "in 0.1 seconds", "note": "Waits only"},
        )
        self.assertTrue(res_w["ok"])
        hub.db.close()

        notif_b = NotificationStore75(root / "notif_b.db")
        with HeadlessDaemon75(
            authenticate=lambda t: ("wsb", "bot2") if t == "tok2" else (_ for _ in ()).throw(PermissionError()),
            notification_store=notif_b,
            hub_path=hub_db,
            workspace="wsb",
            poll_interval=0.02,
        ) as d:
            self.assertTrue(
                _until(lambda: len(notif_b.list_unread("wsb", "bot2")) == 1, timeout=4.0)
            )
            self.assertEqual(d.background_errors, [])

    def test_persist_pragma_enforced_on_connections(self):
        root = self.make_temp_dir()
        db_path = root / "notifs.db"
        store = NotificationStore75(db_path)

        orig_connect = sqlite3.connect
        seen_pragmas = []

        def tracked_connect(*args, **kwargs):
            conn = orig_connect(*args, **kwargs)
            orig_execute = conn.execute

            class ConnProxy:
                def __getattr__(self, name):
                    return getattr(conn, name)

                def execute(self, sql, *p, **kw):
                    if "journal_mode" in sql.lower():
                        seen_pragmas.append(sql)
                    return orig_execute(sql, *p, **kw)

            return ConnProxy()

        with mock.patch("daemon_host75.sqlite3.connect", side_effect=tracked_connect):
            store.record("ws", "bot", "d1", "trigger", "manual", "Test")

        self.assertTrue(any("journal_mode=PERSIST" in s for s in seen_pragmas), seen_pragmas)

    def test_daemon_reconcile_on_start_integration(self):
        root = self.make_temp_dir()
        hub_db = self.init_team_workspace(root / "ws.db", "ws", ("alice",))
        h = Hub(str(hub_db), {"w1": lambda _: True})
        h.db.execute("PRAGMA journal_mode=PERSIST")
        Tasks(h).add("j1", "crashed with receipt")
        Tasks(h).add("j1_child", "after j1", ["j1"])
        self.assertTrue(h.claim("j1", "w1"))
        self.assertTrue(Results(h).publish("j1", "w1", 1, "done-text"))
        h.db.close()

        ran = []
        with HeadlessDaemon75(
            authenticate=lambda t: ("ws", "alice"),
            notification_store=root / "notifs.db",
            hub_path=hub_db,
            workspace="ws",
            worker="w1",
            execute=lambda j, v: ran.append((j, v)) or True,
            reconcile_on_start=True,
            is_worker_stopped=lambda j, w, v: True,
            poll_interval=0.02,
        ) as d:
            self.assertTrue(_until(lambda: ("j1_child", 1) in ran, timeout=4.0))
            self.assertEqual(d.background_errors, [])


if __name__ == "__main__":
    unittest.main()
