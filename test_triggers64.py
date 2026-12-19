from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import mkdtemp
import threading
import unittest
from unittest.mock import Mock

from trigger_dispatch64 import delete_trigger, trigger, trigger_info
from triggers64 import TriggerStore


TPE = timezone(timedelta(hours=8))


class Triggers64Tests(unittest.TestCase):
    def setUp(self):
        self.db_path = Path(mkdtemp()) / "triggers64.sqlite3"
        self.store = TriggerStore(self.db_path)

    def test_db_path_validation_and_persistence(self):
        for bad in ("", "  ", ":memory:", ":MEMORY:", "file::memory:", None, 123, True):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                TriggerStore(bad)

        t0 = datetime(2026, 12, 15, 8, 0, 0, tzinfo=timezone.utc)
        created = self.store.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "schedule",
                "name": "Morning check",
                "instructions": "Check inbox",
                "schedule": {"type": "daily", "time": "09:00", "timeZone": "Asia/Taipei"},
            },
            now=t0,
        )
        self.assertTrue(created["enabled"])
        self.assertEqual(created["nextRunAt"], "2026-12-16T01:00:00.000000+00:00")

        reopened = TriggerStore(self.db_path)
        listed = reopened.list_triggers(workspace="ws1", bot_id="b1")
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0]["id"], created["id"])

    def test_cron_iana_dst_last_and_nth_and_reject_offsets(self):
        t0 = datetime(2026, 12, 15, 8, 0, 0, tzinfo=timezone.utc)
        for bad_tz in ("UTC+08:00", "+08:00", "GMT-5", "Mars/Olympus", "America/Argentina", ""):
            with self.subTest(bad_tz=bad_tz), self.assertRaises(ValueError):
                self.store.create(
                    workspace="ws1",
                    bot_id="b1",
                    spec={
                        "action": "create",
                        "when": "schedule",
                        "name": "Bad tz",
                        "instructions": "Run",
                        "schedule": {"type": "cron", "expression": "0 9 * * 1", "timeZone": bad_tz},
                    },
                    now=t0,
                )

        # Last day of February in leap year 2028 (2028-02-29 18:00 Taipei == 10:00 UTC)
        leap = self.store.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "schedule",
                "name": "Month end",
                "instructions": "Close month",
                "schedule": {"type": "cron", "expression": "0 18 L * *", "timeZone": "Asia/Taipei"},
            },
            now=datetime(2028, 2, 1, 0, 0, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(leap["nextRunAt"], "2028-02-29T10:00:00.000000+00:00")

        # 2nd Monday of Dec 2026 is Dec 14; after Dec 15, next 2nd Monday is 2027-01-11 09:00 Taipei (01:00 UTC)
        nth = self.store.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "schedule",
                "name": "2nd Mon",
                "instructions": "Report",
                "schedule": {"type": "cron", "expression": "0 9 * * 1#2", "timeZone": "Asia/Taipei"},
            },
            now=datetime(2026, 12, 15, 2, 0, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(nth["nextRunAt"], "2027-01-11T01:00:00.000000+00:00")

        # Last Friday of Dec 2026 is Dec 25 (5L)
        last_fri = self.store.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "schedule",
                "name": "Last Fri",
                "instructions": "Retro",
                "schedule": {"type": "cron", "expression": "0 17 * * 5L", "timeZone": "Asia/Taipei"},
            },
            now=datetime(2026, 12, 15, 0, 0, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(last_fri["nextRunAt"], "2026-12-25T09:00:00.000000+00:00")

        # NYC DST spring-forward: 2026-03-08 02:30 does not exist -> skips to 2026-03-09 02:30 EDT (06:30 UTC)
        dst_skip = self.store.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "schedule",
                "name": "DST skip",
                "instructions": "Check",
                "schedule": {"type": "daily", "time": "02:30", "timeZone": "America/New_York"},
            },
            now=datetime(2026, 3, 8, 6, 0, 0, tzinfo=timezone.utc),  # 01:00 EST
        )
        self.assertEqual(dst_skip["nextRunAt"], "2026-03-09T06:30:00.000000+00:00")

        # NYC DST fall-back: 2026-11-01 01:30 occurs twice -> fold=0 EDT (05:30 UTC) first, then next day EST
        dst_fold = self.store.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "schedule",
                "name": "DST fold",
                "instructions": "Check",
                "schedule": {"type": "daily", "time": "01:30", "timeZone": "America/New_York"},
            },
            now=datetime(2026, 11, 1, 4, 30, 0, tzinfo=timezone.utc),  # 00:30 EDT
        )
        self.assertEqual(dst_fold["nextRunAt"], "2026-11-01T05:30:00.000000+00:00")
        fired = [r for r in self.store.poll(now=datetime(2026, 11, 1, 5, 30, 0, tzinfo=timezone.utc))
                 if r["fireKey"].startswith("sched:2026-11-01T05:30")]
        self.assertEqual(len(fired), 1)
        # Polling at fold=1 (06:30 UTC) must NOT fire a second time on 2026-11-01
        self.assertEqual(self.store.poll(now=datetime(2026, 11, 1, 6, 30, 0, tzinfo=timezone.utc)), [])
        after = self.store.list_triggers(workspace="ws1", bot_id="b1", trigger_id=dst_fold["id"])[0]
        self.assertEqual(after["nextRunAt"], "2026-11-02T06:30:00.000000+00:00")

    def test_lifecycle_once_pause_resume_run_now_update_delete(self):
        t0 = datetime(2026, 12, 15, 8, 0, 0, tzinfo=timezone.utc)
        once = self.store.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "schedule",
                "name": "One shot",
                "instructions": "Ping once",
                "schedule": {"type": "once", "at": "2026-12-15T08:05:00Z"},
            },
            now=t0,
        )
        dispatched = []
        self.assertEqual(
            self.store.poll(
                now=datetime(2026, 12, 15, 8, 5, 0, tzinfo=timezone.utc),
                dispatch=lambda tr, p, fk: dispatched.append((tr["id"], p)),
            )[0]["status"],
            "completed",
        )
        self.assertEqual(len(dispatched), 1)
        once_after = self.store.list_triggers(workspace="ws1", bot_id="b1", trigger_id=once["id"])[0]
        self.assertFalse(once_after["enabled"])
        self.assertIsNone(once_after["nextRunAt"])

        # Interval trigger: pause clears nextRunAt; resume skips missed interval during pause
        iv = self.store.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "schedule",
                "name": "Every 10m",
                "instructions": "Original",
                "schedule": {"type": "interval", "every_minutes": 10},
            },
            now=t0,
        )
        self.assertEqual(iv["nextRunAt"], "2026-12-15T08:10:00.000000+00:00")
        paused = self.store.pause(workspace="ws1", bot_id="b1", trigger_id=iv["id"], now=t0)
        self.assertFalse(paused["enabled"])
        self.assertIsNone(paused["nextRunAt"])

        # run_now while paused records manual run without altering nextRunAt
        manual = self.store.run_now(
            workspace="ws1",
            bot_id="b1",
            trigger_id=iv["id"],
            now=datetime(2026, 12, 15, 8, 12, 0, tzinfo=timezone.utc),
            dispatch=lambda tr, p, fk: dispatched.append((tr["id"], p)),
        )
        self.assertEqual(manual["source"], "manual")
        self.assertEqual(len(dispatched), 2)

        # Resume at 08:25 -> nextRunAt is 08:30 (does not backfill 08:10 or 08:20)
        resumed = self.store.resume(
            workspace="ws1",
            bot_id="b1",
            trigger_id=iv["id"],
            now=datetime(2026, 12, 15, 8, 25, 0, tzinfo=timezone.utc),
        )
        self.assertTrue(resumed["enabled"])
        self.assertEqual(resumed["nextRunAt"], "2026-12-15T08:30:00.000000+00:00")

        # Update instructions and clear timeout
        updated = self.store.update(
            workspace="ws1",
            bot_id="b1",
            trigger_id=iv["id"],
            patch={"instructions": "Updated", "timeout_minutes": 15},
            now=datetime(2026, 12, 15, 8, 26, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(updated["instructions"], "Updated")
        self.assertEqual(updated["timeoutMinutes"], 15)
        cleared = self.store.update(
            workspace="ws1",
            bot_id="b1",
            trigger_id=iv["id"],
            patch={"clear_timeout": True},
            now=datetime(2026, 12, 15, 8, 27, 0, tzinfo=timezone.utc),
        )
        self.assertIsNone(cleared["timeoutMinutes"])

        self.assertTrue(self.store.delete(workspace="ws1", bot_id="b1", trigger_id=iv["id"]))
        self.assertFalse(self.store.delete(workspace="ws1", bot_id="b1", trigger_id=iv["id"]))

    def test_limit_reset_never_fires_on_unknown_and_dedupes(self):
        t0 = datetime(2026, 12, 15, 8, 0, 0, tzinfo=timezone.utc)
        once_tr = self.store.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "limit_reset",
                "name": "Codex reset",
                "instructions": "Resume work",
                "engine": "codex",
                "account": "Codex",
                "repeat": "once",
            },
            now=t0,
        )
        dispatched = []
        # Unsupported/unknown must never fire
        self.assertEqual(
            self.store.poll_limit_resets(
                {"accounts": [{"account": "qiruic", "engine": "codex", "status": "unsupported", "windows": []}]},
                now=t0,
                dispatch=lambda tr, p, fk: dispatched.append(p),
            ),
            [],
        )
        # First observation of exhausted 100% establishes baseline without firing
        exhausted_snap = {
            "accounts": [{
                "account": "Codex",
                "engine": "codex",
                "status": "ok",
                "checkedAt": "2026-12-15T08:05:00Z",
                "windows": [{"name": "5-hour", "usedPercent": 100, "resetsAt": "2026-12-15T09:59:19Z"}],
            }]
        }
        self.assertEqual(self.store.poll_limit_resets(exhausted_snap, now=t0), [])

        # Even after exhaustion is recorded, an unsupported/unknown status for that SAME account must NOT fire
        self.assertEqual(
            self.store.poll_limit_resets(
                {"accounts": [{"account": "Codex", "engine": "codex", "status": "unsupported", "windows": []}]},
                now=datetime(2026, 12, 15, 9, 0, 0, tzinfo=timezone.utc),
                dispatch=lambda tr, p, fk: dispatched.append(p),
            ),
            [],
        )
        self.assertEqual(dispatched, [])

        # Reset observed (usedPercent dropped to 0, new resetsAt) -> fires once and disables
        reset_snap = {
            "accounts": [{
                "account": "Codex",
                "engine": "codex",
                "status": "ok",
                "checkedAt": "2026-12-15T10:00:00Z",
                "windows": [{"name": "5-hour", "usedPercent": 0, "resetsAt": "2026-12-15T15:00:00Z"}],
            }]
        }
        runs = self.store.poll_limit_resets(
            reset_snap,
            now=datetime(2026, 12, 15, 10, 0, 0, tzinfo=timezone.utc),
            dispatch=lambda tr, p, fk: dispatched.append(p),
        )
        self.assertEqual(len(runs), 1)
        self.assertEqual(dispatched, ["Resume work"])
        state = self.store.list_triggers(workspace="ws1", bot_id="b1", trigger_id=once_tr["id"])[0]
        self.assertFalse(state["enabled"])

    def test_app_event_and_webhook_filtering_idempotency_and_secret_hiding(self):
        t0 = datetime(2026, 12, 15, 8, 0, 0, tzinfo=timezone.utc)
        self.store.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "app_event",
                "name": "VIP mail",
                "instructions": "Draft reply",
                "app": "gmail",
                "event": "new_email",
                "filter": {"from": "boss@example.com", "subject_contains": "urgent", "label": "INBOX"},
            },
            now=t0,
        )
        hits = []
        # Non-matching filter
        self.assertEqual(
            self.store.ingest_app_event(
                workspace="ws1",
                bot_id="b1",
                app="gmail",
                event="new_email",
                payload={"from": "other@example.com", "subject": "urgent", "labels": ["INBOX"]},
                event_id="msg-1",
                now=t0,
                dispatch=lambda tr, p, fk: hits.append(fk),
            ),
            [],
        )
        # Matching event + idempotent duplicate delivery
        for _ in range(2):
            self.store.ingest_app_event(
                workspace="ws1",
                bot_id="b1",
                app="gmail",
                event="new_email",
                payload={"from": "Boss@Example.com", "subject": "URGENT review", "labels": ["INBOX"]},
                event_id="msg-2",
                now=t0,
                dispatch=lambda tr, p, fk: hits.append(fk),
            )
        self.assertEqual(hits, ["app:msg-2"])

        # Webhook creation returns address, list hides unless include_address=True
        wh = self.store.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "webhook",
                "name": "CI hook",
                "instructions": "Check build",
                "webhook_event_types": ["build.failed"],
                "webhook_payload_filter": {"branch": "main"},
            },
            now=t0,
        )
        tok = wh["webhookToken"]
        self.assertNotIn("webhookAddress", self.store.list_triggers(workspace="ws1", bot_id="b1", trigger_id=wh["id"])[0])
        shown = self.store.list_triggers(
            workspace="ws1", bot_id="b1", trigger_id=wh["id"], include_address=True
        )[0]
        self.assertEqual(shown["webhookToken"], tok)

        wh_hits = []
        # Wrong workspace or wrong branch ignored
        self.assertEqual(
            self.store.ingest_webhook(
                workspace="ws-other",
                webhook_token=tok,
                event_type="build.failed",
                payload={"branch": "main"},
                delivery_id="d1",
                now=t0,
                dispatch=lambda tr, p, fk: wh_hits.append((p, tr)),
            ),
            [],
        )
        self.store.ingest_webhook(
            workspace="ws1",
            webhook_token=tok,
            event_type="build.failed",
            payload={"branch": "main"},
            delivery_id="d2",
            now=t0,
            dispatch=lambda tr, p, fk: wh_hits.append((p, tr)),
        )
        # Duplicate delivery_id ignored
        self.store.ingest_webhook(
            workspace="ws1",
            webhook_token=tok,
            event_type="build.failed",
            payload={"branch": "main"},
            delivery_id="d2",
            now=t0,
            dispatch=lambda tr, p, fk: wh_hits.append((p, tr)),
        )
        self.assertEqual(len(wh_hits), 1)
        self.assertNotIn(tok, wh_hits[0][0])
        self.assertNotIn("webhookToken", wh_hits[0][1])

    def test_script_precheck_overlap_skip_and_concurrent_poll(self):
        t0 = datetime(2026, 12, 15, 8, 0, 0, tzinfo=timezone.utc)
        # Script returning None skips dispatch (0 AI cost)
        s_tr = self.store.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "schedule",
                "name": "Scripted",
                "instructions": "Fallback",
                "schedule": {"type": "interval", "every_minutes": 5},
                "script": "check_inbox",
            },
            now=t0,
        )
        calls = []
        res_noop = self.store.poll(
            now=datetime(2026, 12, 15, 8, 5, 0, tzinfo=timezone.utc),
            script_runner=lambda name, args, tr: None,
            dispatch=lambda tr, p, fk: calls.append(p),
        )
        self.assertEqual(res_noop[0]["status"], "noop")
        self.assertEqual(calls, [])

        res_wake = self.store.poll(
            now=datetime(2026, 12, 15, 8, 10, 0, tzinfo=timezone.utc),
            script_runner=lambda name, args, tr: {"send": {"prompt": "Found 1 item"}},
            dispatch=lambda tr, p, fk: calls.append(p),
        )
        self.assertEqual(res_wake[0]["status"], "completed")
        self.assertEqual(calls, ["Found 1 item"])

        # overlap="skip" skips while a prior fire is still running; overlap="queue" queues it
        entered = threading.Event()
        release = threading.Event()
        skip_tr = self.store.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "schedule",
                "name": "Overlap skip",
                "instructions": "Slow",
                "schedule": {"type": "interval", "every_minutes": 5},
                "overlap": "skip",
            },
            now=t0,
        )
        queue_tr = self.store.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "schedule",
                "name": "Overlap queue",
                "instructions": "SlowQ",
                "schedule": {"type": "interval", "every_minutes": 5},
                "overlap": "queue",
            },
            now=t0,
        )
        q_hits = []

        def slow_dispatch(tr, p, fk):
            if tr["id"] == skip_tr["id"]:
                entered.set()
                release.wait(timeout=5)
            elif tr["id"] == queue_tr["id"]:
                q_hits.append(fk)

        bg = threading.Thread(
            target=self.store.poll,
            kwargs={"now": datetime(2026, 12, 15, 8, 5, 0, tzinfo=timezone.utc), "dispatch": slow_dispatch},
        )
        bg.start()
        self.assertTrue(entered.wait(timeout=5))
        # Second poll at 08:10 while skip_tr is still running: skip_tr skipped, queue_tr runs
        self.store.poll(
            now=datetime(2026, 12, 15, 8, 10, 0, tzinfo=timezone.utc),
            dispatch=slow_dispatch,
        )
        release.set()
        bg.join(timeout=5)
        skip_state = self.store.list_triggers(workspace="ws1", bot_id="b1", trigger_id=skip_tr["id"])[0]
        self.assertEqual(skip_state["skippedRuns"], 1)
        self.assertEqual(len(q_hits), 2)

        # Concurrent poll across 2 independent TriggerStore instances must fire only once
        conc_db = Path(mkdtemp()) / "conc64.sqlite3"
        conc1 = TriggerStore(conc_db)
        conc2 = TriggerStore(conc_db)
        c_tr = conc1.create(
            workspace="ws1",
            bot_id="b1",
            spec={
                "action": "create",
                "when": "schedule",
                "name": "Concurrent",
                "instructions": "Run once",
                "schedule": {"type": "once", "at": "2026-12-15T08:15:00Z"},
            },
            now=t0,
        )
        barrier = threading.Barrier(2)
        dispatched = []
        lock = threading.Lock()

        def on_dispatch(tr, p, fk):
            with lock:
                dispatched.append(tr["id"])

        def worker(st):
            barrier.wait(timeout=5)
            st.poll(
                now=datetime(2026, 12, 15, 8, 15, 0, tzinfo=timezone.utc),
                dispatch=on_dispatch,
            )

        t1 = threading.Thread(target=worker, args=(conc1,))
        t2 = threading.Thread(target=worker, args=(conc2,))
        t1.start(); t2.start()
        t1.join(timeout=5); t2.join(timeout=5)
        self.assertEqual(dispatched, [c_tr["id"]])

    def test_end_to_end_dispatch64_and_isolation(self):
        created = trigger(
            {
                "action": "create",
                "when": "schedule",
                "name": "End-to-end",
                "instructions": "Run job",
                "schedule": {"type": "weekly", "time": "21:00", "weekdays": ["tuesday"], "timeZone": "Asia/Taipei"},
            },
            store=self.store,
            caller_workspace="ws-a",
            caller_bot="bot-1",
        )
        self.assertTrue(created["enabled"])
        # Other bot without supervisor cannot read or delete
        self.assertEqual(
            trigger_info({"action": "list"}, store=self.store, caller_workspace="ws-a", caller_bot="bot-2"),
            [],
        )
        with self.assertRaises(PermissionError):
            delete_trigger({"trigger_id": created["id"], "for_bot_id": "bot-1"}, store=self.store, caller_workspace="ws-a", caller_bot="bot-2")
        # Supervisor in same workspace can pause and delete; different workspace still isolated
        paused = trigger(
            {"action": "pause", "trigger_id": created["id"], "for_bot_id": "bot-1"},
            store=self.store,
            caller_workspace="ws-a",
            caller_bot="chief",
            is_supervisor=True,
        )
        self.assertFalse(paused["enabled"])
        self.assertIsNone(paused["nextRunAt"])
        self.assertFalse(
            delete_trigger({"trigger_id": created["id"], "for_bot_id": "bot-1"}, store=self.store, caller_workspace="ws-other", caller_bot="chief", is_supervisor=True)
        )
        self.assertTrue(
            delete_trigger({"trigger_id": created["id"], "for_bot_id": "bot-1"}, store=self.store, caller_workspace="ws-a", caller_bot="chief", is_supervisor=True)
        )


if __name__ == "__main__":
    unittest.main()
