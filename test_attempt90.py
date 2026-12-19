from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from tempfile import mkdtemp
from unittest import TestCase
from unittest.mock import patch
import sqlite3

from attempt90 import attempt_key, attempt_version
from inbox85 import Inbox
from inbox_host86 import bind_inbox_worker
from live_model74 import AgyQuotaReader, LocalAgyLoopbackServer
from providers29 import ProviderRegistry
from settle87 import settle
from startup89 import StoreSchemaError, WorkspaceBusy, WorkspaceLock, exclusive_recovered_daemon
from test_daemon_host75 import Hub, Tasks, TempWorkspaceMixin
from test_usage_host82 import NOW_EPOCH, SAMPLE_TSV_EXHAUSTED
from usage_ledger63 import UsageLedger
from usage_receipt84 import ReceiptJournal
from worker53 import run_once


class AttemptTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="redo90_"))
        self.calls = []
        self.replies = ["first reply", "second reply", "third reply"]
        replies = iter(self.replies)

        def runner(model, messages):
            self.calls.append(model)
            return {"reply": next(replies), "usage": {
                "input_tokens": 13, "output_tokens": 4, "cache_read_input_tokens": 3}}

        self.server = LocalAgyLoopbackServer(runner=runner)
        self.server.start()
        self.addCleanup(self.server.close)
        self.reg = ProviderRegistry()
        self.reg.add("hydrogen", base_url=self.server.base_url,
                     model="gemini-4-hydrogen-high", priority=1)
        self.path = TempWorkspaceMixin().init_team_workspace(self.root / "hub.db", "east")
        self.h = Hub(str(self.path), {"w": lambda _: True})
        self.db = self.h.db
        self.addCleanup(self.db.close)
        Tasks(self.h).add("first", "first task")
        self.cfg = dict(
            registry=self.reg,
            steps=self.root / "east.steps",
            quota=AgyQuotaReader("agy.exe", clock=lambda: NOW_EPOCH,
                                 runner=lambda cmd, cwd: SAMPLE_TSV_EXHAUSTED),
            bindings={"hydrogen": ("agy-hydrogen", "local")},
            resolve=lambda j: (["hydrogen"], "hello", "alice", "alice", "chat"),
            route=lambda j: "alice", recipients=["alice"], workspace="east",
            journal=self.root / "journal.db", inbox=self.root / "inbox.db",
            ledger=UsageLedger(self.root / "shared.db"), clock=lambda: NOW_EPOCH)
        self.args = {k: self.cfg[k] for k in
                     ("workspace", "steps", "journal", "inbox", "ledger", "resolve", "route")}
        self.exec = bind_inbox_worker(**self.cfg)
        self.box = Inbox(self.cfg["inbox"], "east", "alice")

    def totals(self):
        read = UsageLedger(self.root / "shared.db").bind_reader(
            workspace="east", member="alice", current_thread="chat",
            visible_threads=lambda: ["chat"],
            clock=lambda: datetime.fromtimestamp(NOW_EPOCH, timezone.utc))
        return read(scope="bot", thread="this")["totals"]

    def boot(self, **kwargs):
        options = dict(self.cfg, worker="w", hub_path=self.path,
                       authenticate=lambda _: None,
                       notification_store=self.root / "notify.db",
                       all_stopped=lambda _: True)
        options.update(kwargs)
        return exclusive_recovered_daemon(**options)

    def queries(self, sql, *args):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute(sql, args).fetchall()

    def test_attempt_key_matrix(self):
        self.assertEqual(attempt_key("j", 1), "j")
        self.assertEqual(attempt_key("j", 2), "j@v2")
        self.assertEqual(attempt_key("j", 17), "j@v17")
        self.assertEqual(attempt_version("j", "j"), 1)
        self.assertEqual(attempt_version("j", "j@v2"), 2)
        self.assertIsNone(attempt_version("j", "j@v1"))
        self.assertIsNone(attempt_version("j", "j@v02"))
        self.assertIsNone(attempt_version("j", "other@v2"))
        self.assertIsNone(attempt_version("j", "j2@v2"))
        for bad in (0, -1, True, "2", None):
            with self.assertRaises(ValueError):
                attempt_key("j", bad)
        with self.assertRaises(ValueError):
            attempt_key("j@v2", 1)
        with self.assertRaises(ValueError):
            attempt_key("j@v2", 2)

    def test_redo_is_new_attempt_without_reusing_v1(self):
        self.assertEqual(run_once(self.h, "w", self.exec), ("first", "done"))
        self.assertEqual(self.db.execute("SELECT state,version FROM jobs WHERE id='first'").fetchone(),
                         ("done", 1))
        self.assertEqual(self.box.read("first"), "first reply")
        self.assertEqual(self.totals()["turns"], 1)
        self.assertTrue(Tasks(self.h).redo("first"))
        self.assertEqual(self.db.execute("SELECT state,version FROM jobs WHERE id='first'").fetchone(),
                         ("ready", 1))
        self.assertEqual(run_once(self.h, "w", self.exec), ("first", "done"))
        self.assertEqual(self.db.execute("SELECT state,version FROM jobs WHERE id='first'").fetchone(),
                         ("done", 2))
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.box.read("first", 1), "first reply")
        self.assertEqual(self.box.read("first", 2), "second reply")
        self.assertEqual(self.box.read("first"), "second reply")
        with closing(sqlite3.connect(self.cfg["inbox"])) as db:
            rows = db.execute("SELECT job,body,ticket FROM inbox85 ORDER BY job").fetchall()
        self.assertEqual([r[:2] for r in rows], [("first", "first reply"), ("first@v2", "second reply")])
        self.assertEqual(len({r[2] for r in rows}), 2)
        self.assertEqual(self.totals()["turns"], 2)
        self.assertEqual(self.queries("SELECT job,version FROM outputs ORDER BY version"),
                         [("first", 1), ("first", 2)])
        with closing(sqlite3.connect(self.cfg["steps"])) as db:
            self.assertEqual(db.execute(
                "SELECT task,step,done FROM fish_steps51 ORDER BY task").fetchall(),
                [("first", "model-delivery-v1", 1), ("first@v2", "model-delivery-v1", 1)])
        with closing(sqlite3.connect(self.cfg["journal"])) as db:
            self.assertEqual(db.execute(
                "SELECT job,done FROM intents84 ORDER BY job").fetchall(),
                [("first", 1), ("first@v2", 1)])
            self.assertEqual([r[0] for r in db.execute(
                "SELECT event FROM confirmed83 ORDER BY event")],
                ["model82:first", "model82:first@v2"])
        with closing(sqlite3.connect(self.cfg["ledger"]._path)) as db:
            self.assertEqual([r[0] for r in db.execute(
                "SELECT event_id FROM fish_usage63 ORDER BY event_id")],
                ["model82:first", "model82:first@v2"])
        # Repeating this same attempt is still idempotent.
        self.assertTrue(self.exec("first", 2))
        self.assertEqual((len(self.calls), self.totals()["turns"]), (2, 2))

    def test_redo_third_attempt_and_attempt_scoped_settle(self):
        self.assertEqual(run_once(self.h, "w", self.exec), ("first", "done"))
        self.assertTrue(Tasks(self.h).redo("first"))
        self.assertEqual(run_once(self.h, "w", self.exec), ("first", "done"))
        self.assertTrue(Tasks(self.h).redo("first"))
        self.assertEqual(run_once(self.h, "w", self.exec), ("first", "done"))
        self.assertEqual(self.db.execute("SELECT version FROM jobs WHERE id='first'").fetchone(), (3,))
        self.assertEqual(self.box.read("first"), "third reply")
        self.assertEqual(self.box.read("first", 3), "third reply")
        self.assertEqual(self.totals()["turns"], 3)
        self.assertIs(settle("first", version=3, **self.args), False)
        self.assertIs(settle("first", version=2, **self.args), False)

    def test_stale_v1_receipt_cannot_settle_v2(self):
        self.assertEqual(run_once(self.h, "w", self.exec), ("first", "done"))
        self.assertTrue(Tasks(self.h).redo("first"))
        with patch.object(ReceiptJournal, "stage", side_effect=OSError("disk")):
            self.assertEqual(run_once(self.h, "w", self.exec, isolate=True), ("first", "unknown"))
        self.assertEqual(self.db.execute("SELECT state,version FROM jobs WHERE id='first'").fetchone(),
                         ("unknown", 2))
        self.assertEqual(self.totals()["turns"], 1)
        self.assertIs(settle("first", version=2, **self.args), False)
        self.assertEqual(self.box.read("first", 1), "first reply")
        self.assertIsNone(self.box.read("first", 2))
        d = self.boot()
        self.addCleanup(d.stop)
        self.assertEqual(self.db.execute("SELECT state,version FROM jobs WHERE id='first'").fetchone(),
                         ("unknown", 2))
        self.assertEqual(self.queries("SELECT job,version FROM outputs"), [("first", 1)])
        self.assertEqual(self.totals()["turns"], 1)
        self.assertEqual(len(self.calls), 2)
        d.stop()

    def test_v2_receipt_recovery_settles_once(self):
        self.assertEqual(run_once(self.h, "w", self.exec), ("first", "done"))
        self.assertTrue(Tasks(self.h).redo("first"))
        with patch.object(Inbox, "lookup", return_value=None):
            faulty = bind_inbox_worker(**self.cfg)
        self.assertEqual(run_once(self.h, "w", faulty, isolate=True), ("first", "unknown"))
        self.assertEqual(self.db.execute("SELECT state,version FROM jobs WHERE id='first'").fetchone(),
                         ("unknown", 2))
        self.assertEqual(self.totals()["turns"], 1)
        self.assertEqual(self.box.read("first", 2), "second reply")
        d = self.boot()
        self.addCleanup(d.stop)
        self.assertEqual(self.db.execute("SELECT state,version FROM jobs WHERE id='first'").fetchone(),
                         ("done", 2))
        self.assertEqual(self.queries("SELECT job,version FROM outputs ORDER BY version"),
                         [("first", 1), ("first", 2)])
        self.assertEqual(self.totals()["turns"], 2)
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.queries(
            "SELECT COUNT(*) FROM audit WHERE action='unknown>done' AND version=2"), [(1,)])
        self.assertEqual(self.box.read("first", 1), "first reply")
        self.assertEqual(self.box.read("first", 2), "second reply")
        d.stop()
        again = self.boot()
        self.addCleanup(again.stop)
        self.assertEqual(self.totals()["turns"], 2)
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.queries(
            "SELECT COUNT(*) FROM audit WHERE action='unknown>done' AND version=2"), [(1,)])
        again.stop()

    def test_v2_requires_v2_claim_audit(self):
        self.assertEqual(run_once(self.h, "w", self.exec), ("first", "done"))
        self.assertTrue(Tasks(self.h).redo("first"))
        with patch.object(Inbox, "lookup", return_value=None):
            faulty = bind_inbox_worker(**self.cfg)
        self.assertEqual(run_once(self.h, "w", faulty, isolate=True), ("first", "unknown"))
        # Erase the attempt-2 claim evidence; attempt-1 audit must not suffice.
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""UPDATE audit SET version=1 WHERE job='first'
                AND action='ready>busy' AND version=2""")
        d = self.boot()
        self.addCleanup(d.stop)
        self.assertEqual(self.db.execute(
            "SELECT state,version FROM jobs WHERE id='first'").fetchone(), ("unknown", 2))
        self.assertEqual(self.queries("SELECT job,version FROM outputs"), [("first", 1)])
        self.assertEqual(self.queries(
            "SELECT COUNT(*) FROM audit WHERE action='unknown>done'"), [(0,)])
        # The delivered v2 receipt is still reconciled so usage is not lost.
        self.assertEqual(self.totals()["turns"], 2)
        d.stop()

    def test_guards_on_lock_fresh_file_race_and_missing_evidence(self):
        # A fresh lock-file write race must surface as WorkspaceBusy.
        lockpath = self.root / "fresh.lock"
        with patch("startup89.os.write", side_effect=PermissionError("byte zero locked")):
            lock = WorkspaceLock(lockpath)
            with self.assertRaises(WorkspaceBusy):
                lock.acquire()
            self.assertFalse(lock.held)
            lock.release()
        lock.acquire()
        self.assertTrue(lock.held)
        lock.release()

        self.assertEqual(run_once(self.h, "w", self.exec), ("first", "done"))
        # Pending recovery jobs require all evidence stores; missing ones are
        # refused without creating them.
        Tasks(self.h).add("second", "second task")
        self.assertTrue(self.h.claim("second", "w"))
        self.db.execute("UPDATE jobs SET state='unknown' WHERE id='second'")
        for role in ("steps", "journal", "inbox", "ledger"):
            absent = self.root / f"absent_{role}.db"
            with self.assertRaises(StoreSchemaError) as caught:
                self.boot(**{role: absent})
            msg = str(caught.exception)
            self.assertIn(f"store missing: {role}", msg)
            self.assertIn(str(absent), msg)
            self.assertIn("pending", msg)
            self.assertFalse(absent.exists())
        # Only the hub lock holder may proceed; a concurrent host is refused.
        d = self.boot()
        self.addCleanup(d.stop)
        with self.assertRaises(WorkspaceBusy):
            self.boot()
        d.stop()
