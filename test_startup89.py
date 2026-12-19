from contextlib import closing
from pathlib import Path
import sqlite3
import subprocess
import sys
import threading
import time
from unittest import TestCase
from unittest.mock import patch

import test_inbox_host86 as base
from daemon_host75 import HeadlessDaemon75
from worker53 import run_once
from startup89 import (
    StoreSchemaError,
    WorkspaceBusy,
    WorkspaceLock,
    exclusive_recovered_daemon,
    lock_path_for,
    preflight_stores,
)

CHILD = r"""
import os, sys, time
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from startup89 import WorkspaceLock, WorkspaceBusy
path = Path(sys.argv[2]); mode = sys.argv[3]
lock = WorkspaceLock(path)
if mode == "try":
    try:
        lock.acquire()
    except WorkspaceBusy:
        print("busy", flush=True); sys.exit(0)
    print("acquired", flush=True); lock.release(); sys.exit(0)
if mode == "crash":
    lock.acquire(); os._exit(9)
if mode == "hold":
    lock.acquire()
    Path(sys.argv[4]).write_text("ready")
    deadline = time.monotonic() + 10
    while not Path(sys.argv[5]).exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    lock.release(); sys.exit(0)
"""


class ExclusiveStartupTests(TestCase):
    def setUp(self):
        self.t = t = base.HostTests()
        t.setUp()
        self.addCleanup(t.doCleanups)
        self.path = base.TempWorkspaceMixin().init_team_workspace(t.root/"hub.db", "east")
        self.h = base.Hub(str(self.path), {"w": lambda _: True})
        self.db = self.h.db
        self.addCleanup(self.db.close)
        base.Tasks(self.h).add("first", "first task")
        base.Tasks(self.h).add("second", "second task", ["first"])
        self.cfg = dict(t.cfg, worker="w", hub_path=self.path, authenticate=lambda _: None,
                        notification_store=t.root/"notify.db", all_stopped=lambda _: True)

    def interrupt(self, commit=True, busy=False):
        deliver = base.Inbox.deliver if commit else lambda *a: None
        with patch.object(base.Inbox, "lookup", return_value=None), patch.object(base.Inbox, "deliver", deliver):
            worker = base.bind_inbox_worker(**self.t.cfg)
            if busy:
                self.assertTrue(self.h.claim("first", "w"))
                with self.assertRaises(base.base.Uncertain):
                    worker("first", 1)
            else:
                self.assertEqual(run_once(self.h, "w", worker, isolate=True), ("first", "unknown"))

    def boot(self, **kwargs):
        return exclusive_recovered_daemon(**dict(self.cfg, **kwargs))

    def states(self):
        return dict(self.db.execute("SELECT id,state FROM jobs"))

    def tables(self, path):
        with closing(sqlite3.connect(path)) as db:
            return {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}

    def test_lock_acquire_release(self):
        path = self.t.root / "probe.lock"
        lock = WorkspaceLock(path)
        self.assertFalse(lock.held)
        lock.release()
        lock.acquire()
        self.assertTrue(lock.held)
        with self.assertRaises(RuntimeError):
            lock.acquire()
        other = WorkspaceLock(path)
        with self.assertRaises(WorkspaceBusy):
            other.acquire()
        self.assertFalse(other.held)
        lock.release()
        self.assertFalse(lock.held)
        lock.release()
        other.acquire()
        self.assertTrue(other.held)
        other.release()
        self.assertTrue(path.is_file())
        self.assertEqual(lock_path_for(self.path).name, "hub.db.host.lock")

    def test_lock_write_non_permission_error_is_not_busy(self):
        path = self.t.root / "diskfail.lock"
        with patch("startup89.os.write", side_effect=OSError(28, "disk full")):
            lock = WorkspaceLock(path)
            with self.assertRaises(OSError) as caught:
                lock.acquire()
            self.assertNotIsInstance(caught.exception, WorkspaceBusy)
            self.assertFalse(lock.held)
        lock.acquire()
        self.assertTrue(lock.held)
        lock.release()

    def test_cross_process_lock_and_crash_release(self):
        path = self.t.root / "cross.lock"
        check = str(Path(__file__).resolve().parent)
        cmd = [sys.executable, "-B", "-X", "utf8", "-W", "error", "-c", CHILD, check, str(path)]

        held = WorkspaceLock(path).acquire()
        try:
            busy = subprocess.run(cmd + ["try"], capture_output=True, text=True, timeout=20)
            self.assertEqual((busy.returncode, busy.stdout.strip(), busy.stderr),
                             (0, "busy", ""))
        finally:
            held.release()
        free = subprocess.run(cmd + ["try"], capture_output=True, text=True, timeout=20)
        self.assertEqual((free.returncode, free.stdout.strip(), free.stderr),
                         (0, "acquired", ""))

        ready = self.t.root / "ready"
        stop = self.t.root / "stop"
        child = subprocess.Popen(cmd + ["hold", str(ready), str(stop)],
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE)

        def cleanup_child():
            if child.poll() is None:
                child.kill()
                child.communicate()

        self.addCleanup(cleanup_child)
        deadline = time.monotonic() + 5
        while not ready.exists() and time.monotonic() < deadline and child.poll() is None:
            time.sleep(0.02)
        self.assertTrue(ready.exists())
        lock = WorkspaceLock(path)
        with self.assertRaises(WorkspaceBusy):
            lock.acquire()
        stop.write_text("go")
        out, err = child.communicate(timeout=10)
        self.assertEqual(child.returncode, 0)
        self.assertEqual((out, err), (b"", b""))
        lock.acquire()
        lock.release()

        crashed = subprocess.run(cmd + ["crash"], capture_output=True, timeout=20)
        self.assertEqual(crashed.returncode, 9)
        lock.acquire()
        self.assertTrue(lock.held)
        lock.release()

    def test_lock_held_until_daemon_stops(self):
        self.interrupt()
        d1 = self.boot()
        self.addCleanup(d1.stop)
        self.assertEqual(self.states(), dict(first="done", second="ready"))
        with self.assertRaises(WorkspaceBusy):
            self.boot()
        done = threading.Event()
        step = base.Hub.step

        def observe(hub, job, *args):
            result = step(hub, job, *args)
            if job == "second":
                done.set()
            return result

        with patch.object(base.Hub, "step", observe):
            with d1 as daemon:
                self.assertTrue(done.wait(5))
                with self.assertRaises(WorkspaceBusy):
                    self.boot()
        self.assertFalse(daemon.background_errors)
        self.assertEqual(self.states(), dict(first="done", second="done"))
        self.assertEqual(len(self.t.t.calls), 2)
        self.assertEqual(self.t.t.totals()["turns"], 1)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM outputs").fetchone(), (2,))
        d2 = self.boot()
        self.addCleanup(d2.stop)
        self.assertEqual(self.states(), dict(first="done", second="done"))
        self.assertEqual(len(self.t.t.calls), 2)

    def test_failed_startup_and_start_release_lock(self):
        self.interrupt()
        with self.assertRaises(RuntimeError):
            self.boot(all_stopped=lambda _: False)
        self.assertEqual(self.states()["first"], "unknown")
        d = self.boot()
        self.addCleanup(d.stop)
        self.assertEqual(self.states(), dict(first="done", second="ready"))
        with patch.object(HeadlessDaemon75, "start", side_effect=RuntimeError("boom")):
            with self.assertRaises(RuntimeError):
                d.start()
        # A failed start must release the lock by itself, without stop().
        d2 = self.boot()
        self.addCleanup(d2.stop)
        self.assertEqual(self.states(), dict(first="done", second="ready"))
        self.assertEqual(self.t.t.totals()["turns"], 1)

    def test_preflight_missing_steps_table(self):
        self.interrupt()
        empty = self.t.root / "empty.steps"
        empty.touch(exist_ok=False)
        before_calls = len(self.t.t.calls)
        with self.assertRaises(StoreSchemaError) as caught:
            self.boot(steps=empty)
        msg = str(caught.exception)
        self.assertIn("store schema incomplete: steps", msg)
        self.assertIn("fish_steps51", msg)
        self.assertIn(str(empty), msg)
        self.assertEqual(empty.read_bytes(), b"")
        self.assertEqual(self.states(), dict(first="unknown", second="ready"))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM outputs").fetchone(), (0,))
        self.assertEqual(self.db.execute(
            "SELECT COUNT(*) FROM audit WHERE action='unknown>done'").fetchone(), (0,))
        self.assertEqual(self.t.t.totals()["turns"], 0)
        self.assertEqual(len(self.t.t.calls), before_calls)
        d = self.boot()
        self.addCleanup(d.stop)
        self.assertEqual(self.states(), dict(first="done", second="ready"))
        self.assertEqual(self.t.t.totals()["turns"], 1)
        self.assertEqual(len(self.t.t.calls), before_calls)

    def test_preflight_missing_steps_store_with_pending_jobs(self):
        self.interrupt()
        absent = self.t.root / "absent.steps"
        with self.assertRaises(StoreSchemaError) as caught:
            self.boot(steps=absent)
        msg = str(caught.exception)
        self.assertIn("store missing: steps", msg)
        self.assertIn(str(absent), msg)
        self.assertIn("pending", msg)
        self.assertFalse(absent.exists())
        self.assertEqual(self.states(), dict(first="unknown", second="ready"))
        d = self.boot()
        self.addCleanup(d.stop)
        self.assertEqual(self.states(), dict(first="done", second="ready"))

    def test_missing_steps_store_allowed_without_pending_jobs(self):
        fresh = self.t.root / "fresh.steps"
        d = self.boot(steps=fresh)
        self.addCleanup(d.stop)
        self.assertFalse(fresh.exists())
        self.assertEqual(self.states(), dict(first="ready", second="ready"))
        d.stop()

    def test_preflight_hub_stores(self):
        self.interrupt()
        cfg = self.cfg
        kwargs = dict(steps=cfg["steps"], journal=cfg["journal"], inbox=cfg["inbox"],
                      ledger=cfg["ledger"], notification_store=cfg["notification_store"])
        absent = self.t.root / "absent_hub.db"
        with self.assertRaises(StoreSchemaError) as caught:
            preflight_stores(hub_path=absent, **kwargs)
        self.assertIn("store missing: hub", str(caught.exception))
        self.assertFalse(absent.exists())

        bad = self.t.root / "bad_hub.db"
        with closing(sqlite3.connect(bad)) as db, db:
            db.execute("CREATE TABLE jobs(id TEXT PRIMARY KEY, owner TEXT, state TEXT, "
                       "progress TEXT, version INTEGER)")
        with self.assertRaises(StoreSchemaError) as caught:
            preflight_stores(hub_path=bad, **kwargs)
        msg = str(caught.exception)
        self.assertIn("store schema incomplete: hub", msg)
        self.assertIn(str(bad), msg)
        for name in ("outputs", "audit", "workflow71_workspace", "labels", "needs", "inputs"):
            self.assertIn(name, msg)
        self.assertEqual(self.tables(bad), {"jobs"})

        junk = self.t.root / "junk_hub.db"
        junk.write_bytes(b"not a sqlite database")
        with self.assertRaises(StoreSchemaError) as caught:
            preflight_stores(hub_path=junk, **kwargs)
        self.assertIn("store unreadable", str(caught.exception))
        self.assertEqual(junk.read_bytes(), b"not a sqlite database")

    def test_preflight_other_stores(self):
        self.interrupt()
        cases = [
            ("journal", "journal", "confirmed83", "intents84"),
            ("inbox", "inbox", "inbox85", None),
        ]
        for role, key, first, second in cases:
            bad = self.t.root / f"bad_{key}.db"
            with closing(sqlite3.connect(bad)) as db, db:
                db.execute("CREATE TABLE unrelated(x)")
            with self.assertRaises(StoreSchemaError) as caught:
                self.boot(**{key: bad})
            msg = str(caught.exception)
            self.assertIn(f"store schema incomplete: {role}", msg)
            self.assertIn(str(bad), msg)
            self.assertIn(first, msg)
            if second:
                self.assertIn(second, msg)
            self.assertEqual(self.tables(bad), {"unrelated"})
            self.assertEqual(self.states(), dict(first="unknown", second="ready"))

        bad_ledger = self.t.root / "bad_ledger.db"
        with closing(sqlite3.connect(bad_ledger)) as db, db:
            db.execute("CREATE TABLE unrelated(x)")
        with self.assertRaises(StoreSchemaError) as caught:
            self.boot(ledger=bad_ledger)
        self.assertIn("store schema incomplete: ledger", str(caught.exception))
        self.assertIn("fish_usage63", str(caught.exception))
        self.assertEqual(self.tables(bad_ledger), {"unrelated"})

        bad_notice = self.t.root / "bad_notice.db"
        with closing(sqlite3.connect(bad_notice)) as db, db:
            db.execute("CREATE TABLE unrelated(x)")
        with self.assertRaises(StoreSchemaError) as caught:
            self.boot(notification_store=bad_notice)
        self.assertIn("store schema incomplete: notifications", str(caught.exception))
        self.assertIn("fish_notifications75", str(caught.exception))
        self.assertEqual(self.tables(bad_notice), {"unrelated"})

        d = self.boot()
        self.addCleanup(d.stop)
        self.assertEqual(self.states(), dict(first="done", second="ready"))

    def test_wrong_workspace_releases_lock(self):
        self.interrupt()
        west = base.TempWorkspaceMixin().init_team_workspace(self.t.root/"west.db", "west")
        wh = base.Hub(str(west), {"w": lambda _: True})
        wh.db.close()
        with self.assertRaisesRegex(ValueError, "wrong workspace"):
            self.boot(hub_path=west)
        d = self.boot()
        self.addCleanup(d.stop)
        self.assertEqual(self.states(), dict(first="done", second="ready"))
