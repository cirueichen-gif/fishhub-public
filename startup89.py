"""Exclusive offline host startup (Step 89).

One live host per workspace: an OS-level cross-process exclusive file lock is
acquired before schema preflight and recovery and held until the daemon has
fully stopped. The OS releases the lock if the process dies. Existing stores
are preflighted read-only: a missing or unreadable store, or a store missing
tables recovery depends on, is refused with a diagnosable StoreSchemaError
instead of silently accepting or creating an empty replacement database.
"""
from contextlib import closing
import os
import sqlite3
import threading

from startup88 import recovered_daemon as _recovered_daemon
from usage_host82 import _identity
from usage_ledger63 import _db_path


class WorkspaceBusy(RuntimeError):
    """Another live host already holds this workspace's exclusive lock."""


class StoreSchemaError(ValueError):
    """A required store is missing, unreadable, or lacks required tables."""


REQUIRED_TABLES = {
    "hub": ("jobs", "outputs", "audit", "workflow71_workspace", "labels", "needs", "inputs"),
    "steps": ("fish_steps51",),
    "journal": ("confirmed83", "intents84"),
    "inbox": ("inbox85",),
    "ledger": ("fish_usage63",),
    "notifications": ("fish_notifications75",),
}


def lock_path_for(hub_path):
    hub = _db_path(hub_path)
    return hub.with_name(hub.name + ".host.lock")


class WorkspaceLock:
    """Non-blocking cross-process exclusive lock on a file, owned by one handle."""

    def __init__(self, path):
        self.path = _db_path(path)
        self._fd = None

    @property
    def held(self):
        return self._fd is not None

    def acquire(self):
        if self._fd is not None:
            raise RuntimeError("workspace lock already held")
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            if os.fstat(fd).st_size == 0:
                try:
                    os.write(fd, b"\0")
                except PermissionError:
                    # A concurrent process may already hold byte 0 of a fresh
                    # lock file; report busy instead of a raw permission error.
                    raise WorkspaceBusy(f"workspace busy: {self.path}") from None
            os.lseek(fd, 0, os.SEEK_SET)
            if os.name == "nt":
                import msvcrt
                try:
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                except OSError:
                    raise WorkspaceBusy(f"workspace busy: {self.path}") from None
            else:
                import fcntl
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError:
                    raise WorkspaceBusy(f"workspace busy: {self.path}") from None
        except BaseException:
            os.close(fd)
            raise
        self._fd = fd
        return self

    def release(self):
        fd, self._fd = self._fd, None
        if fd is None:
            return
        try:
            if os.name == "nt":
                import msvcrt
                try:
                    os.lseek(fd, 0, os.SEEK_SET)
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            else:
                import fcntl
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
        finally:
            os.close(fd)

    def __enter__(self):
        return self.acquire()

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.release()
        return False


def _read_only(path):
    return sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)


def _read_tables(path):
    if path.stat().st_size == 0:
        return set()
    try:
        with closing(_read_only(path)) as db:
            return {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
    except sqlite3.Error as exc:
        raise StoreSchemaError(f"store unreadable: {path}: {exc}") from None


def _pending_jobs(path):
    try:
        with closing(_read_only(path)) as db:
            return db.execute(
                "SELECT COUNT(*) FROM jobs WHERE state IN ('busy','unknown')"
            ).fetchone()[0]
    except sqlite3.Error as exc:
        raise StoreSchemaError(f"hub jobs unreadable: {path}: {exc}") from None


def _as_path(value):
    inner = getattr(value, "_path", value)
    return _db_path(inner)


def preflight_stores(*, hub_path, steps, journal, inbox, ledger, notification_store=None):
    paths = {
        "hub": _db_path(hub_path),
        "steps": _db_path(steps),
        "journal": _db_path(journal),
        "inbox": _db_path(inbox),
        "ledger": _as_path(ledger),
    }
    if notification_store is not None:
        paths["notifications"] = _as_path(notification_store)

    hub = paths["hub"]
    if not hub.is_file():
        raise StoreSchemaError(f"store missing: hub ({hub})")
    tables = _read_tables(hub)
    missing = [name for name in REQUIRED_TABLES["hub"] if name not in tables]
    if missing:
        raise StoreSchemaError(
            f"store schema incomplete: hub ({hub}): missing {', '.join(missing)}")

    pending = _pending_jobs(hub)
    for role in ("steps", "journal", "inbox", "ledger", "notifications"):
        path = paths.get(role)
        if path is None:
            continue
        if not path.is_file():
            if role in ("steps", "journal", "inbox", "ledger") and pending:
                raise StoreSchemaError(
                    f"store missing: {role} ({path}) while pending recovery jobs exist")
            continue
        tables = _read_tables(path)
        missing = [name for name in REQUIRED_TABLES[role] if name not in tables]
        if missing:
            raise StoreSchemaError(
                f"store schema incomplete: {role} ({path}): missing {', '.join(missing)}")
    return paths


def _abort_ready_job(hub_path, job):
    """Cancel a job that has not been claimed yet; never touch busy/unknown/done."""
    if type(job) is not str or not job or len(job) > 80:
        return False
    path = _db_path(hub_path)
    if not path.is_file():
        return False
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True,
                                     timeout=5.0, isolation_level=None)) as db:
            db.execute("PRAGMA busy_timeout=30000")
            mode = db.execute("PRAGMA journal_mode=PERSIST").fetchone()[0]
            if str(mode).lower() != "persist":
                return False
            changed = db.execute(
                "UPDATE jobs SET state='aborted',progress='aborted by admin' "
                "WHERE id=? AND state='ready'", (job,)).rowcount
            return changed == 1
    except sqlite3.Error:
        return False


class LockedDaemon:
    """Hold the workspace lock from before recovery until stop() completes."""

    def __init__(self, daemon, lock, admin=None):
        self._admin = admin
        self._daemon = daemon
        self._lock = lock
        self._lifecycle = threading.Lock()
        self._started = False

    def start(self):
        with self._lifecycle:
            if not self._lock.held:
                raise RuntimeError("workspace lock already released")
            if self._started:
                raise RuntimeError("daemon already started")
            self._started = True
            try:
                if self._admin is not None:
                    self._admin.start()
                self._daemon.start()
            except BaseException:
                # A failed shutdown needs an explicit retry while still locked.
                self._shutdown()
                raise
            return self

    def stop(self):
        with self._lifecycle:
            if self._lock.held:
                self._shutdown()

    @property
    def admin_url(self):
        if self._admin is None or self._admin.port is None:
            return None
        return self._admin.base_url

    def _shutdown(self):
        try:
            self._daemon.stop()
        finally:
            if self._admin is not None:
                self._admin.close()
        self._lock.release()

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.stop()
        return False

    def __getattr__(self, name):
        return getattr(self._daemon, name)


def exclusive_recovered_daemon(*, workspace, hub_path, worker, all_stopped, recipients,
                               route, resolve, steps, journal, inbox, ledger, admin_token=None, **options):
    ws = _identity(workspace)
    hub = _db_path(hub_path)
    lock = WorkspaceLock(lock_path_for(hub)).acquire()
    try:
        preflight_stores(hub_path=hub, steps=steps, journal=journal, inbox=inbox,
                         ledger=ledger,
                         notification_store=options.get("notification_store"))
        admin = None
        if admin_token is not None:
            from functools import partial
            from admin91 import AdminFallbackServer, admin_snapshot
            snapshot = partial(admin_snapshot, workspace=ws, hub_path=hub,
                               steps_path=steps, ledger_path=ledger)

            def _reload():
                preflight_stores(
                    hub_path=hub, steps=steps, journal=journal, inbox=inbox,
                    ledger=ledger,
                    notification_store=options.get("notification_store"))
                return {"stores": "ok"}

            def _abort(job):
                return _abort_ready_job(hub, job)

            admin = AdminFallbackServer(token=admin_token, snapshot=snapshot,
                                        reload=_reload, abort=_abort)
        daemon = _recovered_daemon(
            workspace=ws, hub_path=hub, worker=worker, all_stopped=all_stopped,
            recipients=recipients, route=route, resolve=resolve,
            steps=steps, journal=journal, inbox=inbox, ledger=ledger, **options)
    except BaseException:
        lock.release()
        raise
    return LockedDaemon(daemon, lock, admin)
