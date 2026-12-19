"""Offline tests for the optional browser-read to work-queue bridge (Step 81)."""

import os
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import mkdtemp

from core import Hub
from read_bridge79 import complete_read
from tasks import Tasks
from test_browser_tools79 import (
    BrowserSession79,
    BrowserWorkspace79,
    FakeBackend,
    PUBLIC,
    URL,
    UrlGuard79,
)
from worker53 import run_once


class _Session:
    def __init__(self, result):
        self.result = result
        self.calls = 0

    def browser_read(self):
        self.calls += 1
        if isinstance(self.result, BaseException):
            raise self.result
        return self.result


class _StrSubclass(str):
    pass


class _DictSubclass(dict):
    pass


class ReadBridge79Tests(unittest.TestCase):
    def test_complete_read_confirms_only_strict_full_success(self):
        text = "魚" * 32000
        consumed = []

        def accept(value):
            consumed.append(value)
            return True

        session = _Session({"ok": True, "tab": "tab-1", "text": text, "truncated": False})
        self.assertIs(complete_read(session, accept), True)
        self.assertEqual(consumed, [text])
        self.assertEqual(session.calls, 1)

        empty = []
        self.assertIs(complete_read(
            _Session({"ok": True, "text": "", "truncated": False}),
            lambda value: empty.append(value) is None and True,
        ), True)
        self.assertEqual(empty, [""])

        refused = [
            {"ok": False, "code": "closed", "error": "closed"},
            {"ok": 1, "text": "x", "truncated": False},
            {"ok": True, "text": "x", "truncated": True},
            {"ok": True, "text": "x"},
            {"ok": True, "text": "x", "truncated": 0},
            {"ok": True, "text": None, "truncated": False},
            {"ok": True, "text": 123, "truncated": False},
            {"ok": True, "text": _StrSubclass("x"), "truncated": False},
            ["ok", True, "x", False],
            None,
        ]
        for bad in refused:
            with self.subTest(bad=bad):
                calls = []
                self.assertIs(complete_read(
                    _Session(bad),
                    lambda value: calls.append(value) is None and True,
                ), False)
                self.assertEqual(calls, [])

        subclass = _DictSubclass({"ok": True, "text": "x", "truncated": False})
        self.assertIs(complete_read(_Session(subclass), lambda value: True), False)

    def test_consumer_must_return_identity_true(self):
        text = "page"
        for confirm in (None, 0, 1, "True", [text], object()):
            with self.subTest(confirm=confirm):
                calls = []

                def consume(value, result=confirm):
                    calls.append(value)
                    return result

                self.assertIs(complete_read(
                    _Session({"ok": True, "text": text, "truncated": False}), consume,
                ), False)
                self.assertEqual(calls, [text])
        self.assertIs(complete_read(
            _Session({"ok": True, "text": text, "truncated": False}),
            lambda value: True if value == text else False,
        ), True)

    def test_browser_read_and_consumer_exceptions_propagate(self):
        with self.assertRaises(OSError):
            complete_read(_Session(OSError("synthetic")), lambda value: True)

        calls = []

        def consume(value):
            calls.append(value)
            raise RuntimeError("downstream")

        with self.assertRaises(RuntimeError):
            complete_read(
                _Session({"ok": True, "text": "page", "truncated": False}), consume,
            )
        self.assertEqual(calls, ["page"])

    def test_real_browser_read_bridge_handles_boundary_truncation_and_error(self):
        base = Path(mkdtemp(prefix="readbridge79-")).resolve()
        backend = FakeBackend()
        session = BrowserSession79(
            UrlGuard79(lambda host: [PUBLIC]), BrowserWorkspace79(base / "workspace"), backend,
        )
        try:
            self.assertEqual(session.browser_open(URL), {"ok": True, "tab": "tab-1"})
            backend.honor_snapshot_limit = True

            backend.snapshot = "好" * 32000
            seen = []
            self.assertIs(complete_read(
                session, lambda value: seen.append(len(value)) is None and True,
            ), True)
            self.assertEqual(seen, [32000])

            backend.snapshot = "好" * 32001
            self.assertIs(complete_read(session, lambda value: False), False)

            backend.error = ValueError("synthetic")
            self.assertIs(complete_read(session, lambda value: True), False)
            self.assertEqual(
                backend.calls, [("read", 1, 32001), ("read", 1, 32001)],
            )
        finally:
            self.assertEqual(session.browser_close(), {"ok": True})

    def test_work_queue_done_only_when_complete_read_confirmed(self):
        for case in ("error", "partial", "refused", "full"):
            with self.subTest(case=case):
                path = Path(mkdtemp(prefix="readbridge79-q-")) / "jobs.db"
                hub = Hub(path, {"reader": lambda job: True})
                with closing(hub.db):
                    self.assertEqual(
                        hub.db.execute("PRAGMA journal_mode=PERSIST").fetchone()[0].lower(),
                        "persist",
                    )
                    Tasks(hub).add("read", "read")
                    Tasks(hub).add("after", "after", ["read"])
                    seen = []

                    def work(job, version):
                        self.assertEqual((job, version), ("read", 1))
                        if case == "error":
                            result = {"ok": False, "code": "backend_error", "error": "x"}
                        elif case == "partial":
                            result = {"ok": True, "text": "x" * 32000, "truncated": True}
                        else:
                            result = {"ok": True, "text": "x" * 32000, "truncated": False}
                        return complete_read(
                            _Session(result),
                            lambda value: seen.append(len(value)) is None and case != "refused",
                        )

                    self.assertEqual(
                        run_once(hub, "reader", work), ("read", "done" if case == "full" else "unknown"),
                    )
                    self.assertEqual(
                        seen, [32000] if case in ("full", "refused") else [],
                    )

                reopened = Hub(path, {"reader": lambda job: True})
                with closing(reopened.db):
                    calls = []

                    def run():
                        return run_once(reopened, "reader", lambda job, version: calls.append(job) is None)

                    if case == "full":
                        self.assertEqual(run(), ("after", "done"))
                        self.assertIsNone(run())
                        self.assertEqual(calls, ["after"])
                    else:
                        self.assertIsNone(run())
                        self.assertEqual(calls, [])
                    states = {row["id"]: row["state"] for row in Tasks(reopened).listing()}
                    self.assertEqual(
                        states, {"read": "done" if case == "full" else "unknown", "after": "done" if case == "full" else "ready"},
                    )

    def test_optional_bridge_absence_leaves_core_and_worker_usable(self):
        package = Path(__file__).resolve().parent
        scratch = mkdtemp(prefix="readbridge79-detach-")
        code = "\n".join((
            "import sys",
            "sys.path.insert(0, " + repr(str(package)) + ")",
            "sys.modules['read_bridge79'] = None",
            "from pathlib import Path",
            "from contextlib import closing",
            "from core import Hub",
            "from tasks import Tasks",
            "from worker53 import run_once",
            "p = Path(" + repr(str(scratch)) + ") / 'jobs.db'",
            "h = Hub(p, {'w': lambda j: True})",
            "with closing(h.db):",
            "    Tasks(h).add('j', 'job')",
            "    assert run_once(h, 'w', lambda job, version: True) == ('j', 'done')",
            "    assert Tasks(h).listing()[0]['state'] == 'done'",
            "print('OK')",
        ))
        proc = subprocess.run(
            [sys.executable, "-B", "-X", "utf8", "-W", "error", "-c", code],
            cwd=str(package), capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(proc.stdout.strip(), "OK")
        self.assertNotIn("Exception", proc.stderr)
