import os
import stat
import subprocess
import unittest
from pathlib import Path
from tempfile import mkdtemp
from types import SimpleNamespace
from unittest.mock import patch

from browser_tools79 import (
    BrowserDownload79, BrowserError79, BrowserSession79, BrowserWorkspace79,
    UrlGuard79, _unsafe_entry, safe_name,
)


PUBLIC = "8.8.8.8"
PUBLIC_V6 = "2606:4700:4700::1111"
URL = "https://page.example/"


class FakeBackend:
    def __init__(self):
        self.calls = []
        self.authorize = {}
        self.requests = []
        self.redirects = []
        self.click_target = None
        self.pending = []
        self.error = None
        self.snapshot = "title\n@e1 input"
        self.honor_snapshot_limit = False
        self.counter = 0

    def new_tab(self, authorize):
        self.counter += 1
        self.authorize[self.counter] = authorize
        return self.counter

    def navigate(self, handle, target):
        self.requests.append(target)
        for url in self.redirects:
            self.requests.append(self.authorize[handle](url))

    def read(self, handle, limit):
        if self.error is not None:
            raise self.error
        self.calls.append(("read", handle, limit))
        if self.honor_snapshot_limit:
            return self.snapshot[:limit]
        return self.snapshot

    def click(self, handle, ref):
        self.calls.append(("click", handle, ref))
        if self.click_target is not None:
            self.requests.append(self.authorize[handle](self.click_target))

    def fill(self, handle, ref, text):
        self.calls.append(("fill", handle, ref, text))

    def select(self, handle, ref, value):
        self.calls.append(("select", handle, ref, value))

    def press(self, handle, key):
        self.calls.append(("press", handle, key))

    def screenshot(self, handle, full_page):
        self.calls.append(("screenshot", handle, full_page))
        return b"\x89PNG\r\n\x1a\n"

    def upload(self, handle, ref, name, content):
        self.calls.append(("upload", handle, ref, name, content))

    def downloads(self, wait, timeout):
        self.calls.append(("downloads", wait, timeout))
        pending, self.pending = self.pending, []
        return pending

    def close_tab(self, handle):
        del self.authorize[handle]

    def close(self):
        self.calls.append(("close",))
        self.authorize.clear()


class FakeBus:
    def __init__(self):
        self.events = []

    def emit(self, topic, payload, *, source):
        self.events.append((topic, payload, source))


class UrlGuardTests(unittest.TestCase):
    def setUp(self):
        self.hosts = []
        self.records = [PUBLIC, PUBLIC_V6]
        self.guard = UrlGuard79(self.resolve)

    def resolve(self, host):
        self.hosts.append(host)
        return self.records

    def test_canonical_target_contains_all_addresses_and_port(self):
        result = self.guard.check("HTTPS://PAGE.Example.:8443/items?key=1#top")
        self.assertEqual(result.url, "https://page.example:8443/items?key=1#top")
        self.assertEqual((result.host, result.port), ("page.example", 8443))
        self.assertEqual(result.addresses, (PUBLIC, PUBLIC_V6))
        self.assertEqual(self.hosts, ["page.example"])

    def test_literal_addresses_do_not_use_resolver(self):
        for url, address in (
            ("http://8.8.8.8/", PUBLIC), (f"https://[{PUBLIC_V6}]/", PUBLIC_V6),
            ("https://[::ffff:8.8.8.8]/", "::ffff:808:808"),
        ):
            self.assertEqual(self.guard.check(url).addresses, (address,))
        self.assertEqual(self.hosts, [])

    def test_forbidden_schemes(self):
        for url in ("file:///docs", "chrome://settings", "javascript:void(0)", "ftp://page.example",
                    "data:text/plain,example", "blob:https://page.example/a"):
            with self.subTest(url=url), self.assertRaisesRegex(BrowserError79, "HTTP and HTTPS"):
                self.guard.check(url)
        self.assertEqual(self.hosts, [])

    def test_controls_and_backslashes(self):
        for url in (
            "\rhttps://page.example", "https://page.example\n/", "https://page.example/\x00",
            "https://page.example\\other.example", "https://page.example/%5c",
            "https://page.example/%0D%0A", "https://page.example/\u202e",
        ):
            with self.subTest(url=url), self.assertRaisesRegex(BrowserError79, "ambiguous"):
                self.guard.check(url)
        self.assertEqual(self.hosts, [])

    def test_userinfo_rejected(self):
        for url in ("https://name:secret@page.example/", "https://@page.example/"):
            with self.assertRaisesRegex(BrowserError79, "credentials"):
                self.guard.check(url)
        self.assertEqual(self.hosts, [])

    def test_local_names_rejected_without_dns(self):
        for name in ("localhost", "a.localhost.", "A.LOCAL", "b.internal", "a.home.arpa", "intranet"):
            with self.subTest(name=name), self.assertRaisesRegex(BrowserError79, "Local"):
                self.guard.check(f"https://{name}/")
        self.assertEqual(self.hosts, [])

    def test_confused_host_formats_rejected(self):
        for host in (
            "2130706433", "0x7f000001", "0177.0.0.1", "127.1", "8.8.8.8.",
            "0x7f.0.0.1", "[fe80::1%25Ethernet]", "%31%32%37.0.0.1",
            "[::1]other.example", "a.example:", "a.example:0", "a.example:65536",
        ):
            with self.subTest(host=host), self.assertRaisesRegex(BrowserError79, "ambiguous"):
                self.guard.check(f"https://{host}/")
        self.assertEqual(self.hosts, [])

    def test_nonpublic_literals(self):
        for host in (
            "127.0.0.1", "10.0.0.1", "192.168.1.1", "169.254.169.254", "100.64.0.1",
            "224.0.0.1", "240.0.0.1", "0.0.0.0", "192.0.2.1", "[::]", "[::1]",
            "[fe80::1]", "[fc00::1]", "[ff02::1]", "[::ffff:127.0.0.1]",
            "[::ffff:100.64.0.1]", "[64:ff9b::a00:1]",
        ):
            with self.subTest(host=host), self.assertRaisesRegex(BrowserError79, "must be public"):
                self.guard.check(f"https://{host}/")

    def test_all_dns_answers_must_be_public(self):
        for records in ([PUBLIC, "10.0.0.1"], [PUBLIC, "::ffff:192.168.1.1"]):
            self.records = records
            with self.assertRaisesRegex(BrowserError79, "must be public"):
                self.guard.check(URL)

    def test_non_ip_scoped_and_empty_dns_answers_fail_closed(self):
        for records in ([], ["page.example"], [PUBLIC, "fe80::1%1"], PUBLIC):
            self.records = records
            with self.subTest(records=records), self.assertRaisesRegex(BrowserError79, "resolved"):
                self.guard.check(URL)


class BrowserTests(unittest.TestCase):
    def setUp(self):
        self.base = Path(mkdtemp(prefix="browser79-", dir=os.environ.get("FH79_TEST_TEMP"))).resolve()
        self.root = self.base / "workspace"
        self.workspace = BrowserWorkspace79(self.root, upload_limit=4, download_limit=5)
        self.backend = FakeBackend()
        self.bus = FakeBus()
        self.resolved = []
        self.session = BrowserSession79(UrlGuard79(self.resolve), self.workspace, self.backend, self.bus)

    def resolve(self, host):
        self.resolved.append(host)
        return [PUBLIC, "10.0.0.1"] if host == "blocked.example" else [PUBLIC]

    def open_page(self):
        self.assertEqual(self.session.browser_open(URL), {"ok": True, "tab": "tab-1"})

    def assert_error(self, result, code):
        self.assertEqual(set(result), {"ok", "code", "error"})
        self.assertIs(result["ok"], False)
        self.assertEqual(result["code"], code)
        self.assertTrue(result["error"])

    def test_initial_navigation_blocked_before_backend(self):
        self.assert_error(self.session.browser_open("https://blocked.example/"), "non_public_ip")
        self.assertEqual(self.backend.authorize, {})
        self.assertEqual(self.backend.requests, [])

    def test_redirect_is_checked_every_time_before_request(self):
        self.backend.redirects = ["https://next.example/file", "https://page.example/again",
                                  "https://blocked.example/file"]
        self.assert_error(self.session.browser_open(URL), "non_public_ip")
        self.assertEqual(self.resolved, ["page.example", "next.example", "page.example", "blocked.example"])
        self.assertEqual([request.host for request in self.backend.requests],
                         ["page.example", "next.example", "page.example"])
        self.assertEqual(self.session.browser_tabs()["tabs"], [])
        self.assertEqual(self.backend.authorize, {})

    def test_navigation_triggered_by_click_is_checked(self):
        self.open_page()
        self.backend.click_target = "https://blocked.example/"
        self.assert_error(self.session.browser_click("@e1"), "non_public_ip")
        self.assertEqual(len(self.backend.requests), 1)
        self.assertEqual(self.session.browser_tabs()["active"], "tab-1")

    def test_snapshot_is_capped_at_32000_characters(self):
        self.open_page()
        self.backend.snapshot = "好" * 33_000
        result = self.session.browser_read()
        self.assertEqual(result, {"ok": True, "tab": "tab-1", "text": "好" * 32_000, "truncated": True})

    def test_snapshot_truncation_with_limit_respecting_backend(self):
        self.open_page()
        self.backend.honor_snapshot_limit = True
        text = "\U0001f41f" * 32_000
        for suffix, truncated in (("", False), ("x", True)):
            with self.subTest(length=len(text) + len(suffix)):
                self.backend.snapshot = text + suffix
                self.assertEqual(self.session.browser_read(), {
                    "ok": True, "tab": "tab-1", "text": text, "truncated": truncated,
                })
        self.assertEqual(self.backend.calls[-2:], [("read", 1, 32_001)] * 2)

    def test_action_result_shapes_and_fill_submits_with_enter(self):
        self.open_page()
        expected = {"ok": True, "tab": "tab-1"}
        self.assertEqual(self.session.browser_click("@e1"), expected)
        self.assertEqual(self.session.browser_fill("@e2", "sample"), expected)
        self.assertEqual(self.session.browser_fill("@e2", "sample", submit=True), expected)
        self.assertEqual(self.session.browser_select("@e3", "choice"), expected)
        self.assertEqual(self.session.browser_press("Tab"), expected)
        self.assertEqual(self.backend.calls, [
            ("click", 1, "@e1"), ("fill", 1, "@e2", "sample"), ("fill", 1, "@e2", "sample"),
            ("press", 1, "Enter"), ("select", 1, "@e3", "choice"), ("press", 1, "Tab"),
        ])

    def test_events_contain_only_success_and_errors_do_not_echo_secrets(self):
        secret = "sample-sensitive-value"
        self.assertTrue(self.session.browser_open(f"{URL}?q={secret}")["ok"])
        self.assertTrue(self.session.browser_fill("@e1", secret)["ok"])
        self.backend.error = ValueError(secret)
        result = self.session.browser_read()
        self.assert_error(result, "backend_error")
        self.assertNotIn(secret, repr(result))
        self.assertEqual(self.bus.events, [
            ("browser.open", {"ok": True}, "browser_tools79"),
            ("browser.fill", {"ok": True}, "browser_tools79"),
            ("browser.read", {"ok": False}, "browser_tools79"),
        ])

    def test_tabs_cap_switch_close_and_reopen(self):
        for count in range(1, 9):
            result = self.session.browser_tabs("new")
            self.assertEqual(result["active"], f"tab-{count}")
        self.assert_error(self.session.browser_tabs("new"), "tab_limit")
        self.assert_error(self.session.browser_open(URL, new_tab=True), "tab_limit")
        self.assertEqual(self.backend.counter, 8)
        self.assertEqual(self.session.browser_tabs("switch", "tab-2")["active"], "tab-2")
        self.assertEqual(self.session.browser_tabs("close")["active"], "tab-8")
        self.assertEqual(self.session.browser_open(URL, new_tab=True)["tab"], "tab-9")
        self.assert_error(self.session.browser_read(tab="tab-2"), "no_tab")

    def test_close_idempotent_and_terminal(self):
        self.open_page()
        self.assertEqual(self.session.browser_close(), {"ok": True})
        self.assertEqual(self.session.browser_close(), {"ok": True})
        self.assertEqual(self.backend.calls, [("close",)])
        self.assert_error(self.session.browser_tabs(), "closed")

    def test_bad_inputs_are_structured(self):
        self.open_page()
        for result in (self.session.browser_screenshot(path="elsewhere"),
                       self.session.browser_fill("@e1", "sample", submit="false"),
                       self.session.browser_press("Ctrl+L"),
                       self.session.browser_click(),
                       self.session.browser_tabs("switch"),
                       self.session.browser_downloads(wait=True, timeout=601)):
            self.assert_error(result, "invalid_argument")
        self.assertEqual(self.backend.calls, [])

    def test_upload_plain_file_and_size_boundary(self):
        self.open_page()
        (self.root / "uploads" / "test.txt").write_bytes(b"1234")
        (self.root / "uploads" / "large.txt").write_bytes(b"12345")
        self.assertEqual(self.session.browser_upload("@e1", "test.txt"), {"ok": True, "tab": "tab-1"})
        self.assert_error(self.session.browser_upload("@e1", "large.txt"), "upload_too_large")
        self.assertEqual(self.backend.calls, [("upload", 1, "@e1", "test.txt", b"1234")])

    def test_oversized_upload_is_rejected_before_open(self):
        self.open_page()
        (self.root / "uploads" / "large.txt").write_bytes(b"12345")
        with patch("browser_tools79.os.open", side_effect=AssertionError) as open_file:
            self.assert_error(self.session.browser_upload("@e1", "large.txt"), "upload_too_large")
        open_file.assert_not_called()

    def test_regular_reparse_entries_are_rejected(self):
        info = SimpleNamespace(st_mode=stat.S_IFREG, st_file_attributes=stat.FILE_ATTRIBUTE_REPARSE_POINT)
        self.assertTrue(_unsafe_entry(info))

    def test_upload_traversal_absolute_ads_and_directories(self):
        self.open_page()
        outside = self.base / "outside.txt"
        outside.write_bytes(b"123")
        (self.root / "uploads" / "folder").mkdir()
        for name in ("..", "../outside.txt", "..\\outside.txt", str(outside), "test.txt:stream", "folder"):
            with self.subTest(name=name):
                self.assert_error(self.session.browser_upload("@e1", name), "unsafe_path")
        self.assert_error(self.session.browser_upload("@e1", "missing.txt"), "upload_unavailable")
        self.assertEqual(self.backend.calls, [])

    def test_upload_symlink_to_local_file_is_rejected(self):
        self.open_page()
        folder = self.root / "uploads"
        target = folder / "plain.txt"
        target.write_bytes(b"123")
        try:
            (folder / "link.txt").symlink_to(target)
        except OSError:
            self.skipTest("Windows account cannot create symbolic links")
        self.assert_error(self.session.browser_upload("@e1", "link.txt"), "unsafe_path")
        self.assertEqual(self.backend.calls, [])

    def test_upload_hardlink_is_rejected(self):
        self.open_page()
        target = self.base / "outside.txt"
        target.write_bytes(b"123")
        os.link(target, self.root / "uploads" / "linked.txt")
        self.assert_error(self.session.browser_upload("@e1", "linked.txt"), "unsafe_path")
        self.assertEqual(self.backend.calls, [])

    @unittest.skipUnless(os.name == "nt", "Windows junction test")
    def test_windows_junction_cannot_redirect_workspace_upload_or_download(self):
        self.open_page()
        outside = self.base / "outside"
        outside.mkdir()
        (outside / "file.txt").write_bytes(b"123")
        for kind in ("uploads", "downloads", "shots"):
            folder = self.root / kind
            folder.rename(self.root / f"original-{kind}")
            result = subprocess.run(
                ["cmd.exe", "/d", "/c", "mklink", "/J", str(folder), str(outside)],
                capture_output=True, check=False,
            )
            if result.returncode != 0:
                self.skipTest("Windows account or filesystem cannot create junctions")
        self.assert_error(self.session.browser_upload("@e1", "file.txt"), "unsafe_path")
        self.backend.pending = [BrowserDownload79("file.txt", [b"data"])]
        self.assert_error(self.session.browser_downloads()["downloads"][0], "unsafe_path")
        self.assert_error(self.session.browser_screenshot(), "unsafe_path")
        self.assertEqual(list(outside.iterdir()), [outside / "file.txt"])

    def test_filename_sanitization(self):
        self.assertEqual(safe_name("CON.txt.  "), "_CON.txt")
        for name in ("NUL.txt", "COM1.txt", "LPT１.txt", "AUX .txt", "CONIN$"):
            self.assertTrue(safe_name(name).startswith("_"), name)
        self.assertEqual(safe_name("..\\a\u202eb\x00/:c.txt\t ."), "__ab__c.txt")
        self.assertEqual(safe_name(""), "download")
        self.assertEqual(safe_name("a.\u2003"), "a")

    def test_screenshot_path_generated_in_shots(self):
        self.open_page()
        first = self.session.browser_screenshot(full_page=True)
        second = self.session.browser_screenshot()
        self.assertEqual(set(first), {"ok", "tab", "name", "path", "size"})
        self.assertRegex(first["path"], r"^shots/shot-[0-9a-f]{32}\.png$")
        self.assertNotEqual(first["name"], second["name"])
        self.assertEqual((self.root / first["path"]).read_bytes(), b"\x89PNG\r\n\x1a\n")
        self.assertEqual(self.backend.calls[-2:], [("screenshot", 1, True), ("screenshot", 1, False)])

    def test_download_wait_temporary_file_atomic_name_and_no_overwrite(self):
        folder = self.root / "downloads"
        (folder / "file.txt").write_bytes(b"old")

        def chunks():
            self.assertFalse((folder / "file (2).txt").exists())
            self.assertEqual(len(list((folder / ".staging").glob("*.part"))), 1)
            yield b"12"
            yield b"345"

        self.backend.pending = [BrowserDownload79("file.txt", chunks())]
        result = self.session.browser_downloads(wait=True, timeout=2)
        self.assertEqual(result, {"ok": True, "downloads": [
            {"name": "file (2).txt", "path": "downloads/file (2).txt", "size": 5},
        ]})
        self.assertEqual(self.backend.calls, [("downloads", True, 2)])
        self.assertEqual((folder / "file.txt").read_bytes(), b"old")
        self.assertEqual((folder / "file (2).txt").read_bytes(), b"12345")
        self.assertEqual(len(list((folder / ".staging").glob("*.part"))), 0 if os.name == "nt" else 1)
        self.assertEqual(self.session.browser_downloads(), result)

    def test_download_stream_over_limit_cancelled_and_partial_emptied(self):
        closed = []

        def chunks():
            try:
                yield b"1234"
                yield b"56"
                self.fail("stream continued past the limit")
            finally:
                closed.append(True)

        self.backend.pending = [BrowserDownload79("../too-big.txt", chunks())]
        result = self.session.browser_downloads()
        self.assert_error(result["downloads"][0], "download_too_large")
        self.assertEqual(closed, [True])
        folder = self.root / "downloads"
        self.assertEqual(list(folder.iterdir()), [folder / ".staging"])
        self.assertEqual([path.stat().st_size for path in (folder / ".staging").iterdir()], [0])

    def test_download_stream_failure_discards_partial_and_continues(self):
        def chunks():
            yield b"1"
            raise ValueError("private backend message")

        self.backend.pending = [
            BrowserDownload79("failed.txt", chunks()),
            BrowserDownload79("..\\NUL:pass\u202e.txt", [b"ok"]),
        ]
        records = self.session.browser_downloads()["downloads"]
        self.assert_error(records[0], "backend_error")
        self.assertNotIn("private backend message", repr(records))
        self.assertEqual(records[1]["path"], "downloads/__NUL_pass.txt")
        self.assertEqual(
            [path for path in (self.root / "downloads").iterdir() if path.is_file()],
            [self.root / records[1]["path"]],
        )

    def test_download_close_failure_preserves_over_limit_error(self):
        close_attempts = []

        def chunks():
            try:
                yield b"1234"
                yield b"56"
                self.fail("stream continued past the limit")
            finally:
                close_attempts.append(True)
                raise RuntimeError("close failed")

        self.backend.pending = [BrowserDownload79("too-big.txt", chunks())]
        self.assert_error(self.session.browser_downloads()["downloads"][0], "download_too_large")
        self.assertEqual(close_attempts, [True])
        folder = self.root / "downloads"
        self.assertEqual(list(folder.iterdir()), [folder / ".staging"])
        self.assertEqual([path.stat().st_size for path in (folder / ".staging").iterdir()], [0])

    def test_download_close_failure_after_complete_iteration_prevents_publication(self):
        payload = iter((b"12345",))

        class Stream:
            def __iter__(self):
                return self

            def __next__(self):
                return next(payload)

            def close(self):
                raise RuntimeError("close failed")

        self.backend.pending = [BrowserDownload79("failed.txt", Stream())]
        self.assert_error(self.session.browser_downloads()["downloads"][0], "backend_error")
        folder = self.root / "downloads"
        self.assertEqual(list(folder.iterdir()), [folder / ".staging"])
        self.assertEqual([path.stat().st_size for path in (folder / ".staging").iterdir()], [0])


if __name__ == "__main__":
    unittest.main()
