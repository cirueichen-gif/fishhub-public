"""Step 153 dedicated tests: workspace file tools, path safety, approvals."""
import ast
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from agent_loop77 import (
    AgentToolCatalog77,
    AgentTurnRunner77,
    ApprovalGateStore77,
)
from file_tools153 import (
    FILE_TOOLS153,
    WRITE_TOOLS153,
    FsMount153,
    _parse_rg_json,
)
from tool_context142 import bind_tool_context

WS = "ws-step153"
BOT = "bot-step153"


class Step153Tests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="fishhub153_")
        self.addCleanup(self._tmp.cleanup)
        self.tmp = Path(self._tmp.name)
        self.root = self.tmp / "root"
        self.root.mkdir()
        self.outside = self.tmp / "outside"
        self.outside.mkdir()
        (self.outside / "secret.txt").write_text("TOP SECRET\n", encoding="utf-8")
        self.mount = FsMount153(
            workspace=WS, root=self.root, bot_ids=[BOT])
        self._ctx = bind_tool_context(
            workspace=WS, bot_id=BOT, channel_kind="thread",
            thread_id="thr_step153", turn_id="turn-step153")
        self._ctx.__enter__()
        self.addCleanup(self._ctx.__exit__, None, None, None)

    def write(self, rel, text_or_bytes):
        p = self.root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        if type(text_or_bytes) is bytes:
            p.write_bytes(text_or_bytes)
        else:
            p.write_bytes(text_or_bytes.encode("utf-8"))
        return p

    # -- view_file ---------------------------------------------------------

    def test_view_file_line_numbers_range_and_char_cap(self):
        self.write("a.txt", "one\ntwo\nthree\nfour\nfive\n")
        res = self.mount.view_file({"path": "a.txt"})
        self.assertTrue(res["ok"])
        self.assertEqual(res["total_lines"], 5)
        self.assertEqual(res["start_line"], 1)
        self.assertEqual(res["end_line"], 5)
        self.assertFalse(res["truncated"])
        self.assertTrue(res["content"].startswith("    1: one\n    2: two"))
        sub = self.mount.view_file(
            {"path": "a.txt", "start_line": 2, "end_line": 3})
        self.assertEqual(sub["content"], "    2: two\n    3: three")
        self.assertEqual(sub["start_line"], 2)
        self.assertEqual(sub["end_line"], 3)
        self.assertTrue(sub["truncated"])
        self.assertEqual(sub["next_start_line"], 4)
        small = self.mount.view_file(
            {"path": "a.txt", "start_line": 1, "end_line": 5, "max_chars": 12})
        self.assertTrue(small["truncated"])
        self.assertLessEqual(len(small["content"]), 12)
        self.assertGreaterEqual(small["chars"], 0)

    def test_view_file_large_file_is_truncated(self):
        text = "\n".join(f"line {i:04d} " + "x" * 30 for i in range(1, 600)) + "\n"
        self.write("large.txt", text)
        res = self.mount.view_file({"path": "large.txt", "max_chars": 300})
        self.assertTrue(res["ok"])
        self.assertEqual(res["total_lines"], 599)
        self.assertTrue(res["truncated"])
        self.assertLessEqual(len(res["content"]), 300)
        self.assertLess(res["end_line"], 599)
        self.assertGreater(res["next_start_line"], 1)
        res2 = self.mount.view_file(
            {"path": "large.txt", "start_line": res["next_start_line"],
             "end_line": res["next_start_line"] + 1, "max_chars": 200})
        self.assertTrue(res2["ok"])
        self.assertIn(f"{res2['start_line']:5d}: line", res2["content"])
        bad = self.mount.view_file({"path": "large.txt", "start_line": 0})
        self.assertFalse(bad["ok"])
        self.assertEqual(bad["code"], "invalid_args")

    def test_binary_files_are_handled(self):
        self.write("pic.bin", b"\x89PNG\r\n\x1a\n\x00\x00\x00binary")
        self.write("bad-utf8.dat", b"\xff\xfe\xfa")
        self.write("text.txt", "alpha\nbeta\n")
        for name in ("pic.bin", "bad-utf8.dat"):
            res = self.mount.view_file({"path": name})
            self.assertFalse(res["ok"])
            self.assertEqual(res["code"], "binary_file")
            edit = self.mount.str_replace_editor(
                {"action": "str_replace", "path": name,
                 "old_str": "a", "new_str": "b"})
            self.assertFalse(edit["ok"])
            self.assertEqual(edit["code"], "binary_file")
        before = (self.root / "pic.bin").read_bytes()
        patch = self.mount.apply_patch({"patch":
            "*** Begin Patch\n*** Update File: pic.bin\n@@\n"
            "-binary\n+x\n*** End Patch"})
        self.assertFalse(patch["ok"])
        self.assertEqual((self.root / "pic.bin").read_bytes(), before)
        search = self.mount.search_files({"pattern": "binary"})
        self.assertTrue(search["ok"])
        self.assertEqual(search["count"], 0)

    # -- str_replace_editor ------------------------------------------------

    def test_str_replace_zero_or_multiple_matches_rejected_unchanged(self):
        p = self.write("s.txt", "alpha\nbeta\ngamma\nbeta\n")
        before = p.read_bytes()
        zero = self.mount.str_replace_editor(
            {"action": "str_replace", "path": "s.txt",
             "old_str": "missing", "new_str": "x"})
        self.assertFalse(zero["ok"])
        self.assertEqual(zero["code"], "str_replace_no_match")
        self.assertIn("0 times", zero["error"])
        self.assertEqual(p.read_bytes(), before)
        many = self.mount.str_replace_editor(
            {"action": "str_replace", "path": "s.txt",
             "old_str": "beta", "new_str": "x"})
        self.assertFalse(many["ok"])
        self.assertEqual(many["code"], "str_replace_multiple_matches")
        self.assertIn("2 times", many["error"])
        self.assertEqual(p.read_bytes(), before)
        undo = self.mount.str_replace_editor(
            {"action": "undo_edit", "path": "s.txt"})
        self.assertFalse(undo["ok"])
        self.assertEqual(undo["code"], "nothing_to_undo")
        self.assertEqual(p.read_bytes(), before)

    def test_str_replace_unique_and_undo(self):
        p = self.write("s.txt", "hello world\n")
        res = self.mount.str_replace_editor(
            {"action": "str_replace", "path": "s.txt",
             "old_str": "world", "new_str": "FishHub"})
        self.assertTrue(res["ok"])
        self.assertEqual(res["matches"], 1)
        self.assertEqual(p.read_text(encoding="utf-8"), "hello FishHub\n")
        second = self.mount.str_replace_editor(
            {"action": "str_replace", "path": "s.txt",
             "old_str": "hello", "new_str": "hi"})
        self.assertTrue(second["ok"])
        self.assertEqual(p.read_text(encoding="utf-8"), "hi FishHub\n")
        u1 = self.mount.str_replace_editor({"action": "undo_edit", "path": "s.txt"})
        self.assertTrue(u1["ok"])
        self.assertEqual(p.read_text(encoding="utf-8"), "hello FishHub\n")
        u2 = self.mount.str_replace_editor({"action": "undo_edit", "path": "s.txt"})
        self.assertTrue(u2["ok"])
        self.assertEqual(p.read_text(encoding="utf-8"), "hello world\n")
        u3 = self.mount.str_replace_editor({"action": "undo_edit", "path": "s.txt"})
        self.assertFalse(u3["ok"])
        self.assertEqual(u3["code"], "nothing_to_undo")

    def test_create_insert_and_undo(self):
        c = self.mount.str_replace_editor(
            {"action": "create", "path": "nested/new.txt",
             "file_text": "第一行\n第二行\n"})
        self.assertTrue(c["ok"])
        p = self.root / "nested" / "new.txt"
        self.assertEqual(p.read_text(encoding="utf-8"), "第一行\n第二行\n")
        again = self.mount.str_replace_editor(
            {"action": "create", "path": "nested/new.txt", "file_text": "x"})
        self.assertFalse(again["ok"])
        self.assertEqual(again["code"], "file_exists")
        ins = self.mount.str_replace_editor(
            {"action": "insert", "path": "nested/new.txt",
             "insert_line": 1, "new_str": "插入行"})
        self.assertTrue(ins["ok"])
        self.assertEqual(p.read_text(encoding="utf-8"), "第一行\n插入行\n第二行\n")
        u = self.mount.str_replace_editor(
            {"action": "undo_edit", "path": "nested/new.txt"})
        self.assertTrue(u["ok"])
        self.assertEqual(p.read_text(encoding="utf-8"), "第一行\n第二行\n")
        u2 = self.mount.str_replace_editor(
            {"action": "undo_edit", "path": "nested/new.txt"})
        self.assertTrue(u2["ok"])
        self.assertFalse(p.exists())
        self.assertEqual(u2["restored"], "deleted_created_file")

    def test_utf8_and_crlf_preserved(self):
        original = "第一行\r\n第二行\r\n第三行\r\n".encode("utf-8")
        p = self.write("crlf.txt", original)
        res = self.mount.str_replace_editor(
            {"action": "str_replace", "path": "crlf.txt",
             "old_str": "第二行", "new_str": "取代行"})
        self.assertTrue(res["ok"])
        got = p.read_bytes()
        self.assertEqual(got, "第一行\r\n取代行\r\n第三行\r\n".encode("utf-8"))
        self.assertNotIn(b"\n", got.replace(b"\r\n", b""))
        ins = self.mount.str_replace_editor(
            {"action": "insert", "path": "crlf.txt",
             "insert_line": 1, "new_str": "新增行"})
        self.assertTrue(ins["ok"])
        got2 = p.read_bytes()
        self.assertEqual(
            got2, "第一行\r\n新增行\r\n取代行\r\n第三行\r\n".encode("utf-8"))
        self.assertNotIn(b"\n", got2.replace(b"\r\n", b""))
        self.mount.str_replace_editor({"action": "undo_edit", "path": "crlf.txt"})
        self.mount.str_replace_editor({"action": "undo_edit", "path": "crlf.txt"})
        self.assertEqual(p.read_bytes(), original)
        patch = self.mount.apply_patch({"patch":
            "*** Begin Patch\n*** Update File: crlf.txt\n@@\n"
            " 第一行\n-第二行\n+改寫行\n 第三行\n*** End Patch"})
        self.assertTrue(patch["ok"])
        self.assertEqual(
            p.read_bytes(), "第一行\r\n改寫行\r\n第三行\r\n".encode("utf-8"))

    # -- apply_patch -------------------------------------------------------

    def test_apply_patch_multi_file_success(self):
        a = self.write("a.txt", "one\ntwo\nthree\n")
        res = self.mount.apply_patch({"patch":
            "*** Begin Patch\n"
            "*** Add File: dir/b.txt\n"
            "+hello\n"
            "+world\n"
            "*** Update File: a.txt\n"
            "@@\n"
            " one\n"
            "-two\n"
            "+TWO\n"
            "+inserted\n"
            " three\n"
            "*** End Patch\n"})
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["count"], 2)
        self.assertEqual(a.read_text(encoding="utf-8"),
                         "one\nTWO\ninserted\nthree\n")
        self.assertEqual((self.root / "dir" / "b.txt").read_text(encoding="utf-8"),
                         "hello\nworld\n")
        # Anchor context and EOF marker.
        res2 = self.mount.apply_patch({"patch":
            "*** Begin Patch\n*** Update File: a.txt\n@@ one\n-TWO\n+three\n"
            "*** End Patch"})
        self.assertTrue(res2["ok"], res2)
        self.assertEqual(a.read_text(encoding="utf-8"),
                         "one\nthree\ninserted\nthree\n")
        eof = self.mount.apply_patch({"patch":
            "*** Begin Patch\n*** Update File: a.txt\n@@\n"
            " three\n*** End of File\n+tail\n*** End Patch"})
        self.assertTrue(eof["ok"], eof)
        self.assertEqual(a.read_text(encoding="utf-8"),
                         "one\nthree\ninserted\nthree\ntail\n")

    def test_apply_patch_mismatch_is_atomic(self):
        a = self.write("a.txt", "one\ntwo\n")
        b = self.write("b.txt", "alpha\nbeta\n")
        patch = self.mount.apply_patch({"patch":
            "*** Begin Patch\n"
            "*** Update File: a.txt\n@@\n-one\n+ONE\n"
            "*** Update File: b.txt\n@@\n-NOT-THERE\n+x\n"
            "*** Add File: new.txt\n+new\n"
            "*** End Patch\n"})
        self.assertFalse(patch["ok"])
        self.assertEqual(patch["code"], "patch_context_mismatch")
        self.assertEqual(a.read_text(encoding="utf-8"), "one\ntwo\n")
        self.assertEqual(b.read_text(encoding="utf-8"), "alpha\nbeta\n")
        self.assertFalse((self.root / "new.txt").exists())

    def test_apply_patch_ambiguous_context_and_delete(self):
        p = self.write("dup.txt", "x\nx\n")
        amb = self.mount.apply_patch({"patch":
            "*** Begin Patch\n*** Update File: dup.txt\n@@\n-x\n+y\n*** End Patch"})
        self.assertFalse(amb["ok"])
        self.assertEqual(amb["code"], "patch_context_ambiguous")
        self.assertEqual(p.read_text(encoding="utf-8"), "x\nx\n")
        d = self.write("delme.txt", "bye\n")
        ok = self.mount.apply_patch({"patch":
            "*** Begin Patch\n*** Update File: dup.txt\n@@\n x\n-x\n+y\n"
            "*** Delete File: delme.txt\n*** End Patch"})
        self.assertTrue(ok["ok"], ok)
        self.assertEqual(ok["applied"][0]["action"], "update")
        self.assertEqual(ok["applied"][1]["action"], "delete")
        self.assertEqual(p.read_text(encoding="utf-8"), "x\ny\n")
        self.assertFalse(d.exists())
        bad = self.mount.apply_patch({"patch":
            "*** Begin Patch\n*** Delete File: ../outside/secret.txt\n*** End Patch"})
        self.assertFalse(bad["ok"])
        self.assertEqual(bad["code"], "invalid_path")
        self.assertTrue((self.outside / "secret.txt").exists())

    # -- path safety -------------------------------------------------------

    def test_path_traversal_absolute_and_ads_rejected(self):
        self.write("inner.txt", "inside\n")
        bad_paths = [
            "../outside/secret.txt",
            "sub/../../outside/secret.txt",
            str(self.outside / "secret.txt"),
            str(self.root / "inner.txt"),
            "C:\\Windows\\win.ini",
            "\\\\server\\share\\x.txt",
            "inner.txt:secret",
        ]
        for bad in bad_paths:
            with self.subTest(path=bad):
                view = self.mount.view_file({"path": bad})
                self.assertFalse(view["ok"])
                self.assertEqual(view["code"], "invalid_path")
                create = self.mount.str_replace_editor(
                    {"action": "create", "path": bad, "file_text": "x"})
                self.assertFalse(create["ok"])
                self.assertEqual(create["code"], "invalid_path")
                search = self.mount.search_files({"pattern": "x", "path": bad})
                self.assertFalse(search["ok"])
                self.assertEqual(search["code"], "invalid_path")
        self.assertFalse((self.outside / "escape.txt").exists())
        patch = self.mount.apply_patch({"patch":
            "*** Begin Patch\n*** Add File: ../outside/escape2.txt\n+x\n*** End Patch"})
        self.assertFalse(patch["ok"])
        self.assertEqual(patch["code"], "invalid_path")
        self.assertFalse((self.outside / "escape2.txt").exists())

    def test_symlink_or_junction_escape_rejected(self):
        link = self.root / "linkdir"
        kind = None
        try:
            os.symlink(self.outside, link, target_is_directory=True)
            kind = "symlink"
        except (OSError, NotImplementedError):
            if os.name == "nt":
                try:
                    import _winapi
                    _winapi.CreateJunction(str(self.outside), str(link))
                    kind = "junction"
                except Exception:
                    kind = None
        if kind is None:
            self.skipTest("symlink/junction not available in this environment")
        self.addCleanup(lambda: self._remove_link(link, kind))
        self.write("inside.txt", "inside-only\n")
        view = self.mount.view_file({"path": "linkdir/secret.txt"})
        self.assertFalse(view["ok"])
        self.assertEqual(view["code"], "invalid_path")
        create = self.mount.str_replace_editor(
            {"action": "create", "path": "linkdir/new.txt", "file_text": "x"})
        self.assertFalse(create["ok"])
        self.assertEqual(create["code"], "invalid_path")
        self.assertFalse((self.outside / "new.txt").exists())
        search = self.mount.search_files({"pattern": "SECRET"})
        self.assertTrue(search["ok"])
        self.assertEqual(search["count"], 0)
        search_link = self.mount.search_files(
            {"pattern": "SECRET", "path": "linkdir"})
        self.assertFalse(search_link["ok"])
        self.assertEqual(search_link["code"], "invalid_path")
        patch = self.mount.apply_patch({"patch":
            "*** Begin Patch\n*** Add File: linkdir/new2.txt\n+x\n*** End Patch"})
        self.assertFalse(patch["ok"])
        self.assertEqual(patch["code"], "invalid_path")
        self.assertFalse((self.outside / "new2.txt").exists())

    def _remove_link(self, link, kind):
        try:
            if kind == "junction":
                os.rmdir(link)
            elif os.path.lexists(link):
                if link.is_dir() and not link.is_symlink():
                    os.rmdir(link)
                else:
                    os.unlink(link)
        except OSError:
            pass

    # -- search_files ------------------------------------------------------

    def test_search_fallback_without_rg(self):
        self.write("a.py", "def alpha():\n    return 1\n")
        self.write("sub/b.txt", "alpha beta\nno\nalpha gamma\n")
        self.write("sub/c.bin", b"alpha\x00binary")
        self.write(".git/hidden.py", "alpha\n")
        self.write("sub/long.txt", "alpha " + "z" * 80 + "\n")
        with mock.patch("file_tools153._find_rg", return_value=None):
            res = self.mount.search_files({"pattern": r"alpha\b"})
            self.assertTrue(res["ok"], res)
            self.assertEqual(res["engine"], "fallback")
            self.assertEqual(res["count"], 4)
            paths = [m["path"] for m in res["matches"]]
            self.assertIn("a.py", paths)
            self.assertIn("sub/b.txt", paths)
            self.assertIn("sub/long.txt", paths)
            self.assertNotIn(".git/hidden.py", paths)
            self.assertNotIn("sub/c.bin", paths)
            b_rows = [m for m in res["matches"] if m["path"] == "sub/b.txt"]
            self.assertEqual([(r["line"], r["text"]) for r in b_rows],
                             [(1, "alpha beta"), (3, "alpha gamma")])
            txt = self.mount.search_files(
                {"pattern": "alpha", "glob": "*.txt"})
            self.assertEqual(txt["count"], 3)
            ci = self.mount.search_files(
                {"pattern": "ALPHA", "case_sensitive": False})
            self.assertEqual(ci["count"], 4)
            limited = self.mount.search_files(
                {"pattern": "alpha", "max_results": 1})
            self.assertTrue(limited["truncated"])
            self.assertEqual(limited["count"], 1)
            clipped = self.mount.search_files(
                {"pattern": "alpha", "path": "sub/long.txt",
                 "max_line_chars": 20})
            self.assertTrue(clipped["ok"])
            self.assertEqual(clipped["count"], 1)
            self.assertLessEqual(len(clipped["matches"][0]["text"]), 20)
            bad = self.mount.search_files({"pattern": "("})
            self.assertFalse(bad["ok"])
            self.assertEqual(bad["code"], "invalid_regex")
            missing = self.mount.search_files(
                {"pattern": "x", "path": "../outside"})
            self.assertFalse(missing["ok"])
            self.assertEqual(missing["code"], "invalid_path")

    def test_search_rg_json_parser_and_command(self):
        sample = "\n".join([
            json.dumps({"type": "begin", "data": {"path": {"text": "a.py"}}}),
            json.dumps({"type": "match", "data": {
                "path": {"text": "a.py"}, "line_number": 2,
                "lines": {"text": "alpha beta\n"}}}),
            json.dumps({"type": "match", "data": {
                "path": {"text": "sub\\b.txt"}, "line_number": 5,
                "lines": {"text": "alpha gamma\n"}}}),
            json.dumps({"type": "summary", "data": {}}),
        ]) + "\n"
        with mock.patch("file_tools153._find_rg", return_value="rg-fake"), \
                mock.patch("file_tools153.subprocess.run") as run:
            run.return_value = subprocess.CompletedProcess(
                ["rg-fake"], 0, stdout=sample, stderr="")
            res = self.mount.search_files({"pattern": "alpha", "glob": "*.py"})
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["engine"], "rg")
        self.assertEqual(res["count"], 2)
        self.assertEqual(res["matches"][0],
                         {"path": "a.py", "line": 2, "text": "alpha beta"})
        self.assertEqual(res["matches"][1]["path"], "sub/b.txt")
        cmd = run.call_args.args[0]
        self.assertIn("--json", cmd)
        self.assertIn("--regexp", cmd)
        self.assertIn("alpha", cmd)
        self.assertEqual(run.call_args.kwargs["cwd"], str(self.root))
        matches, truncated = _parse_rg_json(
            sample, limit=1, max_line_chars=5, root=self.root)
        self.assertEqual(len(matches), 1)
        self.assertTrue(truncated)
        self.assertEqual(matches[0]["text"], "alpha")
        setattr(self.mount, "_rg_path", "")
        res2 = self.mount.search_files({"pattern": "nothing"})
        self.assertTrue(res2["ok"])
        self.assertEqual(res2["engine"], "fallback")

    # -- context isolation + approval gate ---------------------------------

    def test_context_isolation_denied(self):
        self.write("inner.txt", "inside\n")
        with bind_tool_context(workspace="other-ws", bot_id=BOT):
            res = self.mount.view_file({"path": "inner.txt"})
            self.assertFalse(res["ok"])
            self.assertEqual(res["code"], "access_denied")
        with bind_tool_context(workspace=WS, bot_id="other-bot"):
            res = self.mount.str_replace_editor(
                {"action": "str_replace", "path": "inner.txt",
                 "old_str": "inside", "new_str": "x"})
            self.assertFalse(res["ok"])
            self.assertEqual(res["code"], "access_denied")
        self.assertEqual((self.root / "inner.txt").read_text(encoding="utf-8"),
                         "inside\n")

    def _make_runner(self):
        db = self.tmp / "agent153.sqlite3"
        store = ApprovalGateStore77(str(db))
        catalog = AgentToolCatalog77()
        self.mount.register_tools(catalog)
        runner = AgentTurnRunner77(store, catalog)
        return store, catalog, runner

    def test_catalog_approval_flags(self):
        store, catalog, runner = self._make_runner()
        by_name = {t["name"]: t for t in catalog.list_tools()}
        for name in FILE_TOOLS153:
            self.assertIn(name, by_name)
        self.assertFalse(by_name["fs_view_file"]["requiresApproval"])
        self.assertFalse(by_name["fs_search_files"]["requiresApproval"])
        self.assertTrue(by_name["fs_str_replace_editor"]["requiresApproval"])
        self.assertTrue(by_name["fs_apply_patch"]["requiresApproval"])
        self.assertEqual(set(WRITE_TOOLS153),
                         {"fs_str_replace_editor", "fs_apply_patch"})
        for name in FILE_TOOLS153:
            schema = by_name[name]["parameters"]
            self.assertEqual(schema["type"], "object")
            self.assertIsInstance(schema["properties"], dict)
            self.assertIsInstance(schema["required"], list)
            self.assertIs(schema["additionalProperties"], False)
            for key in schema["required"]:
                self.assertIn(key, schema["properties"])

    def test_mount_shape_workspace_readonly_and_close_idempotent(self):
        self.assertEqual(self.mount.workspace, WS)
        with self.assertRaises(AttributeError):
            self.mount.workspace = "hijacked"
        self.assertFalse(self.mount.registered)
        self.assertIsNone(self.mount.close())
        self.assertIsNone(self.mount.close())

    def test_register_tools_idempotent(self):
        catalog = AgentToolCatalog77()
        self.mount.register_tools(catalog)
        self.assertTrue(self.mount.registered)
        names_first = sorted(t["name"] for t in catalog.list_tools())
        count_first = len(names_first)
        self.assertIs(self.mount.register_tools(catalog), self.mount)
        names_second = sorted(t["name"] for t in catalog.list_tools())
        self.assertEqual(names_first, names_second)
        self.assertEqual(len(names_second), count_first)
        self.assertEqual(len(names_second), len(set(names_second)))

    def test_register_tools_name_conflict_rejected(self):
        catalog = AgentToolCatalog77()
        catalog.register("fs_apply_patch", description="existing",
                         parameters={}, handler=lambda args: {"ok": True})
        with self.assertRaises(ValueError):
            self.mount.register_tools(catalog)
        self.assertFalse(self.mount.registered)
        by_name = {t["name"]: t for t in catalog.list_tools()}
        self.assertIn("fs_apply_patch", by_name)
        self.assertEqual(by_name["fs_apply_patch"]["description"], "existing")
        for name in FILE_TOOLS153:
            if name != "fs_apply_patch":
                self.assertNotIn(name, by_name)

    def test_close_blocks_every_tool_with_ok_false(self):
        target = self.write("closed.txt", "before\n")
        before = target.read_bytes()
        self.mount.close()
        results = [
            self.mount.view_file({"path": "closed.txt"}),
            self.mount.search_files({"pattern": "before"}),
            self.mount.str_replace_editor(
                {"action": "str_replace", "path": "closed.txt",
                 "old_str": "before", "new_str": "after"}),
            self.mount.apply_patch({"patch":
                "*** Begin Patch\n*** Update File: closed.txt\n@@\n"
                "-before\n+after\n*** End Patch"}),
        ]
        for res in results:
            self.assertFalse(res["ok"])
            self.assertEqual(res["code"], "closed")
            self.assertIn("error", res)
        self.assertEqual(target.read_bytes(), before)
        with self.assertRaises(ValueError):
            self.mount.register_tools(AgentToolCatalog77())

    def test_approval_denied_write_leaves_file_unchanged(self):
        store, catalog, runner = self._make_runner()
        target = self.write("gated.txt", "original\n")
        before = target.read_bytes()
        calls = []

        def model(messages):
            calls.append(messages[-1].get("content", ""))
            if len(calls) == 1:
                return json.dumps({
                    "type": "tool_call", "tool": "fs_str_replace_editor",
                    "args": {"action": "str_replace", "path": "gated.txt",
                             "old_str": "original", "new_str": "changed"}})
            return "已收到駁回"

        with bind_tool_context(workspace=WS, bot_id=BOT):
            paused = runner.run_turn(WS, BOT, "請改檔", model_fn=model)
        self.assertEqual(paused["status"], "awaiting_approval")
        self.assertEqual(target.read_bytes(), before)
        store.decide(WS, paused["approvalId"], caller_bot="owner",
                     is_person=True, decision="denied", note="not allowed")
        with bind_tool_context(workspace=WS, bot_id=BOT):
            denied = runner.resume_turn(
                WS, paused["turnId"], model_fn=model)
        self.assertEqual(denied["status"], "denied")
        self.assertEqual(target.read_bytes(), before)
        self.assertFalse(any(t.get("approved") for t in denied["toolTrace"]))
        self.assertEqual(self.mount._undo, {})

        # apply_patch follows the same gate: deny keeps the file untouched.
        calls.clear()
        patch_args = {"patch":
            "*** Begin Patch\n*** Update File: gated.txt\n@@\n"
            "-original\n+patched\n*** End Patch"}

        def model2(messages):
            calls.append(messages[-1].get("content", ""))
            if len(calls) == 1:
                return json.dumps({"type": "tool_call", "tool": "fs_apply_patch",
                                   "args": patch_args})
            return "已收到駁回"

        with bind_tool_context(workspace=WS, bot_id=BOT):
            paused2 = runner.run_turn(WS, BOT, "請打補丁", model_fn=model2)
        self.assertEqual(paused2["status"], "awaiting_approval")
        store.decide(WS, paused2["approvalId"], caller_bot="owner",
                     is_person=True, decision="denied")
        with bind_tool_context(workspace=WS, bot_id=BOT):
            denied2 = runner.resume_turn(
                WS, paused2["turnId"], model_fn=model2)
        self.assertEqual(denied2["status"], "denied")
        self.assertEqual(target.read_bytes(), before)
        self.assertEqual(self.mount._undo, {})

    def test_approval_approved_write_executes(self):
        store, catalog, runner = self._make_runner()
        target = self.write("approved.txt", "old\n")
        calls = []

        def model(messages):
            calls.append(messages[-1].get("content", ""))
            if len(calls) == 1:
                return json.dumps({
                    "type": "tool_call", "tool": "fs_apply_patch",
                    "args": {"patch":
                        "*** Begin Patch\n*** Update File: approved.txt\n@@\n"
                        "-old\n+new\n*** End Patch"}})
            return "已完成"

        with bind_tool_context(workspace=WS, bot_id=BOT):
            paused = runner.run_turn(WS, BOT, "請打補丁", model_fn=model)
        self.assertEqual(paused["status"], "awaiting_approval")
        self.assertEqual(target.read_text(encoding="utf-8"), "old\n")
        store.decide(WS, paused["approvalId"], caller_bot="owner",
                     is_person=True, decision="approved")
        with bind_tool_context(workspace=WS, bot_id=BOT):
            done = runner.resume_turn(WS, paused["turnId"], model_fn=model)
        self.assertEqual(done["status"], "completed")
        self.assertTrue(done["toolExecuted"])
        self.assertEqual(target.read_text(encoding="utf-8"), "new\n")
        self.assertEqual(len(self.mount._undo), 1)

    # -- standard library only --------------------------------------------

    def test_module_uses_only_standard_library(self):
        source = Path(__file__).resolve().parent.joinpath("file_tools153.py")
        tree = ast.parse(source.read_text(encoding="utf-8"))
        modules = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    modules.add(alias.name.split(".")[0])
            elif isinstance(node, ast.ImportFrom) and node.module:
                modules.add(node.module.split(".")[0])
        allowed = set(getattr(sys, "stdlib_module_names", ())) | {
            "tool_context142", "providers29"}
        self.assertTrue(modules <= allowed, sorted(modules - allowed))

    def test_secret_redaction_in_all_output_strings(self):
        secret = "sk-abcdefghijklmnopqrstuvwx"
        self.write("secret.txt",
                   f"prefix {secret} and api_key=supersecret123\n")
        view = self.mount.view_file({"path": "secret.txt"})
        self.assertTrue(view["ok"])
        self.assertNotIn(secret, view["content"])
        self.assertNotIn("supersecret123", view["content"])
        self.assertIn("[REDACTED]", view["content"])
        search = self.mount.search_files({"pattern": "prefix"})
        payload = json.dumps(search, ensure_ascii=False)
        self.assertNotIn(secret, payload)
        self.assertNotIn("supersecret123", payload)
        self.assertIn("[REDACTED]", search["matches"][0]["text"])
        secret_name = secret + ".txt"
        self.write(secret_name, "plain\n")
        named = self.mount.view_file({"path": secret_name})
        self.assertTrue(named["ok"])
        self.assertNotIn(secret, named["path"])
        edit = self.mount.str_replace_editor(
            {"action": "str_replace", "path": secret_name,
             "old_str": "plain", "new_str": "new"})
        self.assertNotIn(secret, json.dumps(edit, ensure_ascii=False))

    def test_internal_errors_do_not_escape_or_leak_paths(self):
        self.write("boom.txt", "text\n")
        with mock.patch.object(
                self.mount, "_read_existing",
                side_effect=RuntimeError(str(self.root / "boom.txt"))):
            res = self.mount.view_file({"path": "boom.txt"})
        self.assertEqual(res, {
            "ok": False, "code": "internal_error", "error": "internal_error"})
        for args in (
                {"path": "missing.txt"},
                {"path": "../outside/secret.txt"},
                {"path": str(self.root / "boom.txt")},
                {"path": "boom.txt", "start_line": 0}):
            out = self.mount.view_file(args)
            self.assertFalse(out["ok"])
            text = json.dumps(out, ensure_ascii=False)
            self.assertNotIn(str(self.root), text)
            self.assertNotIn(str(self.outside), text)
        self.assertGreater(len(self.mount.view_file(
            {"path": "boom.txt", "max_chars": 1})["content"]), 0)


if __name__ == "__main__":
    unittest.main()
