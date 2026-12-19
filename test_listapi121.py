import http.client
import json
import shutil
from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from unittest import TestCase

from eventapi93 import EventApi93
from eventstream92 import EventLog92
from listapi120 import (list_folders_page, list_rooms_page,
                        list_threads_page)
from roomwrite107 import create_room
from threads65 import ThreadRoomStore

TABLES = ("fish_members65", "fish_folders65", "fish_threads65",
          "fish_thread_messages65", "fish_rooms65", "fish_room_members65",
          "fish_room_messages65", "fish_seq65")


class ReadOnlyListingTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="listapi121_"))
        self.path = self.root / "store.db"
        self.store = ThreadRoomStore(self.path)
        self.store.register_member("east", "u1", "未晞", "姊姊", True)
        self.store.register_member("east", "u2", "未央", "妹妹", False)
        self.store.create_folder(workspace="east", bot_id="u1", name="工作")
        self.store.start_thread(workspace="east", bot_id="u1",
                                title="主對話", message="開場")
        self.store.start_thread(workspace="east", bot_id="u2",
                                title="她的", message="你好")
        create_room(path=self.path, workspace="east", bot_id="u1",
                    name="客廳", member_bot_ids=["u1", "u2"])

    def _tables(self, path):
        with closing(sqlite3.connect(path)) as db:
            return {r[0] for r in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}

    def test_partial_schema_rejected_without_writes(self):
        for missing in TABLES:
            copy = self.root / ("missing_" + missing + ".db")
            shutil.copyfile(self.path, copy)
            with closing(sqlite3.connect(copy)) as db:
                db.execute("DROP TABLE " + missing)
                db.commit()
            before = copy.read_bytes()
            tables_before = self._tables(copy)
            for fn in (
                    lambda p: list_threads_page(path=p, workspace="east", bot_id="u1"),
                    lambda p: list_rooms_page(path=p, workspace="east", bot_id="u1"),
                    lambda p: list_folders_page(path=p, workspace="east", bot_id="u1")):
                with self.assertRaisesRegex(ValueError, "schema incomplete", msg=missing):
                    fn(copy)
            self.assertEqual(copy.read_bytes(), before, missing)
            self.assertEqual(self._tables(copy), tables_before, missing)

    def test_readonly_leaves_bytes_and_files_unchanged(self):
        def snapshot(d):
            return {p.name: p.read_bytes() for p in d.iterdir() if p.is_file()}
        before = snapshot(self.root)
        list_threads_page(path=self.path, workspace="east", bot_id="u1")
        list_rooms_page(path=self.path, workspace="east", bot_id="u1")
        list_folders_page(path=self.path, workspace="east", bot_id="u1")
        self.assertEqual(snapshot(self.root), before)
        copy = self.root / "delete_mode.db"
        shutil.copyfile(self.path, copy)
        with closing(sqlite3.connect(copy)) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode=DELETE").fetchone()[0],
                             "delete")
        before_copy = snapshot(self.root)
        self.assertEqual(list_threads_page(path=copy, workspace="east",
                                           bot_id="u1")["total"], 1)
        self.assertEqual(list_rooms_page(path=copy, workspace="east",
                                         bot_id="u1")["total"], 1)
        self.assertEqual(list_folders_page(path=copy, workspace="east",
                                           bot_id="u1")["total"], 1)
        self.assertEqual(snapshot(self.root), before_copy)
        with closing(sqlite3.connect(copy)) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0],
                             "delete")

    def test_http_missing_table_503_and_bytes_unchanged(self):
        copy = self.root / "http_missing.db"
        shutil.copyfile(self.path, copy)
        with closing(sqlite3.connect(copy)) as db:
            db.execute("DROP TABLE fish_rooms65")
            db.commit()
        before = copy.read_bytes()
        tables_before = self._tables(copy)
        log = EventLog92(self.root / "events.db")
        tokens = {"session-writer-123456": ("east", "u1")}

        def auth(candidate):
            return tokens.get(candidate)

        srv = EventApi93(log=log, workspace="east", token=None, authenticate=auth,
                         rooms_path=copy, allow_writes=True, poll_interval=0.05,
                         max_streams=1, heartbeat_interval=None)
        srv.start()
        self.addCleanup(srv.close)

        def get(path, port=None):
            conn = http.client.HTTPConnection("127.0.0.1", port or srv.port, timeout=5)
            conn.request("GET", path, headers={
                "Authorization": "Bearer session-writer-123456"})
            resp = conn.getresponse()
            raw = resp.read()
            status = resp.status
            conn.close()
            return status, raw

        for path, err in (("/api/v1/threads", "threads unavailable"),
                          ("/api/v1/rooms", "rooms unavailable"),
                          ("/api/v1/folders", "threads unavailable")):
            status, raw = get(path)
            self.assertEqual(status, 503, path)
            self.assertEqual(json.loads(raw)["error"], err)
        self.assertEqual(copy.read_bytes(), before)
        self.assertEqual(self._tables(copy), tables_before)
        ok_srv = EventApi93(log=log, workspace="east", token=None, authenticate=auth,
                            rooms_path=self.path, poll_interval=0.05,
                            max_streams=1, heartbeat_interval=None)
        ok_srv.start()
        self.addCleanup(ok_srv.close)
        before_ok = self.path.read_bytes()
        for path in ("/api/v1/threads", "/api/v1/rooms", "/api/v1/folders"):
            self.assertEqual(get(path, ok_srv.port)[0], 200, path)
        self.assertEqual(self.path.read_bytes(), before_ok)
