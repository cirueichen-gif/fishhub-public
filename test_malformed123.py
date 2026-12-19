import http.client
import json
from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from unittest import TestCase

from eventapi93 import EventApi93
from eventstream92 import EventLog92
from foldercreate122 import create_folder_api
from messagewrite102 import post_room_message, post_thread_message
from roommanage108 import manage_room
from roomwrite107 import create_room
from threadcreate105 import create_thread
from threadmanage119 import manage_thread

TABLES = ("fish_members65", "fish_folders65", "fish_threads65",
          "fish_thread_messages65", "fish_rooms65", "fish_room_members65",
          "fish_room_messages65", "fish_seq65")
HTTP_CASES = [
    ("/api/v1/folders", {"name": "a"}, "threads unavailable"),
    ("/api/v1/rooms", {"name": "r"}, "rooms unavailable"),
    ("/api/v1/rooms/room_x/manage", {"action": "rename", "name": "x"},
     "rooms unavailable"),
    ("/api/v1/rooms/room_x/messages", {"message": "m"},
     "messages unavailable"),
    ("/api/v1/threads", {"title": "t", "message": "m"},
     "threads unavailable"),
    ("/api/v1/threads/thr_x/manage", {"action": "close"},
     "threads unavailable"),
    ("/api/v1/threads/thr_x/messages", {"message": "m"},
     "messages unavailable"),
]


class MalformedStoreTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="malformed123_"))
        self.path = self.root / "mal.db"
        with closing(sqlite3.connect(self.path)) as db:
            for table in TABLES:
                db.execute("CREATE TABLE " + table + "(x)")
            db.commit()

    def _tables(self, path):
        with closing(sqlite3.connect(path)) as db:
            return {r[0] for r in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}

    def _schema(self, path):
        with closing(sqlite3.connect(path)) as db:
            return db.execute(
                "SELECT type,name,tbl_name,sql FROM sqlite_master "
                "ORDER BY type,name").fetchall()

    def _helper_pass_db(self):
        """All 8 table names exist and member checks pass, but columns are wrong."""
        path = self.root / "helper_pass.db"
        with closing(sqlite3.connect(path)) as db:
            db.execute("CREATE TABLE fish_members65("
                       "workspace TEXT, bot_id TEXT, is_chief INTEGER)")
            db.execute("INSERT INTO fish_members65 VALUES('east','u1',1)")
            for table in TABLES[1:]:
                db.execute("CREATE TABLE " + table + "(x)")
            db.commit()
        return path

    def _wrapper_calls(self, path):
        return [
            lambda: create_folder_api(path=path, workspace="east", bot_id="u1",
                                      name="a"),
            lambda: create_room(path=path, workspace="east", bot_id="u1", name="r"),
            lambda: manage_room(path=path, workspace="east", bot_id="u1",
                                room_id="room_x", action="rename", name="x"),
            lambda: create_thread(path=path, workspace="east", bot_id="u1",
                                  title="t", message="m"),
            lambda: manage_thread(path=path, workspace="east", bot_id="u1",
                                  thread_id="thr_x", action="close"),
            lambda: post_room_message(path=path, workspace="east", bot_id="u1",
                                      room_id="room_x", message="m"),
            lambda: post_thread_message(path=path, workspace="east", bot_id="u1",
                                        thread_id="thr_x", message="m"),
        ]

    def test_wrappers_return_store_unreadable(self):
        before = self.path.read_bytes()
        tables = self._tables(self.path)
        for fn in self._wrapper_calls(self.path):
            with self.assertRaisesRegex(ValueError, "store unreadable"):
                fn()
        self.assertEqual(self.path.read_bytes(), before)
        self.assertEqual(self._tables(self.path), tables)

    def test_helper_pass_schema_returns_store_unreadable(self):
        path = self._helper_pass_db()
        before = path.read_bytes()
        schema = self._schema(path)
        for fn in self._wrapper_calls(path):
            with self.assertRaisesRegex(ValueError, "store unreadable"):
                fn()
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(self._schema(path), schema)

    def _http_post(self, srv, path, body):
        conn = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=5)
        conn.request("POST", path, body=json.dumps(body).encode(),
                     headers={"Authorization": "Bearer session-writer-123456"})
        resp = conn.getresponse()
        raw = resp.read()
        status = resp.status
        conn.close()
        return status, raw

    def _serve(self, path, log):
        tokens = {"session-writer-123456": ("east", "u1")}

        def auth(candidate):
            return tokens.get(candidate)

        srv = EventApi93(log=log, workspace="east", token=None,
                         authenticate=auth, rooms_path=path, allow_writes=True,
                         poll_interval=0.05, max_streams=2,
                         heartbeat_interval=None)
        srv.start()
        self.addCleanup(srv.close)
        return srv

    def test_http_malformed_store_503(self):
        log = EventLog92(self.root / "events.db")
        srv = self._serve(self.path, log)
        before = self.path.read_bytes()
        tables = self._tables(self.path)
        for path, body, err in HTTP_CASES:
            status, raw = self._http_post(srv, path, body)
            self.assertEqual(status, 503, path)
            self.assertEqual(json.loads(raw)["error"], err, path)
        self.assertEqual(self.path.read_bytes(), before)
        self.assertEqual(self._tables(self.path), tables)

    def test_helper_pass_http_503(self):
        path = self._helper_pass_db()
        log = EventLog92(self.root / "events_hp.db")
        srv = self._serve(path, log)
        before = path.read_bytes()
        schema = self._schema(path)
        for route, body, err in HTTP_CASES:
            status, raw = self._http_post(srv, route, body)
            self.assertEqual(status, 503, route)
            self.assertEqual(json.loads(raw)["error"], err, route)
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(self._schema(path), schema)
