import http.client
import json
from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from unittest import TestCase

from eventapi93 import EventApi93
from eventstream92 import EventLog92
from messagewrite102 import post_room_message
from roommanage108 import manage_room
from roomwrite107 import create_room
from threads65 import ThreadRoomStore


class RoomArchiveTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="roomarchive118_"))
        self.path = self.root / "rooms.db"
        self.store = ThreadRoomStore(self.path)
        self.store.register_member("east", "u1", "未晞", "姊姊", True)
        self.store.register_member("east", "u2", "未央", "妹妹", False)
        self.room = create_room(path=self.path, workspace="east", bot_id="u1",
                                name="客廳", member_bot_ids=["u1", "u2"])
        self.rid = self.room["roomId"]

    def test_archive_blocks_writes_and_keeps_history(self):
        posted = post_room_message(path=self.path, workspace="east", bot_id="u1",
                                   room_id=self.rid, message="封存前")
        self.assertEqual(posted["roomId"], self.rid)
        out = manage_room(path=self.path, workspace="east", bot_id="u1",
                          room_id=self.rid, action="archive")
        self.assertIs(out["archived"], True)
        self.assertEqual(out["roomId"], self.rid)
        for kwargs in (dict(action="rename", name="不能改"),
                       dict(action="set_bulletin", bulletin="不能改"),
                       dict(action="add_members", member_bot_ids=["u2"]),
                       dict(action="new_thread"),
                       dict(action="set_members", member_bot_ids=["u1"])):
            with self.assertRaisesRegex(ValueError, "room archived"):
                manage_room(path=self.path, workspace="east", bot_id="u1",
                            room_id=self.rid, **kwargs)
        with self.assertRaisesRegex(ValueError, "room archived"):
            post_room_message(path=self.path, workspace="east", bot_id="u1",
                              room_id=self.rid, message="封存後")
        msgs = self.store.get_room_messages(workspace="east", bot_id="u1",
                                            room_id=self.rid, is_chief=True)
        self.assertEqual(len(msgs), 1)
        self.assertEqual(msgs[0]["message"], "封存前")
        rooms = self.store.list_rooms(workspace="east", bot_id="u1", is_chief=True)
        self.assertEqual(len(rooms), 1)
        self.assertIs(rooms[0]["archived"], True)
        again = manage_room(path=self.path, workspace="east", bot_id="u1",
                            room_id=self.rid, action="archive")
        self.assertIs(again["archived"], True)
        with self.assertRaises(PermissionError):
            manage_room(path=self.path, workspace="east", bot_id="u2",
                        room_id=self.rid, action="archive")
        reopened = ThreadRoomStore(self.path)
        self.assertIs(reopened.list_rooms(workspace="east", bot_id="u1",
                                         is_chief=True)[0]["archived"], True)

    def test_validation_for_archive(self):
        for kwargs in (dict(action="archive", name="x"),
                       dict(action="archive", member_bot_ids=["u1"]),
                       dict(action="archive", bulletin="x")):
            with self.assertRaisesRegex(ValueError, "invalid message"):
                manage_room(path=self.path, workspace="east", bot_id="u1",
                            room_id=self.rid, **kwargs)
        with self.assertRaisesRegex(ValueError, "room not found"):
            manage_room(path=self.path, workspace="east", bot_id="u1",
                        room_id="room_missing", action="archive")

    def test_legacy_db_without_archived_column_migrates(self):
        post_room_message(path=self.path, workspace="east", bot_id="u1",
                          room_id=self.rid, message="舊庫")
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("ALTER TABLE fish_rooms65 DROP COLUMN archived")
            db.commit()
            cols = {r[1] for r in db.execute("PRAGMA table_info(fish_rooms65)")}
        self.assertNotIn("archived", cols)
        store = ThreadRoomStore(self.path)
        with closing(sqlite3.connect(self.path)) as db:
            cols = {r[1] for r in db.execute("PRAGMA table_info(fish_rooms65)")}
            self.assertIn("archived", cols)
            row = db.execute("SELECT archived FROM fish_rooms65 WHERE room_id=?",
                             (self.rid,)).fetchone()
        self.assertEqual(row, (0,))
        rooms = store.list_rooms(workspace="east", bot_id="u1", is_chief=True)
        self.assertIs(rooms[0]["archived"], False)
        out = manage_room(path=self.path, workspace="east", bot_id="u1",
                          room_id=self.rid, action="archive")
        self.assertIs(out["archived"], True)
        reopened = ThreadRoomStore(self.path)
        self.assertIs(reopened.list_rooms(workspace="east", bot_id="u1",
                                         is_chief=True)[0]["archived"], True)

    def test_http_archive_route(self):
        log = EventLog92(self.root / "events.db")
        tokens = {"session-writer-123456": ("east", "u1"),
                  "session-reader-123456": ("east", "u2")}

        def auth(candidate):
            return tokens.get(candidate)

        srv = EventApi93(log=log, workspace="east", token=None, authenticate=auth,
                         rooms_path=self.path, allow_writes=True,
                         poll_interval=0.05, max_streams=2,
                         heartbeat_interval=None)
        srv.start()
        self.addCleanup(srv.close)
        writer = "session-writer-123456"
        reader = "session-reader-123456"

        def call(method, path, token=writer, body=None):
            conn = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=5)
            hdrs = {"Authorization": "Bearer " + token} if token else {}
            conn.request(method, path, body=body, headers=hdrs)
            resp = conn.getresponse()
            raw = resp.read()
            status = resp.status
            conn.close()
            return status, raw

        status, _ = call("POST", f"/api/v1/rooms/{self.rid}/messages",
                         body=json.dumps({"message": "一則"}).encode())
        self.assertEqual(status, 200)
        manage_path = f"/api/v1/rooms/{self.rid}/manage"
        self.assertEqual(call("POST", manage_path, token=reader,
                              body=json.dumps({"action": "archive"}).encode())[0], 403)
        self.assertEqual(call("POST", manage_path, token=None,
                              body=json.dumps({"action": "archive"}).encode())[0], 401)
        self.assertEqual(call("POST", manage_path,
                              body=json.dumps({"action": "archive", "name": "x"}).encode())[0], 400)
        self.assertEqual(call("POST", manage_path,
                              body=json.dumps({"action": "archive", "foo": 1}).encode())[0], 400)
        status, raw = call("POST", manage_path,
                           body=json.dumps({"action": "archive"}).encode())
        self.assertEqual(status, 200)
        data = json.loads(raw)
        self.assertIs(data["archived"], True)
        self.assertEqual(data["roomId"], self.rid)
        status, raw = call("POST", f"/api/v1/rooms/{self.rid}/messages",
                           body=json.dumps({"message": "封存後"}).encode())
        self.assertEqual(status, 409)
        self.assertEqual(json.loads(raw), {"ok": False, "error": "room archived"})
        status, raw = call("POST", manage_path,
                           body=json.dumps({"action": "rename", "name": "x"}).encode())
        self.assertEqual(status, 409)
        self.assertEqual(json.loads(raw), {"ok": False, "error": "room archived"})
        status, raw = call("POST", manage_path,
                           body=json.dumps({"action": "archive"}).encode())
        self.assertEqual(status, 200)
        self.assertIs(json.loads(raw)["archived"], True)
        status, raw = call("GET", f"/api/v1/rooms/{self.rid}/messages")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["total"], 1)
        status, raw = call("POST", "/api/v1/rooms/room_missing/manage",
                           body=json.dumps({"action": "archive"}).encode())
        self.assertEqual(status, 404)
