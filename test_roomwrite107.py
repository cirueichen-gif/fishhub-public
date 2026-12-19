import json
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from unittest import TestCase

from roomwrite107 import create_room
from threads65 import ThreadRoomStore

SECRET = "password=topSecretPassword99"


class RoomWriteTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="roomwrite107_"))
        self.path = self.root / "rooms.db"
        self.store = ThreadRoomStore(self.path)
        self.store.register_member("east", "u1", "未晞", "姊姊", True)
        self.store.register_member("east", "u2", "未央", "妹妹", False)
        self.store.register_member("west", "u1", "西", "", True)

    def test_create_room_and_chief_check(self):
        out = create_room(path=self.path, workspace="east", bot_id="u1",
                          name="客廳", member_bot_ids=["u2", "u1"],
                          bulletin="公告 " + SECRET)
        self.assertEqual(out["apiVersion"], 1)
        self.assertEqual(out["workspace"], "east")
        self.assertEqual(out["name"], "客廳")
        self.assertEqual(out["memberBotIds"], ["u2", "u1"])
        self.assertEqual(out["createdBy"], "u1")
        self.assertNotIn("topSecretPassword99", json.dumps(out, ensure_ascii=False))
        rooms = self.store.list_rooms(workspace="east", bot_id="u1", is_chief=True)
        self.assertEqual([r["roomId"] for r in rooms], [out["roomId"]])
        with self.assertRaises(PermissionError):
            create_room(path=self.path, workspace="east", bot_id="u2",
                        name="不可", member_bot_ids=["u2"])
        with self.assertRaises(PermissionError):
            create_room(path=self.path, workspace="east", bot_id="ghost",
                        name="不可")
        with self.assertRaises(ValueError):
            create_room(path=self.path, workspace="east", bot_id="u1",
                        name="提及外人", member_bot_ids=["u1", "u2", "ghost"])
        with self.assertRaises(ValueError):
            create_room(path=self.path, workspace="east", bot_id="u1", name="")
        self.assertEqual(
            self.store.list_rooms(workspace="east", bot_id="u1", is_chief=True),
            rooms)

    def test_store_errors_do_not_create(self):
        missing = self.root / "missing.db"
        with self.assertRaisesRegex(ValueError, "store missing"):
            create_room(path=missing, workspace="east", bot_id="u1", name="x")
        self.assertFalse(missing.exists())
        junk = self.root / "junk.db"
        junk.write_bytes(b"junk")
        with self.assertRaisesRegex(ValueError, "store unreadable"):
            create_room(path=junk, workspace="east", bot_id="u1", name="x")
        self.assertEqual(junk.read_bytes(), b"junk")
        bad = self.root / "bad.db"
        with sqlite3.connect(bad) as db:
            db.execute("CREATE TABLE unrelated(x)")
        with self.assertRaisesRegex(ValueError, "schema incomplete"):
            create_room(path=bad, workspace="east", bot_id="u1", name="x")
        with self.assertRaises(ValueError):
            create_room(path=":memory:", workspace="east", bot_id="u1", name="x")
