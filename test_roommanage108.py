import json
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from unittest import TestCase

from roommanage108 import manage_room
from roomwrite107 import create_room
from threads65 import ThreadRoomStore

SECRET = "password=topSecretPassword99"


class RoomManageTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="roommanage108_"))
        self.path = self.root / "rooms.db"
        self.store = ThreadRoomStore(self.path)
        self.store.register_member("east", "u1", "未晞", "姊姊", True)
        self.store.register_member("east", "u2", "未央", "妹妹", False)
        self.store.register_member("east", "u3", "哈基米", "妹妹", False)
        self.room = create_room(path=self.path, workspace="east", bot_id="u1",
                                name="客廳", member_bot_ids=["u1"])
        self.rid = self.room["roomId"]

    def manage(self, **kw):
        return manage_room(path=self.path, workspace="east", bot_id="u1",
                           room_id=self.rid, **kw)

    def test_members_rename_bulletin_and_new_thread(self):
        out = self.manage(action="add_members", member_bot_ids=["u2"])
        self.assertEqual(out["memberBotIds"], ["u1", "u2"])
        out = self.manage(action="add_members", member_bot_ids=["u2", "u3"])
        self.assertEqual(out["memberBotIds"], ["u1", "u2", "u3"])
        out = self.manage(action="remove_members", member_bot_ids=["u2"])
        self.assertEqual(out["memberBotIds"], ["u1", "u3"])
        out = self.manage(action="set_members", member_bot_ids=["u3", "u1"])
        self.assertEqual(out["memberBotIds"], ["u3", "u1"])
        out = self.manage(action="rename", name="新客廳 " + SECRET)
        self.assertEqual(out["name"], "新客廳 [REDACTED]")
        self.assertNotIn("topSecretPassword99", json.dumps(out, ensure_ascii=False))
        out = self.manage(action="set_bulletin", bulletin="公告 " + SECRET)
        self.assertNotIn("topSecretPassword99", json.dumps(out, ensure_ascii=False))
        old_tid = out["currentThreadId"]
        out = self.manage(action="new_thread")
        self.assertNotEqual(out["currentThreadId"], old_tid)
        self.assertEqual(out["previousThreadId"], old_tid)

    def test_validation_permission_and_store_errors(self):
        for kwargs in (dict(action="add_members"),
                       dict(action="remove_members"),
                       dict(action="set_members"),
                       dict(action="rename"),
                       dict(action="set_bulletin"),
                       dict(action="create"),
                       dict(action="evil"),
                       dict(action="new_thread", member_bot_ids=["u2"]),
                       dict(action="add_members", member_bot_ids=["ghost"]),
                       dict(action="rename", name="")):
            with self.assertRaises(ValueError, msg=kwargs):
                self.manage(**kwargs)
        with self.assertRaises(PermissionError):
            manage_room(path=self.path, workspace="east", bot_id="u2",
                        room_id=self.rid, action="rename", name="不可")
        with self.assertRaises(PermissionError):
            manage_room(path=self.path, workspace="east", bot_id="ghost",
                        room_id=self.rid, action="rename", name="不可")
        with self.assertRaisesRegex(ValueError, "room not found"):
            manage_room(path=self.path, workspace="east", bot_id="u1",
                        room_id="room_missing", action="rename", name="x")
        missing = self.root / "missing.db"
        with self.assertRaisesRegex(ValueError, "store missing"):
            manage_room(path=missing, workspace="east", bot_id="u1",
                        room_id=self.rid, action="rename", name="x")
        self.assertFalse(missing.exists())
        junk = self.root / "junk.db"
        junk.write_bytes(b"junk")
        with self.assertRaisesRegex(ValueError, "store unreadable"):
            manage_room(path=junk, workspace="east", bot_id="u1",
                        room_id=self.rid, action="rename", name="x")
        bad = self.root / "bad.db"
        with sqlite3.connect(bad) as db:
            db.execute("CREATE TABLE unrelated(x)")
        with self.assertRaisesRegex(ValueError, "schema incomplete"):
            manage_room(path=bad, workspace="east", bot_id="u1",
                        room_id=self.rid, action="rename", name="x")
