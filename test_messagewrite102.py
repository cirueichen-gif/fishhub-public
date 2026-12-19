import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from unittest import TestCase

from messagepage97 import room_messages_page, thread_messages_page
from messagewrite102 import post_room_message, post_thread_message
from test_usage_host82 import NOW_EPOCH
from threads65 import ThreadRoomStore

SECRET = "password=topSecretPassword99"


class MessageWriteTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="msgwrite102_"))
        self.path = self.root / "rooms.db"
        self.store = ThreadRoomStore(self.path)
        for ws in ("east", "west"):
            self.store.register_member(ws, "u1", "未晞", "姊姊", True)
            self.store.register_member(ws, "u2", "未央", "妹妹", False)
        room = self.store.manage_room(workspace="east", bot_id="u1", action="create",
                                      name="魚缸大廳", member_bot_ids=["u1"],
                                      is_chief=True)
        self.room_id = room["roomId"]
        thread = self.store.start_thread(workspace="east", bot_id="u1",
                                         title="主對話", message="開場")
        self.thread_id = thread["threadId"]

    def test_room_message_write_and_permissions(self):
        before = hashlib.sha256(self.path.read_bytes()).hexdigest()
        out = post_room_message(path=self.path, workspace="east", bot_id="u1",
                                room_id=self.room_id, message="哈囉 " + SECRET,
                                mention_ids=["u1"], attach_voice_note=True)
        self.assertNotEqual(before, hashlib.sha256(self.path.read_bytes()).hexdigest())
        self.assertEqual(out["apiVersion"], 1)
        self.assertEqual(out["workspace"], "east")
        self.assertEqual(out["roomId"], self.room_id)
        self.assertEqual(out["senderBotId"], "u1")
        self.assertEqual(out["mentionIds"], ["u1"])
        self.assertIs(out["attachVoiceNote"], True)
        self.assertNotIn("topSecretPassword99", json.dumps(out, ensure_ascii=False))
        page = room_messages_page(path=self.path, workspace="east",
                                  room_id=self.room_id)
        self.assertEqual(page["total"], 1)
        self.assertEqual(page["messages"][0]["message"], out["message"])
        self.assertNotIn("topSecretPassword99",
                         json.dumps(page, ensure_ascii=False))
        with self.assertRaises(PermissionError):
            post_room_message(path=self.path, workspace="east", bot_id="u2",
                              room_id=self.room_id, message="不可")
        with self.assertRaises(PermissionError):
            post_room_message(path=self.path, workspace="east", bot_id="u1",
                              room_id=self.room_id, message="提及外人",
                              mention_ids=["u2"])
        with self.assertRaisesRegex(ValueError, "room not found"):
            post_room_message(path=self.path, workspace="east", bot_id="u1",
                              room_id="room_missing", message="x")
        with self.assertRaisesRegex(ValueError, "room not found"):
            post_room_message(path=self.path, workspace="west", bot_id="u1",
                              room_id=self.room_id, message="x")
        with self.assertRaises(ValueError):
            post_room_message(path=self.path, workspace="east", bot_id="u1",
                              room_id=self.room_id, message="")

    def test_thread_message_write_dedupe_and_errors(self):
        out = post_thread_message(path=self.path, workspace="east", bot_id="u1",
                                  thread_id=self.thread_id,
                                  message="回覆 " + SECRET, wake=True,
                                  delivery_id="delivery-1")
        self.assertEqual(out["threadId"], self.thread_id)
        self.assertEqual(out["senderBotId"], "u1")
        self.assertIs(out["wake"], True)
        self.assertIs(out["deduped"], False)
        self.assertNotIn("topSecretPassword99", json.dumps(out, ensure_ascii=False))
        dup = post_thread_message(path=self.path, workspace="east", bot_id="u1",
                                  thread_id=self.thread_id,
                                  message="回覆 " + SECRET, wake=True,
                                  delivery_id="delivery-1")
        self.assertIs(dup["deduped"], True)
        self.assertEqual(dup["messageId"], out["messageId"])
        page = thread_messages_page(path=self.path, workspace="east",
                                    thread_id=self.thread_id)
        self.assertEqual(page["total"], 2)
        with self.assertRaisesRegex(ValueError, "delivery_id conflict"):
            post_thread_message(path=self.path, workspace="east", bot_id="u1",
                                thread_id=self.thread_id, message="不同",
                                delivery_id="delivery-1")
        with self.assertRaises(PermissionError):
            post_thread_message(path=self.path, workspace="east", bot_id="u2",
                                thread_id=self.thread_id, message="不可")
        with self.assertRaisesRegex(ValueError, "thread not found"):
            post_thread_message(path=self.path, workspace="west", bot_id="u1",
                                thread_id=self.thread_id, message="x")
        with sqlite3.connect(self.path) as db:
            db.execute("UPDATE fish_threads65 SET status='closed' WHERE thread_id=?",
                       (self.thread_id,))
        with self.assertRaisesRegex(ValueError, "cannot post to closed thread"):
            post_thread_message(path=self.path, workspace="east", bot_id="u1",
                                thread_id=self.thread_id, message="關閉後")

    def test_store_errors_do_not_create_or_modify(self):
        missing = self.root / "missing.db"
        for fn in (
            lambda: post_room_message(path=missing, workspace="east", bot_id="u1",
                                      room_id="r", message="x"),
            lambda: post_thread_message(path=missing, workspace="east", bot_id="u1",
                                        thread_id="t", message="x"),
        ):
            with self.assertRaisesRegex(ValueError, "store missing"):
                fn()
        self.assertFalse(missing.exists())
        junk = self.root / "junk.db"
        junk.write_bytes(b"not sqlite")
        for fn in (
            lambda: post_room_message(path=junk, workspace="east", bot_id="u1",
                                      room_id="r", message="x"),
            lambda: post_thread_message(path=junk, workspace="east", bot_id="u1",
                                        thread_id="t", message="x"),
        ):
            with self.assertRaisesRegex(ValueError, "store unreadable"):
                fn()
        self.assertEqual(junk.read_bytes(), b"not sqlite")
        bad = self.root / "bad.db"
        with sqlite3.connect(bad) as db:
            db.execute("CREATE TABLE unrelated(x)")
        with self.assertRaisesRegex(ValueError, "schema incomplete"):
            post_room_message(path=bad, workspace="east", bot_id="u1",
                              room_id="r", message="x")
        with self.assertRaisesRegex(ValueError, "schema incomplete"):
            post_thread_message(path=bad, workspace="east", bot_id="u1",
                                thread_id="t", message="x")
        with self.assertRaises(ValueError):
            post_room_message(path=":memory:", workspace="east", bot_id="u1",
                              room_id="r", message="x")
