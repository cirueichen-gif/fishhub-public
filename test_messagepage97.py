from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from unittest import TestCase

from messagepage97 import MAX_LIMIT, room_messages_page, thread_messages_page
from test_usage_host82 import NOW_EPOCH
from threads65 import ThreadRoomStore

SECRET = "password=topSecretPassword99"
T0 = datetime.fromtimestamp(NOW_EPOCH, timezone.utc)


class MessagePageTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="msgpage97_"))
        self.path = self.root / "rooms.db"
        self.store = ThreadRoomStore(self.path)
        self.store.register_member("east", "u1", "未晞", "姊姊", True, now=T0)
        self.store.register_member("east", "u2", "未央", "妹妹", False, now=T0)
        room = self.store.manage_room(workspace="east", bot_id="u1", action="create",
                                      name="魚缸大廳", member_bot_ids=["u1", "u2"],
                                      is_chief=True, now=T0)
        self.room_id = room["roomId"]
        for i in range(25):
            self.store.post_to_room(workspace="east", bot_id="u1" if i % 2 == 0 else "u2",
                                    room_id=self.room_id,
                                    message=(f"room-{i} " + (SECRET if i == 3 else "")),
                                    now=T0 + timedelta(seconds=i))
        thread = self.store.start_thread(workspace="east", bot_id="u1",
                                         title="主對話", message="thread-0", now=T0)
        self.thread_id = thread["threadId"]
        for i in range(1, 25):
            self.store.post_to_thread(workspace="east", bot_id="u1",
                                      thread_id=self.thread_id,
                                      message=(f"thread-{i} " + (SECRET if i == 7 else "")),
                                      wake=(i % 2 == 0), now=T0 + timedelta(seconds=i))
        self.store.register_member("west", "u1", "西住戶", "", True, now=T0)
        west = self.store.manage_room(workspace="west", bot_id="u1", action="create",
                                      name="西房", member_bot_ids=["u1"],
                                      is_chief=True, now=T0)
        self.west_room = west["roomId"]
        self.store.post_to_room(workspace="west", bot_id="u1",
                                room_id=self.west_room, message="西訊息", now=T0)
        west_thread = self.store.start_thread(workspace="west", bot_id="u1",
                                              title="西對話", message="西串", now=T0)
        self.west_thread = west_thread["threadId"]

    def test_room_pagination_and_redaction(self):
        before = hashlib.sha256(self.path.read_bytes()).hexdigest()
        page = room_messages_page(path=self.path, workspace="east",
                                  room_id=self.room_id, after=0, limit=10)
        after = hashlib.sha256(self.path.read_bytes()).hexdigest()
        self.assertEqual(before, after)
        self.assertEqual(page["apiVersion"], 1)
        self.assertEqual(page["total"], 25)
        self.assertTrue(page["hasMore"])
        self.assertEqual(page["nextCursor"], 10)
        self.assertEqual([m["seq"] for m in page["messages"]], list(range(1, 11)))
        self.assertEqual(page["messages"][0]["senderName"], "未晞")
        self.assertEqual(page["messages"][1]["senderName"], "未央")
        self.assertNotIn("topSecretPassword99", json.dumps(page, ensure_ascii=False))
        page2 = room_messages_page(path=self.path, workspace="east",
                                   room_id=self.room_id, after=10, limit=10)
        self.assertEqual([m["seq"] for m in page2["messages"]], list(range(11, 21)))
        self.assertTrue(page2["hasMore"])
        page3 = room_messages_page(path=self.path, workspace="east",
                                   room_id=self.room_id, after=20, limit=10)
        self.assertEqual([m["seq"] for m in page3["messages"]], [21, 22, 23, 24, 25])
        self.assertFalse(page3["hasMore"])
        self.assertEqual(page3["nextCursor"], 25)
        empty = room_messages_page(path=self.path, workspace="east",
                                   room_id=self.room_id, after=25, limit=10)
        self.assertEqual(empty["messages"], [])
        self.assertFalse(empty["hasMore"])
        self.assertEqual(empty["nextCursor"], 25)

    def test_thread_pagination_and_redaction(self):
        page = thread_messages_page(path=self.path, workspace="east",
                                    thread_id=self.thread_id, after=0, limit=10)
        self.assertEqual(page["total"], 25)
        self.assertEqual([m["seq"] for m in page["messages"]], list(range(1, 11)))
        self.assertEqual(page["messages"][0]["senderName"], "未晞")
        self.assertIs(page["messages"][0]["wake"], False)
        self.assertIs(page["messages"][1]["wake"], False)
        self.assertIs(page["messages"][2]["wake"], True)
        self.assertTrue(page["hasMore"])
        self.assertEqual(page["nextCursor"], 10)
        self.assertNotIn("topSecretPassword99", json.dumps(page, ensure_ascii=False))
        page2 = thread_messages_page(path=self.path, workspace="east",
                                     thread_id=self.thread_id, after=10, limit=10)
        self.assertEqual([m["seq"] for m in page2["messages"]], list(range(11, 21)))
        page3 = thread_messages_page(path=self.path, workspace="east",
                                     thread_id=self.thread_id, after=20, limit=20)
        self.assertEqual([m["seq"] for m in page3["messages"]], list(range(21, 26)))
        self.assertFalse(page3["hasMore"])
        self.assertEqual(page3["nextCursor"], 25)

    def test_validation_and_isolation(self):
        for kwargs in (
            dict(after=-1), dict(after=True), dict(after="1"), dict(after=None),
            dict(limit=0), dict(limit=MAX_LIMIT + 1), dict(limit=True),
            dict(limit="5"), dict(limit=1.5),
        ):
            with self.assertRaises(ValueError):
                room_messages_page(path=self.path, workspace="east",
                                   room_id=self.room_id, **kwargs)
            with self.assertRaises(ValueError):
                thread_messages_page(path=self.path, workspace="east",
                                     thread_id=self.thread_id, **kwargs)
        with self.assertRaises(ValueError):
            room_messages_page(path=self.path, workspace="west",
                               room_id=self.room_id)
        with self.assertRaises(ValueError):
            thread_messages_page(path=self.path, workspace="west",
                                 thread_id=self.thread_id)
        with self.assertRaises(ValueError):
            room_messages_page(path=self.path, workspace="east", room_id=" ")
        with self.assertRaises(ValueError):
            thread_messages_page(path=self.path, workspace="east", thread_id=" ")
        west_page = room_messages_page(path=self.path, workspace="west",
                                       room_id=self.west_room)
        self.assertEqual([m["message"] for m in west_page["messages"]], ["西訊息"])
        with self.assertRaises(ValueError):
            room_messages_page(path=self.path, workspace="east", room_id="room_missing")
        with self.assertRaises(ValueError):
            thread_messages_page(path=self.path, workspace="east", thread_id="thr_missing")

    def test_store_errors_do_not_create_or_modify(self):
        missing = self.root / "missing.db"
        for fn in (
            lambda: room_messages_page(path=missing, workspace="east", room_id="r"),
            lambda: thread_messages_page(path=missing, workspace="east", thread_id="t"),
        ):
            with self.assertRaisesRegex(ValueError, "store missing"):
                fn()
        self.assertFalse(missing.exists())
        junk = self.root / "junk.db"
        junk.write_bytes(b"not sqlite")
        with self.assertRaisesRegex(ValueError, "store unreadable"):
            room_messages_page(path=junk, workspace="east", room_id="r")
        with self.assertRaisesRegex(ValueError, "store unreadable"):
            thread_messages_page(path=junk, workspace="east", thread_id="t")
        self.assertEqual(junk.read_bytes(), b"not sqlite")
        bad = self.root / "bad.db"
        with sqlite3.connect(bad) as db:
            db.execute("CREATE TABLE unrelated(x)")
        with self.assertRaisesRegex(ValueError, "schema incomplete"):
            room_messages_page(path=bad, workspace="east", room_id="r")
        with self.assertRaisesRegex(ValueError, "schema incomplete"):
            thread_messages_page(path=bad, workspace="east", thread_id="t")
        with self.assertRaises(ValueError):
            room_messages_page(path=":memory:", workspace="east", room_id="r")
