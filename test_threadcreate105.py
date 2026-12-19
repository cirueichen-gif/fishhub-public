import json
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from unittest import TestCase

from messagepage97 import thread_messages_page
from threadcreate105 import create_thread
from threads65 import ThreadRoomStore

SECRET = "password=topSecretPassword99"


class ThreadCreateTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="threadcreate105_"))
        self.path = self.root / "rooms.db"
        self.store = ThreadRoomStore(self.path)
        self.store.register_member("east", "u1", "未晞", "姊姊", True)
        self.store.register_member("west", "u1", "西", "", True)

    def test_create_thread_and_initial_message(self):
        parent = create_thread(path=self.path, workspace="east", bot_id="u1",
                               title="主對話", message="開場")
        self.assertEqual(parent["workspace"], "east")
        self.assertEqual(parent["botId"], "u1")
        self.assertEqual(parent["openedBy"], "u1")
        self.assertEqual(parent["ownerKind"], "bot")
        self.assertEqual(parent["title"], "主對話")
        self.assertEqual(parent["status"], "idle")
        self.assertIs(parent["archived"], False)
        self.assertIs(parent["isMain"], False)
        self.assertIsNone(parent["folder"])
        self.assertIs(parent["helper"], False)
        self.assertIs(parent["reportBack"], False)
        self.assertIsNone(parent["parentThread"])
        self.assertEqual(parent["messageCount"], 1)
        self.assertEqual(parent["initialMessage"]["senderBotId"], "u1")
        self.assertEqual(parent["initialMessage"]["message"], "開場")
        self.assertEqual(parent["initialMessage"]["wake"], False)
        page = thread_messages_page(path=self.path, workspace="east",
                                    thread_id=parent["threadId"])
        self.assertEqual(page["total"], 1)
        child = create_thread(path=self.path, workspace="east", bot_id="u1",
                              title="子對話 " + SECRET, message="祕密 " + SECRET,
                              helper=True, report_back=True,
                              parent_thread=parent["threadId"])
        self.assertIs(child["helper"], True)
        self.assertIs(child["reportBack"], True)
        self.assertEqual(child["parentThread"], parent["threadId"])
        self.assertNotIn("topSecretPassword99", json.dumps(child, ensure_ascii=False))
        self.assertEqual(thread_messages_page(path=self.path, workspace="east",
                                              thread_id=child["threadId"])["total"], 1)

    def test_validation_and_store_errors(self):
        with self.assertRaises(ValueError):
            create_thread(path=self.path, workspace="east", bot_id="u1",
                          title="", message="x")
        with self.assertRaises(ValueError):
            create_thread(path=self.path, workspace="east", bot_id="u1",
                          title="t", message="")
        with self.assertRaisesRegex(ValueError, "folder not found"):
            create_thread(path=self.path, workspace="east", bot_id="u1",
                          title="t", message="x", folder="missing")
        with self.assertRaises(PermissionError):
            create_thread(path=self.path, workspace="east", bot_id="ghost",
                          title="t", message="x")
        with self.assertRaisesRegex(ValueError, "parent thread not found"):
            create_thread(path=self.path, workspace="east", bot_id="u1",
                          title="t", message="x", parent_thread="thr_missing")
        west_parent = create_thread(path=self.path, workspace="west", bot_id="u1",
                                    title="west", message="x")
        with self.assertRaisesRegex(ValueError, "parent thread not found"):
            create_thread(path=self.path, workspace="east", bot_id="u1",
                          title="t", message="x",
                          parent_thread=west_parent["threadId"])
        missing = self.root / "missing.db"
        with self.assertRaisesRegex(ValueError, "store missing"):
            create_thread(path=missing, workspace="east", bot_id="u1",
                          title="t", message="x")
        self.assertFalse(missing.exists())
        junk = self.root / "junk.db"
        junk.write_bytes(b"junk")
        with self.assertRaisesRegex(ValueError, "store unreadable"):
            create_thread(path=junk, workspace="east", bot_id="u1",
                          title="t", message="x")
        bad = self.root / "bad.db"
        with sqlite3.connect(bad) as db:
            db.execute("CREATE TABLE unrelated(x)")
        with self.assertRaisesRegex(ValueError, "schema incomplete"):
            create_thread(path=bad, workspace="east", bot_id="u1",
                          title="t", message="x")
        with self.assertRaises(ValueError):
            create_thread(path=":memory:", workspace="east", bot_id="u1",
                          title="t", message="x")
