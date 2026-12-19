import http.client
import json
from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from unittest import TestCase

from eventapi93 import EventApi93
from eventstream92 import EventLog92
from listapi120 import (list_folders_page, list_rooms_page,
                        list_threads_page)
from roommanage108 import manage_room
from roomwrite107 import create_room
from threads65 import ThreadRoomStore

SECRET = "password=topSecretPassword99"


class ListApiTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="listapi120_"))
        self.path = self.root / "store.db"
        self.store = ThreadRoomStore(self.path)
        self.store.register_member("east", "u1", "未晞", "姊姊", True)
        self.store.register_member("east", "u2", "未央", "妹妹", False)
        self.store.create_folder(workspace="east", bot_id="u1", name="工作", emoji="x")
        self.store.create_folder(workspace="east", bot_id="u1",
                                 name="私 " + SECRET, emoji="y")
        self.t1 = self.store.start_thread(workspace="east", bot_id="u1",
                                          title="主對話", message="開場")["threadId"]
        self.t2 = self.store.start_thread(workspace="east", bot_id="u1",
                                          title="秘密 " + SECRET, message="m")["threadId"]
        self.t3 = self.store.start_thread(workspace="east", bot_id="u1",
                                          title="第三", message="m")["threadId"]
        self.t4 = self.store.start_thread(workspace="east", bot_id="u2",
                                          title="她的", message="你好")["threadId"]
        self.store.move_thread_folder(workspace="east", bot_id="u1",
                                      thread_id=self.t2, folder="工作")
        self.store.set_main_thread(workspace="east", bot_id="u1", thread_id=self.t1)
        self.r1 = create_room(path=self.path, workspace="east", bot_id="u1",
                              name="客廳 " + SECRET, member_bot_ids=["u1", "u2"],
                              bulletin="公告 " + SECRET)["roomId"]
        self.r2 = create_room(path=self.path, workspace="east", bot_id="u1",
                              name="只有姐姐", member_bot_ids=["u1"])["roomId"]
        self.r3 = create_room(path=self.path, workspace="east", bot_id="u1",
                              name="妹妹的房", member_bot_ids=["u2"])["roomId"]
        manage_room(path=self.path, workspace="east", bot_id="u1",
                    room_id=self.r1, action="archive")

    def test_threads_page_and_redaction(self):
        out = list_threads_page(path=self.path, workspace="east", bot_id="u1",
                                page=1, page_size=2)
        self.assertEqual(out["apiVersion"], 1)
        self.assertEqual(out["workspace"], "east")
        self.assertEqual(out["botId"], "u1")
        self.assertEqual(out["total"], 4 - 1)
        self.assertEqual((out["page"], out["pageSize"]), (1, 2))
        self.assertEqual(len(out["threads"]), 2)
        self.assertTrue(out["hasMore"])
        out2 = list_threads_page(path=self.path, workspace="east", bot_id="u1",
                                 page=2, page_size=2)
        self.assertEqual(len(out2["threads"]), 1)
        self.assertFalse(out2["hasMore"])
        items = out["threads"] + out2["threads"]
        self.assertEqual(len({t["threadId"] for t in items}), 3)
        self.assertNotIn("topSecretPassword99", json.dumps(out, ensure_ascii=False))
        t2 = [t for t in items if t["threadId"] == self.t2][0]
        self.assertEqual(t2["title"], "秘密 [REDACTED]")
        self.assertEqual(t2["folder"], "工作")
        t1 = [t for t in items if t["threadId"] == self.t1][0]
        self.assertIs(t1["isMain"], True)
        self.assertIs(t1["archived"], False)
        u2 = list_threads_page(path=self.path, workspace="east", bot_id="u2")
        self.assertEqual(u2["total"], 1)
        self.assertEqual(u2["threads"][0]["threadId"], self.t4)
        with self.assertRaises(PermissionError):
            list_threads_page(path=self.path, workspace="east", bot_id="u3")
        for kwargs in (dict(page=0), dict(page=True), dict(page_size=0),
                       dict(page_size=101), dict(page_size="2")):
            with self.assertRaisesRegex(ValueError, "invalid query"):
                list_threads_page(path=self.path, workspace="east", bot_id="u1",
                                  **kwargs)

    def test_rooms_and_folders(self):
        out = list_rooms_page(path=self.path, workspace="east", bot_id="u1")
        self.assertEqual(out["total"], 3)
        self.assertEqual(len(out["rooms"]), 3)
        rooms = {r["roomId"]: r for r in out["rooms"]}
        self.assertIs(rooms[self.r1]["archived"], True)
        self.assertIs(rooms[self.r2]["archived"], False)
        self.assertIn(self.r3, rooms)
        self.assertEqual(rooms[self.r1]["name"], "客廳 [REDACTED]")
        self.assertEqual(rooms[self.r1]["bulletin"], "公告 [REDACTED]")
        self.assertNotIn("latestMessage", rooms[self.r1])
        self.assertNotIn("topSecretPassword99", json.dumps(out, ensure_ascii=False))
        u2 = list_rooms_page(path=self.path, workspace="east", bot_id="u2")
        self.assertEqual(u2["total"], 2)
        u2_rooms = {r["roomId"]: r for r in u2["rooms"]}
        self.assertEqual(set(u2_rooms), {self.r1, self.r3})
        self.assertIs(u2_rooms[self.r1]["archived"], True)
        folders = list_folders_page(path=self.path, workspace="east", bot_id="u1")
        self.assertEqual(folders["total"], 2)
        by_name = {f["name"]: f for f in folders["folders"]}
        self.assertEqual(by_name["工作"]["threadCount"], 1)
        self.assertIn("私 [REDACTED]", by_name)
        self.assertNotIn("topSecretPassword99",
                         json.dumps(folders, ensure_ascii=False))
        self.assertEqual(list_folders_page(path=self.path, workspace="east",
                                           bot_id="u2")["total"], 0)
        with self.assertRaises(PermissionError):
            list_rooms_page(path=self.path, workspace="east", bot_id="u3")
        with self.assertRaises(PermissionError):
            list_folders_page(path=self.path, workspace="east", bot_id="u3")

    def test_store_errors(self):
        missing = self.root / "missing.db"
        bad = self.root / "bad.db"
        with closing(sqlite3.connect(bad)) as db:
            db.execute("CREATE TABLE unrelated(x)")
        junk = self.root / "junk.db"
        junk.write_bytes(b"junk")
        for fn in (lambda p: list_threads_page(path=p, workspace="east", bot_id="u1"),
                   lambda p: list_rooms_page(path=p, workspace="east", bot_id="u1"),
                   lambda p: list_folders_page(path=p, workspace="east", bot_id="u1")):
            with self.assertRaisesRegex(ValueError, "store missing"):
                fn(missing)
            with self.assertRaisesRegex(ValueError, "schema incomplete"):
                fn(bad)
            with self.assertRaisesRegex(ValueError, "store unreadable"):
                fn(junk)
        self.assertFalse(missing.exists())

    def test_http_listings(self):
        log = EventLog92(self.root / "events.db")
        tokens = {"session-writer-123456": ("east", "u1"),
                  "session-reader-123456": ("east", "u2"),
                  "session-ghost-123456": ("east", "u3")}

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
        ghost = "session-ghost-123456"

        def call(method, path, token=writer, body=None, port=None, host=None):
            conn = http.client.HTTPConnection("127.0.0.1", port or srv.port, timeout=5)
            hdrs = {"Authorization": "Bearer " + token} if token else {}
            if host is not None:
                hdrs["Host"] = host
            conn.request(method, path, body=body, headers=hdrs)
            resp = conn.getresponse()
            raw = resp.read()
            status = resp.status
            conn.close()
            return status, raw

        status, raw = call("GET", "/api/v1/threads?page=1&pageSize=2")
        self.assertEqual(status, 200)
        data = json.loads(raw)
        self.assertEqual(data["total"], 3)
        self.assertEqual(len(data["threads"]), 2)
        self.assertTrue(data["hasMore"])
        self.assertNotIn("topSecretPassword99", raw.decode())
        for q in ("?page=0", "?pageSize=0", "?pageSize=101", "?page=1&page=2",
                  "?foo=1", "?", "?page=x"):
            self.assertEqual(call("GET", "/api/v1/threads" + q)[0], 400, q)
        for path in ("/api/v1/rooms", "/api/v1/folders"):
            status, raw = call("GET", path)
            self.assertEqual(status, 200, path)
            self.assertEqual(json.loads(raw)["apiVersion"], 1)
            self.assertNotIn("topSecretPassword99", raw.decode())
            self.assertEqual(call("GET", path + "?x=1")[0], 400)
        status, raw = call("GET", "/api/v1/rooms", token=reader)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["total"], 2)
        status, raw = call("GET", "/api/v1/folders", token=reader)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["total"], 0)
        for path in ("/api/v1/threads", "/api/v1/rooms", "/api/v1/folders"):
            self.assertEqual(call("GET", path, token=ghost)[0], 403, path)
            self.assertEqual(call("GET", path, token=None)[0], 401, path)
            self.assertEqual(call("GET", path, host="evil.example")[0], 400, path)
        status, raw = call("POST", "/api/v1/threads", body=json.dumps(
            {"title": "新串", "message": "開始"}).encode())
        self.assertEqual(status, 200)
        status, raw = call("GET", "/api/v1/threads")
        self.assertEqual(json.loads(raw)["total"], 4)
        plain = EventApi93(log=log, workspace="east", token=None,
                           authenticate=auth, poll_interval=0.05,
                           max_streams=1, heartbeat_interval=None)
        plain.start()
        self.addCleanup(plain.close)
        for path in ("/api/v1/threads", "/api/v1/rooms", "/api/v1/folders"):
            status, raw = call("GET", path, port=plain.port)
            self.assertEqual(status, 501, path)
            self.assertEqual(json.loads(raw)["error"], "list unavailable")
        missing = self.root / "missing_store.db"
        missing_srv = EventApi93(log=log, workspace="east", token=None,
                                 authenticate=auth, rooms_path=missing,
                                 allow_writes=True, poll_interval=0.05,
                                 max_streams=1, heartbeat_interval=None)
        missing_srv.start()
        self.addCleanup(missing_srv.close)
        for path, err in (("/api/v1/threads", "threads unavailable"),
                          ("/api/v1/rooms", "rooms unavailable"),
                          ("/api/v1/folders", "threads unavailable")):
            status, raw = call("GET", path, port=missing_srv.port)
            self.assertEqual(status, 503, path)
            self.assertEqual(json.loads(raw)["error"], err)
        self.assertFalse(missing.exists())
