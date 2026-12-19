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
from listapi120 import list_folders_page
from threads65 import ThreadRoomStore

SECRET = "password=topSecretPassword99"


class FolderCreateTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="foldercreate122_"))
        self.path = self.root / "store.db"
        self.store = ThreadRoomStore(self.path)
        self.store.register_member("east", "u1", "未晞", "姊姊", True)
        self.store.register_member("east", "u2", "未央", "妹妹", False)

    def test_wrapper_create_validate_and_store_errors(self):
        out = create_folder_api(path=self.path, workspace="east", bot_id="u1",
                                name="工作", emoji="x")
        self.assertEqual(out["apiVersion"], 1)
        self.assertEqual(out["workspace"], "east")
        self.assertEqual(out["botId"], "u1")
        self.assertEqual(out["name"], "工作")
        self.assertEqual(out["emoji"], "x")
        self.assertEqual(out["threadCount"], 0)
        self.assertIsInstance(out["createdAt"], str)
        self.assertEqual(list_folders_page(path=self.path, workspace="east",
                                           bot_id="u1")["total"], 1)
        with self.assertRaisesRegex(ValueError, "folder already exists"):
            create_folder_api(path=self.path, workspace="east", bot_id="u1",
                              name="工作")
        for kwargs in (dict(name=""), dict(name="x" * 61), dict(name=5),
                       dict(name="a", emoji=5), dict(name="a", emoji="e" * 17)):
            with self.assertRaisesRegex(ValueError, "invalid message"):
                create_folder_api(path=self.path, workspace="east", bot_id="u1",
                                  **kwargs)
        out = create_folder_api(path=self.path, workspace="east", bot_id="u1",
                                name="密 " + SECRET)
        self.assertEqual(out["name"], "密 [REDACTED]")
        self.assertIsNone(out["emoji"])
        self.assertNotIn("topSecretPassword99",
                         json.dumps(out, ensure_ascii=False))
        with self.assertRaises(PermissionError):
            create_folder_api(path=self.path, workspace="east", bot_id="u3",
                              name="不可")
        missing = self.root / "missing.db"
        with self.assertRaisesRegex(ValueError, "store missing"):
            create_folder_api(path=missing, workspace="east", bot_id="u1",
                              name="x")
        self.assertFalse(missing.exists())
        junk = self.root / "junk.db"
        junk.write_bytes(b"junk")
        with self.assertRaisesRegex(ValueError, "store unreadable"):
            create_folder_api(path=junk, workspace="east", bot_id="u1",
                              name="x")
        bad = self.root / "bad.db"
        with closing(sqlite3.connect(bad)) as db:
            db.execute("CREATE TABLE unrelated(x)")
        with self.assertRaisesRegex(ValueError, "schema incomplete"):
            create_folder_api(path=bad, workspace="east", bot_id="u1", name="x")

    def test_http_folder_create(self):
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

        status, raw = call("POST", "/api/v1/folders", body=json.dumps(
            {"name": "茶 " + SECRET, "emoji": "x"}).encode())
        self.assertEqual(status, 200)
        data = json.loads(raw)
        self.assertEqual(data["name"], "茶 [REDACTED]")
        self.assertEqual(data["emoji"], "x")
        self.assertEqual(data["threadCount"], 0)
        self.assertNotIn("topSecretPassword99", raw.decode())
        status, raw = call("GET", "/api/v1/folders", token=reader)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["total"], 0)
        status, raw = call("GET", "/api/v1/folders")
        self.assertEqual(json.loads(raw)["total"], 1)
        status, raw = call("POST", "/api/v1/folders", body=json.dumps(
            {"name": "茶 " + SECRET}).encode())
        self.assertEqual(status, 409)
        self.assertEqual(json.loads(raw)["error"], "folder already exists")
        for payload in ({}, {"name": ""}, {"name": 5},
                        {"name": "a", "emoji": 5},
                        {"name": "a", "emoji": "e" * 17}):
            self.assertEqual(call("POST", "/api/v1/folders", body=json.dumps(
                payload).encode())[0], 400, payload)
        self.assertEqual(call("POST", "/api/v1/folders", body=json.dumps(
            {"name": "a", "foo": 1}).encode())[0], 400)
        self.assertEqual(call("POST", "/api/v1/folders", body=b"{bad")[0], 400)
        self.assertEqual(call("POST", "/api/v1/folders", body=b"[]")[0], 400)
        self.assertEqual(call("POST", "/api/v1/folders", token=None,
                              body=json.dumps({"name": "b"}).encode())[0], 401)
        self.assertEqual(call("POST", "/api/v1/folders", token=ghost,
                              body=json.dumps({"name": "b"}).encode())[0], 403)
        self.assertEqual(call("POST", "/api/v1/folders", host="evil.example",
                              body=json.dumps({"name": "b"}).encode())[0], 400)
        self.assertEqual(call("PUT", "/api/v1/folders", body=b"{}")[0], 405)
        readonly = EventApi93(log=log, workspace="east", token=None,
                              authenticate=auth, rooms_path=self.path,
                              poll_interval=0.05, max_streams=1,
                              heartbeat_interval=None)
        readonly.start()
        self.addCleanup(readonly.close)
        self.assertEqual(call("POST", "/api/v1/folders", port=readonly.port,
                              body=json.dumps({"name": "b"}).encode())[0], 405)
        missing = self.root / "missing_store.db"
        missing_srv = EventApi93(log=log, workspace="east", token=None,
                                 authenticate=auth, rooms_path=missing,
                                 allow_writes=True, poll_interval=0.05,
                                 max_streams=1, heartbeat_interval=None)
        missing_srv.start()
        self.addCleanup(missing_srv.close)
        status, raw = call("POST", "/api/v1/folders", port=missing_srv.port,
                           body=json.dumps({"name": "b"}).encode())
        self.assertEqual(status, 503)
        self.assertEqual(json.loads(raw)["error"], "threads unavailable")
        self.assertFalse(missing.exists())
        # second member can create their own folder
        status, raw = call("POST", "/api/v1/folders", token=reader,
                           body=json.dumps({"name": "她的"}).encode())
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["botId"], "u2")
        self.assertEqual(call("GET", "/api/v1/folders", token=reader)[0], 200)
        self.assertEqual(json.loads(call("GET", "/api/v1/folders", token=reader)[1])["total"], 1)
