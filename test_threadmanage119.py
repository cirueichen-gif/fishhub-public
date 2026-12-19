import http.client
import json
from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from unittest import TestCase

from eventapi93 import EventApi93
from eventstream92 import EventLog92
from threadmanage119 import manage_thread
from threads65 import ThreadRoomStore

SECRET = "password=topSecretPassword99"


class ThreadManageTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="threadmanage119_"))
        self.path = self.root / "threads.db"
        self.store = ThreadRoomStore(self.path)
        self.store.register_member("east", "u1", "未晞", "姊姊", True)
        self.store.register_member("east", "u2", "未央", "妹妹", False)
        self.store.create_folder(workspace="east", bot_id="u1", name="工作", emoji="x")
        t1 = self.store.start_thread(workspace="east", bot_id="u1",
                                     title="主對話", message="開場")
        t2 = self.store.start_thread(workspace="east", bot_id="u2",
                                     title="她的對話", message="你好")
        self.t1 = t1["threadId"]
        self.t2 = t2["threadId"]

    def test_lifecycle_and_validation(self):
        out = manage_thread(path=self.path, workspace="east", bot_id="u1",
                            thread_id=self.t1, action="rename", title="新標題")
        self.assertEqual(out["apiVersion"], 1)
        self.assertEqual(out["threadId"], self.t1)
        self.assertEqual(out["title"], "新標題")
        out = manage_thread(path=self.path, workspace="east", bot_id="u1",
                            thread_id=self.t1, action="move_folder", folder="工作")
        self.assertEqual(out["folder"], "工作")
        out = manage_thread(path=self.path, workspace="east", bot_id="u1",
                            thread_id=self.t1, action="move_folder", folder=None)
        self.assertIsNone(out["folder"])
        with self.assertRaisesRegex(ValueError, "folder not found"):
            manage_thread(path=self.path, workspace="east", bot_id="u1",
                          thread_id=self.t1, action="move_folder", folder="不存在")
        out = manage_thread(path=self.path, workspace="east", bot_id="u1",
                            thread_id=self.t1, action="set_main")
        self.assertEqual(out["mainThreadId"], self.t1)
        self.assertIs(out["isMain"], True)
        out = manage_thread(path=self.path, workspace="east", bot_id="u1",
                            thread_id=self.t1, action="close")
        self.assertEqual(out["status"], "closed")
        self.assertIs(out["isMain"], False)
        with self.assertRaisesRegex(ValueError, "cannot rename closed thread"):
            manage_thread(path=self.path, workspace="east", bot_id="u1",
                          thread_id=self.t1, action="rename", title="再改")
        with self.assertRaisesRegex(ValueError, "cannot set closed thread as main"):
            manage_thread(path=self.path, workspace="east", bot_id="u1",
                          thread_id=self.t1, action="set_main")
        with self.assertRaisesRegex(ValueError, "thread not found"):
            manage_thread(path=self.path, workspace="east", bot_id="u1",
                          thread_id="thr_missing", action="close")
        for kwargs in (dict(action="rename", title="x", folder=None),
                       dict(action="rename"),
                       dict(action="rename", title=""),
                       dict(action="close", title="x"),
                       dict(action="set_main", folder=None),
                       dict(action="move_folder"),
                       dict(action="move_folder", folder=5),
                       dict(action="evil")):
            with self.assertRaisesRegex(ValueError, "invalid message"):
                manage_thread(path=self.path, workspace="east", bot_id="u1",
                              thread_id=self.t2, **kwargs)

    def test_permissions_running_and_person_threads(self):
        for kwargs in (dict(action="rename", title="不可"),
                       dict(action="close"), dict(action="set_main")):
            with self.assertRaises(PermissionError):
                manage_thread(path=self.path, workspace="east", bot_id="u2",
                              thread_id=self.t1, **kwargs)
        with self.assertRaises(PermissionError):
            manage_thread(path=self.path, workspace="east", bot_id="u2",
                          thread_id=self.t1, action="move_folder", folder="工作")
        t3 = self.store.start_thread(workspace="east", bot_id="u1",
                                     title="執行中", message="跑")["threadId"]
        self.store.set_thread_status("east", t3, "running", bot_id="u1")
        with self.assertRaisesRegex(ValueError, "running thread cannot be closed"):
            manage_thread(path=self.path, workspace="east", bot_id="u1",
                          thread_id=t3, action="close")
        t4 = self.store.start_thread(workspace="east", bot_id="u1",
                                     title="個人", message="m",
                                     owner_kind="person", opened_by="person1")["threadId"]
        with self.assertRaises(PermissionError):
            manage_thread(path=self.path, workspace="east", bot_id="u1",
                          thread_id=t4, action="close")

    def test_store_errors(self):
        missing = self.root / "missing.db"
        with self.assertRaisesRegex(ValueError, "store missing"):
            manage_thread(path=missing, workspace="east", bot_id="u1",
                          thread_id=self.t1, action="close")
        self.assertFalse(missing.exists())
        bad = self.root / "bad.db"
        with closing(sqlite3.connect(bad)) as db:
            db.execute("CREATE TABLE unrelated(x)")
        with self.assertRaisesRegex(ValueError, "schema incomplete"):
            manage_thread(path=bad, workspace="east", bot_id="u1",
                          thread_id=self.t1, action="close")

    def test_http_thread_manage(self):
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

        def call(method, path, token=writer, body=None, port=None):
            conn = http.client.HTTPConnection("127.0.0.1", port or srv.port, timeout=5)
            hdrs = {"Authorization": "Bearer " + token} if token else {}
            conn.request(method, path, body=body, headers=hdrs)
            resp = conn.getresponse()
            raw = resp.read()
            status = resp.status
            conn.close()
            return status, raw

        path = f"/api/v1/threads/{self.t1}/manage"
        status, raw = call("POST", path, body=json.dumps(
            {"action": "rename", "title": "新名 " + SECRET}).encode())
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["title"], "新名 [REDACTED]")
        self.assertNotIn("topSecretPassword99", raw.decode())
        for payload in ({"action": "rename", "title": "x", "foo": 1},
                        {"action": "close", "foo": 1},
                        {"action": "set_main", "x": 1}):
            status, raw = call("POST", path, body=json.dumps(payload).encode())
            self.assertEqual(status, 400, payload)
            self.assertEqual(json.loads(raw), {"ok": False, "error": "unexpected fields"})
        for payload in ({}, {"action": []}, {"action": "evil"},
                        {"action": "rename"}, {"action": "move_folder"},
                        {"action": "move_folder", "folder": 5},
                        {"action": "rename", "title": ""}):
            self.assertEqual(call("POST", path, body=json.dumps(payload).encode())[0],
                             400, payload)
        status, raw = call("POST", path, body=json.dumps(
            {"action": "move_folder", "folder": "工作"}).encode())
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["folder"], "工作")
        status, raw = call("POST", path, body=json.dumps(
            {"action": "move_folder", "folder": None}).encode())
        self.assertEqual(status, 200)
        self.assertIsNone(json.loads(raw)["folder"])
        status, raw = call("POST", path, body=json.dumps(
            {"action": "move_folder", "folder": "沒有"}).encode())
        self.assertEqual(status, 404)
        self.assertEqual(json.loads(raw)["error"], "folder not found")
        status, raw = call("POST", path, body=json.dumps(
            {"action": "set_main"}).encode())
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["mainThreadId"], self.t1)
        self.assertEqual(call("POST", path, token=reader, body=json.dumps(
            {"action": "rename", "title": "不可"}).encode())[0], 403)
        self.assertEqual(call("POST", path, token=None, body=json.dumps(
            {"action": "close"}).encode())[0], 401)
        status, raw = call("POST", path, body=json.dumps(
            {"action": "close"}).encode())
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["status"], "closed")
        status, raw = call("POST", path, body=json.dumps(
            {"action": "rename", "title": "x"}).encode())
        self.assertEqual(status, 409)
        self.assertEqual(json.loads(raw)["error"], "cannot rename closed thread")
        status, raw = call("POST", "/api/v1/threads/thr_missing/manage",
                           body=json.dumps({"action": "close"}).encode())
        self.assertEqual(status, 404)
        self.assertEqual(json.loads(raw)["error"], "thread not found")
        readonly = EventApi93(log=log, workspace="east", token=None,
                              authenticate=auth, rooms_path=self.path,
                              poll_interval=0.05, max_streams=2,
                              heartbeat_interval=None)
        readonly.start()
        self.addCleanup(readonly.close)
        self.assertEqual(call("POST", path, token=writer, body=b"{}",
                              port=readonly.port)[0], 405)
        missing = self.root / "threads_missing.db"
        missing_srv = EventApi93(log=log, workspace="east", token=None,
                                 authenticate=auth, rooms_path=missing,
                                 allow_writes=True, poll_interval=0.05,
                                 max_streams=1, heartbeat_interval=None)
        missing_srv.start()
        self.addCleanup(missing_srv.close)
        status, raw = call("POST", path, body=json.dumps(
            {"action": "close"}).encode(), port=missing_srv.port)
        self.assertEqual(status, 503)
        self.assertEqual(json.loads(raw)["error"], "threads unavailable")
        self.assertFalse(missing.exists())
