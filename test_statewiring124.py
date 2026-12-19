import json
from contextlib import closing
import sqlite3
import unittest

import test_state114 as base
from inbox_host86 import inbox_daemon
from test_daemon_host75 import _http_json, _until
from threads65 import ThreadRoomStore

SECRET = "password=topSecretPassword99"


class StateWiringTests(unittest.TestCase):
    def setUp(self):
        self.fixture = base.StateTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.case = self.fixture.case
        root = self.case.t.root
        self.store_path = root / "rooms.db"
        store = ThreadRoomStore(self.store_path)
        store.register_member("east", "alice", "未晞", "姊姊", True)
        store.register_member("east", "bob", "未央", "妹妹", False)
        store.create_folder(workspace="east", bot_id="alice", name="工作")
        room = store.manage_room(workspace="east", bot_id="alice", action="create",
                                 name="客廳", bulletin="公告 " + SECRET,
                                 member_bot_ids=["alice", "bob"], is_chief=True)
        self.room_id = room["roomId"]
        store.post_to_room(workspace="east", bot_id="alice",
                           room_id=self.room_id, message="大家早")
        store.start_thread(workspace="east", bot_id="alice",
                           title="主對話", message="開場")
        self.members_path = root / "members.db"
        with closing(sqlite3.connect(self.members_path)) as db:
            db.execute("CREATE TABLE member09(id TEXT, name TEXT, role TEXT, "
                       "model TEXT, enabled INTEGER, rev INTEGER)")
            db.execute("INSERT INTO member09 VALUES('alice','未晞','姊姊','model-x',1,2)")
            db.commit()
        self.approvals_path = root / "approvals.db"
        with closing(sqlite3.connect(self.approvals_path)) as db:
            db.execute("CREATE TABLE fish_approvals77(workspace TEXT, id TEXT, "
                       "turn_id TEXT, bot_id TEXT, kind TEXT, tool_name TEXT, "
                       "title TEXT, detail TEXT, options_json TEXT, status TEXT, "
                       "created_at TEXT)")
            db.execute("INSERT INTO fish_approvals77 VALUES('east','ap1','t1','alice',"
                       "'tool','bash',?,?,'[\"a\"]','pending','2026-12-16T00:00:00Z')",
                       ("執行 " + SECRET, "內容 " + SECRET))
            db.commit()

    def test_wired_state_and_http_routes(self):
        self.case.interrupt()
        with self.case.boot(**self.fixture.cfg, state_readers=["alice"],
                            rooms_path=self.store_path,
                            state_members_path=self.members_path,
                            state_approvals_path=self.approvals_path,
                            allow_writes=True, max_streams=2) as host:
            self.assertEqual(host._events._max_streams, 2)
            self.assertTrue(_until(lambda: self.case.states()['second'] == 'done'))
            alice = self.fixture.login(host, 'alice')
            bob = self.fixture.login(host, 'bob')
            status, _, state, raw = _http_json(host.base_url + '/api/v1/state',
                                               headers=alice)
            self.assertEqual(status, 200)
            self.assertEqual(state['workspace'], 'east')
            self.assertEqual(state['jobs']['counts'], {'done': 2})
            self.assertTrue(state['rooms']['available'])
            self.assertEqual(state['rooms']['total'], 1)
            self.assertEqual(state['rooms']['items'][0]['roomId'], self.room_id)
            self.assertTrue(state['threads']['available'])
            self.assertEqual(state['threads']['total'], 1)
            self.assertEqual(state['threads']['items'][0]['title'], '主對話')
            self.assertEqual(state['threads']['items'][0]['messageCount'], 1)
            self.assertTrue(state['members']['available'])
            self.assertEqual(state['members']['total'], 1)
            self.assertEqual(state['members']['items'][0]['id'], 'alice')
            self.assertEqual(state['members']['items'][0]['model'], 'model-x')
            self.assertEqual(state['members']['items'][0]['revision'], 2)
            self.assertTrue(state['approvals']['available'])
            self.assertEqual(state['approvals']['pendingCount'], 1)
            self.assertEqual(len(state['approvals']['pending']), 1)
            self.assertNotIn("topSecretPassword99", raw)
            self.assertEqual(_http_json(host.base_url + '/api/v1/state',
                                        headers=bob)[0], 403)
            status, _, rooms, _ = _http_json(host.base_url + '/api/v1/rooms',
                                             headers=alice)
            self.assertEqual(status, 200)
            self.assertEqual(rooms['total'], 1)
            status, _, folders, _ = _http_json(host.base_url + '/api/v1/folders',
                                               headers=alice)
            self.assertEqual(status, 200)
            self.assertEqual(folders['total'], 1)
            status, _, folder, _ = _http_json(
                host.base_url + '/api/v1/folders', method='POST',
                headers=alice, body=json.dumps({"name": "新資料夾"}).encode())
            self.assertEqual(status, 200)
            self.assertEqual(folder['name'], "新資料夾")
            status, _, thread, _ = _http_json(
                host.base_url + '/api/v1/threads', method='POST', headers=alice,
                body=json.dumps({"title": "新串", "message": "hi",
                                 "folder": "新資料夾"}).encode())
            self.assertEqual(status, 200)
            self.assertTrue(thread['threadId'].startswith("thr_"))
            status, _, listed, _ = _http_json(host.base_url + '/api/v1/threads',
                                              headers=alice)
            self.assertEqual(listed['total'], 2)
            status, _, state2, _ = _http_json(host.base_url + '/api/v1/state',
                                              headers=alice)
            self.assertEqual(status, 200)
            self.assertEqual(state2['threads']['total'], 2)

    def test_default_unchanged(self):
        self.case.interrupt()
        with self.case.boot(**self.fixture.cfg, state_readers=["alice"]) as host:
            alice = self.fixture.login(host, 'alice')
            status, _, state, _ = _http_json(host.base_url + '/api/v1/state',
                                             headers=alice)
            self.assertEqual(status, 200)
            for key in ("rooms", "threads", "members", "approvals"):
                self.assertFalse(state[key]['available'], key)
            self.assertEqual(_http_json(host.base_url + '/api/v1/rooms',
                                        headers=alice)[0], 501)
            self.assertEqual(_http_json(host.base_url + '/api/v1/folders',
                                        method='POST', headers=alice,
                                        body=json.dumps({"name": "x"}).encode())[0], 405)

    def test_headless_rejects_session_only_options(self):
        kw = dict(workspace="east", hub_path=self.case.path, worker="w",
                  authenticate=lambda _: None,
                  notification_store=self.case.t.root / "notify2.db")
        for extra in (dict(rooms_path=self.store_path),
                      dict(state_members_path=self.members_path),
                      dict(state_approvals_path=self.approvals_path),
                      dict(allow_writes=True), dict(max_streams=2)):
            with self.assertRaisesRegex(ValueError, "session mode required"):
                inbox_daemon(**dict(kw, **extra))

    def test_max_streams_forwarded_and_validated(self):
        self.case.interrupt()
        with self.assertRaisesRegex(ValueError, "invalid stream limit"):
            self.case.boot(**self.fixture.cfg, state_readers=["alice"],
                            rooms_path=self.store_path, max_streams=0)
        with self.case.boot(**self.fixture.cfg, state_readers=["alice"],
                            rooms_path=self.store_path, max_streams=1) as host:
            self.assertEqual(host._events._max_streams, 1)
            alice = self.fixture.login(host, 'alice')
            status, _, state, _ = _http_json(host.base_url + '/api/v1/state',
                                             headers=alice)
            self.assertEqual(status, 200)
            self.assertTrue(state['rooms']['available'])
        with self.case.boot(**self.fixture.cfg, state_readers=["alice"],
                            rooms_path=self.store_path) as host:
            self.assertEqual(host._events._max_streams, 8)
