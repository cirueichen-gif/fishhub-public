"""Step 161: the verified workspace owner can manage rooms and threads.

The owner signs in with the real owner passphrase endpoint, then uses the
ordinary room/thread HTTP routes. Member bots keep the Step 107/108/119 rules.
"""
from contextlib import closing
import http.client
import json
from pathlib import Path
from tempfile import mkdtemp
from unittest import TestCase

from daemon_host75 import NotificationStore75
from eventapi93 import EventApi93
from eventstream92 import EventLog92
from host_auth72 import HostLogins
from ownerread131 import owner_create_thread
from roommanage108 import manage_room
from roomwrite107 import create_room
from session_auth100 import EventSessionAuth, HomeSessions111
from session_daemon112 import SessionDaemon112
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from workflow_host71 import WorkflowHost

WS = "home161"
OTHER = "other161"
OWNER = "xmao"
GUEST = "guest161"
CHIEF = "chief161"
LOCAL = "local161"
THIRD = "third161"
PASSPHRASE = "owner-step161-passphrase"


def _call(port, method, path, token=None, body=None):
    headers = {}
    if token is not None:
        headers["Authorization"] = "Bearer " + token
    raw = None
    if body is not None:
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
        headers["Content-Length"] = str(len(raw))
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=10)) as c:
        c.request(method, path, body=raw, headers=headers)
        with c.getresponse() as r:
            return r.status, json.loads(r.read().decode("utf-8"))


class _Base(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="step161_"))
        self.team_db = self.root / (WS + ".db")
        team = TeamGovStore(self.team_db)
        team.register_bot(bot_id=CHIEF, name="主管")
        team.register_bot(bot_id=LOCAL, name="本地")
        team.register_bot(bot_id=THIRD, name="第三人")
        WorkflowHost({WS: self.team_db}, lambda ctx: ctx)
        self.logins = HostLogins({WS: self.team_db})
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        self.logins.register_person(WS, GUEST, "客人")
        self.rooms = self.root / "rooms.db"
        self.store = ThreadRoomStore(self.rooms)
        self.store.register_member(WS, CHIEF, "主管", "", True)
        self.store.register_member(WS, LOCAL, "本地", "", False)
        self.store.register_member(WS, THIRD, "第三人", "", False)
        self.store.register_member(OTHER, "other-chief", "別家", "", True)
        self.room = self.store.manage_room(
            workspace=WS, bot_id=CHIEF, action="create", name="魚缸",
            member_bot_ids=[CHIEF, LOCAL], is_chief=True)["roomId"]
        self.store.create_folder(workspace=WS, bot_id=LOCAL, name="工作", emoji="x")
        self.thread = self.store.start_thread(
            workspace=WS, bot_id=LOCAL, title="本地對話", message="開場")["threadId"]
        self.person_thread = self.store.start_thread(
            workspace=WS, bot_id=LOCAL, title="主人開的", message="主人訊息",
            owner_kind="person", opened_by=OWNER, opener_kind="person")["threadId"]
        self.other_room = self.store.manage_room(
            workspace=OTHER, bot_id="other-chief", action="create", name="別家房",
            member_bot_ids=["other-chief"], is_chief=True)["roomId"]
        self.other_thread = self.store.start_thread(
            workspace=OTHER, bot_id="other-chief", title="別家對話",
            message="別家訊息")["threadId"]
        self.log = EventLog92(self.root / "events.db")
        self.sessions = HomeSessions111(self.logins, workspace=WS)
        self.sessions.set_owner_passphrase(OWNER, PASSPHRASE)
        self.owner = self.sessions.owner_login(OWNER, PASSPHRASE)
        self.assertEqual(
            self.sessions.principal(self.owner),
            (WS, __import__("identity125").Principal125("person", OWNER, True)))
        self.guest = self.logins.issue_person(WS, GUEST)
        self.chief = self.logins.issue(WS, CHIEF)
        self.local = self.logins.issue(WS, LOCAL)


class OwnerManageHttpTests(_Base):
    def setUp(self):
        super().setUp()
        self.host = SessionDaemon112(
            workspace=WS, logins=self.logins, log=self.log,
            notification_store=NotificationStore75(self.root / "notes.db"),
            rooms_path=self.rooms, allow_writes=True, poll_interval=0.05)
        self.host.start()
        self.addCleanup(self.host.stop)

    def call(self, method, path, token=None, body=None):
        return _call(self.host.port, method, path, token, body)

    def test_owner_login_token_creates_room(self):
        status, out = self.call(
            "POST", "/api/v1/rooms", self.owner,
            {"name": "主人的群組", "memberBotIds": [CHIEF, LOCAL],
             "bulletin": "主人公告"})
        self.assertEqual(status, 200, out)
        self.assertTrue(out["roomId"].startswith("room_"))
        self.assertTrue(out["currentThreadId"].startswith("rthr_"))
        self.assertEqual(out["memberBotIds"], [CHIEF, LOCAL])
        self.assertEqual(out["createdBy"], OWNER)
        page = self.call("GET", "/api/v1/rooms", self.owner)
        self.assertEqual(page[0], 200)
        self.assertIn(out["roomId"], [r["roomId"] for r in page[1]["rooms"]])

    def test_owner_login_token_manages_all_seven_room_actions(self):
        path = f"/api/v1/rooms/{self.room}/manage"
        status, out = self.call("POST", path, self.owner,
                                {"action": "add_members",
                                 "memberBotIds": [THIRD]})
        self.assertEqual((status, out["memberBotIds"]), (200, [CHIEF, LOCAL, THIRD]))
        status, out = self.call("POST", path, self.owner,
                                {"action": "remove_members",
                                 "memberBotIds": [THIRD]})
        self.assertEqual((status, out["memberBotIds"]), (200, [CHIEF, LOCAL]))
        status, out = self.call("POST", path, self.owner,
                                {"action": "set_members",
                                 "memberBotIds": [LOCAL, THIRD]})
        self.assertEqual((status, out["memberBotIds"]), (200, [LOCAL, THIRD]))
        status, out = self.call("POST", path, self.owner,
                                {"action": "rename", "name": "主人改的"})
        self.assertEqual((status, out["name"]), (200, "主人改的"))
        status, out = self.call("POST", path, self.owner,
                                {"action": "set_bulletin", "bulletin": "新公告"})
        self.assertEqual((status, out["bulletin"]), (200, "新公告"))
        before = out["currentThreadId"]
        status, out = self.call("POST", path, self.owner, {"action": "new_thread"})
        self.assertEqual(status, 200, out)
        self.assertNotEqual(out["currentThreadId"], before)
        self.assertEqual(out["previousThreadId"], before)
        status, out = self.call("POST", path, self.owner, {"action": "archive"})
        self.assertEqual((status, out["archived"]), (200, True))
        status, out = self.call("POST", path, self.owner,
                                {"action": "rename", "name": "不可"})
        self.assertEqual((status, out["error"]), (409, "room archived"))

    def test_owner_room_manage_other_workspace_rejected(self):
        status, out = self.call(
            "POST", f"/api/v1/rooms/{self.other_room}/manage", self.owner,
            {"action": "rename", "name": "不可"})
        self.assertIn(status, (403, 404))
        rooms = self.store.list_rooms(workspace=OTHER, bot_id="other-chief",
                                      is_chief=True)
        room = [r for r in rooms if r["roomId"] == self.other_room][0]
        self.assertEqual(room["name"], "別家房")

    def test_owner_login_token_manages_four_thread_actions(self):
        path = f"/api/v1/threads/{self.thread}/manage"
        status, out = self.call("POST", path, self.owner,
                                {"action": "rename", "title": "主人改名"})
        self.assertEqual((status, out["title"]), (200, "主人改名"))
        status, out = self.call("POST", path, self.owner,
                                {"action": "move_folder", "folder": "工作"})
        self.assertEqual((status, out["folder"]), (200, "工作"))
        status, out = self.call("POST", path, self.owner, {"action": "set_main"})
        self.assertEqual(status, 200, out)
        self.assertIs(out["isMain"], True)
        self.assertEqual(out["mainThreadId"], self.thread)
        status, out = self.call("POST", path, self.owner, {"action": "close"})
        self.assertEqual((status, out["status"]), (200, "closed"))
        # The owner may also close a person-owned thread in their workspace.
        status, out = self.call(
            "POST", f"/api/v1/threads/{self.person_thread}/manage", self.owner,
            {"action": "close"})
        self.assertEqual((status, out["status"]), (200, "closed"))

    def test_owner_thread_manage_other_workspace_rejected(self):
        status, out = self.call(
            "POST", f"/api/v1/threads/{self.other_thread}/manage", self.owner,
            {"action": "close"})
        self.assertIn(status, (403, 404))
        page = self.store.list_threads(workspace=OTHER, bot_id="other-chief")
        row = [t for t in page["threads"] if t["threadId"] == self.other_thread][0]
        self.assertEqual((row["status"], row["messageCount"]), ("idle", 1))

    def test_owner_manage_routes_remain_closed_to_guests(self):
        for method, path, body in (
                ("POST", "/api/v1/rooms", {"name": "不可"}),
                ("POST", f"/api/v1/rooms/{self.room}/manage",
                 {"action": "rename", "name": "不可"}),
                ("POST", f"/api/v1/threads/{self.thread}/manage",
                 {"action": "rename", "title": "不可"})):
            with self.subTest(path=path):
                status, out = self.call(method, path, self.guest, body)
                self.assertEqual((status, out["error"]), (403, "forbidden"))

    def test_member_bot_room_permissions_unchanged(self):
        status, out = self.call("POST", "/api/v1/rooms", self.local,
                                {"name": "成員不可", "memberBotIds": [LOCAL]})
        self.assertEqual((status, out["error"]), (403, "forbidden"))
        status, out = self.call(
            "POST", f"/api/v1/rooms/{self.room}/manage", self.local,
            {"action": "rename", "name": "不可"})
        self.assertEqual((status, out["error"]), (403, "forbidden"))
        status, out = self.call(
            "POST", "/api/v1/rooms", self.chief,
            {"name": "主管的群組", "memberBotIds": [CHIEF, LOCAL]})
        self.assertEqual(status, 200, out)
        self.assertEqual(out["createdBy"], CHIEF)
        status, out = self.call(
            "POST", f"/api/v1/rooms/{self.room}/manage", self.chief,
            {"action": "rename", "name": "主管改名"})
        self.assertEqual((status, out["name"]), (200, "主管改名"))

    def test_owner_manages_default_on_for_session_daemon(self):
        # The production session daemon wires owner_manages=True by default.
        status, out = self.call("POST", "/api/v1/rooms", self.owner,
                                {"name": "預設啟用"})
        self.assertEqual(status, 200, out)
        self.assertEqual(out["createdBy"], OWNER)


class OwnerManageCompatibilityTests(_Base):
    def test_bare_event_api_keeps_owner_manage_off_unless_enabled(self):
        server = EventApi93(
            log=self.log, workspace=WS,
            authenticate=EventSessionAuth(self.logins, workspace=WS),
            rooms_path=self.rooms, allow_writes=True, poll_interval=0.05,
            heartbeat_interval=None)
        server.start()
        self.addCleanup(server.close)
        status, out = _call(server.port, "POST", "/api/v1/rooms", self.owner,
                            {"name": "不可"})
        self.assertEqual((status, out["error"]), (403, "forbidden"))
        status, out = _call(
            server.port, "POST", f"/api/v1/threads/{self.thread}/manage",
            self.owner, {"action": "close"})
        self.assertEqual((status, out["error"]), (403, "forbidden"))
        with self.assertRaises(ValueError):
            EventApi93(log=self.log, workspace=WS, token="t" * 32,
                       owner_manages="yes")

    def test_store_wrappers_require_boolean_owner_flag_and_accept_owner(self):
        with self.assertRaises(ValueError):
            create_room(path=self.rooms, workspace=WS, bot_id=OWNER,
                        name="不可", is_owner="yes")
        with self.assertRaises(ValueError):
            manage_room(path=self.rooms, workspace=WS, bot_id=OWNER,
                        room_id=self.room, action="rename", name="不可",
                        is_owner=1)
        with self.assertRaises(ValueError):
            from threadmanage119 import manage_thread
            manage_thread(path=self.rooms, workspace=WS, bot_id=OWNER,
                          thread_id=self.thread, action="close", is_owner=None)
        out = create_room(path=self.rooms, workspace=WS, bot_id=OWNER,
                          name="主人直接建立", member_bot_ids=[LOCAL],
                          is_owner=True)
        self.assertEqual((out["createdBy"], out["memberBotIds"]), (OWNER, [LOCAL]))

    def test_owner_direct_thread_store_tools_work_for_owner_created_thread(self):
        tid = owner_create_thread(
            path=self.rooms, workspace=WS, person_id=OWNER, bot_id=LOCAL,
            title="主人開新串", message="在嗎")["threadId"]
        store = ThreadRoomStore(self.rooms)
        store.rename_thread(workspace=WS, bot_id=OWNER, thread_id=tid,
                            title="改好", is_owner=True)
        store.move_thread_folder(workspace=WS, bot_id=OWNER, thread_id=tid,
                                 folder="工作", is_owner=True)
        out = store.set_main_thread(workspace=WS, bot_id=OWNER, thread_id=tid,
                                    is_owner=True)
        self.assertEqual((out["botId"], out["thread"]["isMain"]), (LOCAL, True))
        closed = store.close_thread(workspace=WS, bot_id=OWNER, thread_id=tid,
                                    is_owner=True)
        self.assertEqual(closed["status"], "closed")


if __name__ == "__main__":
    import unittest
    unittest.main()
