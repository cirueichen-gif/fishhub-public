from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from unittest import TestCase

from agent_loop77 import ApprovalGateStore77
from home_state94 import home_state, MAX_ITEMS
from test_daemon_host75 import Hub, Tasks, TempWorkspaceMixin
from test_usage_host82 import NOW_EPOCH
from threads65 import ThreadRoomStore
from waits58 import Waits

SECRET = "password=topSecretPassword99"
T0 = datetime.fromtimestamp(NOW_EPOCH, timezone.utc)


class HomeStateTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="state94_"))
        self.hub_path = TempWorkspaceMixin().init_team_workspace(
            self.root / "hub.db", "east")
        self.h = Hub(str(self.hub_path), {"w": lambda _: True})
        self.addCleanup(self.h.db.close)
        Tasks(self.h).add("first", "第一項")
        Tasks(self.h).add("second", "第二項", ["first"])
        self.assertTrue(self.h.claim("first", "w"))
        self.h.db.execute("UPDATE jobs SET progress=? WHERE id='first'", (SECRET,))
        Waits(self.h)
        self.h.db.execute("""INSERT INTO wait60(id,owner,conv,type,label,note,
            cond_if,follow_up,spec,created,expires,notified,ended)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            ("c1", "alice", "chat", "file_exists", "等待檔案", SECRET,
             "file_exists:" + SECRET, SECRET, "{}", 100.0, 200.0, 0, None))
        self.h.db.execute("""INSERT INTO wait60(id,owner,conv,type,label,note,
            cond_if,follow_up,spec,created,expires,notified,ended)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            ("c2", "alice", "chat", "check_back", "已結束", "done",
             None, None, "{}", 90.0, 190.0, 1, "fired"))
        self.waits = Waits(self.h)
        self.waits.create("w1", due=NOW_EPOCH + 60, note=SECRET)

        self.members_path = self.root / "members.db"
        with sqlite3.connect(self.members_path) as db:
            db.execute("""CREATE TABLE member09(id TEXT PRIMARY KEY, name TEXT NOT NULL,
                role TEXT NOT NULL, model TEXT NOT NULL, enabled INTEGER NOT NULL,
                rev INTEGER NOT NULL)""")
            db.execute("INSERT INTO member09 VALUES('u1','未晞',?, 'deepseek-v4-flash',1,3)",
                       ("角色 " + SECRET,))
            db.execute("INSERT INTO member09 VALUES('u2','未央','妹妹','gemini-4-neon',0,1)")

        self.approvals_path = self.root / "approvals.db"
        store = ApprovalGateStore77(self.approvals_path, clock=lambda: T0)
        self.a1 = store.create_tool_approval(
            "east", "u1", "turn-1", "file_write", {"path": "x"},
            title="要寫檔嗎？", detail="normal detail")
        self.a1id = self.a1["approvalId"]
        store.create_tool_approval("east", "u1", "turn-2", "file_write", {"path": "y"})
        self.a2 = store.create_tool_approval("west", "u1", "turn-3", "file_write", {"p": 1})
        with sqlite3.connect(self.approvals_path) as db:
            db.execute("UPDATE fish_approvals77 SET detail=?, options_json=? WHERE id=?",
                       (SECRET, json.dumps([{"label": SECRET, "value": "ok"}]), self.a1id))
            second = db.execute("""SELECT id FROM fish_approvals77 WHERE workspace='east'
                AND id<>? LIMIT 1""", (self.a1id,)).fetchone()[0]
            db.execute("UPDATE fish_approvals77 SET status='denied' WHERE id=?", (second,))

        self.rooms_path = self.root / "rooms.db"
        rooms = ThreadRoomStore(self.rooms_path)
        rooms.register_member("east", "u1", "未晞", "姊姊", True, now=T0)
        rooms.register_member("east", "u2", "未央", "妹妹", False, now=T0)
        room = rooms.manage_room(workspace="east", bot_id="u1", action="create",
                                 name="魚缸大廳", member_bot_ids=["u2", "u1"],
                                 bulletin="公告 " + SECRET, is_chief=True, now=T0)
        self.room_id = room["roomId"]
        rooms.post_to_room(workspace="east", bot_id="u1", room_id=self.room_id,
                           message="哈囉 " + SECRET, now=T0)
        rooms.post_to_room(workspace="east", bot_id="u2", room_id=self.room_id,
                           message="第二則", now=T0)
        thread = rooms.start_thread(workspace="east", bot_id="u1",
                                    title="主對話 " + SECRET,
                                    message="第一句 " + SECRET, now=T0)
        self.thread_id = thread["threadId"]
        rooms.post_to_thread(workspace="east", bot_id="u1",
                             thread_id=self.thread_id, message="第二句",
                             wake=True, now=T0)
        rooms.register_member("west", "u1", "西住戶", "", True, now=T0)
        rooms.manage_room(workspace="west", bot_id="u1", action="create",
                          name="西房", member_bot_ids=["u1"], is_chief=True, now=T0)
        rooms.start_thread(workspace="west", bot_id="u1", title="西對話",
                           message="西訊息", now=T0)
        self.args = dict(workspace="east", hub_path=self.hub_path,
                         members_path=self.members_path,
                         approvals_path=self.approvals_path,
                         rooms_path=self.rooms_path,
                         clock=lambda: NOW_EPOCH)

    def test_structured_snapshot_and_redaction(self):
        paths = [self.hub_path, self.members_path, self.approvals_path, self.rooms_path]
        before = {p: hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}
        snap = home_state(**self.args)
        after = {p: hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}
        self.assertEqual(before, after)
        self.assertEqual(snap["apiVersion"], 1)
        self.assertEqual(snap["workspace"], "east")
        self.assertEqual(snap["generatedAt"], T0.isoformat(timespec="microseconds"))
        self.assertEqual(snap["jobs"]["total"], 3)
        self.assertEqual(snap["jobs"]["counts"], {"busy": 1, "ready": 1, "held": 1})
        by_id = {j["id"]: j for j in snap["jobs"]["items"]}
        self.assertEqual(by_id["first"]["title"], "第一項")
        self.assertEqual(by_id["first"]["state"], "busy")
        self.assertEqual(by_id["second"]["waiting"], "first")
        self.assertIn("w1", by_id["wait-w1"]["title"])
        self.assertTrue(snap["waits"]["available"])
        self.assertEqual(snap["waits"]["pending58Count"], 1)
        self.assertEqual(snap["waits"]["pending60Count"], 1)
        self.assertEqual(snap["waits"]["items58"][0]["id"], "w1")
        self.assertEqual(snap["waits"]["items58"][0]["due"], NOW_EPOCH + 60)
        self.assertEqual(snap["waits"]["items60"][0]["id"], "c1")
        self.assertNotIn("spec", snap["waits"]["items60"][0])
        self.assertTrue(snap["approvals"]["available"])
        self.assertEqual(snap["approvals"]["pendingCount"], 1)
        self.assertFalse(snap["approvals"]["truncated"])
        self.assertEqual(len(snap["approvals"]["pending"]), 1)
        self.assertEqual([c["status"] for c in snap["approvals"]["pending"]], ["pending"])
        card = snap["approvals"]["pending"][0]
        self.assertEqual(card["id"], self.a1id)
        self.assertEqual(card["botId"], "u1")
        self.assertEqual(card["kind"], "tool_approval")
        self.assertEqual(card["status"], "pending")
        self.assertEqual(card["options"][0]["value"], "ok")
        self.assertTrue(snap["members"]["available"])
        self.assertEqual(snap["members"]["total"], 2)
        self.assertEqual([m["name"] for m in snap["members"]["items"]], ["未晞", "未央"])
        self.assertIs(snap["members"]["items"][0]["enabled"], True)
        self.assertIs(snap["members"]["items"][1]["enabled"], False)
        self.assertTrue(snap["rooms"]["available"])
        self.assertEqual(snap["rooms"]["total"], 1)
        self.assertFalse(snap["rooms"]["truncated"])
        room = snap["rooms"]["items"][0]
        self.assertEqual(room["roomId"], self.room_id)
        self.assertEqual(room["name"], "魚缸大廳")
        self.assertEqual(room["memberCount"], 2)
        self.assertEqual([m["botId"] for m in room["members"]], ["u2", "u1"])
        self.assertEqual([m["name"] for m in room["members"]], ["未央", "未晞"])
        self.assertEqual(room["messageCount"], 2)
        self.assertEqual([m["senderBotId"] for m in room["messages"]], ["u1", "u2"])
        self.assertEqual([m["senderName"] for m in room["messages"]], ["未晞", "未央"])
        self.assertTrue(snap["threads"]["available"])
        self.assertEqual(snap["threads"]["total"], 1)
        self.assertFalse(snap["threads"]["truncated"])
        thread = snap["threads"]["items"][0]
        self.assertEqual(thread["threadId"], self.thread_id)
        self.assertEqual(thread["botId"], "u1")
        self.assertEqual(thread["botName"], "未晞")
        self.assertEqual(thread["ownerKind"], "bot")
        self.assertEqual(thread["status"], "idle")
        self.assertEqual(thread["messageCount"], 2)
        self.assertEqual([m["senderBotId"] for m in thread["messages"]], ["u1", "u1"])
        self.assertEqual([m["wake"] for m in thread["messages"]], [False, True])
        self.assertEqual(thread["messages"][1]["message"], "第二句")
        self.assertTrue(thread["messages"][0]["message"].startswith("第一句"))
        self.assertNotIn("topSecretPassword99", thread["title"])
        blob = json.dumps(snap, ensure_ascii=False)
        self.assertNotIn("topSecretPassword99", blob)

    def test_optional_stores_unconfigured_missing_or_broken(self):
        snap = home_state(workspace="east", hub_path=self.hub_path,
                          clock=lambda: NOW_EPOCH)
        self.assertEqual(snap["members"], {"available": False,
                                           "error": "not configured", "items": []})
        self.assertEqual(snap["approvals"], {"available": False,
                                             "error": "not configured", "pending": []})
        self.assertEqual(snap["rooms"], {"available": False,
                                         "error": "not configured", "items": []})
        self.assertEqual(snap["threads"], {"available": False,
                                           "error": "not configured", "items": []})
        missing_m = self.root / "missing_members.db"
        missing_a = self.root / "missing_approvals.db"
        missing_r = self.root / "missing_rooms.db"
        snap = home_state(**dict(self.args, members_path=missing_m,
                                 approvals_path=missing_a, rooms_path=missing_r))
        self.assertEqual(snap["members"]["error"], "missing")
        self.assertEqual(snap["approvals"]["error"], "missing")
        self.assertEqual(snap["rooms"]["error"], "missing")
        self.assertEqual(snap["threads"]["error"], "missing")
        self.assertFalse(missing_m.exists())
        self.assertFalse(missing_a.exists())
        self.assertFalse(missing_r.exists())

        bad_m = self.root / "bad_members.db"
        bad_a = self.root / "bad_approvals.db"
        bad_r = self.root / "bad_rooms.db"
        for path in (bad_m, bad_a, bad_r):
            with sqlite3.connect(path) as db:
                db.execute("CREATE TABLE unrelated(x)")
        snap = home_state(**dict(self.args, members_path=bad_m,
                                 approvals_path=bad_a, rooms_path=bad_r))
        self.assertEqual(snap["members"]["error"], "schema incomplete")
        self.assertEqual(snap["approvals"]["error"], "schema incomplete")
        self.assertEqual(snap["rooms"]["error"], "schema incomplete")
        self.assertEqual(snap["threads"]["error"], "schema incomplete")

        junk = self.root / "junk.db"
        junk.write_bytes(b"not sqlite")
        snap = home_state(**dict(self.args, members_path=junk,
                                 approvals_path=junk, rooms_path=junk))
        self.assertEqual(snap["members"]["error"], "unreadable")
        self.assertEqual(snap["approvals"]["error"], "unreadable")
        self.assertEqual(snap["rooms"]["error"], "unreadable")
        self.assertEqual(snap["threads"]["error"], "unreadable")
        self.assertEqual(junk.read_bytes(), b"not sqlite")

    def test_minimal_hub_without_waits_or_labels(self):
        minimal = self.root / "minimal.db"
        with sqlite3.connect(minimal) as db:
            db.execute("""CREATE TABLE jobs(id TEXT PRIMARY KEY, owner TEXT,
                state TEXT, progress TEXT, version INTEGER)""")
            db.execute("CREATE TABLE audit(seq INTEGER PRIMARY KEY, job TEXT)")
            db.execute("INSERT INTO jobs VALUES('j1',NULL,'ready',NULL,0)")
        snap = home_state(workspace="east", hub_path=minimal,
                          clock=lambda: NOW_EPOCH)
        self.assertEqual(snap["jobs"]["items"][0]["title"], "")
        self.assertIsNone(snap["jobs"]["items"][0]["waiting"])
        self.assertEqual(snap["waits"]["available"], False)
        self.assertEqual(snap["waits"]["error"], "tables absent")

    def test_bad_hub_workspace_and_arguments(self):
        with self.assertRaises(ValueError):
            home_state(**dict(self.args, workspace="west"))
        missing = self.root / "missing_hub.db"
        with self.assertRaises(ValueError):
            home_state(**dict(self.args, hub_path=missing))
        self.assertFalse(missing.exists())
        bad = self.root / "bad_hub.db"
        with sqlite3.connect(bad) as db:
            db.execute("CREATE TABLE jobs(id TEXT)")
        with self.assertRaises(ValueError):
            home_state(**dict(self.args, hub_path=bad))
        junk = self.root / "junk_hub.db"
        junk.write_bytes(b"junk")
        with self.assertRaises(ValueError):
            home_state(**dict(self.args, hub_path=junk))
        for bad_clock in (lambda: "bad", lambda: datetime(2027, 1, 1)):
            with self.assertRaises(ValueError):
                home_state(**dict(self.args, clock=bad_clock))
        with self.assertRaises(ValueError):
            home_state(**dict(self.args, workspace=" "))
