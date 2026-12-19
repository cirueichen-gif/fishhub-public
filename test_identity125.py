"""Step 125: who spoke is recorded and enforced (bot vs person)."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import http.client
import json
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from threading import Barrier, Event
from unittest import TestCase
from unittest.mock import patch

from eventapi93 import EventApi93
from eventstream92 import EventLog92
from home_state94 import _rooms_state, _threads_state
from host_auth72 import HostLogins
from identity125 import Principal125, sender_fields, speaker_history
from messagepage97 import room_messages_page, thread_messages_page
from messagewrite102 import post_room_message, post_thread_message
from session_auth100 import EventSessionAuth, HomeSessions111
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from workflow_host71 import WorkflowHost

WS = "home"
CLOUD = "miki-cloud"
LOCAL = "miki-local"
OWNER = "cmeow"


class StoreIdentityTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="identity125_store_"))
        self.path = self.root / "rooms.db"
        self.store = ThreadRoomStore(self.path)
        self.store.register_member(WS, CLOUD, "雲端未晞", "", True)
        self.store.register_member(WS, LOCAL, "本地未晞", "", False)
        self.thread = self.store.start_thread(
            workspace=WS, bot_id=LOCAL, title="兩位未晞", message="開場",
            opened_by=CLOUD)["threadId"]

    def test_owner_person_can_write_into_bot_thread(self):
        # Before Step 125 this was PermissionError("thread access denied").
        out = post_thread_message(path=self.path, workspace=WS, bot_id=OWNER,
                                  thread_id=self.thread, message="我來接話",
                                  sender_kind="person", sender_is_owner=True)
        self.assertEqual((out["senderKind"], out["senderId"]), ("person", OWNER))
        self.assertIsNone(out["senderBotId"])
        bot = post_thread_message(path=self.path, workspace=WS, bot_id=LOCAL,
                                  thread_id=self.thread, message="好")
        self.assertEqual((bot["senderKind"], bot["senderId"], bot["senderBotId"]),
                         ("bot", LOCAL, LOCAL))

    def test_people_without_owner_vouch_stay_out(self):
        with self.assertRaises(PermissionError):
            post_thread_message(path=self.path, workspace=WS, bot_id="guest",
                                thread_id=self.thread, message="路人",
                                sender_kind="person")
        own = self.store.start_thread(workspace=WS, bot_id=LOCAL, title="客人的",
                                      message="開場", owner_kind="person",
                                      opened_by="guest")["threadId"]
        out = post_thread_message(path=self.path, workspace=WS, bot_id="guest",
                                  thread_id=own, message="我的串", sender_kind="person")
        self.assertEqual(out["senderKind"], "person")
        room = self.store.manage_room(workspace=WS, bot_id=CLOUD, action="create",
                                      name="魚缸", member_bot_ids=[CLOUD, LOCAL],
                                      is_chief=True)["roomId"]
        with self.assertRaises(PermissionError):
            post_room_message(path=self.path, workspace=WS, bot_id="guest",
                              room_id=room, message="x", sender_kind="person")

    def test_bot_cannot_claim_owner_or_unknown_kind(self):
        for kind, owner in (("bot", True), ("human", False), (None, False), ("person", "yes")):
            with self.subTest(kind=kind, owner=owner):
                with self.assertRaises(ValueError):
                    self.store.post_to_thread(workspace=WS, bot_id=LOCAL,
                                              thread_id=self.thread, message="x",
                                              sender_kind=kind, sender_is_owner=owner)
        self.assertEqual(len(self.store.get_thread_messages(
            workspace=WS, bot_id=LOCAL, thread_id=self.thread)), 1)

    def test_delivery_id_never_hands_one_speakers_message_to_another(self):
        first = self.store.post_to_thread(workspace=WS, bot_id=LOCAL, thread_id=self.thread,
                                          message="同一句", delivery_id="d1")
        # Same id string, other kind: must not be returned as the person's message.
        self.store.register_member(WS, OWNER, "撞名 bot", "", False)
        with self.assertRaisesRegex(ValueError, "delivery_id conflict"):
            self.store.post_to_thread(workspace=WS, bot_id=LOCAL, thread_id=self.thread,
                                      message="同一句", delivery_id="d1",
                                      sender_kind="person", sender_is_owner=True)
        again = self.store.post_to_thread(workspace=WS, bot_id=LOCAL, thread_id=self.thread,
                                          message="同一句", delivery_id="d1")
        self.assertTrue(again["deduped"])
        self.assertEqual(again["messageId"], first["messageId"])
        mine = self.store.post_to_thread(workspace=WS, bot_id=OWNER, thread_id=self.thread,
                                         message="同一句", delivery_id="d2",
                                         sender_kind="person", sender_is_owner=True)
        dup = self.store.post_to_thread(workspace=WS, bot_id=OWNER, thread_id=self.thread,
                                        message="同一句", delivery_id="d2",
                                        sender_kind="person", sender_is_owner=True)
        self.assertEqual(dup["messageId"], mine["messageId"])
        self.assertEqual(dup["senderKind"], "person")

    def test_person_never_borrows_a_bot_name(self):
        # A bot member whose id equals the person's id must not name the person.
        self.store.register_member(WS, OWNER, "冒名 bot", "", False)
        post_thread_message(path=self.path, workspace=WS, bot_id=OWNER,
                            thread_id=self.thread, message="我是本人",
                            sender_kind="person", sender_is_owner=True)
        page = thread_messages_page(path=self.path, workspace=WS, thread_id=self.thread)
        person = page["messages"][-1]
        self.assertEqual((person["senderKind"], person["senderId"]), ("person", OWNER))
        self.assertIsNone(person["senderBotId"])
        self.assertIsNone(person["senderName"])
        self.assertEqual(page["messages"][0]["senderName"], "本地未晞")
        threads = _threads_state(self.path, WS)["items"][0]["messages"]
        self.assertEqual([(m["senderKind"], m["senderId"]) for m in threads],
                         [("bot", LOCAL), ("person", OWNER)])
        self.assertIsNone(threads[-1]["senderName"])

    def test_room_owner_post_and_mentions(self):
        room = self.store.manage_room(workspace=WS, bot_id=CLOUD, action="create",
                                      name="魚缸", member_bot_ids=[CLOUD, LOCAL],
                                      is_chief=True)["roomId"]
        out = post_room_message(path=self.path, workspace=WS, bot_id=OWNER, room_id=room,
                                message="@本地未晞 看這邊", mention_ids=[LOCAL],
                                sender_kind="person", sender_is_owner=True)
        self.assertEqual((out["senderKind"], out["senderId"], out["senderBotId"]),
                         ("person", OWNER, None))
        with self.assertRaises(PermissionError):
            post_room_message(path=self.path, workspace=WS, bot_id=OWNER, room_id=room,
                              message="x", mention_ids=["outsider"],
                              sender_kind="person", sender_is_owner=True)
        page = room_messages_page(path=self.path, workspace=WS, room_id=room)
        self.assertEqual(page["messages"][0]["senderKind"], "person")
        state = _rooms_state(self.path, WS)["items"][0]["messages"][0]
        self.assertEqual((state["senderKind"], state["senderId"], state["senderBotId"]),
                         ("person", OWNER, None))


class MigrationTests(TestCase):
    def _old_db(self):
        root = Path(mkdtemp(prefix="identity125_old_"))
        path = root / "rooms.db"
        with closing(sqlite3.connect(path)) as db:
            db.execute("""CREATE TABLE fish_threads65(workspace TEXT NOT NULL,
                thread_id TEXT NOT NULL, bot_id TEXT NOT NULL, opened_by TEXT NOT NULL,
                owner_kind TEXT NOT NULL, title TEXT NOT NULL, status TEXT NOT NULL,
                archived INTEGER NOT NULL DEFAULT 0, is_main INTEGER NOT NULL DEFAULT 0,
                folder TEXT, helper INTEGER NOT NULL DEFAULT 0,
                report_back INTEGER NOT NULL DEFAULT 0, parent_thread TEXT,
                model_selection_json TEXT, created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL, seq INTEGER NOT NULL,
                PRIMARY KEY(workspace, thread_id))""")
            db.execute("""CREATE TABLE fish_thread_messages65(workspace TEXT NOT NULL,
                thread_id TEXT NOT NULL, message_id TEXT NOT NULL,
                sender_bot_id TEXT NOT NULL, message TEXT NOT NULL, delivery_id TEXT,
                wake INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,
                seq INTEGER NOT NULL, PRIMARY KEY(workspace, thread_id, message_id))""")
            db.execute("""INSERT INTO fish_threads65 VALUES(?,?,?,?,?,?,?,0,0,NULL,0,0,NULL,
                NULL,'2026-12-16T00:00:00Z','2026-12-16T00:00:00Z',1)""",
                       (WS, "thr_old", LOCAL, CLOUD, "bot", "舊串", "idle"))
            db.execute("""INSERT INTO fish_thread_messages65 VALUES(?,?,?,?,?,NULL,0,
                '2026-12-16T00:00:00Z',1)""", (WS, "thr_old", "msg_old", CLOUD, "舊話"))
            db.execute("CREATE TABLE fish_seq65(name TEXT PRIMARY KEY, val INTEGER NOT NULL)")
            db.execute("INSERT INTO fish_seq65 VALUES('thread', 1), ('thread_msg', 1)")
            db.commit()
        return path

    def test_old_rows_read_as_bot_before_and_after_migration(self):
        path = self._old_db()
        before = hashlib.sha256(path.read_bytes()).hexdigest()
        page = thread_messages_page(path=path, workspace=WS, thread_id="thr_old")
        self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), before)
        self.assertEqual((page["messages"][0]["senderKind"], page["messages"][0]["senderId"],
                          page["messages"][0]["senderBotId"]), ("bot", CLOUD, CLOUD))
        store = ThreadRoomStore(path)
        with closing(sqlite3.connect(path)) as db:
            cols = {r[1] for r in db.execute("PRAGMA table_info(fish_thread_messages65)")}
        self.assertTrue({"sender_kind", "sender_id"}.issubset(cols))
        old = store.get_thread_messages(workspace=WS, bot_id=LOCAL, thread_id="thr_old")
        self.assertEqual((old[0]["senderKind"], old[0]["senderId"]), ("bot", CLOUD))
        store.post_to_thread(workspace=WS, bot_id=OWNER, thread_id="thr_old",
                             message="新話", sender_kind="person", sender_is_owner=True)
        page = thread_messages_page(path=path, workspace=WS, thread_id="thr_old")
        self.assertEqual([(m["senderKind"], m["senderId"]) for m in page["messages"]],
                         [("bot", CLOUD), ("person", OWNER)])
        ThreadRoomStore(path)  # second open is a no-op


class LoginIdentityTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="identity125_login_"))
        self.team = self.root / (WS + ".db")
        team = TeamGovStore(self.team)
        team.register_bot(bot_id=CLOUD, name="雲端未晞")
        team.register_bot(bot_id=LOCAL, name="本地未晞")
        team.register_engine(instance_id="local", name="Local", models=["m"])
        WorkflowHost({WS: self.team}, lambda ctx: ctx)
        self.now = [1000]
        self.logins = HostLogins({WS: self.team}, clock=lambda: self.now[0])

    def test_person_registry_rules(self):
        with self.assertRaisesRegex(ValueError, "person id used by a bot"):
            self.logins.register_person(WS, CLOUD, "假吸貓", is_owner=True)
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        with self.assertRaisesRegex(ValueError, "person exists"):
            self.logins.register_person(WS, OWNER, "吸貓")
        with self.assertRaisesRegex(ValueError, "owner exists"):
            self.logins.register_person(WS, "guest", "客人", is_owner=True)
        with self.assertRaises(ValueError):
            self.logins.issue_person(WS, "nobody")
        with self.assertRaises(ValueError):
            self.logins.issue_person(WS, CLOUD)  # a bot is not a person
        with self.assertRaises(ValueError):
            self.logins.issue(WS, OWNER)  # a person is not a bot

    def test_person_token_never_passes_as_bot(self):
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        person = self.logins.issue_person(WS, OWNER)
        bot = self.logins.issue(WS, LOCAL)
        self.assertEqual(self.logins.authenticate_principal(person),
                         (WS, Principal125("person", OWNER, True)))
        self.assertEqual(self.logins.authenticate_principal(bot),
                         (WS, Principal125("bot", LOCAL)))
        self.assertEqual(self.logins.authenticate(bot), (WS, LOCAL))
        with self.assertRaises(PermissionError):
            self.logins.authenticate(person)
        auth = EventSessionAuth(self.logins, workspace=WS)
        self.assertIsNone(auth(person))
        self.assertEqual(auth.principal(person)[1].kind, "person")
        self.assertEqual(self.logins.revoke_bot(WS, OWNER), 0)
        self.assertEqual(self.logins.remove_person(WS, OWNER), 1)
        self.assertIsNone(auth.principal(person))
        self.assertEqual(auth(bot), (WS, LOCAL))

    def test_sessions_from_before_step125_stay_bot_sessions(self):
        token = "ab" * 32
        with closing(sqlite3.connect(self.team)) as db:
            db.execute("""CREATE TABLE login72_sessions (digest TEXT PRIMARY KEY,
                bot TEXT NOT NULL, issued_at INTEGER NOT NULL, expires_at INTEGER NOT NULL,
                revoked INTEGER NOT NULL DEFAULT 0 CHECK(revoked IN (0, 1)))""")
            db.execute("INSERT INTO login72_sessions VALUES (?,?,?,?,0)",
                       (hashlib.sha256(token.encode()).hexdigest(), LOCAL, 900, 5000))
            db.commit()
        self.assertEqual(self.logins.authenticate(token), (WS, LOCAL))
        fresh = self.logins.issue(WS, CLOUD)  # migrates the table in place
        self.assertEqual(self.logins.authenticate(token), (WS, LOCAL))
        self.assertEqual(self.logins.authenticate(fresh), (WS, CLOUD))

    def test_overlapping_login_codes_keep_each_identity_and_expire(self):
        self.logins.register_person(WS, OWNER, "Owner", is_owner=True)
        sessions = HomeSessions111(self.logins, workspace=WS)
        with patch("time.monotonic", return_value=10):
            person = sessions.prepare_person(OWNER)
            bot = sessions.prepare(LOCAL)
            self.assertEqual(sessions(sessions.exchange(bot)), (WS, LOCAL))
            identity = sessions.principal(sessions.exchange(person))
            self.assertEqual(identity, (WS, Principal125("person", OWNER, True)))
            self.assertIsNone(sessions.exchange(person))
            for _ in range(128):
                sessions.prepare(LOCAL)
            with self.assertRaises(RuntimeError):
                sessions.prepare_person(OWNER)
        with patch("time.monotonic", return_value=70):
            fresh = sessions.prepare_person(OWNER)
            self.assertIsNotNone(sessions.exchange(fresh))

    def test_removed_enrollment_invalidates_pending_codes_on_existing_schema(self):
        with closing(sqlite3.connect(self.team)) as db:
            db.execute("""CREATE TABLE fish_people125 (
                id TEXT PRIMARY KEY, name TEXT NOT NULL, is_owner INTEGER NOT NULL,
                deleted INTEGER NOT NULL, created_at INTEGER NOT NULL)""")
            db.execute("INSERT INTO fish_people125 VALUES (?, 'Guest', 0, 0, 1000)", (OWNER,))
            db.commit()
        sessions = HomeSessions111(self.logins, workspace=WS)
        old = sessions.prepare_person(OWNER)
        unused = sessions.prepare_person(OWNER)
        remover = HostLogins({WS: self.team}, clock=lambda: self.now[0])
        remover.remove_person(WS, OWNER)
        self.assertIsNone(sessions.exchange(old))
        absent = sessions.prepare_person(OWNER)
        remover.register_person(WS, OWNER, "Owner", is_owner=True)
        self.assertIsNone(sessions.exchange(unused))
        self.assertIsNone(sessions.exchange(absent))
        self.assertEqual(sessions.principal(sessions.exchange(sessions.prepare_person(OWNER))),
                         (WS, Principal125("person", OWNER, True)))

    def test_enrollment_is_checked_when_issuing_the_session(self):
        self.logins.register_person(WS, OWNER, "Guest")
        sessions = HomeSessions111(self.logins, workspace=WS)
        code = sessions.prepare_person(OWNER)
        issuing, resume = Event(), Event()
        issue = self.logins.issue_person_for_generation

        def delayed_issue(*args):
            issuing.set()
            if not resume.wait(timeout=5):
                raise TimeoutError("issuance was not resumed")
            return issue(*args)

        with patch.object(self.logins, "issue_person_for_generation", side_effect=delayed_issue):
            with ThreadPoolExecutor(max_workers=1) as pool:
                pending = pool.submit(sessions.exchange, code)
                try:
                    self.assertTrue(issuing.wait(timeout=5))
                    self.assertIsNone(sessions.exchange(code))
                    self.logins.remove_person(WS, OWNER)
                    self.logins.register_person(WS, OWNER, "Owner", is_owner=True)
                finally:
                    resume.set()
                self.assertIsNone(pending.result(timeout=5))

    def test_parallel_exchange_issues_one_live_session(self):
        self.logins.register_person(WS, OWNER, "Owner", is_owner=True)
        sessions = HomeSessions111(self.logins, workspace=WS)
        code = sessions.prepare_person(OWNER)
        start = Barrier(2)

        def exchange():
            start.wait(timeout=5)
            return sessions.exchange(code)

        with ThreadPoolExecutor(max_workers=2) as pool:
            attempts = [pool.submit(exchange) for _ in range(2)]
            issued = [t for attempt in attempts if (t := attempt.result(timeout=10)) is not None]
        self.assertEqual(len(issued), 1)
        self.assertEqual(sessions.principal(issued[0]), (WS, Principal125("person", OWNER, True)))
        self.logins.remove_person(WS, OWNER)
        self.assertIsNone(sessions.principal(issued[0]))

    def test_person_id_cannot_be_reused_by_a_bot(self):
        self.logins.register_person(WS, OWNER, "Owner")
        team = TeamGovStore(self.team)
        with self.assertRaisesRegex(ValueError, "bot id used by a person"):
            team.register_bot(bot_id=OWNER, name="Separate bot label")
        with self.assertRaisesRegex(ValueError, "person id used by a bot"):
            self.logins.register_person(WS, CLOUD, "Separate person label")

    def test_parallel_registration_keeps_id_exclusive(self):
        team = TeamGovStore(self.team)
        self.logins.register_person(WS, "existing-person", "Existing person")
        start = Barrier(2)

        def register(kind, operation):
            start.wait(timeout=5)
            try:
                operation()
            except ValueError as exc:
                self.assertRegex(str(exc), "id used by a (bot|person)")
                return None
            return kind

        with ThreadPoolExecutor(max_workers=2) as pool:
            person = pool.submit(register, "person",
                                 lambda: self.logins.register_person(WS, OWNER, "Guest"))
            bot = pool.submit(register, "bot",
                              lambda: team.register_bot(bot_id=OWNER, name="Bot"))
            winners = {person.result(timeout=10), bot.result(timeout=10)} - {None}
        self.assertEqual(len(winners), 1)
        with closing(sqlite3.connect(self.team)) as db:
            self.assertEqual(bool(db.execute(
                "SELECT 1 FROM fish_bots67 WHERE id=? AND deleted=0", (OWNER,)
            ).fetchone()), winners == {"bot"})
            self.assertEqual(bool(db.execute(
                "SELECT 1 FROM fish_people125 WHERE id=? AND deleted=0", (OWNER,)
            ).fetchone()), winners == {"person"})

    def test_home_login_code_for_a_person(self):
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        sessions = HomeSessions111(self.logins, workspace=WS)
        token = sessions.exchange(sessions.prepare_person(OWNER))
        self.assertEqual(sessions.principal(token), (WS, Principal125("person", OWNER, True)))
        self.assertIsNone(sessions(token))
        bot_token = sessions.exchange(sessions.prepare(LOCAL))
        self.assertEqual(sessions(bot_token), (WS, LOCAL))
        self.assertTrue(sessions.logout(token))
        self.assertIsNone(sessions.principal(token))


class AcceptanceTests(TestCase):
    """Two 未晞 talk, then 吸貓 joins: three speakers, never mixed."""

    def setUp(self):
        self.root = Path(mkdtemp(prefix="identity125_accept_"))
        self.team = self.root / (WS + ".db")
        team = TeamGovStore(self.team)
        team.register_bot(bot_id=CLOUD, name="雲端未晞")
        team.register_bot(bot_id=LOCAL, name="本地未晞")
        team.register_engine(instance_id="local", name="Local", models=["m"])
        WorkflowHost({WS: self.team}, lambda ctx: ctx)
        self.logins = HostLogins({WS: self.team})
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        self.rooms = self.root / "rooms.db"
        store = ThreadRoomStore(self.rooms)
        store.register_member(WS, CLOUD, "雲端未晞", "", True)
        store.register_member(WS, LOCAL, "本地未晞", "", False)
        self.room = store.manage_room(workspace=WS, bot_id=CLOUD, action="create",
                                      name="魚缸", member_bot_ids=[CLOUD, LOCAL],
                                      is_chief=True)["roomId"]
        self.thread = store.start_thread(workspace=WS, bot_id=LOCAL, title="兩位未晞",
                                         message="開場", opened_by=CLOUD)["threadId"]
        self.server = EventApi93(
            log=EventLog92(self.root / "events.db"), workspace=WS,
            authenticate=EventSessionAuth(self.logins, workspace=WS),
            state_provider=lambda: {"ok": True}, rooms_path=self.rooms,
            allow_writes=True, poll_interval=0.05, heartbeat_interval=None)
        self.server.start()
        self.addCleanup(self.server.close)
        self.cloud = self.logins.issue(WS, CLOUD)
        self.local = self.logins.issue(WS, LOCAL)
        self.owner = self.logins.issue_person(WS, OWNER)

    def _call(self, method, path, token, body=None):
        headers = {"Authorization": "Bearer " + token}
        raw = None
        if body is not None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(raw))
        with closing(http.client.HTTPConnection("127.0.0.1", self.server.port, timeout=5)) as c:
            c.request(method, path, body=raw, headers=headers)
            with c.getresponse() as r:
                return r.status, json.loads(r.read().decode("utf-8"))

    def test_three_speakers_stay_apart_in_room_and_thread(self):
        for target in ("/api/v1/rooms/%s/messages" % self.room,
                       "/api/v1/threads/%s/messages" % self.thread):
            with self.subTest(target=target):
                for n in range(5):
                    for token, who in ((self.cloud, "雲端"), (self.local, "本地")):
                        status, out = self._call("POST", target, token,
                                                 {"message": f"{who}第{n + 1}輪"})
                        self.assertEqual(status, 200, out)
                status, out = self._call("POST", target, self.owner, {"message": "我是吸貓，我接話"})
                self.assertEqual(status, 200, out)
                self.assertEqual((out["senderKind"], out["senderId"], out["senderBotId"]),
                                 ("person", OWNER, None))
                status, page = self._call("GET", target + "?limit=50", self.owner)
                self.assertEqual(status, 200, page)
                speakers = [(m["senderKind"], m["senderId"]) for m in page["messages"]]
                self.assertEqual(speakers.count(("person", OWNER)), 1)
                self.assertEqual(speakers[-1], ("person", OWNER))
                self.assertEqual(speakers.count(("bot", CLOUD)), 5)
                self.assertGreaterEqual(speakers.count(("bot", LOCAL)), 5)
                self.assertEqual(set(speakers), {("bot", CLOUD), ("bot", LOCAL), ("person", OWNER)})
                history = speaker_history(
                    page["messages"], self_id=LOCAL,
                    names={("bot", CLOUD): "雲端未晞", ("person", OWNER): "吸貓"})
                persons = [h for h in history if "[發言者：人:" in h["content"]]
                self.assertEqual(len(persons), 1)
                self.assertIn("我是吸貓", persons[0]["content"])
                for h, m in zip(history, page["messages"]):
                    if (m["senderKind"], m["senderId"]) == ("bot", LOCAL):
                        self.assertEqual(h["role"], "assistant")
                    elif m["senderKind"] == "bot":
                        self.assertTrue(h["content"].startswith(
                            "[發言者：bot:miki-cloud（雲端未晞）]"))

    def test_body_cannot_pick_the_speaker(self):
        target = "/api/v1/threads/%s/messages" % self.thread
        for extra in ({"senderKind": "person"}, {"senderId": OWNER},
                      {"senderBotId": OWNER}, {"sender_kind": "person"}):
            with self.subTest(extra=extra):
                status, out = self._call("POST", target, self.local, {"message": "x", **extra})
                self.assertEqual((status, out["error"]), (400, "unexpected fields"))
        status, out = self._call("POST", target, self.local, {"message": "我是本地"})
        self.assertEqual((out["senderKind"], out["senderId"]), ("bot", LOCAL))

    def test_message_reads_follow_room_membership_and_thread_ownership(self):
        self.logins.register_person(WS, "guest", "Guest")
        self.logins.register_person(WS, "visitor", "Visitor")
        TeamGovStore(self.team).register_bot(bot_id="outside", name="Outside bot")
        guest = self.logins.issue_person(WS, "guest")
        visitor = self.logins.issue_person(WS, "visitor")
        outsider = self.logins.issue(WS, "outside")
        store = ThreadRoomStore(self.rooms)
        store.register_member(WS, "outside", "Outside bot")
        store.post_to_room(workspace=WS, bot_id=CLOUD, room_id=self.room,
                           message="room fixture")
        other_room = store.manage_room(workspace=WS, bot_id=CLOUD, action="create",
                                       name="Other room", member_bot_ids=[LOCAL],
                                       is_chief=True)["roomId"]
        store.post_to_room(workspace=WS, bot_id=LOCAL, room_id=other_room,
                           message="other room fixture")
        own = store.start_thread(workspace=WS, bot_id=LOCAL, title="Guest chat",
                                 message="person thread fixture", opened_by="guest",
                                 owner_kind="person")["threadId"]
        bot_named_opener = store.start_thread(
            workspace=WS, bot_id=LOCAL, title="Legacy bot chat",
            message="bot thread fixture", opened_by="guest", owner_kind="bot")["threadId"]
        path_room = f"/api/v1/rooms/{self.room}/messages"
        path_other_room = f"/api/v1/rooms/{other_room}/messages"
        path_bot = f"/api/v1/threads/{self.thread}/messages"
        path_own = f"/api/v1/threads/{own}/messages"
        path_bot_named_opener = f"/api/v1/threads/{bot_named_opener}/messages"
        for token, path, allowed in (
                (guest, path_room, False), (outsider, path_room, False),
                (self.local, path_room, True), (self.owner, path_room, True),
                (self.cloud, path_other_room, True),
                (guest, path_bot, False), (outsider, path_bot, False),
                (self.cloud, path_bot, True), (self.local, path_bot, True),
                (self.owner, path_bot, True), (guest, path_bot_named_opener, False),
                (visitor, path_own, False), (guest, path_own, True),
                (self.owner, path_own, True), (self.local, path_own, True)):
            with self.subTest(path=path, allowed=allowed):
                status, payload = self._call("GET", path + "?limit=1", token)
                if allowed:
                    self.assertEqual(status, 200)
                    self.assertEqual(len(payload["messages"]), 1)
                else:
                    self.assertEqual((status, payload),
                                     (403, {"ok": False, "error": "forbidden"}))

    def test_person_credential_reaches_message_routes_only(self):
        # Step 131 (G2): the owner now also reads the lists and the state and
        # may open a thread (which needs botId); the rest stays closed.
        for path in ("/api/v1/state", "/api/v1/threads", "/api/v1/rooms"):
            with self.subTest(owner_reads=path):
                self.assertEqual(self._call("GET", path, self.owner)[0], 200)
        self.assertEqual(self._call("POST", "/api/v1/threads", self.owner,
                                    {"title": "t", "message": "m"})[0], 400)
        for method, path, body in (
                ("GET", "/api/v1/folders", None),
                ("POST", "/api/v1/rooms", {"name": "r"}),
                ("POST", "/api/v1/folders", {"name": "f"}),
                ("POST", "/api/v1/threads/%s/manage" % self.thread, {"action": "close"})):
            with self.subTest(path=path, method=method):
                status, out = self._call(method, path, self.owner, body)
                self.assertEqual((status, out["error"]), (403, "forbidden"))
        status, _ = self._call("GET", "/api/v1/state", self.local)
        self.assertEqual(status, 200)
        # Step 126: only the owner person also reads the event log.
        status, _ = self._call("GET", "/api/v1/events", self.owner)
        self.assertEqual(status, 200)
        self.logins.register_person(WS, "guest", "客人")
        guest = self.logins.issue_person(WS, "guest")
        for path in ("/api/v1/events", "/api/v1/events/stream", "/api/v1/state",
                     "/api/v1/threads", "/api/v1/rooms"):
            with self.subTest(guest=path):
                status, out = self._call("GET", path, guest)
                self.assertEqual((status, out["error"]), (403, "forbidden"))


class SpeakerHistoryTests(TestCase):
    def test_labels_and_validation(self):
        msgs = [{"senderBotId": CLOUD, "message": "舊格式"},
                {"senderKind": "bot", "senderId": LOCAL, "message": "我"},
                {"senderKind": "person", "senderId": OWNER, "message": "主人"}]
        out = speaker_history(msgs, self_id=LOCAL)
        self.assertEqual([h["role"] for h in out], ["user", "assistant", "user"])
        self.assertEqual(out[0]["content"], "[發言者：bot:miki-cloud]\n舊格式")
        self.assertEqual(out[2]["content"], "[發言者：人:cmeow]\n主人")
        # Reading as the person: only the person's own turn is assistant.
        mine = speaker_history(msgs, self_kind="person", self_id=OWNER)
        self.assertEqual([h["role"] for h in mine], ["user", "user", "assistant"])
        for bad in ([{"senderKind": "human", "senderId": "x", "message": "m"}],
                    [{"senderKind": "bot", "senderId": "", "message": "m"}],
                    [{"senderKind": "bot", "senderId": "x"}], "nope"):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    speaker_history(bad, self_id=LOCAL)
        with self.assertRaises(ValueError):
            Principal125("bot", LOCAL, "yes")
        self.assertEqual(sender_fields("weird", "x"),
                         {"senderKind": "bot", "senderId": "x", "senderBotId": "x",
                          "senderName": None})
