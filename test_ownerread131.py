"""Step 131 (G2): the owner's person credential reads the lists and opens threads."""
from contextlib import closing
import http.client
import json
from pathlib import Path
from tempfile import mkdtemp
from unittest import TestCase

from eventapi93 import EventApi93
from eventstream92 import EventLog92
from host_auth72 import HostLogins
from ownerread131 import owner_create_thread, owner_rooms_page, owner_threads_page
from session_auth100 import EventSessionAuth
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from workflow_host71 import WorkflowHost

WS = "home"
CLOUD = "miki-cloud"
LOCAL = "miki-local"
OWNER = "cmeow"
GUEST = "guest"


def _setup(case, *, owner_reads=True, state_readers=None):
    case.root = Path(mkdtemp(prefix="ownerread131_"))
    team_db = case.root / (WS + ".db")
    team = TeamGovStore(team_db)
    team.register_bot(bot_id=CLOUD, name="雲端未晞")
    team.register_bot(bot_id=LOCAL, name="本地未晞")
    WorkflowHost({WS: team_db}, lambda ctx: ctx)
    case.logins = HostLogins({WS: team_db})
    case.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
    case.logins.register_person(WS, GUEST, "客人")
    case.rooms = case.root / "rooms.db"
    case.store = ThreadRoomStore(case.rooms)
    case.store.register_member(WS, CLOUD, "雲端未晞", "", True)
    case.store.register_member(WS, LOCAL, "本地未晞", "", False)
    case.room = case.store.manage_room(workspace=WS, bot_id=CLOUD, action="create",
                                       name="魚缸", member_bot_ids=[CLOUD],
                                       is_chief=True)["roomId"]
    case.cloud_thread = case.store.start_thread(workspace=WS, bot_id=CLOUD, title="雲端的",
                                                message="開場")["threadId"]
    case.local_thread = case.store.start_thread(workspace=WS, bot_id=LOCAL, title="本地的",
                                                message="開場")["threadId"]
    case.log = EventLog92(case.root / "events.db")
    case.server = EventApi93(
        log=case.log, workspace=WS,
        authenticate=EventSessionAuth(case.logins, workspace=WS),
        state_provider=lambda: {"ok": True}, state_readers=state_readers,
        rooms_path=case.rooms, allow_writes=True, owner_reads=owner_reads,
        poll_interval=0.05, heartbeat_interval=None)
    case.server.start()
    case.addCleanup(case.server.close)
    case.owner = case.logins.issue_person(WS, OWNER)
    case.guest = case.logins.issue_person(WS, GUEST)
    case.local = case.logins.issue(WS, LOCAL)


def _call(case, method, path, token, body=None):
    headers = {"Authorization": "Bearer " + token}
    raw = None
    if body is not None:
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
        headers["Content-Length"] = str(len(raw))
    with closing(http.client.HTTPConnection("127.0.0.1", case.server.port, timeout=5)) as c:
        c.request(method, path, body=raw, headers=headers)
        with c.getresponse() as r:
            return r.status, json.loads(r.read().decode("utf-8"))


class OwnerReadStoreTests(TestCase):
    def setUp(self):
        _setup(self)

    def test_owner_sees_every_thread_and_room(self):
        page = owner_threads_page(path=self.rooms, workspace=WS, person_id=OWNER)
        self.assertEqual({t["threadId"] for t in page["threads"]},
                         {self.cloud_thread, self.local_thread})
        self.assertEqual(page["personId"], OWNER)
        rooms = owner_rooms_page(path=self.rooms, workspace=WS, person_id=OWNER)
        self.assertEqual([r["roomId"] for r in rooms["rooms"]], [self.room])
        small = owner_threads_page(path=self.rooms, workspace=WS, person_id=OWNER,
                                   page=2, page_size=1)
        self.assertEqual((small["total"], len(small["threads"]), small["hasMore"]),
                         (2, 1, False))

    def test_new_thread_opens_with_the_owners_message(self):
        out = owner_create_thread(path=self.rooms, workspace=WS, person_id=OWNER,
                                  bot_id=LOCAL, title="吸貓找本地", message="在嗎")
        self.assertEqual((out["botId"], out["openedBy"], out["ownerKind"]),
                         (LOCAL, OWNER, "person"))
        first = out["initialMessage"]
        self.assertEqual((first["senderKind"], first["senderId"], first["senderBotId"]),
                         ("person", OWNER, None))
        msgs = self.store.get_thread_messages(workspace=WS, bot_id=LOCAL,
                                              thread_id=out["threadId"])
        rows = msgs["messages"] if isinstance(msgs, dict) else msgs
        self.assertEqual([(m["senderKind"], m["senderId"]) for m in rows], [("person", OWNER)])
        with self.assertRaises(PermissionError):  # not a member bot
            owner_create_thread(path=self.rooms, workspace=WS, person_id=OWNER,
                                bot_id="stranger", title="x", message="x")

    def test_bot_threads_keep_the_bot_as_first_speaker(self):
        out = self.store.start_thread(workspace=WS, bot_id=LOCAL, title="一般", message="嗨")
        self.assertEqual((out["initialMessage"]["senderKind"],
                          out["initialMessage"]["senderId"]), ("bot", LOCAL))
        with self.assertRaises(ValueError):  # a person opener needs a person-owned thread
            self.store.start_thread(workspace=WS, bot_id=LOCAL, title="x", message="x",
                                    opened_by=OWNER, opener_kind="person")


class OwnerReadHttpTests(TestCase):
    def setUp(self):
        _setup(self, state_readers=[CLOUD])

    def test_owner_reads_lists_and_state(self):
        status, threads = _call(self, "GET", "/api/v1/threads", self.owner)
        self.assertEqual(status, 200, threads)
        self.assertEqual(threads["total"], 2)
        status, rooms = _call(self, "GET", "/api/v1/rooms", self.owner)
        self.assertEqual((status, rooms["total"]), (200, 1))
        # The owner is not a listed state reader bot, but still reads the state.
        self.assertEqual(_call(self, "GET", "/api/v1/state", self.owner), (200, {"ok": True}))
        self.assertEqual(_call(self, "GET", "/api/v1/state", self.local)[0], 403)
        # A bot still only sees its own threads.
        status, own = _call(self, "GET", "/api/v1/threads", self.local)
        self.assertEqual((status, own["total"]), (200, 1))

    def test_other_people_and_other_routes_stay_closed(self):
        for path in ("/api/v1/threads", "/api/v1/rooms", "/api/v1/state"):
            with self.subTest(path=path):
                self.assertEqual(_call(self, "GET", path, self.guest)[0], 403)
        self.assertEqual(_call(self, "GET", "/api/v1/folders", self.owner)[0], 403)
        self.assertEqual(_call(self, "POST", "/api/v1/rooms", self.owner, {"name": "x"})[0], 403)
        self.assertEqual(_call(self, "POST", "/api/v1/threads", self.guest,
                               {"botId": LOCAL, "title": "x", "message": "x"})[0], 403)

    def test_owner_opens_a_thread_and_it_is_announced(self):
        status, out = _call(self, "POST", "/api/v1/threads", self.owner,
                            {"botId": LOCAL, "title": "吸貓找本地", "message": "在嗎"})
        self.assertEqual(status, 200, out)
        self.assertEqual((out["ownerKind"], out["openedBy"]), ("person", OWNER))
        self.assertEqual(out["initialMessage"]["senderKind"], "person")
        self.assertIsInstance(out["eventSeq"], int)
        events = self.log.read(workspace=WS, after=0, limit=10)["events"]
        self.assertEqual(events[-1]["kind"], "message")
        # The owner and the bot both keep talking in it.
        tid = out["threadId"]
        self.assertEqual(_call(self, "POST", f"/api/v1/threads/{tid}/messages", self.local,
                               {"message": "在"})[0], 200)
        status, page = _call(self, "GET", f"/api/v1/threads/{tid}/messages", self.owner)
        self.assertEqual([m["senderKind"] for m in page["messages"]], ["person", "bot"])

    def test_owner_create_needs_bot_and_rejects_extra_fields(self):
        for body in ({"title": "x", "message": "x"},
                     {"botId": LOCAL, "title": "x", "message": "x", "openedBy": "x"},
                     {"botId": 3, "title": "x", "message": "x"}):
            with self.subTest(body=body):
                self.assertEqual(_call(self, "POST", "/api/v1/threads", self.owner, body)[0], 400)


class OwnerReadsOffTests(TestCase):
    """owner_reads=False: Home reads the lists with its own read-only bot credential."""

    def setUp(self):
        _setup(self, owner_reads=False)

    def test_owner_back_on_message_routes(self):
        for path in ("/api/v1/threads", "/api/v1/rooms", "/api/v1/state"):
            with self.subTest(path=path):
                self.assertEqual(_call(self, "GET", path, self.owner)[0], 403)
        self.assertEqual(_call(self, "POST", "/api/v1/threads", self.owner,
                               {"botId": LOCAL, "title": "x", "message": "x"})[0], 403)
        self.assertEqual(_call(self, "GET", f"/api/v1/threads/{self.local_thread}/messages",
                               self.owner)[0], 200)
        with self.assertRaises(ValueError):
            EventApi93(log=self.log, workspace=WS, token="t" * 32, owner_reads="yes")
