"""Regression tests: guests cannot infer private-conversation existence from
error codes; legitimate readers, message events, streaming and Last-Event-ID
resume keep working.

Only isolated temporary stores with fake data are used.
"""
from contextlib import closing
import http.client
import json
from pathlib import Path
from tempfile import mkdtemp
from unittest import TestCase

from eventapi93 import EventApi93
from eventstream92 import EventLog92
from host_auth72 import HostLogins
from identity125 import Principal125
from messagepage97 import room_messages_page, thread_messages_page
from messagewrite102 import post_room_message, post_thread_message
from session_auth100 import EventSessionAuth
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from workflow_host71 import WorkflowHost

WS = "home"
CLOUD = "miki-cloud"
LOCAL = "miki-local"
OWNER = "cmeow"
GUEST = "guest"
VISITOR = "visitor"
SECRET = "guest existence regression private text"


def _direct_setup():
    root = Path(mkdtemp(prefix="guestprivacy127_store_"))
    path = root / "rooms.db"
    store = ThreadRoomStore(path)
    store.register_member(WS, CLOUD, "雲端", "", True)
    store.register_member(WS, LOCAL, "本地", "", False)
    room = store.manage_room(workspace=WS, bot_id=CLOUD, action="create",
                             name="私人房", member_bot_ids=[CLOUD, LOCAL],
                             is_chief=True)["roomId"]
    store.post_to_room(workspace=WS, bot_id=LOCAL, room_id=room,
                       message="私人房訊息 " + SECRET)
    archived = store.manage_room(workspace=WS, bot_id=CLOUD, action="create",
                                 name="已封存房", member_bot_ids=[CLOUD, LOCAL],
                                 is_chief=True)["roomId"]
    store.post_to_room(workspace=WS, bot_id=CLOUD, room_id=archived,
                       message="封存訊息")
    store.manage_room(workspace=WS, bot_id=CLOUD, action="archive",
                      room_id=archived, is_chief=True)
    thread = store.start_thread(workspace=WS, bot_id=LOCAL, title="私人對話",
                                message="私人對話訊息 " + SECRET,
                                opened_by=CLOUD)["threadId"]
    guest_thread = store.start_thread(
        workspace=WS, bot_id=LOCAL, title="訪客的對話", message="訪客開場",
        opened_by=GUEST, owner_kind="person")["threadId"]
    return path, store, room, archived, thread, guest_thread


class GuestWrapperTests(TestCase):
    def setUp(self):
        (self.path, self.store, self.room, self.archived,
         self.thread, self.guest_thread) = _direct_setup()
        self.guest = Principal125("person", GUEST, False)
        self.visitor = Principal125("person", VISITOR, False)
        self.owner = Principal125("person", OWNER, True)
        self.local = Principal125("bot", LOCAL, False)

    def test_guest_errors_never_reveal_existence(self):
        group = (
            ("room-read", self.guest, "room"),
            ("thread-read", self.guest, "thread"),
            ("visitor-thread-read", self.visitor, "thread"),
        )
        for label, principal, target in group:
            outcomes = []
            for target_id in ((self.room, "room_missing") if target == "room"
                              else (self.thread, "thr_missing")):
                with self.subTest(label=label, target_id=target_id):
                    with self.assertRaises(PermissionError) as caught:
                        if target == "room":
                            room_messages_page(path=self.path, workspace=WS,
                                               room_id=target_id, principal=principal)
                        else:
                            thread_messages_page(path=self.path, workspace=WS,
                                                 thread_id=target_id, principal=principal)
                    outcomes.append(str(caught.exception))
            self.assertEqual(len(set(outcomes)), 1, outcomes)

        # The archived room must answer like an ordinary private room.
        with self.assertRaises(PermissionError):
            room_messages_page(path=self.path, workspace=WS,
                               room_id=self.archived, principal=self.guest)
        # Visitor cannot read or post into the guest's own person thread.
        with self.assertRaises(PermissionError):
            thread_messages_page(path=self.path, workspace=WS,
                                 thread_id=self.guest_thread, principal=self.visitor)
        with self.assertRaises(PermissionError):
            post_thread_message(path=self.path, workspace=WS, bot_id=VISITOR,
                                thread_id=self.guest_thread, message="不可",
                                sender_kind="person")

        # Guest writes: existing private, archived, and missing rooms all look
        # the same; existing private and missing threads look the same too.
        room_outcomes = []
        for room_id in (self.room, self.archived, "room_missing"):
            with self.subTest(guest_post_room=room_id):
                with self.assertRaises(PermissionError) as caught:
                    post_room_message(path=self.path, workspace=WS, bot_id=GUEST,
                                      room_id=room_id, message="不可",
                                      sender_kind="person")
                room_outcomes.append(str(caught.exception))
        self.assertEqual(len(set(room_outcomes)), 1, room_outcomes)

        thread_outcomes = []
        for thread_id in (self.thread, "thr_missing"):
            with self.subTest(guest_post_thread=thread_id):
                with self.assertRaises(PermissionError) as caught:
                    post_thread_message(path=self.path, workspace=WS, bot_id=GUEST,
                                        thread_id=thread_id, message="不可",
                                        sender_kind="person")
                thread_outcomes.append(str(caught.exception))
        self.assertEqual(len(set(thread_outcomes)), 1, thread_outcomes)

        # No rejected write reached the store.
        private = thread_messages_page(path=self.path, workspace=WS,
                                       thread_id=self.thread)
        self.assertEqual(private["total"], 1)
        own = thread_messages_page(path=self.path, workspace=WS,
                                   thread_id=self.guest_thread)
        self.assertEqual(own["total"], 1)

    def test_legitimate_readers_and_guest_own_thread_keep_working(self):
        # Owner person can read everything; missing targets stay 404-style errors.
        self.assertEqual(room_messages_page(
            path=self.path, workspace=WS, room_id=self.room,
            principal=self.owner)["total"], 1)
        self.assertEqual(thread_messages_page(
            path=self.path, workspace=WS, thread_id=self.thread,
            principal=self.owner)["total"], 1)
        with self.assertRaisesRegex(ValueError, "room not found"):
            room_messages_page(path=self.path, workspace=WS,
                               room_id="room_missing", principal=self.owner)
        with self.assertRaisesRegex(ValueError, "thread not found"):
            thread_messages_page(path=self.path, workspace=WS,
                                 thread_id="thr_missing", principal=self.owner)

        # Member bot keeps its existing access and not-found behavior.
        self.assertEqual(room_messages_page(
            path=self.path, workspace=WS, room_id=self.room,
            principal=self.local)["total"], 1)
        self.assertEqual(thread_messages_page(
            path=self.path, workspace=WS, thread_id=self.thread,
            principal=self.local)["total"], 1)
        with self.assertRaisesRegex(ValueError, "room not found"):
            room_messages_page(path=self.path, workspace=WS,
                               room_id="room_missing", principal=self.local)
        with self.assertRaisesRegex(ValueError, "thread not found"):
            thread_messages_page(path=self.path, workspace=WS,
                                 thread_id="thr_missing", principal=self.local)

        # Guest can use the person-owned thread they opened.
        self.assertEqual(thread_messages_page(
            path=self.path, workspace=WS, thread_id=self.guest_thread,
            principal=self.guest)["total"], 1)
        out = post_thread_message(path=self.path, workspace=WS, bot_id=GUEST,
                                  thread_id=self.guest_thread, message="我的訊息",
                                  sender_kind="person")
        self.assertEqual((out["senderKind"], out["senderId"]),
                         ("person", GUEST))
        # Owner person also keeps missing-target 404-style errors on writes.
        with self.assertRaisesRegex(ValueError, "room not found"):
            post_room_message(path=self.path, workspace=WS, bot_id=OWNER,
                              room_id="room_missing", message="x",
                              sender_kind="person", sender_is_owner=True)
        with self.assertRaisesRegex(ValueError, "thread not found"):
            post_thread_message(path=self.path, workspace=WS, bot_id=OWNER,
                                thread_id="thr_missing", message="x",
                                sender_kind="person", sender_is_owner=True)


class GuestHttpStreamTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="guestprivacy127_http_"))
        self.team = self.root / (WS + ".db")
        team = TeamGovStore(self.team)
        team.register_bot(bot_id=CLOUD, name="雲端")
        team.register_bot(bot_id=LOCAL, name="本地")
        team.register_engine(instance_id="local", name="Local", models=["m"])
        WorkflowHost({WS: self.team}, lambda ctx: ctx)
        self.logins = HostLogins({WS: self.team})
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        self.logins.register_person(WS, GUEST, "訪客")
        self.logins.register_person(WS, VISITOR, "路人")
        self.rooms = self.root / "rooms.db"
        store = ThreadRoomStore(self.rooms)
        store.register_member(WS, CLOUD, "雲端", "", True)
        store.register_member(WS, LOCAL, "本地", "", False)
        self.room = store.manage_room(workspace=WS, bot_id=CLOUD,
                                      action="create", name="私人房",
                                      member_bot_ids=[CLOUD, LOCAL],
                                      is_chief=True)["roomId"]
        store.post_to_room(workspace=WS, bot_id=LOCAL, room_id=self.room,
                           message="房內內容 " + SECRET)
        self.archived = store.manage_room(workspace=WS, bot_id=CLOUD,
                                          action="create", name="已封存房",
                                          member_bot_ids=[CLOUD, LOCAL],
                                          is_chief=True)["roomId"]
        store.manage_room(workspace=WS, bot_id=CLOUD, action="archive",
                          room_id=self.archived, is_chief=True)
        self.thread = store.start_thread(workspace=WS, bot_id=LOCAL,
                                         title="私人對話", message="串內內容 " + SECRET,
                                         opened_by=CLOUD)["threadId"]
        self.guest_thread = store.start_thread(
            workspace=WS, bot_id=LOCAL, title="訪客的對話", message="訪客開場",
            opened_by=GUEST, owner_kind="person")["threadId"]
        self.log = EventLog92(self.root / "events.db")
        self.server = EventApi93(
            log=self.log, workspace=WS,
            authenticate=EventSessionAuth(self.logins, workspace=WS),
            rooms_path=self.rooms, allow_writes=True, poll_interval=0.02,
            heartbeat_interval=None)
        self.server.start()
        self.addCleanup(self.server.close)
        self.owner = self.logins.issue_person(WS, OWNER)
        self.guest = self.logins.issue_person(WS, GUEST)
        self.visitor = self.logins.issue_person(WS, VISITOR)
        self.local = self.logins.issue(WS, LOCAL)
        self.cloud = self.logins.issue(WS, CLOUD)

    def _call(self, method, path, token, body=None, headers=None):
        hdrs = {"Authorization": "Bearer " + token, **(headers or {})}
        raw = None
        if body is not None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            hdrs["Content-Type"] = "application/json"
            hdrs["Content-Length"] = str(len(raw))
        with closing(http.client.HTTPConnection(
                "127.0.0.1", self.server.port, timeout=5)) as c:
            c.request(method, path, body=raw, headers=hdrs)
            with c.getresponse() as r:
                data = r.read()
                return r.status, json.loads(data.decode("utf-8")), data

    def _stream(self, path, token, count, headers=None):
        with closing(http.client.HTTPConnection(
                "127.0.0.1", self.server.port, timeout=5)) as c:
            c.putrequest("GET", path)
            c.putheader("Authorization", "Bearer " + token)
            for name, value in (headers or []):
                c.putheader(name, value)
            c.endheaders()
            r = c.getresponse()
            if r.status != 200:
                return r.status, json.loads(r.read().decode("utf-8"))
            got, block = [], {}
            while len(got) < count:
                line = r.fp.readline().decode("utf-8")
                if not line:
                    break
                line = line.rstrip("\n")
                if line == "":
                    if "data" in block:
                        got.append(block)
                    block = {}
                elif not line.startswith(":"):
                    name, _, value = line.partition(": ")
                    block[name] = value
            r.close()
            return 200, got

    def test_guest_http_errors_and_events_do_not_reveal_existence(self):
        targets = (
            ("GET", "/api/v1/rooms/%s/messages" % self.room, None),
            ("GET", "/api/v1/rooms/room_missing/messages", None),
            ("GET", "/api/v1/rooms/%s/messages" % self.archived, None),
            ("GET", "/api/v1/threads/%s/messages" % self.thread, None),
            ("GET", "/api/v1/threads/thr_missing/messages", None),
            ("POST", "/api/v1/rooms/%s/messages" % self.room, {"message": "不可"}),
            ("POST", "/api/v1/rooms/room_missing/messages", {"message": "不可"}),
            ("POST", "/api/v1/rooms/%s/messages" % self.archived, {"message": "不可"}),
            ("POST", "/api/v1/threads/%s/messages" % self.thread, {"message": "不可"}),
            ("POST", "/api/v1/threads/thr_missing/messages", {"message": "不可"}),
        )
        guest_thread = "/api/v1/threads/%s/messages" % self.guest_thread
        for method, path, body in targets:
            expected = None
            for token in (self.guest, self.visitor):
                with self.subTest(method=method, path=path, token=token[:6]):
                    status, out, raw = self._call(method, path, token, body)
                    self.assertEqual((status, out),
                                     (403, {"ok": False, "error": "forbidden"}))
                    if expected is None:
                        expected = raw
                    else:
                        self.assertEqual(raw, expected)
        # Visitor on guest's own thread is also indistinguishable from missing.
        for method, body in (("GET", None), ("POST", {"message": "不可"})):
            with self.subTest(visitor_on_guest_thread=method):
                status, out, _ = self._call(method, guest_thread, self.visitor, body)
                self.assertEqual((status, out),
                                 (403, {"ok": False, "error": "forbidden"}))
        status, out, _ = self._call("GET", guest_thread, self.guest)
        self.assertEqual(status, 200)
        self.assertEqual(out["total"], 1)
        # Rejected guest requests wrote no message and appended no event.
        status, page, _ = self._call("GET", "/api/v1/events?after=0", self.owner)
        self.assertEqual(status, 200)
        self.assertEqual(page["events"], [])
        # A legitimate guest write still works and streams one reference event.
        status, out, _ = self._call("POST", guest_thread, self.guest,
                                    {"message": "訪客的合法訊息 " + SECRET})
        self.assertEqual(status, 200)
        self.assertEqual((out["senderKind"], out["senderId"]),
                         ("person", GUEST))
        self.assertIsInstance(out["eventSeq"], int)
        status, page, _ = self._call("GET", "/api/v1/events?after=0", self.owner)
        self.assertEqual(status, 200)
        self.assertEqual(len(page["events"]), 1)
        event = page["events"][0]
        self.assertEqual(event["seq"], out["eventSeq"])
        self.assertEqual(event["data"]["threadId"], self.guest_thread)
        self.assertEqual((event["data"]["senderKind"], event["data"]["senderId"]),
                         ("person", GUEST))
        self.assertNotIn(SECRET, json.dumps(page, ensure_ascii=False))
        # Private conversation files were not modified by rejected writes.
        status, page, _ = self._call("GET", "/api/v1/threads/%s/messages" % self.thread,
                                     self.owner)
        self.assertEqual(page["total"], 1)
        status, page, _ = self._call("GET", "/api/v1/rooms/%s/messages" % self.room,
                                     self.owner)
        self.assertEqual(page["total"], 1)

    def test_guest_events_and_stream_are_always_forbidden(self):
        paths = (
            "/api/v1/events",
            "/api/v1/events?after=0",
            "/api/v1/events/stream",
            "/api/v1/events/stream?after=0",
        )
        for token in (self.guest, self.visitor):
            for path in paths:
                with self.subTest(path=path, token=token[:6]):
                    status, out, _ = self._call("GET", path, token)
                    self.assertEqual((status, out),
                                     (403, {"ok": False, "error": "forbidden"}))
            with self.subTest(path="stream-resume", token=token[:6]):
                status, out = self._stream(
                    "/api/v1/events/stream", token, 1,
                    headers=[("Last-Event-ID", "1")])
                self.assertEqual((status, out),
                                 (403, {"ok": False, "error": "forbidden"}))

    def test_legitimate_readers_stream_and_resume_keep_working(self):
        guest_thread = "/api/v1/threads/%s/messages" % self.guest_thread
        private_thread = "/api/v1/threads/%s/messages" % self.thread
        room_path = "/api/v1/rooms/%s/messages" % self.room
        seqs = []
        for path, token in ((guest_thread, self.guest),
                            (private_thread, self.owner),
                            (private_thread, self.local),
                            (room_path, self.cloud)):
            status, out, _ = self._call("POST", path, token,
                                        {"message": "合法發言 " + SECRET})
            self.assertEqual(status, 200, out)
            self.assertIsInstance(out["eventSeq"], int)
            seqs.append(out["eventSeq"])
        self.assertEqual(seqs, sorted(seqs))
        # Legitimate readers see their conversations; missing stays 404.
        for path, token in ((room_path, self.owner), (room_path, self.local),
                            (private_thread, self.owner), (private_thread, self.local),
                            (guest_thread, self.guest)):
            status, out, _ = self._call("GET", path, token)
            self.assertEqual(status, 200, (path, out))
            self.assertGreaterEqual(out["total"], 1)
        for path, error in (("/api/v1/rooms/room_missing/messages", "room not found"),
                            ("/api/v1/threads/thr_missing/messages", "thread not found")):
            status, out, _ = self._call("GET", path, self.owner)
            self.assertEqual((status, out), (404, {"ok": False, "error": error}))
        # Owner sees every event by reference, with no message text.
        status, page, _ = self._call("GET", "/api/v1/events?after=0", self.owner)
        self.assertEqual(status, 200)
        self.assertEqual([e["seq"] for e in page["events"]], seqs)
        self.assertNotIn(SECRET, json.dumps(page, ensure_ascii=False))
        # SSE live backlog and Last-Event-ID reconnect both resume correctly.
        status, events = self._stream("/api/v1/events/stream?after=0",
                                      self.owner, len(seqs))
        self.assertEqual(status, 200)
        self.assertEqual([int(e["id"]) for e in events], seqs)
        status, events = self._stream("/api/v1/events/stream?after=0",
                                      self.owner, len(seqs) - 2,
                                      headers=[("Last-Event-ID", str(seqs[1]))])
        self.assertEqual(status, 200)
        self.assertEqual([int(e["id"]) for e in events], seqs[2:])
        # The later of ?after= and Last-Event-ID wins.
        status, events = self._stream(
            "/api/v1/events/stream?after=%d" % seqs[2], self.owner, 1,
            headers=[("Last-Event-ID", str(seqs[0]))])
        self.assertEqual(status, 200)
        self.assertEqual([int(e["id"]) for e in events], seqs[3:])
        # Malformed resume input is still rejected for a legitimate reader.
        status, out = self._stream(
            "/api/v1/events/stream", self.owner, 1,
            headers=[("Last-Event-ID", "abc")])
        self.assertEqual((status, out), (400, {"ok": False, "error": "invalid query"}))
