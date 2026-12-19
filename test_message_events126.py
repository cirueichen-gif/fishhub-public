"""Step 126: room/thread messages reach the #41 Home live stream."""
from contextlib import closing
import http.client
import json
from pathlib import Path
import re
from tempfile import mkdtemp
from unittest import TestCase

from eventapi93 import EventApi93
from eventstream92 import EVENT_KINDS, STREAM_KINDS, EventLog92
from host_auth72 import HostLogins
from message_delta160 import DELTA_DONE_KIND, DELTA_KIND
from message_events126 import MESSAGE_KIND, emit_message, message_event
from session_auth100 import EventSessionAuth
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from workflow_host71 import WorkflowHost

WS = "home"
CLOUD = "miki-cloud"
LOCAL = "miki-local"
OWNER = "cmeow"
SECRET_TEXT = "只該從訊息路由讀到的內文"
_KEY_RE = re.compile(r"[A-Za-z0-9._:-]{1,128}")


class MessageEventTests(TestCase):
    def test_kinds_keep_the_five_turn_states(self):
        self.assertEqual(len(EVENT_KINDS), 5)
        self.assertEqual(
            STREAM_KINDS,
            EVENT_KINDS + (MESSAGE_KIND, DELTA_KIND, DELTA_DONE_KIND,
                           "interrupted"))

    def test_reference_only_and_stable_key(self):
        result = {"messageId": "tmsg_ab", "senderKind": "person", "senderId": OWNER,
                  "createdAt": "2026-12-17T00:00:00Z", "threadId": "t1",
                  "message": SECRET_TEXT}
        data, key = message_event("thread", result)
        self.assertEqual(data, {"type": "message", "scope": "thread",
                                "messageId": "tmsg_ab", "senderKind": "person",
                                "senderId": OWNER, "createdAt": "2026-12-17T00:00:00Z",
                                "threadId": "t1"})
        self.assertTrue(_KEY_RE.fullmatch(key))
        self.assertEqual(message_event("thread", dict(result, message="x"))[1], key)
        self.assertNotEqual(message_event("thread", dict(result, messageId="tmsg_ac"))[1], key)

    def test_rejects_bad_input(self):
        good = {"messageId": "m", "senderKind": "bot", "senderId": CLOUD,
                "createdAt": "t", "roomId": "r", "roomThreadId": "rt"}
        self.assertEqual(message_event("room", good)[0]["roomId"], "r")
        for scope, result in (("dm", good), ("room", None),
                              ("room", dict(good, senderKind="admin")),
                              ("room", dict(good, messageId="")),
                              ("room", dict(good, senderId="a\nb")),
                              ("room", {k: v for k, v in good.items() if k != "roomId"}),
                              ("thread", good)):
            with self.subTest(scope=scope, result=result):
                with self.assertRaises(ValueError):
                    message_event(scope, result)

    def test_emit_never_raises(self):
        class Broken:
            def append(self, **kwargs):
                raise OSError("disk full")
        result = {"messageId": "m", "senderKind": "bot", "senderId": CLOUD,
                  "createdAt": "t", "threadId": "t1"}
        self.assertIsNone(emit_message(Broken(), workspace=WS, scope="thread", result=result))
        self.assertIsNone(emit_message(Broken(), workspace=WS, scope="thread", result={}))


class LiveStreamTests(TestCase):
    """Two 未晞 and 吸貓 write; Home sees every message live, by reference."""

    def setUp(self):
        self.root = Path(mkdtemp(prefix="stream126_"))
        team_path = self.root / (WS + ".db")
        team = TeamGovStore(team_path)
        team.register_bot(bot_id=CLOUD, name="雲端未晞")
        team.register_bot(bot_id=LOCAL, name="本地未晞")
        team.register_engine(instance_id="local", name="Local", models=["m"])
        WorkflowHost({WS: team_path}, lambda ctx: ctx)
        self.logins = HostLogins({WS: team_path})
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
        self.log = EventLog92(self.root / "events.db")
        self.server = EventApi93(
            log=self.log, workspace=WS,
            authenticate=EventSessionAuth(self.logins, workspace=WS),
            rooms_path=self.rooms, allow_writes=True, poll_interval=0.05,
            heartbeat_interval=None)
        self.server.start()
        self.addCleanup(self.server.close)
        self.cloud = self.logins.issue(WS, CLOUD)
        self.local = self.logins.issue(WS, LOCAL)
        self.owner = self.logins.issue_person(WS, OWNER)

    def _conn(self):
        return closing(http.client.HTTPConnection("127.0.0.1", self.server.port, timeout=5))

    def _call(self, method, path, token, body=None, headers=None):
        hdrs = {"Authorization": "Bearer " + token, **(headers or {})}
        raw = None
        if body is not None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            hdrs["Content-Type"] = "application/json"
            hdrs["Content-Length"] = str(len(raw))
        with self._conn() as c:
            c.request(method, path, body=raw, headers=hdrs)
            with c.getresponse() as r:
                return r.status, json.loads(r.read().decode("utf-8"))

    def _events(self, after=0):
        status, page = self._call("GET", "/api/v1/events?after=%d" % after, self.owner)
        self.assertEqual(status, 200)
        return page["events"]

    def _stream(self, path, token, count, headers=None):
        """Read `count` SSE events, then hang up."""
        with self._conn() as c:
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

    def test_three_speakers_stream_live_without_text(self):
        room = "/api/v1/rooms/%s/messages" % self.room
        thread = "/api/v1/threads/%s/messages" % self.thread
        posted = []
        for token, target in ((self.cloud, room), (self.local, room), (self.owner, room),
                              (self.cloud, thread), (self.local, thread),
                              (self.owner, thread)):
            status, out = self._call("POST", target, token, {"message": SECRET_TEXT})
            self.assertEqual(status, 200)
            self.assertEqual(type(out["eventSeq"]), int)
            posted.append(out)
        status, events = self._stream("/api/v1/events/stream", self.owner, 6)
        self.assertEqual(status, 200)
        self.assertEqual([int(e["id"]) for e in events], [p["eventSeq"] for p in posted])
        speakers = []
        for sse, out in zip(events, posted):
            self.assertEqual(sse["event"], "message")
            self.assertNotIn(SECRET_TEXT, sse["data"])
            data = json.loads(sse["data"])["data"]
            self.assertEqual(data["messageId"], out["messageId"])
            speakers.append((data["scope"], data["senderKind"], data["senderId"]))
        self.assertEqual(speakers, [
            ("room", "bot", CLOUD), ("room", "bot", LOCAL), ("room", "person", OWNER),
            ("thread", "bot", CLOUD), ("thread", "bot", LOCAL),
            ("thread", "person", OWNER)])

    def test_last_event_id_resumes_after_reconnect(self):
        thread = "/api/v1/threads/%s/messages" % self.thread
        seqs = [self._call("POST", thread, self.local, {"message": "第%d輪" % n})[1]["eventSeq"]
                for n in range(4)]
        # EventSource reconnects with its original URL plus Last-Event-ID.
        status, events = self._stream("/api/v1/events/stream?after=0", self.owner, 2,
                                      headers=[("Last-Event-ID", str(seqs[1]))])
        self.assertEqual(status, 200)
        self.assertEqual([int(e["id"]) for e in events], seqs[2:])
        # The later of ?after= and Last-Event-ID wins.
        status, events = self._stream("/api/v1/events/stream?after=%d" % seqs[2],
                                      self.owner, 1, headers=[("Last-Event-ID", "1")])
        self.assertEqual([int(e["id"]) for e in events], seqs[3:])
        for headers in ([("Last-Event-ID", "abc")], [("Last-Event-ID", "-1")],
                        [("Last-Event-ID", "9" * 16)],
                        [("Last-Event-ID", "1"), ("Last-Event-ID", "2")]):
            with self.subTest(headers=headers):
                status, out = self._stream("/api/v1/events/stream", self.owner, 1,
                                           headers=headers)
                self.assertEqual((status, out["error"]), (400, "invalid query"))

    def test_delivery_retry_does_not_repeat_the_event(self):
        thread = "/api/v1/threads/%s/messages" % self.thread
        body = {"message": "只送一次", "deliveryId": "d-1"}
        _, first = self._call("POST", thread, self.local, body)
        _, again = self._call("POST", thread, self.local, body)
        self.assertTrue(again["deduped"])
        self.assertEqual(again["eventSeq"], first["eventSeq"])
        self.assertEqual(len(self._events()), 1)

    def test_new_thread_first_message_is_streamed(self):
        status, out = self._call("POST", "/api/v1/threads", self.cloud,
                                 {"title": "新對話", "message": "第一句"})
        self.assertEqual(status, 200)
        [event] = self._events()
        self.assertEqual(event["seq"], out["eventSeq"])
        self.assertEqual(event["data"]["threadId"], out["threadId"])
        self.assertEqual(event["data"]["messageId"], out["initialMessage"]["messageId"])
        self.assertEqual((event["data"]["senderKind"], event["data"]["senderId"]),
                         ("bot", CLOUD))

    def test_failed_append_keeps_the_message(self):
        def broken(**kwargs):
            raise OSError("disk full")
        self.log.append = broken
        thread = "/api/v1/threads/%s/messages" % self.thread
        status, out = self._call("POST", thread, self.owner, {"message": "還是要留"})
        self.assertEqual(status, 200)
        self.assertIsNone(out["eventSeq"])
        status, page = self._call("GET", thread, self.owner)
        self.assertIn(out["messageId"], [m["messageId"] for m in page["messages"]])

    def test_rejected_post_streams_nothing(self):
        thread = "/api/v1/threads/%s/messages" % self.thread
        status, _ = self._call("POST", thread, self.local, {"message": "x", "extra": 1})
        self.assertEqual(status, 400)
        status, _ = self._call("POST", "/api/v1/threads/nope/messages", self.local,
                               {"message": "x"})
        self.assertEqual(status, 404)
        self.assertEqual(self._events(), [])
