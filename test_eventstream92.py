from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
from tempfile import mkdtemp
from unittest import TestCase

from eventstream92 import (
    CursorExpired,
    EVENT_KINDS,
    EventLog92,
    MAX_PAYLOAD_BYTES,
    SSE_HEADERS,
    format_sse,
    format_sse_batch,
)
from test_usage_host82 import NOW_EPOCH

SECRET = "password=topSecretPassword99"
T0 = datetime.fromtimestamp(NOW_EPOCH, timezone.utc)
MISSING = object()


class EventStreamTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="events92_"))
        self.path = self.root / "events.db"
        self.log = EventLog92(self.path)

    def add(self, ws="east", kind="reasoning", data=MISSING, key=None, clock=lambda: NOW_EPOCH):
        return self.log.append(workspace=ws, kind=kind,
                               data={} if data is MISSING else data, key=key, clock=clock)

    def test_append_read_order_and_pagination(self):
        created = []
        for i, kind in enumerate(EVENT_KINDS):
            created.append(self.add(kind=kind, data={"step": i},
                                    clock=lambda i=i: NOW_EPOCH + i))
        self.assertEqual([e["seq"] for e in created], [1, 2, 3, 4, 5])
        self.assertEqual([e["kind"] for e in created], list(EVENT_KINDS))
        self.assertEqual(created[0]["apiVersion"], 1)
        self.assertEqual(created[0]["createdAt"], T0.isoformat(timespec="microseconds"))
        page = self.log.read(workspace="east")
        self.assertEqual(page["apiVersion"], 1)
        self.assertEqual(page["workspace"], "east")
        self.assertEqual(page["earliestSeq"], 1)
        self.assertEqual(page["lastSeq"], 5)
        self.assertFalse(page["hasMore"])
        self.assertEqual([e["seq"] for e in page["events"]], [1, 2, 3, 4, 5])
        page = self.log.read(workspace="east", after=2, limit=2)
        self.assertEqual([e["seq"] for e in page["events"]], [3, 4])
        self.assertTrue(page["hasMore"])
        page = self.log.read(workspace="east", after=5)
        self.assertEqual(page["events"], [])
        self.assertEqual((page["lastSeq"], page["hasMore"]), (5, False))
        self.assertEqual(self.log.read(workspace="west")["events"], [])
        self.assertEqual(self.log.read(workspace="west")["lastSeq"], 0)
        self.add(ws="west", kind="completed", data={"ok": True})
        self.assertEqual([e["seq"] for e in self.log.read(workspace="west")["events"]], [1])
        self.assertEqual([e["seq"] for e in self.log.read(workspace="east")["events"]],
                         [1, 2, 3, 4, 5])

    def test_validation(self):
        for bad_kind in ("", "unknown", None, 1, ["reasoning"]):
            with self.assertRaises(ValueError):
                self.add(kind=bad_kind)
        for bad_ws in (" ", "", "a" * 300, None, "password=topSecretPassword99"):
            with self.assertRaises(ValueError):
                self.add(ws=bad_ws)
        for bad_data in (None, [], "text", 1, {"x": (1, 2)}, {"x": object()},
                         {"x": float("nan")}, {"x": float("inf")}, {1: "key"}):
            with self.assertRaises(ValueError):
                self.add(data=bad_data)
        with self.assertRaises(ValueError):
            self.add(data={"big": "x" * (MAX_PAYLOAD_BYTES + 1)})
        with self.assertRaises(ValueError):
            self.add(clock=lambda: "not-a-time")
        with self.assertRaises(ValueError):
            self.add(clock=lambda: datetime(2027, 1, 1))
        for kwargs in (dict(after=-1), dict(after=True), dict(after="1"),
                       dict(limit=0), dict(limit=501), dict(limit=True),
                       dict(limit="5")):
            with self.assertRaises(ValueError):
                self.log.read(workspace="east", **kwargs)
        with self.assertRaises(ValueError):
            EventLog92(":memory:")
        self.assertTrue(self.path.is_file())

    def test_redaction_is_recursive(self):
        event = self.add(data={
            "message": "hello " + SECRET,
            SECRET: {"nested": [SECRET, {"token": SECRET}]},
            "count": 3,
            "flag": True,
            "ratio": 0.5,
            "none": None,
        })
        blob = json.dumps(event, ensure_ascii=False) + format_sse(event)
        self.assertNotIn("topSecretPassword99", blob)
        self.assertIn("hello", event["data"]["message"])
        self.assertEqual(event["data"]["count"], 3)
        self.assertIs(event["data"]["flag"], True)
        self.assertEqual(event["data"]["ratio"], 0.5)
        self.assertIsNone(event["data"]["none"])
        page = self.log.read(workspace="east")
        self.assertNotIn("topSecretPassword99", json.dumps(page, ensure_ascii=False))
        self.assertNotIn("topSecretPassword99", format_sse_batch(page["events"]))

    def test_dedupe_key(self):
        first = self.add(kind="tool_call", data={"name": "search", "n": 1}, key="k-1")
        self.assertEqual(first["seq"], 1)
        again = self.add(kind="tool_call", data={"n": 1, "name": "search"}, key="k-1")
        self.assertEqual(again, first)
        self.assertEqual(len(self.log.read(workspace="east")["events"]), 1)
        with self.assertRaises(ValueError):
            self.add(kind="tool_call", data={"name": "other"}, key="k-1")
        with self.assertRaises(ValueError):
            self.add(kind="completed", data={"name": "search", "n": 1}, key="k-1")
        self.assertEqual(len(self.log.read(workspace="east")["events"]), 1)
        self.assertEqual(self.add(kind="tool_call", data={"x": 1}, key="k-2")["seq"], 2)
        self.assertEqual(self.add(ws="west", kind="tool_call", data={"n": 1, "name": "search"},
                                  key="k-1")["seq"], 1)
        for bad_key in ("", "has space", "a" * 129, "斜線", 1, True):
            with self.assertRaises(ValueError):
                self.add(key=bad_key)

    def test_prune_and_expired_cursor(self):
        for i in range(5):
            self.add(data={"i": i})
        self.assertEqual(self.log.prune(workspace="east", keep=2), 3)
        page = self.log.read(workspace="east")
        self.assertEqual(page["earliestSeq"], 4)
        self.assertEqual(page["lastSeq"], 5)
        self.assertEqual([e["seq"] for e in page["events"]], [4, 5])
        with self.assertRaises(CursorExpired) as caught:
            self.log.read(workspace="east", after=1)
        self.assertEqual((caught.exception.after, caught.exception.earliest), (1, 4))
        with self.assertRaises(CursorExpired):
            self.log.read(workspace="east", after=2)
        self.assertEqual([e["seq"] for e in
                          self.log.read(workspace="east", after=3)["events"]], [4, 5])
        self.assertEqual(self.log.prune(workspace="west", keep=2), 0)
        self.assertEqual(self.log.prune(workspace="east", keep=0), 2)
        empty = self.log.read(workspace="east")
        self.assertEqual(empty["events"], [])
        self.assertEqual((empty["earliestSeq"], empty["lastSeq"]), (None, 0))
        self.assertEqual(self.add(data={"after": "prune"})["seq"], 6)
        for bad_keep in (-1, True, "2", None):
            with self.assertRaises(ValueError):
                self.log.prune(workspace="east", keep=bad_keep)

    def test_sse_format(self):
        event = self.add(kind="awaiting_input", data={"prompt": "allow?", "n": 2})
        text = format_sse(event)
        lines = text.split("\n")
        self.assertEqual(lines[0], "id: 1")
        self.assertEqual(lines[1], "event: awaiting_input")
        self.assertTrue(lines[2].startswith("data: "))
        self.assertEqual(lines[3:], ["", ""])
        payload = json.loads(lines[2][len("data: "):])
        self.assertEqual(payload, event)
        batch = format_sse_batch([event, event])
        self.assertEqual(batch, text + text)
        self.assertEqual(SSE_HEADERS["Content-Type"], "text/event-stream; charset=utf-8")
        self.assertEqual(SSE_HEADERS["Cache-Control"], "no-cache")
        for bad in (None, [], {"seq": 0, "kind": "completed", "createdAt": "t", "data": {}},
                    {"seq": True, "kind": "completed", "createdAt": "t", "data": {}},
                    {"seq": 1, "kind": "bad", "createdAt": "t", "data": {}},
                    {"seq": 1, "kind": "completed", "createdAt": "", "data": {}},
                    {"seq": 1, "kind": "completed", "createdAt": "t", "data": []}):
            with self.assertRaises(ValueError):
                format_sse(bad)
        with self.assertRaises(ValueError):
            format_sse_batch("not-list")
        tricky = format_sse({"seq": 2, "kind": "completed", "createdAt": "t",
                             "data": {"line": "a\nb", SECRET: SECRET}})
        self.assertNotIn("topSecretPassword99", tricky)
        self.assertEqual(len(tricky.split("\n")), 5)

    def test_persistence_and_concurrent_append(self):
        def work(i):
            return self.add(kind="reasoning", data={"i": i},
                            clock=lambda i=i: NOW_EPOCH + i * 0.001)["seq"]
        with ThreadPoolExecutor(8) as pool:
            seqs = list(pool.map(work, range(80)))
        self.assertEqual(len(set(seqs)), 80)
        self.assertEqual(sorted(seqs), list(range(1, 81)))
        reopened = EventLog92(self.path)
        page = reopened.read(workspace="east", limit=500)
        self.assertEqual([e["seq"] for e in page["events"]], list(range(1, 81)))
        self.assertEqual({e["data"]["i"] for e in page["events"]}, set(range(80)))
        self.assertFalse((self.root / "events.db-wal").exists())
