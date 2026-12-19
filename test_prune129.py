"""Step 129: the event log is trimmed as message events are added."""
from pathlib import Path
from tempfile import mkdtemp
from unittest import TestCase
from unittest.mock import patch

import message_events126
from eventstream92 import CursorExpired, EventLog92
from message_events126 import emit_message

WS = "home"


def _result(n):
    return {"messageId": "tmsg_%d" % n, "senderKind": "bot", "senderId": "miki-cloud",
            "createdAt": "2026-12-17T00:00:00Z", "threadId": "t1"}


class PruneTests(TestCase):
    def setUp(self):
        self.log = EventLog92(Path(mkdtemp(prefix="prune129_")) / "events.db")

    def _emit(self, first, last):
        return [emit_message(self.log, workspace=WS, scope="thread", result=_result(n))
                for n in range(first, last + 1)]

    def test_defaults(self):
        self.assertEqual(message_events126.KEEP_EVENTS, 5000)
        self.assertEqual(message_events126.PRUNE_EVERY, 256)

    def test_log_is_trimmed_and_seq_keeps_counting(self):
        with patch.object(message_events126, "KEEP_EVENTS", 5), \
             patch.object(message_events126, "PRUNE_EVERY", 4):
            seqs = self._emit(1, 9)
            self.assertEqual(seqs, list(range(1, 10)))
            # Trimmed at seq 8 to the newest five (4..8); seq 9 came after.
            with self.assertRaises(CursorExpired):
                self.log.read(workspace=WS, after=2)
            kept = self.log.read(workspace=WS, after=3)
            self.assertEqual(kept["earliestSeq"], 4)
            self.assertEqual([e["seq"] for e in kept["events"]], [4, 5, 6, 7, 8, 9])
            self.assertEqual(self._emit(10, 10), [10])

    def test_other_workspaces_untouched(self):
        self.log.append(workspace="other", kind="message", data={"x": 1})
        with patch.object(message_events126, "KEEP_EVENTS", 1), \
             patch.object(message_events126, "PRUNE_EVERY", 2):
            self._emit(1, 2)
        self.assertEqual(len(self.log.read(workspace="other", after=0)["events"]), 1)
        self.assertEqual(self.log.read(workspace=WS, after=1)["earliestSeq"], 2)

    def test_failed_trim_keeps_the_event(self):
        class TrimFails(EventLog92):
            def prune(self, **kwargs):
                raise OSError("disk busy")
        log = TrimFails(Path(mkdtemp(prefix="prune129_")) / "events.db")
        with patch.object(message_events126, "PRUNE_EVERY", 1):
            self.assertEqual(emit_message(log, workspace=WS, scope="thread",
                                          result=_result(1)), 1)
        self.assertEqual(len(log.read(workspace=WS, after=0)["events"]), 1)
