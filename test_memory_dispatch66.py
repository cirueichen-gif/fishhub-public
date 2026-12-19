import unittest
from unittest.mock import Mock
from memory_dispatch66 import memory_log, memory_update, propose_team_memory, session_search


class Dispatch66(unittest.TestCase):
    def setUp(self):
        self.store = Mock()

    def test_valid_routing(self):
        memory_update(
            {"action": "append", "text": "Likes white rice", "until": "2026-12-31"},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        self.store.memory_update.assert_called_once_with(
            workspace="ws1", bot_id="b1", action="append",
            text="Likes white rice", old_text=None, scope=None, until="2026-12-31",
        )
        memory_log({"text": "Finished step 65"}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        self.store.memory_log.assert_called_once_with(workspace="ws1", bot_id="b1", text="Finished step 65")
        propose_team_memory(
            {"kind": "decision", "name": "FishHub", "detail": "Python backend", "aliases": ["#40"]},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        self.store.propose_team_memory.assert_called_once()
        session_search({"query": "FishHub", "scope": "team", "limit": 10}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        self.store.session_search.assert_called_once_with(
            workspace="ws1", bot_id="b1", query="FishHub", scope="team",
            since=None, until=None, thread_id=None, message_id=None, limit=10,
        )

    def test_reject_invalid_inputs(self):
        for fn, bad in (
            (memory_update, {"action": "append"}),
            (memory_update, {"action": "supersede", "text": "new"}),
            (memory_update, {"action": "append", "text": "ok", "until": "2026-02-30"}),
            (memory_update, {"action": "append", "text": "ok", "workspace": "evil"}),
            (memory_log, {"text": "line1\nline2"}),
            (propose_team_memory, {"kind": "secret", "name": "x", "detail": "y"}),
            (propose_team_memory, {"kind": "term", "name": "x", "detail": "y", "aliases": ["a"] * 9}),
            (session_search, {"scope": "private_other"}),
            (session_search, {"limit": True}),
            (session_search, {"limit": 101}),
        ):
            with self.subTest(fn=fn.__name__, bad=bad), self.assertRaises(ValueError):
                fn(bad, store=self.store, caller_workspace="ws1", caller_bot="b1")


if __name__ == "__main__":
    unittest.main()
