import unittest
from unittest.mock import Mock
from trigger_dispatch64 import delete_trigger, trigger, trigger_info


class Dispatch64(unittest.TestCase):
    def setUp(self):
        self.store = Mock()

    def test_ownership_and_for_bot_id(self):
        with self.assertRaises(PermissionError):
            trigger(
                {"action": "pause", "trigger_id": "t1", "for_bot_id": "other-bot"},
                store=self.store,
                caller_workspace="ws1",
                caller_bot="bot-a",
                is_supervisor=False,
            )
        self.store.pause.assert_not_called()

        trigger(
            {"action": "pause", "trigger_id": "t1", "for_bot_id": "other-bot"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="chief",
            is_supervisor=True,
        )
        self.store.pause.assert_called_once_with(workspace="ws1", bot_id="other-bot", trigger_id="t1")

    def test_info_script_events_and_delete(self):
        script_spec = trigger_info(
            {"action": "script"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="bot-a",
        )
        self.assertTrue(script_spec["returns_none_to_skip"])
        self.assertEqual(script_spec["cost_when_none"], 0)

        ev_none = trigger_info(
            {"action": "events", "app": "gmail"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="bot-a",
        )
        self.assertEqual(ev_none, {"configured": False, "events": []})

        delete_trigger(
            {"trigger_id": "t1"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="bot-a",
        )
        self.store.delete.assert_called_once_with(workspace="ws1", bot_id="bot-a", trigger_id="t1")

    def test_reject_unknown_and_bad_types(self):
        for bad in (
            {"action": "create", "when": "schedule", "name": "n", "instructions": "i", "workspace": "ws-evil"},
            {"action": "pause", "trigger_id": "t1", "schedule": {"type": "once"}},
            {"action": "create", "when": "cron", "name": "n", "instructions": "i"},
            {"action": "create", "when": "schedule", "name": "n", "instructions": "i", "overlap": "all"},
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                trigger(bad, store=self.store, caller_workspace="ws1", caller_bot="bot-a")


if __name__ == "__main__":
    unittest.main()
