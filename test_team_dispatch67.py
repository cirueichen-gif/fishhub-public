import unittest

import team_dispatch67 as d


class _RecorderStore:
    def __init__(self):
        self.calls = []

    def list_models(self, **kw):
        self.calls.append(("list_models", kw))
        return {"current": None, "engines": []}

    def propose_model(self, **kw):
        self.calls.append(("propose_model", kw))
        return {"status": "applied", "proposalId": "p1"}

    def list_bots(self, **kw):
        self.calls.append(("list_bots", kw))
        return {"bots": []}

    def create_bot(self, **kw):
        self.calls.append(("create_bot", kw))
        return {"botId": "b1"}

    def propose_profile(self, **kw):
        self.calls.append(("propose_profile", kw))
        return {"status": "applied"}

    def propose_bot_deletion(self, **kw):
        self.calls.append(("propose_bot_deletion", kw))
        return {"status": "applied"}

    def list_team_setup(self, *, is_chief, is_person):
        self.calls.append(("list_team_setup", {}))
        return {"teams": [], "bots": [], "instances": []}

    def list_team_library(self, *, is_chief, is_person):
        self.calls.append(("list_team_library", {}))
        return {"templates": []}

    def propose_team_setup(self, **kw):
        self.calls.append(("propose_team_setup", kw))
        return {"status": "applied"}

    def app_settings(self, **kw):
        self.calls.append(("app_settings", kw))
        return {"ok": True}


class TeamDispatch67Tests(unittest.TestCase):
    def test_permissions_and_strict_booleans(self):
        st = _RecorderStore()
        with self.assertRaises(PermissionError):
            d.create_bot({"name": "Helper"}, store=st, caller_bot="b1")
        with self.assertRaises(PermissionError):
            d.propose_model(
                {"for_bot_id": "b2", "model_selection": {"instanceId": "ag", "model": "gemini-4-neon"}, "reason": "switch"},
                store=st,
                caller_bot="b1",
            )
        with self.assertRaises(PermissionError):
            d.propose_profile(
                {"for_bot_id": "b2", "title": "New", "reason": "r"},
                store=st,
                caller_bot="b1",
            )
        with self.assertRaises(PermissionError):
            d.list_team_setup({}, store=st, caller_bot="b1")
        with self.assertRaises(PermissionError):
            d.app_settings({"action": "set", "id": "x", "value": "y"}, store=st, caller_bot="b1")
        for bad_bool in ("false", 1, 0, "true"):
            with self.subTest(bad_bool=bad_bool), self.assertRaises(ValueError):
                d.create_bot({"name": "Helper"}, store=st, caller_bot="chief", is_chief=bad_bool)
            with self.subTest(bad_bool=bad_bool), self.assertRaises(ValueError):
                d.propose_profile(
                    {"notifications": bad_bool, "reason": "r"},
                    store=st,
                    caller_bot="b1",
                )

    def test_validation_and_forwarding(self):
        st = _RecorderStore()
        with self.assertRaises(ValueError):
            d.propose_profile({"reason": "no fields"}, store=st, caller_bot="b1")
        with self.assertRaises(ValueError):
            d.propose_bot_deletion({"bot_id": "chief", "reason": "self"}, store=st, caller_bot="chief", is_chief=True)
        with self.assertRaises(ValueError):
            d.propose_team_setup({"operations": [], "reason": "empty"}, store=st, caller_bot="chief", is_chief=True)
        with self.assertRaises(ValueError):
            d.app_settings({"action": "show_card", "card": "bad"}, store=st)

        res = d.propose_team_setup(
            {"newTeams": ["Ops"], "operations": [{"op": "create_bot", "name": "Ops1"}], "reason": "init"},
            store=st,
            caller_bot="chief",
            is_chief=True,
        )
        self.assertEqual(res["status"], "applied")
        self.assertEqual(st.calls[-1][0], "propose_team_setup")


if __name__ == "__main__":
    unittest.main()
