import unittest

import collab_dispatch68 as d


class _RecorderStore:
    def __init__(self):
        self.calls = []

    def coordinate_bots(self, **kw):
        self.calls.append(("coordinate_bots", kw))
        return {"assignments": [{"assignmentId": "a1", "status": "queued"}], "reused": False}

    def burst(self, **kw):
        self.calls.append(("burst", kw))
        return {"burstId": "bu1", "status": "pending", "partCount": len(kw["items"])}

    def approve_burst(self, **kw):
        self.calls.append(("approve_burst", kw))
        return {"burstId": kw["burst_id"], "status": "approved", "alreadyApproved": False}

    def decline_burst(self, **kw):
        self.calls.append(("decline_burst", kw))
        return {"burstId": kw["burst_id"], "status": "declined"}

    def list_assignments(self, **kw):
        self.calls.append(("list_assignments", kw))
        return {"assignments": []}

    def get_assignment(self, **kw):
        self.calls.append(("get_assignment", kw))
        return {"assignmentId": kw["assignment_id"]}

    def complete_assignment(self, **kw):
        self.calls.append(("complete_assignment", kw))
        return {"status": kw["status"]}


class CollabDispatch68Tests(unittest.TestCase):
    def setUp(self):
        self.store = _RecorderStore()

    def test_validation_strict_booleans_and_permissions(self):
        st = self.store
        for bad_bool in ("true", "false", 1, 0, []):
            with self.subTest(bad=bad_bool), self.assertRaises(ValueError):
                d.coordinate_bots(
                    {"bot_ids": ["b1"], "message": "hi"},
                    store=st,
                    caller_bot="a",
                    is_chief=bad_bool,
                )
            with self.subTest(bad_consult=bad_bool), self.assertRaises(ValueError):
                d.coordinate_bots(
                    {"bot_ids": ["b1"], "message": "hi", "consult": bad_bool},
                    store=st,
                    caller_bot="a",
                )
            with self.subTest(bad_app_bool=bad_bool), self.assertRaises(ValueError):
                d.burst(
                    {"task": "t", "instructions": "i", "items": ["x", "y"]},
                    store=st,
                    caller_bot="a",
                    is_person=bad_bool,
                )
            with self.subTest(bad_complete_bool=bad_bool), self.assertRaises(ValueError):
                d.approve_burst({"burst_id": "bu1"}, store=st, caller_bot="p", is_person=bad_bool)

        with self.assertRaises(PermissionError):
            d.approve_burst({"burst_id": "bu1"}, store=st, caller_bot="a")
        with self.assertRaises(PermissionError):
            d.decline_burst({"burst_id": "bu1"}, store=st, caller_bot="a")

    def test_validation_limits_and_forwarding(self):
        st = self.store
        bad_coordinate = [
            {},
            {"bot_ids": [], "message": "hi"},
            {"bot_ids": ["a"], "message": "hi"},
            {"bot_ids": ["b1", "b1"], "message": "hi"},
            {"bot_ids": ["b1", "b2", "b3", "b4", "b5"], "message": "hi"},
            {"bot_ids": ["b1"], "message": ""},
            {"bot_ids": ["b1"], "message": "hi", "extra": 1},
            {"bot_ids": ["b1"], "message": "hi", "reply": "later"},
            {"bot_ids": ["b1"], "message": "hi", "consult": True, "rework": True},
            {"bot_ids": ["b1"], "message": "hi", "thread": "new"},
            {"bot_ids": ["b1"], "message": "hi", "files": ["../x"]},
            {"bot_ids": ["b1"], "message": "hi", "files": ["/abs/x"]},
            {"bot_ids": ["b1"], "message": "hi", "files": ["C:/x"]},
            {"bot_ids": ["b1"], "message": "hi", "files": [r"a\..\x"]},
            {"bot_ids": ["b1"], "message": "hi", "files": ["a.txt"] * 6},
            {"bot_ids": ["b1"], "message": "x" * 12001},
        ]
        for args in bad_coordinate:
            with self.subTest(args=args), self.assertRaises(ValueError):
                d.coordinate_bots(args, store=st, caller_bot="a")

        bad_burst = [
            {},
            {"task": "t", "instructions": "i", "items": ["only one"]},
            {"task": "t", "instructions": "i", "items": [str(i) for i in range(33)]},
            {"task": "", "instructions": "i", "items": ["x", "y"]},
            {"task": "t", "instructions": "", "items": ["x", "y"]},
            {"task": "t", "instructions": "i", "items": ["x", ""]},
            {"task": "t", "instructions": "i", "items": ["x", "y"], "extra": True},
        ]
        for args in bad_burst:
            with self.subTest(args=args), self.assertRaises(ValueError):
                d.burst(args, store=st, caller_bot="a")

        res = d.coordinate_bots(
            {"bot_ids": ["b1", "b2"], "message": "do it", "files": ["a/b.txt"], "thread": "new", "title": "Job"},
            store=st,
            caller_bot="a",
            is_chief=True,
        )
        self.assertEqual(res["assignments"][0]["assignmentId"], "a1")
        name, kw = st.calls[-1]
        self.assertEqual(name, "coordinate_bots")
        self.assertEqual(kw["files"], ["a/b.txt"])
        self.assertEqual(kw["thread"], "new")
        self.assertEqual(kw["title"], "Job")
        self.assertEqual(kw["reply"], "resume")
        self.assertIs(kw["in_my_folder"], True)

        br = d.burst({"task": "t", "instructions": "i", "items": ["x", "y"]}, store=st, caller_bot="a")
        self.assertEqual(br["partCount"], 2)
        self.assertEqual(st.calls[-1][0], "burst")

        ap = d.approve_burst({"burst_id": "bu1"}, store=st, caller_bot="person", is_person=True)
        self.assertEqual(ap["status"], "approved")
        de = d.decline_burst({"burst_id": "bu1"}, store=st, caller_bot="person", is_person=True)
        self.assertEqual(de["status"], "declined")

        with self.assertRaises(ValueError):
            d.list_assignments({"status": "bogus"}, store=st, viewer_bot="a")
        d.list_assignments({"status": "queued"}, store=st, viewer_bot="a")
        d.get_assignment({"assignment_id": "a1"}, store=st, viewer_bot="a")
        with self.assertRaises(ValueError):
            d.complete_assignment({"assignment_id": "a1", "status": "queued", "summary": "s"}, store=st, caller_bot="b1")
        d.complete_assignment({"assignment_id": "a1", "status": "completed", "summary": "done"}, store=st, caller_bot="b1")
        self.assertEqual(st.calls[-1][0], "complete_assignment")


if __name__ == "__main__":
    unittest.main()
