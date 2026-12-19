import unittest
import workflow_dispatch69 as d


class Recorder:
    def run_workflow(self, *, name, args, caller_bot):
        return name, args, caller_bot

    def resume_workflow(self, *, resume, response, caller_bot):
        return resume, response, caller_bot

    def workflow_edit(self, *, name, action, caller_bot, **kw):
        return action, kw


class Dispatch69(unittest.TestCase):
    def test_start_resume(self):
        kw = dict(store=Recorder(), caller_bot="a")
        self.assertEqual(d.run_workflow(dict(name="plan"), **kw), ("plan", {}, "a"))
        self.assertEqual(d.run_workflow(dict(resume="r", response="go"), **kw), ("r", "go", "a"))
        for bad in [dict(name="plan", caller_bot="b"), dict(name="plan", args=None),
                    dict(name="plan", resume="r", response="go"), dict(resume="r"), {}]:
            with self.assertRaises(ValueError):
                d.run_workflow(bad, **kw)

    def test_edits(self):
        kw = dict(store=Recorder(), caller_bot="a")
        for action, fields in [("undo", dict(undo="u")), ("set_when", dict(step="x", when=False)),
                               ("add_case", dict(case="ok", steps=[{}])), ("remove_case", dict(case="ok"))]:
            request = dict(name="plan", action=action, **fields)
            self.assertEqual(d.workflow_edit(request, **kw), (action, fields))
            with self.assertRaises(ValueError):
                d.workflow_edit(dict(request, caller_bot="b"), **kw)
            with self.assertRaises(ValueError):
                d.workflow_edit(dict(name="plan", action=action), **kw)
