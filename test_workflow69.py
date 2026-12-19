from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from threading import Barrier
import unittest

from workflow69 import WorkflowStore
from workflow_dispatch69 import run_workflow, workflow_edit


def step(step_id, kind="emit", text=None, **fields):
    return {"id": step_id, "type": kind, "text": step_id if text is None else text, **fields}


class WorkflowTests(unittest.TestCase):
    def test_bound_reply(self):
        self.save([step("ask","prompt","Name?",save_as="who"),
                   step("route","decide","Confirm {who}",save_as="choice",cases={"yes":[]}),
                   step("out",text="{who} {choice}",when={"field":"choice","equals":"yes"})])
        a=self.run_flow()
        b=self.resume(a["resume"],"Ada {choice}")
        self.assertEqual(b["question"],"Confirm Ada {choice}")
        self.store=WorkflowStore(self.path)
        with self.assertRaises(ValueError):
            self.resume(b["resume"],"no")
        self.assertEqual(self.resume(b["resume"],"yes")["outputs"],["Ada {choice} yes"])

    def test_reserved_fields(self):
        ask=step("ask","prompt",save_as="answer")
        self.save([ask])
        with self.assertRaises(ValueError):
            self.run_flow(answer="fake")
        with self.assertRaises(ValueError):
            self.save([ask],{"answer":"fake"})
        for extra in [step("other","prompt",save_as="answer"),step("out",save_as="x"),
                      step("other","prompt",save_as="password"),step("other","prompt",save_as="a.b")]:
            with self.assertRaises(ValueError):
                self.save([ask,extra])

    def test_binding_rollback(self):
        self.save([step("ask","prompt",save_as="answer"),step("out",text="ghp_{answer}")])
        a=self.run_flow()
        with self.assertRaises(ValueError):
            self.resume(a["resume"],"abc"*8)
        self.assertEqual(self.resume(a["resume"],"ok")["outputs"],["ghp_ok"])

    def test_edit_cannot_shadow_default(self):
        self.save([step("route","decide",cases={"yes":[]})],{"answer":"fixed"})
        with self.assertRaises(ValueError):
            self.edit("add_case",case="no",steps=[step("ask","prompt",save_as="answer")])
        self.assertEqual(self.run_flow()["options"],["yes"])

    def test_render_guard_in_package(self):
        from workflow69 import _render
        with self.assertRaises(ValueError):
            _render('ghp_{answer}',{'answer':'abc'*8})

    def test_tool_lookup_pinned_across_restart(self):
        from team_gov67 import TeamGovStore
        team=TeamGovStore(self.root/'team.db')
        team.register_bot(bot_id='owner',name='Owner')
        team.register_bot(bot_id='peer',name='Peer',soul='private')
        team.register_engine(instance_id='local',name='Local',models=['blue','green'])
        self.store=WorkflowStore(self.path,team_store=team)
        self.save([dict(id='a',type='tool',tool='list_bots',save_as='names'),
                   step('b','prompt','Filter?',save_as='filter'),
                   dict(id='c',type='tool',tool='list_models',args={'search':'{filter}'},save_as='models'),
                   step('d',text='{names} {models}')])
        paused=self.run_flow()
        team.register_bot(bot_id='late',name='Late')
        self.store=WorkflowStore(self.path)
        with self.assertRaises(ValueError):
            self.resume(paused['resume'],'blue')
        self.store=WorkflowStore(self.path,team_store=team)
        result=self.resume(paused['resume'],'blue')
        self.assertEqual(result['outputs'],['["Peer"] ["blue"]'])
        with self.assertRaises(ValueError):
            self.resume(paused['resume'],'blue')

    def test_no_tool_escalation(self):
        tool=dict(id='a',type='tool',tool='list_bots',save_as='names')
        for extra in [dict(tool='create_bot'),dict(args={'caller_bot':'peer'}),
                      dict(args={'search':'x'}),dict(args=None),dict(save_as='password')]:
            with self.assertRaises(ValueError):
                self.save([dict(tool,**extra)])
        self.save([dict(tool,when=False),step('out')])
        self.assertEqual(self.run_flow()['outputs'],['out'])

    def test_tool_rejects_unsafe_result(self):
        class Unsafe:
            def list_bots(self, *, caller_bot):
                return {'bots':[{'name':'ghp_'+'A'*32}]}
        self.store=WorkflowStore(self.path,team_store=Unsafe())
        self.save([dict(id='a',type='tool',tool='list_bots',save_as='names')])
        with self.assertRaisesRegex(ValueError,'workflow lookup failed'):
            self.run_flow()

    def setUp(self):
        self.root = Path(mkdtemp())
        self.path = self.root / "workflow.sqlite3"
        self.store = WorkflowStore(self.path)

    def save(self, steps, defaults=None):
        return self.store.save_workflow("owner", "plan", steps, defaults or {})

    def run_flow(self, caller="owner", **args):
        return run_workflow({"name": "plan", "args": args}, store=self.store, caller_bot=caller)

    def resume(self, handle, response, caller="owner"):
        return run_workflow({"resume": handle, "response": response}, store=self.store,
                            caller_bot=caller)

    def edit(self, action, caller="owner", **fields):
        return workflow_edit(dict(name="plan", action=action, **fields), store=self.store,
                             caller_bot=caller)

    def test_dispatch_restart_and_version_pin(self):
        self.save([
            step("before", text="Hi {name}"),
            step("question", "prompt", "Proceed with {name}?"),
            step("choice", "decide", "Which route?", cases={
                "left": [step("nested", "decide", "Confirm route?", cases={
                    "yes": [step("left-output", text="{count} paths")],
                })],
                "right": [],
            }),
            step("finish", text="{{done}}", when={"field": "enabled", "equals": True}),
        ], {"name": "default", "enabled": True, "count": 2})
        first = self.run_flow(name="Ada")
        self.assertEqual((first["status"], first["question"], first["version"]),
                         ("paused", "Proceed with Ada?", 1))
        self.save([step("edition-two")])
        self.store = WorkflowStore(self.path)
        second = self.resume(first["resume"], "continue")
        self.assertEqual(second["options"], ["left", "right"])
        with self.assertRaises(ValueError):
            self.resume(first["resume"], "continue")
        with self.assertRaises(ValueError):
            self.resume(second["resume"], "invalid")
        third = self.resume(second["resume"], "left")
        self.assertEqual(third["options"], ["yes"])
        self.assertEqual(self.resume(third["resume"], "yes"),
                         {"status": "completed", "version": 1,
                          "outputs": ["Hi Ada", "2 paths", "{done}"]})
        self.assertEqual(self.run_flow()["outputs"], ["edition-two"])

    def test_conditions_are_explicit_and_type_strict(self):
        self.save([
            step("never", when=False),
            step("missing", when={"field": "absent", "equals": None}),
            step("wrong-type", when={"field": "number", "equals": {"a": [True]}}),
            step("exact", when={"field": "number", "equals": {"b": None, "a": [1]}}),
            step("empty-arg", text="[{label}]"),
            step("yes", when=True),
        ], {"number": {"a": [1], "b": None}, "label": ""})
        self.assertEqual(self.run_flow()["outputs"], ["exact", "[]", "yes"])

    def test_owner_and_workspace_isolation(self):
        self.save([step("question", "prompt")])
        handle = self.run_flow()["resume"]
        with self.assertRaises(ValueError):
            self.run_flow(caller="visitor")
        with self.assertRaises(ValueError):
            self.edit("set_when", caller="visitor", step="question", when=False)
        self.store.save_workflow("visitor", "plan", [step("visitor-output")], {})
        self.assertEqual(self.run_flow(caller="visitor")["outputs"], ["visitor-output"])
        with self.assertRaises(ValueError):
            self.resume(handle, "continue", caller="visitor")
        other = WorkflowStore(self.root / "other.sqlite3")
        with self.assertRaises(ValueError):
            other.resume_workflow("owner", handle, "continue")
        with self.assertRaises(ValueError):
            other.run_workflow("owner", "plan", {})
        self.assertEqual(self.resume(handle, "continue")["status"], "completed")

    def test_two_connections_resume_once(self):
        self.save([step("first", "prompt"), step("second", "prompt")])
        handle = self.run_flow()["resume"]
        stores = (self.store, WorkflowStore(self.path))
        ready = Barrier(len(stores))

        def compete(store):
            ready.wait(timeout=5)
            try:
                return store.resume_workflow("owner", handle, "continue")
            except ValueError:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(compete, stores))
        self.assertEqual(results.count(None), 1)
        winner = next(result for result in results if result)
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM workflow69_pauses").fetchone()[0], 1)
        self.assertEqual(self.resume(winner["resume"], "continue")["status"], "completed")

    def test_resume_rolls_back_on_insert_failure(self):
        self.save([step("first", "prompt"), step("second", "prompt")])
        first = self.run_flow()
        with closing(sqlite3.connect(self.path, isolation_level=None)) as db:
            db.execute("PRAGMA journal_mode=PERSIST")
            db.execute("""CREATE TRIGGER fail_insert BEFORE INSERT ON workflow69_pauses
                BEGIN SELECT RAISE(ABORT, 'injected failure'); END""")
            with self.assertRaises(sqlite3.IntegrityError):
                self.resume(first["resume"], "continue")
            self.assertEqual(db.execute("SELECT waiting FROM workflow69_pauses").fetchall(), [("first",)])
            db.execute("DROP TRIGGER fail_insert")
        self.assertEqual(self.resume(first["resume"], "continue")["step"], "second")

    def test_edits_atomic_latest_only_and_pinned_run(self):
        self.save([step("choice", "decide", cases={"yes": [step("original")]})])
        pinned = self.run_flow()
        added = self.edit("add_case", case="extra", steps=[step("new")])
        for invalid in (
            dict(case="duplicate", steps=[step("original")]),
            dict(case="extra", steps=[step("other")]),
            dict(case="new", decide=None, steps=[step("other")]),
        ):
            with self.assertRaises(ValueError):
                self.edit("add_case", **invalid)
        with self.assertRaises(ValueError):
            self.edit("set_when", step="original", when={"field": "flag", "equals": True, "extra": 1})
        self.assertEqual(self.run_flow()["version"], added["version"])
        with self.assertRaises(ValueError):
            self.resume(pinned["resume"], "extra")
        self.assertEqual(self.resume(pinned["resume"], "yes")["outputs"], ["original"])
        removed = self.edit("remove_case", decide="choice", case="yes")
        with self.assertRaises(ValueError):
            self.edit("remove_case", case="extra")
        with self.assertRaises(ValueError):
            self.edit("undo", undo=added["undo"])
        self.store.save_workflow("visitor", "plan", [step("own")], {})
        with self.assertRaises(ValueError):
            self.edit("undo", caller="visitor", undo=removed["undo"])
        restored = self.edit("undo", undo=removed["undo"])
        self.assertEqual(restored["version"], removed["version"] + 1)
        self.assertEqual(self.run_flow()["options"], ["yes", "extra"])
        for invalid in (removed, added):
            with self.assertRaises(ValueError):
                self.edit("undo", undo=invalid["undo"])
        edited = self.edit("set_when", step="choice", when=False)
        self.assertEqual(self.run_flow()["outputs"], [])
        self.save([step("replace")])
        with self.assertRaises(ValueError):
            self.edit("undo", undo=edited["undo"])

    def test_multiple_decisions_require_step_id(self):
        self.save([step("one", "decide", cases={"continue": [
            step("two", "decide", cases={"pass": []}),
        ]})])
        with self.assertRaises(ValueError):
            self.edit("add_case", case="extra", steps=[step("new")])
        self.edit("add_case", decide="two", case="extra", steps=[step("new")])
        one = self.run_flow()
        two = self.resume(one["resume"], "continue")
        self.assertEqual(two["options"], ["pass", "extra"])
        self.assertEqual(self.resume(two["resume"], "extra")["outputs"], ["new"])

    def test_edit_rolls_back_on_write_failure(self):
        self.save([step("original")])
        with closing(sqlite3.connect(self.path, isolation_level=None)) as db:
            db.execute("PRAGMA journal_mode=PERSIST")
            db.execute("""CREATE TRIGGER fail_edit BEFORE INSERT ON workflow69_versions
                BEGIN SELECT RAISE(ABORT, 'injected failure'); END""")
            with self.assertRaises(sqlite3.IntegrityError):
                self.edit("set_when", step="original", when=False)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM workflow69_versions").fetchone()[0], 1)
            db.execute("DROP TRIGGER fail_edit")
        self.assertEqual(self.run_flow()["outputs"], ["original"])

    def test_handles_only_hashed_in_database_and_errors_are_generic(self):
        self.save([step("question", "prompt")])
        edit_handle = self.edit("set_when", step="question", when=True)["undo"]
        run_handle = self.run_flow()["resume"]
        with closing(sqlite3.connect(self.path)) as db:
            for table, column, handle in (
                ("workflow69_pauses", "digest", run_handle),
                ("workflow69_versions", "undo_digest", edit_handle),
            ):
                rows = db.execute(f"SELECT {column} FROM {table}").fetchall()
                self.assertIn((hashlib.sha256(handle.encode()).hexdigest(),), rows)
        for file in self.root.iterdir():
            if file.is_file():
                self.assertFalse(run_handle.encode() in file.read_bytes())
                self.assertFalse(edit_handle.encode() in file.read_bytes())
        with self.assertRaises(ValueError) as error:
            self.resume(run_handle, "ok", caller="visitor")
        self.assertFalse(run_handle in str(error.exception))

    def test_rejects_nested_credentials_and_assembled_credentials(self):
        self.save([step("question", "prompt")])
        fake = "sk-" + "Local89Synthetic47"
        for payload in (
            {"a": [{fake: "normal"}]}, {"a": [{"b": fake}]}, {"a": [{"api_key": "short"}]},
            {"a": [{"ＡＰＩ_ＫＥＹ": "short"}]},
        ):
            with self.assertRaises(ValueError) as error:
                self.run_flow(**payload)
            self.assertFalse(fake in str(error.exception))
            with self.assertRaises(ValueError):
                self.save([step("ok")], payload)
        self.save([step("assembled", text="sk-{part}")])
        with self.assertRaises(ValueError):
            self.run_flow(part="Local89Synthetic47")
        self.save([step("response", "prompt")])
        handle = self.run_flow()["resume"]
        with self.assertRaises(ValueError):
            self.resume(handle, fake)
        self.assertEqual(self.resume(handle, "continue")["status"], "completed")
        for file in self.root.iterdir():
            if file.is_file():
                self.assertFalse(fake.encode() in file.read_bytes())

    def test_invalid_paths_definitions_and_args(self):
        for path in ("", "  ", ":MEMORY:", "file:work.db", "file:///work.db", "../outside.db",
                     r"..\outside.db", r".. \outside.db", "work.db:stream", "NUL", self.root):
            with self.assertRaises(ValueError):
                WorkflowStore(path)
        for invalid in (
            [], [step("x"), step("x")], [step("x", "script")], [step("x", "network")],
            [step("x", command="offline")], [step("x", when=1)], [step("x", "decide", cases={})],
            [step("x", "decide", cases={"a": [step("x")]})],
            [step("x", text="{x.__class__}")], [step("x", text="{x!r}")],
            [step("x", text="{bad")], [step("x", text="\ud800")],
            [step(f"s{i}") for i in range(257)],
        ):
            with self.assertRaises(ValueError):
                self.save(invalid)
        self.save([step("valid")])
        cyclic = []
        cyclic.append(cyclic)
        for value in (float("nan"), float("inf"), object(), cyclic, (1,), {False: "x"},
                      "\x00", ["字" * 10000] * 10, [0] * 270000):
            with self.assertRaises(ValueError):
                self.run_flow(value=value)
        self.assertEqual(self.run_flow()["version"], 1)
        with self.assertRaises(ValueError):
            self.store.save_workflow("owner", "plan", [step("ok")], None)

    def test_journal_mode_is_persist(self):
        # Patch-free test harness can exercise this via the store connection directly.
        with self.store._transaction() as db:
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "persist")
        self.assertTrue(Path(str(self.path) + "-journal").is_file())


if __name__ == "__main__":
    unittest.main()

