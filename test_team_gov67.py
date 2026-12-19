import ast
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
import sys
from tempfile import mkdtemp
import threading
import unittest

import team_dispatch67 as d
from team_gov67 import TeamGovStore, contains_secret, validate_db_path


class MutableClock:
    def __init__(self, current):
        self.current = current

    def __call__(self):
        return self.current


class TeamGov67Tests(unittest.TestCase):

    def test_store_permission_defaults(self):
        for action, fields in [('set',dict(setting_id='ui.x',value='v')),('set_theme',dict(theme='ocean')),('add_theme_asset',dict(path='assets/a.png')),('undo_theme',dict(steps=1))]:
            with self.subTest(action=action), self.assertRaises(PermissionError):
                self.store.app_settings(action=action,caller_bot='b1',**fields)
            for flags in [dict(is_person=None,is_chief=None),dict(is_person=True,is_chief=None)]:
                with self.subTest(action=action,flags=flags), self.assertRaises(ValueError):
                    self.store.app_settings(action=action,caller_bot='b1',**fields,**flags)
        with self.assertRaises(PermissionError):
            self.store.list_team_setup()
        with self.assertRaises(PermissionError):
            self.store.create_bot(caller_bot='b1',name='Blocked')

    def test_sensitive_ids_fail_closed(self):
        sample='ghp_'+'Q'*36
        self.assertTrue(contains_secret(sample))
        for method,args in [(d.app_settings,dict(action='get',id=sample)),(d.propose_profile,dict(for_bot_id=sample,name='New',reason='test'))]:
            with self.subTest(method=method.__name__):
                with self.assertRaises(ValueError) as err:
                    method(args,store=self.store,caller_bot='chief',is_chief=True)
                self.assertFalse(sample in str(err.exception))

    def test_unknown_op_never_echoes(self):
        original = self.store.app_settings(action='doctor')['counts']
        for sample in ('ghp_'+'Q'*36,'invalid-operation','bad' + chr(0x200b) + 'name',chr(0xff21)*12):
            for direct, pending in ((False,False),(True,False),(False,True),(True,True)):
                with self.subTest(direct=direct,pending=pending):
                    kw=dict(caller_bot='chief',is_chief=True,require_approval=pending)
                    args=dict(operations=[dict(op=sample)],reason='validation')
                    with self.assertRaises(ValueError) as err:
                        if direct:
                            self.store.propose_team_setup(**args,**kw)
                        else:
                            d.propose_team_setup(args,store=self.store,**kw)
                    self.assertFalse(sample in str(err.exception))
                    self.assertEqual(original,self.store.app_settings(action='doctor')['counts'])

    def setUp(self):
        self.clock = MutableClock(datetime(2026, 12, 15, 9, 30, 0, tzinfo=timezone.utc))
        self.tmp_dir = Path(mkdtemp())
        self.db_path = self.tmp_dir / "team_gov67.sqlite3"
        self.store = TeamGovStore(self.db_path, clock=self.clock)
        self.store.register_engine(
            instance_id="ag",
            name="Antigravity Primary",
            driver_kind="api",
            state="ready",
            models=["gemini-4-neon", "claude-sonnet-5.5", "gpt-6.2-sol"],
            effort_levels=["low", "medium", "high"],
        )
        self.store.register_engine(
            instance_id="offline_eng",
            name="Offline Local",
            driver_kind="local",
            state="disabled",
            models=["local-7b"],
            effort_levels=[],
        )
        self.store.register_bot(
            bot_id="chief",
            name="ChiefBot",
            role="Chief of Staff",
            chief_of_staff=True,
            model_selection={"instanceId": "ag", "model": "gemini-4-neon", "effort": "high"},
        )
        self.store.register_bot(
            bot_id="b1",
            name="WorkerOne",
            role="Engineer",
            title="Memory Engineer",
            model_selection={"instanceId": "ag", "model": "claude-sonnet-5.5"},
        )

    def test_connection_cleanup_on_setup_failure(self):
        from unittest.mock import patch

        class Probe(sqlite3.Connection):
            closes = 0

            def execute(self, sql, *args):
                if sql == broken:
                    raise sqlite3.OperationalError("setup interrupted")
                if broken == "mode mismatch" and sql == "PRAGMA journal_mode=PERSIST":
                    return super().execute("SELECT 'delete'")
                return super().execute(sql, *args)

            def close(self):
                self.closes += 1
                super().close()

        for broken in ("PRAGMA journal_mode=PERSIST", "PRAGMA busy_timeout=30000",
                       "PRAGMA foreign_keys=ON", "mode mismatch"):
            with self.subTest(stage=broken):
                db = sqlite3.connect(self.db_path, factory=Probe)
                try:
                    with patch.object(sqlite3, "connect", return_value=db):
                        expected = RuntimeError if broken == "mode mismatch" else sqlite3.OperationalError
                        with self.assertRaises(expected):
                            self.store._connect()
                    self.assertEqual(db.closes, 1)
                    with self.assertRaises(sqlite3.ProgrammingError):
                        db.execute("SELECT 1")
                finally:
                    if not db.closes:
                        db.close()

    def test_db_path_validation_persist_mode_clock_reopen_and_headless(self):
        for bad in (
            "",
            "   ",
            ":memory:",
            ":MEMORY:",
            "file::memory:",
            "FILE:gov67.sqlite3",
            "bad\x00path.db",
            "../escape.sqlite3",
            str(self.tmp_dir),
            None,
            123,
            True,
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                validate_db_path(bad)
            with self.subTest(store_bad=bad), self.assertRaises(ValueError):
                TeamGovStore(bad)

        with self.assertRaises(ValueError):
            TeamGovStore(self.db_path, clock="not-callable")

        with self.assertRaises(ValueError):
            TeamGovStore(
                Path(mkdtemp()) / "naive.sqlite3",
                clock=lambda: datetime(2026, 12, 15, 9, 30, 0),
            )

        # Inspect the store connection. A separate sqlite3.connect has its own mode.
        con = self.store._connect()
        try:
            main = con.execute("PRAGMA database_list").fetchone()[2]
            self.assertTrue(self.db_path.samefile(main))
            mode = con.execute("PRAGMA journal_mode").fetchone()[0]
        finally:
            con.close()
        self.assertEqual(mode.lower(), "persist")

        # Verify headless: no tkinter imported and no GUI/HTTP server imports in Step 67 modules.
        self.assertNotIn("tkinter", sys.modules)
        base_dir = Path(__file__).resolve().parent
        forbidden = {"tkinter", "http", "socketserver", "flask", "fastapi", "webview"}
        for mod_name in ("team_gov67.py", "team_dispatch67.py"):
            tree = ast.parse((base_dir / mod_name).read_text(encoding="utf8"))
            imported = set()
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    imported.update(alias.name.split(".")[0] for alias in node.names)
                elif isinstance(node, ast.ImportFrom) and node.module:
                    imported.add(node.module.split(".")[0])
            self.assertEqual(imported & forbidden, set(), f"forbidden imports in {mod_name}: {imported & forbidden}")

        # Persistence across reopen
        reopened = TeamGovStore(self.db_path, clock=self.clock)
        bots = d.list_bots({}, store=reopened, caller_bot="chief")["bots"]
        self.assertEqual([b["id"] for b in bots], ["b1"])

    def test_list_models_and_propose_model_lifecycle_approval_and_undo(self):
        res_all = d.list_models({}, store=self.store, caller_bot="b1")
        self.assertEqual(res_all["current"], {"instanceId": "ag", "model": "claude-sonnet-5.5"})
        self.assertEqual([e["instanceId"] for e in res_all["engines"]], ["ag", "offline_eng"])

        # Case-insensitive search by instanceId, name, and model
        by_id = d.list_models({"search": "AG"}, store=self.store, caller_bot="b1")
        self.assertEqual([e["instanceId"] for e in by_id["engines"]], ["ag"])
        by_name = d.list_models({"search": "offline local"}, store=self.store)
        self.assertEqual([e["instanceId"] for e in by_name["engines"]], ["offline_eng"])
        by_model = d.list_models({"search": "GEMINI-4"}, store=self.store)
        self.assertEqual(len(by_model["engines"]), 1)
        self.assertEqual(by_model["engines"][0]["models"], ["gemini-4-neon"])

        # Self model change succeeds without chief/person
        p1 = d.propose_model(
            {
                "model_selection": {"instanceId": "ag", "model": "gpt-6.2-sol", "effort": "medium"},
                "reason": "test self switch",
            },
            store=self.store,
            caller_bot="b1",
        )
        self.assertEqual(p1["status"], "applied")
        self.assertEqual(self.store.get_bot("b1")["modelSelection"]["model"], "gpt-6.2-sol")

        # Undo restores previous model
        u1 = self.store.undo_proposal(p1["proposalId"])
        self.assertTrue(u1["undone"])
        self.assertEqual(self.store.get_bot("b1")["modelSelection"], {"instanceId": "ag", "model": "claude-sonnet-5.5"})
        with self.assertRaises(ValueError):
            self.store.undo_proposal(p1["proposalId"])

        # Permission denied for another bot without chief/person
        with self.assertRaises(PermissionError):
            d.propose_model(
                {
                    "for_bot_id": "chief",
                    "model_selection": {"instanceId": "ag", "model": "gpt-6.2-sol"},
                    "reason": "unauthorized",
                },
                store=self.store,
                caller_bot="b1",
            )

        # Invalid target, unavailable engine, undeclared model, undeclared effort -> fail with zero change
        for bad_args in (
            {"for_bot_id": "missing", "model_selection": {"instanceId": "ag", "model": "gpt-6.2-sol"}, "reason": "r"},
            {"model_selection": {"instanceId": "missing_eng", "model": "gpt-6.2-sol"}, "reason": "r"},
            {"model_selection": {"instanceId": "offline_eng", "model": "local-7b"}, "reason": "r"},
            {"model_selection": {"instanceId": "ag", "model": "nonexistent-model"}, "reason": "r"},
            {"model_selection": {"instanceId": "ag", "model": "gpt-6.2-sol", "effort": "extreme"}, "reason": "r"},
        ):
            with self.subTest(bad_args=bad_args), self.assertRaises(ValueError):
                d.propose_model(bad_args, store=self.store, caller_bot="chief", is_chief=True)
        self.assertEqual(self.store.get_bot("chief")["modelSelection"]["model"], "gemini-4-neon")

        # require_approval=True -> pending, then approve, then undo
        p2 = d.propose_model(
            {
                "for_bot_id": "b1",
                "model_selection": {"instanceId": "ag", "model": "gemini-4-neon", "effort": "high"},
                "reason": "upgrade b1",
            },
            store=self.store,
            caller_bot="chief",
            is_chief=True,
            require_approval=True,
        )
        self.assertEqual(p2["status"], "pending")
        self.assertEqual(self.store.get_bot("b1")["modelSelection"]["model"], "claude-sonnet-5.5")

        app2 = self.store.approve_proposal(p2["proposalId"])
        self.assertEqual(app2["status"], "applied")
        self.assertEqual(self.store.get_bot("b1")["modelSelection"]["model"], "gemini-4-neon")

        self.store.undo_proposal(p2["proposalId"])
        self.assertEqual(self.store.get_bot("b1")["modelSelection"]["model"], "claude-sonnet-5.5")

        # Pending proposal can also be cancelled via undo_proposal
        p3 = d.propose_model(
            {
                "for_bot_id": "b1",
                "model_selection": {"instanceId": "ag", "model": "gpt-6.2-sol"},
                "reason": "cancel test",
            },
            store=self.store,
            caller_bot="chief",
            is_chief=True,
            require_approval=True,
        )
        u3 = self.store.undo_proposal(p3["proposalId"])
        self.assertTrue(u3["wasPending"])
        with self.assertRaises(ValueError):
            self.store.approve_proposal(p3["proposalId"])

    def test_list_bots_create_bot_copy_from_and_stable_ordering(self):
        # Permission check
        with self.assertRaises(PermissionError):
            d.create_bot({"name": "Rogue"}, store=self.store, caller_bot="b1")

        # Create copying from chief must copy non-secret fields ONLY and NEVER copy chiefOfStaff
        c1 = d.create_bot(
            {
                "name": "AnalystA",
                "copy_from_bot_id": "chief",
                "instructions": "Run offline synthesis only.",
            },
            store=self.store,
            caller_bot="chief",
            is_chief=True,
        )
        bot_a = self.store.get_bot(c1["botId"])
        self.assertFalse(bot_a["chiefOfStaff"])
        self.assertEqual(bot_a["role"], "Chief of Staff")
        self.assertEqual(bot_a["modelSelection"]["model"], "gemini-4-neon")
        self.assertEqual(bot_a["instructions"], "Run offline synthesis only.")

        c2 = d.create_bot(
            {
                "name": "AnalystB",
                "role": "QA",
                "modelSelection": {"instanceId": "ag", "model": "gpt-6.2-sol"},
            },
            store=self.store,
            caller_bot="person1",
            is_person=True,
        )

        # Duplicate name (case-insensitive) rejected; missing copy_from rejected; >100 chars rejected
        with self.assertRaises(ValueError):
            d.create_bot({"name": "analysta"}, store=self.store, caller_bot="chief", is_chief=True)
        with self.assertRaises(ValueError):
            d.create_bot({"name": "X" * 101}, store=self.store, caller_bot="chief", is_chief=True)
        with self.assertRaises(ValueError):
            d.create_bot({"name": "ValidName", "copy_from_bot_id": "no_such_bot"}, store=self.store, caller_bot="chief", is_chief=True)

        # list_bots excludes caller_bot and preserves (seq ASC, id ASC)
        listed = d.list_bots({}, store=self.store, caller_bot="b1")["bots"]
        self.assertEqual([b["id"] for b in listed], ["chief", c1["botId"], c2["botId"]])
        self.assertNotIn("b1", [b["id"] for b in listed])

    def test_propose_profile_guardrails_and_undo(self):
        # Self update works
        p = d.propose_profile(
            {
                "title": "Senior Memory Engineer",
                "browserProfile": "isolated-profile",
                "notifications": False,
                "speakReplies": True,
                "reason": "update role details",
            },
            store=self.store,
            caller_bot="b1",
        )
        self.assertEqual(p["status"], "applied")
        b1 = self.store.get_bot("b1")
        self.assertEqual(b1["title"], "Senior Memory Engineer")
        self.assertEqual(b1["browserProfile"], "isolated-profile")
        self.assertFalse(b1["notifications"])
        self.assertTrue(b1["speakReplies"])

        # Cannot self-elevate chiefOfStaff via dispatch OR direct store call
        with self.assertRaises(ValueError):
            d.propose_profile({"chiefOfStaff": True, "reason": "escalate"}, store=self.store, caller_bot="b1")
        with self.assertRaises(ValueError):
            self.store.propose_profile(
                caller_bot="b1",
                for_bot_id="b1",
                updates={"chiefOfStaff": True},
                reason="direct escalate",
            )
        self.assertFalse(self.store.get_bot("b1")["chiefOfStaff"])

        # Cannot collide with existing active bot name
        with self.assertRaises(ValueError):
            d.propose_profile({"name": "ChiefBot", "reason": "collide"}, store=self.store, caller_bot="b1")

        # Undo restores previous profile completely
        self.store.undo_proposal(p["proposalId"])
        b1_after = self.store.get_bot("b1")
        self.assertEqual(b1_after["title"], "Memory Engineer")
        self.assertIsNone(b1_after["browserProfile"])
        self.assertTrue(b1_after["notifications"])
        self.assertFalse(b1_after["speakReplies"])

        # Pending profile proposal -> approve -> undo
        p_pend = d.propose_profile(
            {"for_bot_id": "b1", "description": "Pending bio", "reason": "review bio"},
            store=self.store,
            caller_bot="chief",
            is_chief=True,
            require_approval=True,
        )
        self.assertEqual(p_pend["status"], "pending")
        self.assertIsNone(self.store.get_bot("b1")["description"])
        self.store.approve_proposal(p_pend["proposalId"])
        self.assertEqual(self.store.get_bot("b1")["description"], "Pending bio")
        self.store.undo_proposal(p_pend["proposalId"])
        self.assertIsNone(self.store.get_bot("b1")["description"])

        # Direct store strict boolean enforcement
        for bad_bool in ("true", "false", 1, 0):
            with self.subTest(direct_bad_bool=bad_bool), self.assertRaises(ValueError):
                self.store.create_bot(caller_bot="chief", name="StrictBoolBot", is_chief=bad_bool)

    def test_propose_bot_deletion_guards_soft_delete_and_undo(self):
        # Non-chief/non-person rejected
        with self.assertRaises(PermissionError):
            d.propose_bot_deletion({"bot_id": "b1", "reason": "bye"}, store=self.store, caller_bot="other")

        # Cannot delete self (via dispatch and direct store call)
        with self.assertRaises(ValueError):
            d.propose_bot_deletion({"bot_id": "chief", "reason": "self"}, store=self.store, caller_bot="chief", is_chief=True)
        with self.assertRaises(ValueError):
            self.store.propose_bot_deletion(caller_bot="chief", bot_id="chief", reason="self", is_chief=True)

        # Cannot delete chiefOfStaff even when caller is person
        with self.assertRaises(ValueError):
            d.propose_bot_deletion(
                {"bot_id": "chief", "reason": "remove chief"},
                store=self.store,
                caller_bot="person1",
                is_person=True,
            )

        # Soft delete b1 succeeds and retains audit record
        del_res = d.propose_bot_deletion(
            {"bot_id": "b1", "reason": "retire worker"},
            store=self.store,
            caller_bot="chief",
            is_chief=True,
        )
        self.assertEqual(del_res["status"], "applied")
        self.assertTrue(del_res["deleted"])
        self.assertIsNone(self.store.get_bot("b1"))
        self.assertEqual(d.list_bots({}, store=self.store, caller_bot="chief")["bots"], [])

        audit_row = self.store.get_bot("b1", include_deleted=True)
        self.assertTrue(audit_row["deleted"])
        self.assertEqual(audit_row["deletedReason"], "retire worker")

        # Soft-deleted bot cannot be mutated or copied
        with self.assertRaises(ValueError):
            d.propose_model(
                {"for_bot_id": "b1", "model_selection": {"instanceId": "ag", "model": "gpt-6.2-sol"}, "reason": "r"},
                store=self.store,
                caller_bot="chief",
                is_chief=True,
            )
        with self.assertRaises(ValueError):
            d.create_bot({"name": "CloneDeleted", "copy_from_bot_id": "b1"}, store=self.store, caller_bot="chief", is_chief=True)

        # Undo restores b1 back to active roster
        self.store.undo_proposal(del_res["proposalId"])
        restored = self.store.get_bot("b1")
        self.assertIsNotNone(restored)
        self.assertFalse(restored["deleted"])
        self.assertEqual([b["id"] for b in d.list_bots({}, store=self.store, caller_bot="chief")["bots"]], ["b1"])

        # Pending deletion -> approve -> undo
        del_pend = d.propose_bot_deletion(
            {"bot_id": "b1", "reason": "pending retire"},
            store=self.store,
            caller_bot="chief",
            is_chief=True,
            require_approval=True,
        )
        self.assertEqual(del_pend["status"], "pending")
        self.assertIsNotNone(self.store.get_bot("b1"))
        self.store.approve_proposal(del_pend["proposalId"])
        self.assertIsNone(self.store.get_bot("b1"))
        self.store.undo_proposal(del_pend["proposalId"])
        self.assertIsNotNone(self.store.get_bot("b1"))

    def test_team_setup_library_atomic_rollback_and_undo(self):
        # Permission checks
        with self.assertRaises(PermissionError):
            d.list_team_setup({}, store=self.store, caller_bot="b1")
        with self.assertRaises(PermissionError):
            d.list_team_library({}, store=self.store, caller_bot="b1")
        with self.assertRaises(PermissionError):
            d.propose_team_setup(
                {"operations": [{"op": "create_bot", "name": "Ops1"}], "reason": "no perm"},
                store=self.store,
                caller_bot="b1",
            )

        lib = d.list_team_library({}, store=self.store, caller_bot="chief", is_chief=True)
        self.assertGreaterEqual(len(lib["templates"]), 3)

        before_setup = d.list_team_setup({}, store=self.store, caller_bot="chief", is_chief=True)
        before_prop_count = self.store.app_settings(action="doctor")["counts"]["proposals"]

        # Atomic rollback: earlier steps create team "TempOps", create bot "TempBot", update b1,
        # then final step fails -> ENTIRE batch rolls back with ZERO residue!
        failing_batches = [
            {
                "newTeams": ["TempOps"],
                "operations": [
                    {"op": "create_bot", "id": "tmp_bot", "name": "TempBot", "section": "TempOps"},
                    {"op": "update_bot", "bot_id": "b1", "title": "Transient Title"},
                    {"op": "assign_section", "bot_id": "b1", "section": "NonExistentTeam"},
                ],
                "reason": "bad section rollback",
            },
            {
                "newTeams": ["TempOps2"],
                "operations": [
                    {"op": "create_bot", "id": "tmp_bot2", "name": "TempBot2", "section": "TempOps2"},
                    {"op": "set_model", "bot_id": "tmp_bot2", "modelSelection": {"instanceId": "offline_eng", "model": "local-7b"}},
                ],
                "reason": "disabled engine rollback",
            },
            {
                "newTeams": ["TempOps3"],
                "operations": [
                    {"op": "create_bot", "id": "tmp_bot3", "name": "TempBot3"},
                    {"op": "update_bot", "bot_id": "b1", "chiefOfStaff": True},
                ],
                "reason": "privilege escalation rollback",
            },
            {
                "newTeams": ["TempOps4"],
                "operations": [
                    {"op": "create_bot", "id": "tmp_bot4", "name": "TempBot4"},
                    {"op": "unknown_op", "bot_id": "b1"},
                ],
                "reason": "unknown op rollback",
            },
            {
                "newTeams": ["TempOps5"],
                "operations": [
                    {"op": "create_bot", "id": "tmp_dup1", "name": "DupName"},
                    {"op": "create_bot", "id": "tmp_dup2", "name": "dupname"},
                ],
                "reason": "intra-batch duplicate name rollback",
            },
        ]
        for batch in failing_batches:
            with self.subTest(reason=batch["reason"]), self.assertRaises(ValueError):
                d.propose_team_setup(batch, store=self.store, caller_bot="chief", is_chief=True)

            after_fail = d.list_team_setup({}, store=self.store, caller_bot="chief", is_chief=True)
            self.assertEqual(after_fail, before_setup)
            self.assertEqual(self.store.app_settings(action="doctor")["counts"]["proposals"], before_prop_count)

        # Successful atomic batch covering all 4 op kinds + newTeams
        ok_res = d.propose_team_setup(
            {
                "newTeams": ["Ops", "Research"],
                "operations": [
                    {"op": "create_bot", "id": "ops1", "name": "OpsRunner", "role": "SRE", "section": "Ops"},
                    {"op": "update_bot", "bot_id": "b1", "title": "Principal Memory Engineer"},
                    {"op": "set_model", "bot_id": "ops1", "modelSelection": {"instanceId": "ag", "model": "gpt-6.2-sol", "effort": "low"}},
                    {"op": "assign_section", "bot_id": "b1", "section": "Research"},
                ],
                "reason": "initialize squads",
            },
            store=self.store,
            caller_bot="chief",
            is_chief=True,
        )
        self.assertEqual(ok_res["status"], "applied")
        self.assertEqual(ok_res["createdTeams"], ["Ops", "Research"])
        self.assertEqual(ok_res["createdBotIds"], ["ops1"])

        cur_setup = d.list_team_setup({}, store=self.store, caller_bot="chief", is_chief=True)
        self.assertEqual([t["name"] for t in cur_setup["teams"]], ["Ops", "Research"])
        self.assertEqual(self.store.get_bot("ops1")["modelSelection"]["model"], "gpt-6.2-sol")
        self.assertEqual(self.store.get_bot("b1")["section"], "Research")
        self.assertEqual(self.store.get_bot("b1")["title"], "Principal Memory Engineer")

        # Undo restores entire team setup cleanly
        self.store.undo_proposal(ok_res["proposalId"])
        undone_setup = d.list_team_setup({}, store=self.store, caller_bot="chief", is_chief=True)
        self.assertEqual(undone_setup["teams"], [])
        self.assertEqual([b["id"] for b in undone_setup["bots"]], ["chief", "b1"])
        self.assertIsNone(self.store.get_bot("ops1"))
        self.assertIsNone(self.store.get_bot("b1")["section"])
        self.assertEqual(self.store.get_bot("b1")["title"], "Memory Engineer")

        # Pending require_approval=True dry-run rejects invalid batch and queues valid batch
        with self.assertRaises(ValueError):
            d.propose_team_setup(
                {
                    "newTeams": ["DryBad"],
                    "operations": [{"op": "assign_section", "bot_id": "b1", "section": "Missing"}],
                    "reason": "dry run fail",
                },
                store=self.store,
                caller_bot="chief",
                is_chief=True,
                require_approval=True,
            )
        self.assertEqual(d.list_team_setup({}, store=self.store, caller_bot="chief", is_chief=True)["teams"], [])

        pend = d.propose_team_setup(
            {
                "newTeams": ["QueuedTeam"],
                "operations": [{"op": "create_bot", "id": "q1", "name": "QueuedBot", "section": "QueuedTeam"}],
                "reason": "pending setup",
            },
            store=self.store,
            caller_bot="chief",
            is_chief=True,
            require_approval=True,
        )
        self.assertEqual(pend["status"], "pending")
        self.assertIsNone(self.store.get_bot("q1"))
        self.store.approve_proposal(pend["proposalId"])
        self.assertIsNotNone(self.store.get_bot("q1"))
        self.store.undo_proposal(pend["proposalId"])
        self.assertIsNone(self.store.get_bot("q1"))

    def test_secret_detection_all_surfaces_and_settings_masking(self):
        secret_samples = [
            ("sk-proj-AbCdEf1234567890", "AbCdEf1234567890"),
            ("sk_live_51AbCdEf12345678", "51AbCdEf12345678"),
            ("AIzaSyDaGmWKa4JsXZ-HjGw7ISLn", "SyDaGmWKa4JsXZ"),
            ("ghp_1a2B3c4D5e6F7g8H9i0J", "1a2B3c4D5e6F7g8H9i0J"),
            ("xoxb-123456789012-abcdefghij", "123456789012"),
            ("xoxp-99887766-secretvalue", "99887766"),
            ("Bearer eyJhbGciOiJIUzI1NiJ9.abc.def", "eyJhbGciOiJIUzI1NiJ9"),
            ("api_key=realSecretKey999", "realSecretKey999"),
            ("-----BEGIN PRIVATE KEY-----", "PRIVATE KEY"),
            ("postgres://admin:s3cr3tPass@db.local:5432/app", "s3cr3tPass"),
            ("ｓｋ－１２３４５６７８９０ａｂｃｄ", "１２３４５６７８９０"),
            ("s\u200bk-1234567890abcdef", "1234567890abcdef"),
            ("x\u200boxb-123456-abcdef", "123456"),
        ]

        for secret_val, probe in secret_samples:
            self.assertTrue(contains_secret(secret_val), f"failed to detect {secret_val!r}")
            with self.subTest(surface="app_settings.set", secret=secret_val):
                with self.assertRaises(ValueError) as ctx:
                    d.app_settings(
                        {"action": "set", "id": "general.note", "value": f"val {secret_val}"},
                        store=self.store,
                        caller_bot="chief",
                        is_chief=True,
                    )
                self.assertNotIn(probe, str(ctx.exception))

            with self.subTest(surface="create_bot", secret=secret_val):
                with self.assertRaises(ValueError) as ctx:
                    d.create_bot(
                        {"name": "SecTestBot", "instructions": f"use {secret_val}"},
                        store=self.store,
                        caller_bot="chief",
                        is_chief=True,
                    )
                self.assertNotIn(probe, str(ctx.exception))

            with self.subTest(surface="propose_profile", secret=secret_val):
                with self.assertRaises(ValueError) as ctx:
                    d.propose_profile(
                        {"soul": f"secret {secret_val}", "reason": "update"},
                        store=self.store,
                        caller_bot="b1",
                    )
                self.assertNotIn(probe, str(ctx.exception))

            with self.subTest(surface="propose_model.reason", secret=secret_val):
                with self.assertRaises(ValueError) as ctx:
                    d.propose_model(
                        {
                            "model_selection": {"instanceId": "ag", "model": "gpt-6.2-sol"},
                            "reason": f"reason {secret_val}",
                        },
                        store=self.store,
                        caller_bot="b1",
                    )
                self.assertNotIn(probe, str(ctx.exception))

        # env:VAR_NAME is explicitly allowed even for secret-named settings
        env_set = d.app_settings(
            {"action": "set", "id": "openai.api_key", "value": "env:OPENAI_API_KEY", "reason": "safe env ref"},
            store=self.store,
            caller_bot="chief",
            is_chief=True,
        )
        self.assertEqual(env_set["value"], "env:OPENAI_API_KEY")
        self.assertEqual(
            d.app_settings({"action": "get", "id": "openai.api_key"}, store=self.store)["value"],
            "env:OPENAI_API_KEY",
        )

        # Plaintext literal on a secret-named setting is rejected
        with self.assertRaises(ValueError):
            d.app_settings(
                {"action": "set", "id": "slack.token", "value": "plain-non-env-literal"},
                store=self.store,
                caller_bot="chief",
                is_chief=True,
            )

        # Simulate legacy/pre-seeded secret rows in SQLite and verify get/find mask to [REDACTED] without oracle leaks
        con = sqlite3.connect(self.db_path)
        try:
            con.execute(
                """INSERT INTO fish_settings67(setting_id, value, is_secret, description, updated_by, created_at, updated_at, seq)
                VALUES('legacy.api_key', 'sk-legacy987654321', 1, 'Legacy key', 'seed', '2026-12-15T00:00:00+00:00', '2026-12-15T00:00:00+00:00', 9901)"""
            )
            con.execute(
                """INSERT INTO fish_settings67(setting_id, value, is_secret, description, updated_by, created_at, updated_at, seq)
                VALUES('legacy.note', 'Bearer eyJLegacySecretToken999', 0, 'Legacy note', 'seed', '2026-12-15T00:00:00+00:00', '2026-12-15T00:00:00+00:00', 9902)"""
            )
            con.execute(
                """INSERT INTO fish_settings67(setting_id, value, is_secret, description, updated_by, created_at, updated_at, seq)
                VALUES('webhook.secret', 'rawOpaqueWebhookSecret', 0, 'Webhook signing secret', 'seed', '2026-12-15T00:00:00+00:00', '2026-12-15T00:00:00+00:00', 9903)"""
            )
            con.commit()
        finally:
            con.close()

        for masked_id in ("legacy.api_key", "legacy.note", "webhook.secret"):
            got = d.app_settings({"action": "get", "id": masked_id}, store=self.store)
            self.assertEqual(got["value"], "[REDACTED]")
            self.assertTrue(got["masked"])

        found_legacy = d.app_settings({"action": "find", "query": "legacy"}, store=self.store)["items"]
        self.assertEqual(len(found_legacy), 2)
        self.assertTrue(all(it["value"] == "[REDACTED]" and it["masked"] for it in found_legacy))

        # Secret oracle protection: searching by raw secret substring must NOT match
        for oracle_q in ("legacy987654321", "eyJLegacySecretToken999", "rawOpaqueWebhookSecret"):
            self.assertEqual(
                d.app_settings({"action": "find", "query": oracle_q}, store=self.store)["items"],
                [],
            )

    def test_app_settings_all_actions_theme_history_undo_and_traversal_guards(self):
        # Safe set + history
        s1 = d.app_settings(
            {"action": "set", "id": "ui.locale", "value": "zh-TW", "reason": "default locale"},
            store=self.store,
            caller_bot="chief",
            is_chief=True,
        )
        self.assertEqual(s1["value"], "zh-TW")
        s2 = d.app_settings(
            {"action": "set", "id": "ui.locale", "value": "en-US", "reason": "switch"},
            store=self.store,
            caller_bot="chief",
            is_chief=True,
        )
        self.assertEqual(s2["previousValue"], "zh-TW")
        hist = self.store.list_setting_history("ui.locale")
        self.assertEqual(len(hist), 2)
        self.assertEqual(hist[-1]["newValue"], "en-US")

        # show_card writes headless descriptor only
        card_res = d.app_settings(
            {"action": "show_card", "card": "ai-sign-in", "reason": "connect model"},
            store=self.store,
            caller_bot="b1",
        )
        self.assertTrue(card_res["headless"])
        self.assertEqual(card_res["descriptor"]["card"], "ai-sign-in")
        self.assertEqual(len(self.store.list_card_events()), 1)

        # places, about, doctor
        places = d.app_settings({"action": "places"}, store=self.store)
        self.assertTrue(places["headless"])
        about = d.app_settings({"action": "about", "query": "security"}, store=self.store)
        self.assertIn("security", about["topics"])
        doc = d.app_settings({"action": "doctor"}, store=self.store)
        self.assertTrue(doc["ok"])
        self.assertEqual(doc["journalMode"], "persist")
        self.assertEqual(doc["integrity"], "ok")

        # Theme lifecycle: default -> ocean -> add asset -> midnight -> undo_theme(steps=1) -> undo_theme(index=0)
        self.assertEqual(d.app_settings({"action": "theme"}, store=self.store)["theme"], "default")
        d.app_settings({"action": "set_theme", "theme": "ocean", "reason": "calm"}, store=self.store, caller_bot="chief", is_chief=True)
        a_res = d.app_settings(
            {"action": "add_theme_asset", "path": "assets/waves/bg.png", "reason": "ocean bg"},
            store=self.store,
            caller_bot="chief",
            is_chief=True,
        )
        self.assertEqual(a_res["path"], "assets/waves/bg.png")
        d.app_settings({"action": "set_theme", "theme": "midnight", "reason": "dark"}, store=self.store, caller_bot="chief", is_chief=True)

        th_hist = d.app_settings({"action": "theme_history"}, store=self.store)
        self.assertEqual(len(th_hist["history"]), 4)
        self.assertEqual(th_hist["currentIndex"], 3)

        u_step = d.app_settings({"action": "undo_theme", "steps": 1}, store=self.store, caller_bot="chief", is_chief=True)
        self.assertEqual(u_step["theme"], "ocean")
        self.assertEqual(u_step["assets"], ["assets/waves/bg.png"])

        u_idx = d.app_settings({"action": "undo_theme", "index": 0}, store=self.store, caller_bot="chief", is_chief=True)
        self.assertEqual(u_idx["theme"], "default")
        self.assertEqual(u_idx["assets"], [])

        with self.assertRaises(ValueError):
            d.app_settings({"action": "undo_theme", "steps": 1}, store=self.store, caller_bot="chief", is_chief=True)

        # add_theme_asset strictly rejects traversal, file: URI, absolute paths, and NUL byte
        for bad_path in (
            "../secret.png",
            "assets/../../etc/passwd",
            r"assets\..\secret.png",
            "%2e%2e/secret.png",
            "file:///tmp/a.png",
            "FILE:assets/a.png",
            "http://example.com/a.png",
            r"C:\Windows\System32\a.png",
            "/etc/passwd",
            "assets/bad\x00.png",
        ):
            with self.subTest(bad_path=bad_path), self.assertRaises(ValueError):
                d.app_settings(
                    {"action": "add_theme_asset", "path": bad_path},
                    store=self.store,
                    caller_bot="chief",
                    is_chief=True,
                )

    def test_concurrent_dual_thread_dual_connection_writes(self):
        conc_db = Path(mkdtemp()) / "conc_gov67.sqlite3"
        s1 = TeamGovStore(conc_db)
        s2 = TeamGovStore(conc_db)
        s1.register_engine(
            instance_id="ag",
            name="Primary",
            driver_kind="api",
            state="ready",
            models=["gemini-4-neon", "gpt-6.2-sol"],
            effort_levels=["low", "high"],
        )
        s1.register_bot(bot_id="chief", name="Chief", chief_of_staff=True)

        rounds = 10
        errors = []
        err_lock = threading.Lock()
        barrier = threading.Barrier(2)

        def worker(store_inst, tag):
            try:
                barrier.wait(timeout=5)
                for i in range(rounds):
                    res = d.propose_team_setup(
                        {
                            "newTeams": [f"Team-{tag}-{i}"],
                            "operations": [
                                {
                                    "op": "create_bot",
                                    "id": f"bot-{tag}-{i}",
                                    "name": f"Bot-{tag}-{i}",
                                    "section": f"Team-{tag}-{i}",
                                },
                                {
                                    "op": "set_model",
                                    "bot_id": f"bot-{tag}-{i}",
                                    "modelSelection": {"instanceId": "ag", "model": "gemini-4-neon"},
                                },
                            ],
                            "reason": f"batch {tag}-{i}",
                        },
                        store=store_inst,
                        caller_bot="chief",
                        is_chief=True,
                    )
                    if res["status"] != "applied":
                        raise AssertionError(f"unexpected status {res}")
                    d.app_settings(
                        {
                            "action": "set",
                            "id": f"conc.{tag}.{i}",
                            "value": f"v-{tag}-{i}",
                            "reason": "conc",
                        },
                        store=store_inst,
                        caller_bot="chief",
                        is_chief=True,
                    )
                    d.app_settings(
                        {"action": "show_card", "card": "other-computers", "reason": f"c-{tag}-{i}"},
                        store=store_inst,
                        caller_bot=f"bot-{tag}-{i}",
                    )
            except BaseException as exc:  # pragma: no cover
                with err_lock:
                    errors.append(exc)

        t1 = threading.Thread(target=worker, args=(s1, "A"))
        t2 = threading.Thread(target=worker, args=(s2, "B"))
        t1.start()
        t2.start()
        t1.join(timeout=30)
        t2.join(timeout=30)

        self.assertEqual(errors, [])
        setup = d.list_team_setup({}, store=s1, caller_bot="chief", is_chief=True)
        self.assertEqual(len(setup["teams"]), rounds * 2)
        self.assertEqual(len(setup["bots"]), 1 + rounds * 2)
        doc = d.app_settings({"action": "doctor"}, store=s2)
        self.assertTrue(doc["ok"])
        self.assertEqual(doc["journalMode"], "persist")
        self.assertEqual(doc["counts"]["settings"], rounds * 2)
        self.assertEqual(doc["counts"]["cardEvents"], rounds * 2)

    def test_settings_write_permission_enforced_at_dispatch_and_store(self):
        # Dispatch refuses non-chief/non-person write actions
        for action, extra, store_kw in (
            ("set", {"id": "ui.x", "value": "v"}, {"setting_id": "ui.x", "value": "v"}),
            ("set_theme", {"theme": "default"}, {"theme": "default"}),
            ("add_theme_asset", {"path": "assets/a.png"}, {"path": "assets/a.png"}),
            ("undo_theme", {"steps": 1}, {"steps": 1}),
        ):
            with self.subTest(action=action), self.assertRaises(PermissionError):
                d.app_settings({"action": action, **extra}, store=self.store, caller_bot="b1")
            with self.subTest(store_action=action), self.assertRaises(PermissionError):
                self.store.app_settings(
                    caller_bot="b1", is_chief=False, is_person=False, action=action, **store_kw
                )

        # Strict boolean host flags rejected on app_settings and deletion dispatch
        for bad_bool in ("true", "false", 1, 0):
            with self.subTest(bad_app_bool=bad_bool), self.assertRaises(ValueError):
                d.app_settings(
                    {"action": "set", "id": "ui.x", "value": "v"},
                    store=self.store,
                    caller_bot="b1",
                    is_chief=bad_bool,
                )
            with self.subTest(bad_del_bool=bad_bool), self.assertRaises(ValueError):
                d.propose_bot_deletion(
                    {"bot_id": "b1", "reason": "r"},
                    store=self.store,
                    caller_bot="chief",
                    is_chief=bad_bool,
                )

    def test_self_deletion_blocked_for_person_flag_without_chief_of_staff(self):
        with self.assertRaises(ValueError):
            d.propose_bot_deletion(
                {"bot_id": "b1", "reason": "self"}, store=self.store, caller_bot="b1", is_person=True
            )
        with self.assertRaises(ValueError):
            self.store.propose_bot_deletion(
                caller_bot="b1", bot_id="b1", reason="self", is_person=True
            )
        self.assertIsNotNone(self.store.get_bot("b1"))


if __name__ == "__main__":
    unittest.main()
