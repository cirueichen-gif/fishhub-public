import hashlib
import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import mkdtemp

from host_auth72 import HostLogins
from migrate73 import migrate_workspace
from team_gov67 import TeamGovStore
from workflow69 import WorkflowStore
from workflow_host71 import WorkflowHost


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


class MigrationTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(mkdtemp())
        self.team = self.team_db("team")
        self.flow = self.flow_db("flow")
        self.target = self.root / "migrated.db"

    def team_db(self, name):
        path = self.root / (name + ".db")
        team = TeamGovStore(path)
        team.register_bot(bot_id="owner", name="Owner")
        team.register_bot(bot_id="other", name=name)
        team.register_engine(instance_id="local", name="Local", models=[name])
        return path

    def flow_db(self, name):
        path = self.root / (name + ".db")
        WorkflowStore(path)
        return path

    @staticmethod
    def ask_steps():
        return [
            dict(id="q", type="prompt", text="Ready?", save_as="answer"),
            dict(id="e", type="emit", text="answer={answer}"),
        ]

    def pause_flow(self, path, name="ask", text="Ready?"):
        store = WorkflowStore(path)
        store.save_workflow("owner", name, [
            dict(id="q", type="prompt", text=text, save_as="answer"),
            dict(id="e", type="emit", text="answer={answer}"),
        ], {})
        return store.run_workflow("owner", name, {})

    def test_split_migration_and_resume(self):
        paused = self.pause_flow(self.flow)
        team_before, flow_before = sha(self.team), sha(self.flow)
        summary = migrate_workspace(
            "east", self.team, self.target, workflow_source=self.flow)
        self.assertEqual(summary, {
            "workspace": "east", "team_bots": 2, "workflow_versions": 1,
            "workflow_pauses": 1, "login_sessions_dropped": 0})
        self.assertEqual(sha(self.team), team_before)
        self.assertEqual(sha(self.flow), flow_before)
        logins = HostLogins({"east": self.target})
        token = logins.issue("east", "owner")
        host = WorkflowHost({"east": self.target}, logins.authenticate)
        done = host.call(token, "run_workflow", {
            "resume": paused["resume"], "response": "yes"})
        self.assertEqual(done["status"], "completed")
        self.assertEqual(done["outputs"], ["answer=yes"])
        with closing(sqlite3.connect(self.target)) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode=PERSIST").fetchone()[0].lower(), "persist")
            self.assertEqual(db.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            self.assertEqual(
                db.execute("SELECT name FROM workflow71_workspace WHERE id=1").fetchone(),
                ("east",))
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM fish_bots67").fetchone()[0], 2)

    def test_single_database_legacy(self):
        paused = self.pause_flow(self.team)
        summary = migrate_workspace("east", self.team, self.target)
        self.assertEqual(summary["workflow_versions"], 1)
        self.assertEqual(summary["workflow_pauses"], 1)
        logins = HostLogins({"east": self.target})
        token = logins.issue("east", "owner")
        host = WorkflowHost({"east": self.target}, logins.authenticate)
        done = host.call(token, "run_workflow", {
            "resume": paused["resume"], "response": "ok"})
        self.assertEqual(done["outputs"], ["answer=ok"])

    def test_team_only_creates_empty_workflow_tables(self):
        summary = migrate_workspace("east", self.team, self.target)
        self.assertEqual(summary["workflow_versions"], 0)
        with closing(sqlite3.connect(self.target)) as db:
            names = {r[0] for r in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertTrue({"workflow69_versions", "workflow69_pauses",
                         "workflow71_workspace"} <= names)
        self.assertEqual(list(self.root.glob(".migrated.db.migrating-*")), [])
        logins = HostLogins({"east": self.target})
        token = logins.issue("east", "owner")
        host = WorkflowHost({"east": self.target}, logins.authenticate)
        host.save(token, name="new", defaults={}, steps=[
            dict(id="e", type="emit", text="hi")])
        self.assertEqual(host.call(token, "run_workflow", {"name": "new"})["outputs"], ["hi"])

    def test_target_never_overwritten(self):
        self.target.write_bytes(b"keep me")
        before = sha(self.target)
        with self.assertRaises(ValueError) as caught:
            migrate_workspace("east", self.team, self.target, workflow_source=self.flow)
        self.assertEqual(str(caught.exception), "migration target exists")
        self.assertEqual(sha(self.target), before)
        corrupt = self.root / "corrupt_target_check.db"
        corrupt.write_text("not a database", encoding="utf8")
        with self.assertRaises(ValueError) as caught:
            migrate_workspace("east", corrupt, self.target)
        self.assertEqual(str(caught.exception), "migration target exists")
        self.assertEqual(sha(self.target), before)
        # Migration to fresh targets succeeds repeatedly with the same summary.
        first_target = self.root / "first.db"
        first = migrate_workspace("east", self.team, first_target)
        second_target = self.root / "again.db"
        second = migrate_workspace("east", self.team, second_target, workflow_source=self.flow)
        self.assertEqual(first, second)
        self.assertTrue(first_target.is_file() and second_target.is_file())

    def test_conflicting_duplicate_rejected(self):
        WorkflowStore(self.team).save_workflow("owner", "dup", self.ask_steps(), {})
        WorkflowStore(self.flow).save_workflow("owner", "dup", [
            dict(id="e", type="emit", text="different")], {})
        team_before, flow_before = sha(self.team), sha(self.flow)
        with self.assertRaises(ValueError) as caught:
            migrate_workspace("east", self.team, self.target, workflow_source=self.flow)
        self.assertEqual(str(caught.exception), "migration conflict")
        self.assertFalse(self.target.exists())
        self.assertEqual(sha(self.team), team_before)
        self.assertEqual(sha(self.flow), flow_before)

    def test_identical_duplicate_deduped(self):
        steps = self.ask_steps()
        WorkflowStore(self.team).save_workflow("owner", "dup", steps, {})
        WorkflowStore(self.flow).save_workflow("owner", "dup", steps, {})
        summary = migrate_workspace("east", self.team, self.target, workflow_source=self.flow)
        self.assertEqual(summary["workflow_versions"], 1)

    def test_pause_conflict_rejected(self):
        paused = self.pause_flow(self.team, "same", "Ready?")
        digest = hashlib.sha256(paused["resume"].encode("ascii")).hexdigest()
        WorkflowStore(self.flow).save_workflow("owner", "same", self.ask_steps(), {})
        with closing(sqlite3.connect(self.flow, isolation_level=None)) as db:
            db.execute(
                "INSERT INTO workflow69_pauses VALUES (?, 'owner', 'same', 1, '{}', '[]', 'q', '[]')",
                (digest,))
        with self.assertRaises(ValueError) as caught:
            migrate_workspace("east", self.team, self.target, workflow_source=self.flow)
        self.assertEqual(str(caught.exception), "migration conflict")
        self.assertFalse(self.target.exists())

    def test_workspace_marker_rules(self):
        WorkflowHost({"west": self.team}, lambda ctx: ("west", "owner"))
        before = sha(self.team)
        with self.assertRaises(ValueError) as caught:
            migrate_workspace("east", self.team, self.target)
        self.assertEqual(str(caught.exception), "workspace mismatch")
        self.assertFalse(self.target.exists())
        self.assertEqual(sha(self.team), before)
        summary = migrate_workspace("west", self.team, self.target)
        self.assertEqual(summary["workspace"], "west")

    def test_login_sessions_dropped_and_sources_untouched(self):
        WorkflowHost({"east": self.team}, lambda ctx: ("east", "owner"))
        logins = HostLogins({"east": self.team})
        token = logins.issue("east", "owner", ttl_seconds=600)
        before = sha(self.team)
        summary = migrate_workspace("east", self.team, self.target)
        self.assertEqual(summary["login_sessions_dropped"], 1)
        self.assertEqual(sha(self.team), before)
        self.assertEqual(logins.authenticate(token), ("east", "owner"))
        with closing(sqlite3.connect(self.target)) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM login72_sessions").fetchone()[0], 0)
        new_logins = HostLogins({"east": self.target})
        with self.assertRaises(PermissionError):
            new_logins.authenticate(token)
        fresh = new_logins.issue("east", "owner")
        self.assertEqual(new_logins.authenticate(fresh), ("east", "owner"))
        self.assertNotEqual(fresh, token)

    def test_isolation_between_migrated_workspaces(self):
        other_team = self.team_db("west_team")
        other_flow = self.flow_db("west_flow")
        paused = self.pause_flow(self.flow)
        west_target = self.root / "west.db"
        migrate_workspace("east", self.team, self.target, workflow_source=self.flow)
        migrate_workspace("west", other_team, west_target, workflow_source=other_flow)
        east_logins = HostLogins({"east": self.target})
        east_token = east_logins.issue("east", "owner")
        west_logins = HostLogins({"west": west_target})
        west_token = west_logins.issue("west", "owner")
        east_host = WorkflowHost({"east": self.target}, east_logins.authenticate)
        with self.assertRaises(PermissionError):
            east_host.call(west_token, "run_workflow", {
                "resume": paused["resume"], "response": "yes"})
        self.assertEqual(east_host.call(east_token, "run_workflow", {
            "resume": paused["resume"], "response": "yes"})["outputs"], ["answer=yes"])

    def test_invalid_inputs_do_not_create_target(self):
        missing = self.root / "missing.db"
        partial = self.root / "partial.db"
        with closing(sqlite3.connect(partial)) as db:
            db.execute("CREATE TABLE workflow69_versions (owner TEXT, name TEXT, version INT)")
            db.commit()
        bad_workspaces = [None, "", "   ", "x" * 129, "sk_live_1234567890abcdef",
                          "token=abcdef1234567890", "a\x00b"]
        for workspace in bad_workspaces:
            with self.assertRaises(ValueError) as caught:
                migrate_workspace(workspace, self.team, self.target)
            self.assertEqual(str(caught.exception), "invalid workspace name")
            if isinstance(workspace, str) and workspace:
                self.assertNotIn(workspace, str(caught.exception))
            self.assertFalse(self.target.exists())
        cases = [
            (missing, self.target, {}),
            (self.root, self.target, {}),
            (self.target, self.target, {}),
            (self.team, self.root / "nodir" / "out.db", {}),
            (self.team, self.target, {"workflow_source": self.team}),
            (self.team, self.target, {"workflow_source": missing}),
            (self.team, self.target, {"workflow_source": self.root}),
            (self.team, self.target, {"workflow_source": partial}),
        ]
        for team_source, target, extra in cases:
            with self.assertRaises(ValueError):
                migrate_workspace("east", team_source, target, **extra)
            self.assertFalse(self.target.exists())
            self.assertFalse((self.root / "nodir" / "out.db").exists())
        with self.assertRaises(ValueError):
            migrate_workspace("east", self.team, str(self.team))

    def test_corrupt_and_unrelated_sources(self):
        corrupt = self.root / "corrupt.db"
        corrupt.write_text("not a database", encoding="utf8")
        unrelated = self.root / "unrelated.db"
        with closing(sqlite3.connect(unrelated)) as db:
            db.execute("CREATE TABLE notes (id INTEGER)")
            db.commit()
        for source, message in ((corrupt, "invalid migration source"),
                                (unrelated, "team database required")):
            with self.assertRaises(ValueError) as caught:
                migrate_workspace("east", source, self.target)
            self.assertEqual(str(caught.exception), message)
            self.assertFalse(self.target.exists())
            self.assertNotIn(str(source), str(caught.exception))

    def test_team_bots_required_columns(self):
        all_cols = [
            ("id", "TEXT PRIMARY KEY"),
            ("name", "TEXT NOT NULL"),
            ("name_norm", "TEXT NOT NULL"),
            ("deleted", "INTEGER NOT NULL DEFAULT 0"),
            ("chief_of_staff", "INTEGER NOT NULL DEFAULT 0"),
            ("seq", "INTEGER NOT NULL"),
            ("created_at", "TEXT NOT NULL"),
            ("updated_at", "TEXT NOT NULL"),
        ]
        for idx, (missing_col, _) in enumerate(all_cols):
            bad_team = self.root / f"bad_team_{idx}.db"
            cols_sql = ", ".join(f"{col} {defn}" for col, defn in all_cols if col != missing_col)
            with closing(sqlite3.connect(bad_team)) as db:
                db.execute(f"CREATE TABLE fish_bots67 ({cols_sql})")
                db.commit()
            with self.assertRaises(ValueError) as caught:
                migrate_workspace("east", bad_team, self.target)
            self.assertEqual(str(caught.exception), "team database required")
            self.assertFalse(self.target.exists())

        min_team = self.root / "min_team.db"
        cols_sql = ", ".join(f"{col} {defn}" for col, defn in all_cols) + ", extra TEXT"
        with closing(sqlite3.connect(min_team)) as db:
            db.execute(f"CREATE TABLE fish_bots67 ({cols_sql})")
            db.execute(
                "INSERT INTO fish_bots67 (id, name, name_norm, deleted, chief_of_staff, seq, created_at, updated_at, extra) "
                "VALUES ('owner', 'Owner', 'owner', 0, 0, 1, 't1', 't1', 'ok')"
            )
            db.commit()
        summary = migrate_workspace("east", min_team, self.target)
        self.assertEqual(summary["team_bots"], 1)

    def test_workflow_source_workspace_marker(self):
        self.pause_flow(self.flow)
        with closing(sqlite3.connect(self.flow, isolation_level=None)) as db:
            db.execute("CREATE TABLE workflow71_workspace (id INTEGER PRIMARY KEY CHECK(id=1), name TEXT NOT NULL)")
        # Empty workflow71_workspace in workflow_source is accepted.
        ok_target = self.root / "empty_flow_marker.db"
        migrate_workspace("east", self.team, ok_target, workflow_source=self.flow)
        self.assertTrue(ok_target.is_file())

        # Matching marker is accepted; mismatched marker is rejected.
        with closing(sqlite3.connect(self.flow, isolation_level=None)) as db:
            db.execute("INSERT INTO workflow71_workspace VALUES (1, 'west')")
        flow_before = sha(self.flow)
        with self.assertRaises(ValueError) as caught:
            migrate_workspace("east", self.team, self.target, workflow_source=self.flow)
        self.assertEqual(str(caught.exception), "workspace mismatch")
        self.assertFalse(self.target.exists())
        self.assertEqual(sha(self.flow), flow_before)

        match_target = self.root / "west_match.db"
        summary = migrate_workspace("west", self.team, match_target, workflow_source=self.flow)
        self.assertEqual(summary["workspace"], "west")

    def test_workflow_source_login_sessions_dropped(self):
        with closing(sqlite3.connect(self.flow, isolation_level=None)) as db:
            db.execute(
                """CREATE TABLE login72_sessions (
                    digest TEXT PRIMARY KEY,
                    bot TEXT NOT NULL,
                    issued_at INTEGER NOT NULL,
                    expires_at INTEGER NOT NULL,
                    revoked INTEGER NOT NULL DEFAULT 0
                )"""
            )
            db.execute("INSERT INTO login72_sessions VALUES ('a', 'owner', 1, 9999, 0)")
            db.execute("INSERT INTO login72_sessions VALUES ('b', 'other', 1, 9999, 0)")

        flow_only_target = self.root / "flow_only_sessions.db"
        summary_flow = migrate_workspace(
            "east", self.team, flow_only_target, workflow_source=self.flow)
        self.assertEqual(summary_flow["login_sessions_dropped"], 2)
        with closing(sqlite3.connect(flow_only_target)) as db:
            has_table = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='login72_sessions'"
            ).fetchone()
            if has_table:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM login72_sessions").fetchone()[0], 0)

        WorkflowHost({"east": self.team}, lambda ctx: ("east", "owner"))
        logins = HostLogins({"east": self.team})
        token = logins.issue("east", "owner", ttl_seconds=600)
        summary_both = migrate_workspace(
            "east", self.team, self.target, workflow_source=self.flow)
        self.assertEqual(summary_both["login_sessions_dropped"], 3)
        with closing(sqlite3.connect(self.target)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM login72_sessions").fetchone()[0], 0)
        with self.assertRaises(PermissionError):
            HostLogins({"east": self.target}).authenticate(token)

    def test_workflow_schema_strict_columns(self):
        variants = [
            (
                "missing column",
                "CREATE TABLE workflow69_versions (owner TEXT, name TEXT, version INTEGER, steps TEXT, defaults TEXT, PRIMARY KEY (owner, name, version))",
                "CREATE TABLE workflow69_pauses (digest TEXT PRIMARY KEY, owner TEXT, name TEXT, version INTEGER, params TEXT, outputs TEXT, waiting TEXT, remaining TEXT)",
            ),
            (
                "extra column",
                "CREATE TABLE workflow69_versions (owner TEXT, name TEXT, version INTEGER, steps TEXT, defaults TEXT, undo_digest TEXT, extra TEXT, PRIMARY KEY (owner, name, version))",
                "CREATE TABLE workflow69_pauses (digest TEXT PRIMARY KEY, owner TEXT, name TEXT, version INTEGER, params TEXT, outputs TEXT, waiting TEXT, remaining TEXT)",
            ),
            (
                "reordered columns",
                "CREATE TABLE workflow69_versions (name TEXT, owner TEXT, version INTEGER, steps TEXT, defaults TEXT, undo_digest TEXT, PRIMARY KEY (owner, name, version))",
                "CREATE TABLE workflow69_pauses (digest TEXT PRIMARY KEY, owner TEXT, name TEXT, version INTEGER, params TEXT, outputs TEXT, waiting TEXT, remaining TEXT)",
            ),
            (
                "pauses missing column",
                "CREATE TABLE workflow69_versions (owner TEXT, name TEXT, version INTEGER, steps TEXT, defaults TEXT, undo_digest TEXT, PRIMARY KEY (owner, name, version))",
                "CREATE TABLE workflow69_pauses (digest TEXT PRIMARY KEY, owner TEXT, name TEXT, version INTEGER, params TEXT, outputs TEXT, waiting TEXT)",
            ),
            (
                "pauses extra column",
                "CREATE TABLE workflow69_versions (owner TEXT, name TEXT, version INTEGER, steps TEXT, defaults TEXT, undo_digest TEXT, PRIMARY KEY (owner, name, version))",
                "CREATE TABLE workflow69_pauses (digest TEXT PRIMARY KEY, owner TEXT, name TEXT, version INTEGER, params TEXT, outputs TEXT, waiting TEXT, remaining TEXT, extra TEXT)",
            ),
            (
                "pauses reordered columns",
                "CREATE TABLE workflow69_versions (owner TEXT, name TEXT, version INTEGER, steps TEXT, defaults TEXT, undo_digest TEXT, PRIMARY KEY (owner, name, version))",
                "CREATE TABLE workflow69_pauses (owner TEXT, digest TEXT PRIMARY KEY, name TEXT, version INTEGER, params TEXT, outputs TEXT, waiting TEXT, remaining TEXT)",
            ),
        ]

        # 1) Invalid workflow_source with team lacking workflow tables -> workflow database required
        for idx, (label, v_sql, p_sql) in enumerate(variants):
            bad_flow = self.root / f"bad_flow_{idx}.db"
            with closing(sqlite3.connect(bad_flow)) as db:
                db.execute(v_sql)
                db.execute(p_sql)
                db.commit()
            with self.assertRaises(ValueError, msg=label) as caught:
                migrate_workspace("east", self.team, self.target, workflow_source=bad_flow)
            self.assertEqual(str(caught.exception), "workflow database required")
            self.assertFalse(self.target.exists())

        # 2) Invalid workflow_source when team already has workflow tables -> workflow database conflict
        team_with_flow = self.team_db("team_with_flow")
        WorkflowStore(team_with_flow)
        for idx in range(len(variants)):
            bad_flow = self.root / f"bad_flow_{idx}.db"
            with self.assertRaises(ValueError) as caught:
                migrate_workspace("east", team_with_flow, self.target, workflow_source=bad_flow)
            self.assertEqual(str(caught.exception), "workflow database conflict")
            self.assertFalse(self.target.exists())

        # 3) Team has invalid workflow tables (both with and without valid workflow_source) -> workflow database conflict
        for idx, (label, v_sql, p_sql) in enumerate(variants):
            bad_team_flow = self.team_db(f"bad_team_flow_{idx}")
            with closing(sqlite3.connect(bad_team_flow)) as db:
                db.execute(v_sql)
                db.execute(p_sql)
                db.commit()
            for extra in ({}, {"workflow_source": self.flow}):
                with self.assertRaises(ValueError, msg=label) as caught:
                    migrate_workspace("east", bad_team_flow, self.target, **extra)
                self.assertEqual(str(caught.exception), "workflow database conflict")
                self.assertFalse(self.target.exists())

        # 4) Team with only one workflow table and workflow_source omitted -> workflow database required
        partial_team = self.team_db("partial_team")
        with closing(sqlite3.connect(partial_team)) as db:
            db.execute("CREATE TABLE workflow69_versions (owner TEXT, name TEXT, version INTEGER, steps TEXT, defaults TEXT, undo_digest TEXT)")
            db.commit()
        with self.assertRaises(ValueError) as caught:
            migrate_workspace("east", partial_team, self.target)
        self.assertEqual(str(caught.exception), "workflow database required")
        self.assertFalse(self.target.exists())

    def test_clean_subprocess_delete_and_open_wal_migration(self):
        pkg_dir = Path(__file__).resolve().parent
        sub_root = self.root / "clean_sub"
        sub_root.mkdir()
        script = """
import hashlib
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

assert "sitecustomize" not in sys.modules
sys.path.insert(0, sys.argv[1])

from host_auth72 import HostLogins
from migrate73 import migrate_workspace
from team_gov67 import TeamGovStore
from workflow69 import WorkflowStore
from workflow_host71 import WorkflowHost

def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()

root = Path(sys.argv[2])

# Case A: DELETE-mode legacy databases without sitecustomize
team_del = root / "team_del.db"
flow_del = root / "flow_del.db"
t = TeamGovStore(team_del)
t.register_bot(bot_id="owner", name="Owner")
t.register_bot(bot_id="other", name="Other")
t.register_engine(instance_id="local", name="Local", models=["m1"])
w = WorkflowStore(flow_del)
w.save_workflow("owner", "ask", [
    {"id": "q", "type": "prompt", "text": "Q?", "save_as": "ans"},
    {"id": "e", "type": "emit", "text": "got:{ans}"},
], {})
paused_del = w.run_workflow("owner", "ask", {})
for p in (team_del, flow_del):
    with closing(sqlite3.connect(p, isolation_level=None)) as db:
        assert db.execute("PRAGMA journal_mode=DELETE").fetchone()[0].lower() == "delete"
    with closing(sqlite3.connect(p, isolation_level=None)) as db:
        assert db.execute("PRAGMA journal_mode").fetchone()[0].lower() == "delete"

team_del_sha = sha(team_del)
flow_del_sha = sha(flow_del)
target_del = root / "target_del.db"
sum_del = migrate_workspace("east", team_del, target_del, workflow_source=flow_del)
assert sum_del == {
    "workspace": "east", "team_bots": 2, "workflow_versions": 1,
    "workflow_pauses": 1, "login_sessions_dropped": 0,
}
assert sha(team_del) == team_del_sha
assert sha(flow_del) == flow_del_sha
with closing(sqlite3.connect(target_del, isolation_level=None)) as db:
    assert db.execute("PRAGMA journal_mode=PERSIST").fetchone()[0].lower() == "persist"

logins_del = HostLogins({"east": target_del})
tok_del = logins_del.issue("east", "owner")
host_del = WorkflowHost({"east": target_del}, logins_del.authenticate)
res_del = host_del.call(tok_del, "run_workflow", {"resume": paused_del["resume"], "response": "ok"})
assert res_del["outputs"] == ["got:ok"]
assert logins_del.revoke(tok_del) is True

# Case B: Open WAL-mode databases with uncheckpointed -wal
team_wal = root / "team_wal.db"
flow_wal = root / "flow_wal.db"
tw = TeamGovStore(team_wal)
tw.register_bot(bot_id="owner", name="Owner")
tw.register_bot(bot_id="other", name="Other")
tw.register_engine(instance_id="local", name="Local", models=["m1"])
fw = WorkflowStore(flow_wal)
fw.save_workflow("owner", "ask", [
    {"id": "q", "type": "prompt", "text": "Q?", "save_as": "ans"},
    {"id": "e", "type": "emit", "text": "wal:{ans}"},
], {})
paused_wal = fw.run_workflow("owner", "ask", {})

team_writer = sqlite3.connect(team_wal, isolation_level=None)
flow_writer = sqlite3.connect(flow_wal, isolation_level=None)
try:
    assert team_writer.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() == "wal"
    team_writer.execute("PRAGMA wal_autocheckpoint=0")
    team_writer.execute(
        "INSERT INTO fish_bots67(id, name, name_norm, seq, created_at, updated_at) "
        "VALUES ('walbot', 'WalBot', 'walbot', 3, 't3', 't3')"
    )
    assert flow_writer.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() == "wal"
    flow_writer.execute("PRAGMA wal_autocheckpoint=0")
    flow_writer.execute(
        "INSERT INTO workflow69_versions VALUES ('walbot', 'ping', 1, ?, '{}', NULL)",
        ('[{"id":"p","type":"emit","text":"pong"}]',),
    )

    team_wal_file = Path(str(team_wal) + "-wal")
    flow_wal_file = Path(str(flow_wal) + "-wal")
    team_shm_file = Path(str(team_wal) + "-shm")
    flow_shm_file = Path(str(flow_wal) + "-shm")
    assert team_wal_file.is_file() and team_wal_file.stat().st_size > 0
    assert flow_wal_file.is_file() and flow_wal_file.stat().st_size > 0

    team_db_sha, team_wal_sha = sha(team_wal), sha(team_wal_file)
    flow_db_sha, flow_wal_sha = sha(flow_wal), sha(flow_wal_file)

    target_wal = root / "target_wal.db"
    sum_wal = migrate_workspace("east", team_wal, target_wal, workflow_source=flow_wal)
    assert sum_wal == {
        "workspace": "east", "team_bots": 3, "workflow_versions": 2,
        "workflow_pauses": 1, "login_sessions_dropped": 0,
    }
    assert team_wal_file.is_file() and team_shm_file.is_file()
    assert flow_wal_file.is_file() and flow_shm_file.is_file()
    assert sha(team_wal) == team_db_sha and sha(team_wal_file) == team_wal_sha
    assert sha(flow_wal) == flow_db_sha and sha(flow_wal_file) == flow_wal_sha
finally:
    team_writer.close()
    flow_writer.close()

logins_wal = HostLogins({"east": target_wal})
tok_owner = logins_wal.issue("east", "owner")
tok_walbot = logins_wal.issue("east", "walbot")
host_wal = WorkflowHost({"east": target_wal}, logins_wal.authenticate)
assert host_wal.call(tok_owner, "run_workflow", {
    "resume": paused_wal["resume"], "response": "ready"
})["outputs"] == ["wal:ready"]
assert host_wal.call(tok_walbot, "run_workflow", {"name": "ping"})["outputs"] == ["pong"]
assert logins_wal.revoke_bot("east", "walbot") == 1
"""
        proc = subprocess.run(
            [sys.executable, "-B", "-X", "utf8", "-W", "error", "-I", "-c",
             script, str(pkg_dir), str(sub_root)],
            cwd=str(sub_root),
            capture_output=True,
            text=True,
        )
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)


if __name__ == "__main__":
    unittest.main()
