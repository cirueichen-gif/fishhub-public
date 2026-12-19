import hashlib
import os
import sqlite3
import subprocess
import sys
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from tempfile import mkdtemp

from host_auth72 import HostLogins
from team_gov67 import TeamGovStore
from workflow_host71 import WorkflowHost


class HostLoginTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(mkdtemp())
        self.paths = {w: self.root / (w + ".db") for w in ("east", "west")}
        for w, path in self.paths.items():
            team = TeamGovStore(path)
            team.register_bot(bot_id="owner", name="Owner")
            team.register_bot(bot_id="other", name=w)
            team.register_engine(instance_id="local", name="Local", models=[w])
        WorkflowHost(self.paths, lambda ctx: ctx)
        self.now = [1000]
        self.logins = HostLogins(self.paths, clock=lambda: self.now[0])

    @staticmethod
    def tables(path):
        with closing(sqlite3.connect(path)) as db:
            return {r[0] for r in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}

    def session_rows(self, workspace="east", bot="owner"):
        with closing(sqlite3.connect(self.paths[workspace])) as db:
            return db.execute(
                "SELECT digest, bot, issued_at, expires_at, revoked FROM login72_sessions WHERE bot=?",
                (bot,)).fetchall()

    def test_issue_restart_and_digest_only(self):
        self.assertNotIn("login72_sessions", self.tables(self.paths["east"]))
        self.assertNotIn("login72_sessions", self.tables(self.paths["west"]))
        token = self.logins.issue("east", "owner", ttl_seconds=60)
        self.assertRegex(token, r"^[0-9a-f]{64}$")
        self.assertEqual(self.logins.authenticate(token), ("east", "owner"))
        reopened = HostLogins(self.paths, clock=lambda: self.now[0])
        self.assertEqual(reopened.authenticate(token), ("east", "owner"))
        raw = self.paths["east"].read_bytes()
        self.assertNotIn(token.encode("ascii"), raw)
        self.assertNotIn(token.upper().encode("ascii"), raw)
        digest = hashlib.sha256(token.encode("ascii")).hexdigest()
        rows = self.session_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][0], digest)
        self.assertEqual(rows[0][1:], ("owner", 1000, 1060, 0))
        self.assertIn(digest.encode("ascii"), raw)

    def test_expiry_boundary(self):
        token = self.logins.issue("east", "owner", ttl_seconds=60)
        self.now[0] = 1059
        self.assertEqual(self.logins.authenticate(token), ("east", "owner"))
        self.now[0] = 1060
        with self.assertRaises(PermissionError) as caught:
            self.logins.authenticate(token)
        self.assertEqual(str(caught.exception), "login unavailable")
        self.assertNotIn(token, str(caught.exception))
        self.now[0] = 2000
        with self.assertRaises(PermissionError):
            self.logins.authenticate(token)

    def test_revoke_and_idempotence(self):
        token = self.logins.issue("east", "owner")
        self.assertTrue(self.logins.revoke(token))
        self.assertFalse(self.logins.revoke(token))
        with self.assertRaises(PermissionError):
            self.logins.authenticate(token)
        self.assertFalse(self.logins.revoke("0" * 64))
        reopened = HostLogins(self.paths, clock=lambda: self.now[0])
        with self.assertRaises(PermissionError):
            reopened.authenticate(token)
        for bad in (None, "", 3, token.upper(), token + "0"):
            with self.assertRaises(ValueError):
                self.logins.revoke(bad)

    def test_revoke_bot(self):
        first = self.logins.issue("east", "owner")
        second = self.logins.issue("east", "other")
        self.assertEqual(self.logins.revoke_bot("east", "owner"), 1)
        self.assertEqual(self.logins.revoke_bot("east", "owner"), 0)
        with self.assertRaises(PermissionError):
            self.logins.authenticate(first)
        self.assertEqual(self.logins.authenticate(second), ("east", "other"))
        self.assertEqual(self.logins.revoke_bot("east", "ghost"), 0)
        with self.assertRaises(ValueError):
            self.logins.revoke_bot("missing", "owner")
        with self.assertRaises(ValueError):
            self.logins.revoke_bot("east", None)

    def test_deleted_bot(self):
        token = self.logins.issue("east", "owner", ttl_seconds=600)
        TeamGovStore(self.paths["east"]).propose_bot_deletion(
            caller_bot="other", bot_id="owner", reason="test", is_person=True)
        with self.assertRaises(PermissionError):
            self.logins.authenticate(token)
        with self.assertRaises(ValueError):
            self.logins.issue("east", "owner")
        with self.assertRaises(PermissionError):
            self.logins.authenticate(token)

    def test_malformed_tokens_do_not_echo(self):
        token = self.logins.issue("east", "owner")
        bads = [None, "", 17, token.upper(), token[:-1], token + "0", " " + token,
                "g" * 64, token.encode("ascii")]
        for bad in bads:
            with self.assertRaises(PermissionError) as caught:
                self.logins.authenticate(bad)
            self.assertEqual(str(caught.exception), "login unavailable")
            if type(bad) is str and bad.strip():
                self.assertNotIn(bad.strip(), str(caught.exception))

    def test_issue_validation(self):
        for ttl in (0, -1, True, 1.5, "60", 604801, None):
            with self.assertRaises(ValueError):
                self.logins.issue("east", "owner", ttl_seconds=ttl)
        for workspace, bot in (("missing", "owner"), ("east", "ghost"),
                               ("east", "owner\x00"), ("east", ["owner"]),
                               (["east"], "owner"), (None, "owner")):
            with self.assertRaises(ValueError):
                self.logins.issue(workspace, bot)
        for secret in ("sk-" + "a" * 24, "password=hunter2", "token: abcdef123456"):
            with self.assertRaises(ValueError) as caught:
                self.logins.issue("east", secret)
            self.assertNotIn(secret, str(caught.exception))
            self.assertNotIn("hunter2", str(caught.exception))

    def test_clock_failures_closed(self):
        with self.assertRaises(ValueError):
            HostLogins(self.paths, clock="now")
        for bad in (True, float("nan"), float("inf"), "1", None):
            logins = HostLogins(self.paths, clock=lambda bad=bad: bad)
            token = HostLogins(self.paths).issue("east", "owner")
            with self.assertRaises(ValueError):
                logins.issue("east", "owner")
            with self.assertRaises(PermissionError):
                logins.authenticate(token)

    def test_cap_and_prune(self):
        tokens = [self.logins.issue("east", "owner", ttl_seconds=600) for _ in range(64)]
        with self.assertRaises(ValueError):
            self.logins.issue("east", "owner", ttl_seconds=600)
        self.assertTrue(self.logins.revoke(tokens[0]))
        replacement = self.logins.issue("east", "owner", ttl_seconds=600)
        self.assertEqual(self.logins.authenticate(replacement), ("east", "owner"))
        self.now[0] = 1700
        fresh = self.logins.issue("east", "owner", ttl_seconds=60)
        self.assertEqual(self.logins.authenticate(fresh), ("east", "owner"))
        with closing(sqlite3.connect(self.paths["east"])) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM login72_sessions").fetchone()[0], 1)

    def test_multi_workspace(self):
        east = self.logins.issue("east", "owner")
        west = self.logins.issue("west", "owner")
        self.assertNotEqual(east, west)
        self.assertEqual(self.logins.authenticate(east), ("east", "owner"))
        self.assertEqual(self.logins.authenticate(west), ("west", "owner"))
        self.logins.revoke(west)
        self.assertEqual(self.logins.authenticate(east), ("east", "owner"))
        with self.assertRaises(PermissionError):
            self.logins.authenticate(west)

    def test_bad_configuration_refused(self):
        with self.assertRaises(ValueError):
            HostLogins({}, clock=lambda: self.now[0])
        with self.assertRaises(ValueError):
            HostLogins(["east"], clock=lambda: self.now[0])
        with self.assertRaises(ValueError):
            HostLogins({"east": self.paths["east"], "west": self.paths["east"]})
        with self.assertRaises(ValueError):
            HostLogins({"east": self.root / "missing.db"})
        with self.assertRaises(ValueError):
            HostLogins({"east": ":memory:"})
        with self.assertRaises(ValueError):
            HostLogins({"west": self.paths["east"]})
        bare = self.root / "bare.db"
        TeamGovStore(bare)
        with self.assertRaises(ValueError):
            HostLogins({"east": bare})
        self.assertNotIn("login72_sessions", self.tables(bare))
        plain = self.root / "plain.db"
        plain.write_bytes(b"not a database")
        with self.assertRaises(ValueError):
            HostLogins({"east": plain})
        self.assertNotIn("login72_sessions", self.tables(self.paths["east"]))

    def test_tampered_binding_fails_closed(self):
        token = self.logins.issue("east", "owner")
        with closing(sqlite3.connect(self.paths["east"])) as db:
            db.execute("UPDATE workflow71_workspace SET name='west' WHERE id=1")
            db.commit()
        with self.assertRaises(PermissionError):
            self.logins.authenticate(token)
        with self.assertRaises(ValueError):
            self.logins.issue("east", "owner")
        with self.assertRaises(ValueError):
            self.logins.revoke(token)
        with self.assertRaises(ValueError):
            HostLogins(self.paths, clock=lambda: self.now[0])

    def test_workflow_host_integration(self):
        token = self.logins.issue("east", "owner", ttl_seconds=60)
        host = WorkflowHost(self.paths, self.logins.authenticate)
        steps = [dict(id="q", type="prompt", text="Ready?"),
                 dict(id="a", type="emit", text="done")]
        host.save(token, name="flow", defaults={}, steps=steps)
        host.save(token, name="west-only", defaults={}, steps=steps)
        pending = host.call(token, "run_workflow", dict(name="flow"))
        self.assertEqual(pending["status"], "paused")
        host = WorkflowHost(self.paths, HostLogins(
            self.paths, clock=lambda: self.now[0]).authenticate)
        done = host.call(token, "run_workflow",
                         dict(resume=pending["resume"], response="ok"))
        self.assertEqual(done["outputs"], ["done"])

        token_other = self.logins.issue("east", "other", ttl_seconds=600)
        host.save(token, name="guarded", defaults={}, steps=steps)
        guarded = host.call(token, "run_workflow", dict(name="guarded"))
        with self.assertRaises(ValueError):
            host.call(token_other, "run_workflow",
                      dict(resume=guarded["resume"], response="ok"))

        self.assertTrue(self.logins.revoke(token))
        for action, args in (("run_workflow", dict(name="flow")),
                             ("workflow_edit", dict(name="flow", action="undo", undo="0" * 64))):
            with self.assertRaises(PermissionError):
                host.call(token, action, args)
        with self.assertRaises(PermissionError):
            host.save(token, name="x", defaults={}, steps=steps)

    def test_workflow_expiry_and_deletion(self):
        host = WorkflowHost(self.paths, self.logins.authenticate)
        steps = [dict(id="q", type="prompt", text="Ready?"),
                 dict(id="a", type="emit", text="done")]
        token = self.logins.issue("east", "owner", ttl_seconds=10)
        host.save(token, name="flow", defaults={}, steps=steps)
        pending = host.call(token, "run_workflow", dict(name="flow"))
        self.now[0] = 1010
        with self.assertRaises(PermissionError):
            host.call(token, "run_workflow", dict(resume=pending["resume"], response="ok"))
        token2 = self.logins.issue("east", "owner", ttl_seconds=600)
        TeamGovStore(self.paths["east"]).propose_bot_deletion(
            caller_bot="other", bot_id="owner", reason="test", is_person=True)
        with self.assertRaises(PermissionError):
            host.call(token2, "run_workflow", dict(name="flow"))

    def test_concurrent_use_and_revoke(self):
        token = self.logins.issue("east", "owner", ttl_seconds=600)
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(lambda _: self.logins.authenticate(token), range(8)))
        self.assertEqual(results, [("east", "owner")] * 8)
        with ThreadPoolExecutor(max_workers=8) as pool:
            issued = list(pool.map(lambda _: self.logins.issue("east", "owner"), range(8)))
        self.assertEqual(len(set(issued)), 8)
        barrier = threading.Barrier(2)

        def revoke_once():
            barrier.wait()
            return self.logins.revoke(token)

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = sorted(pool.map(lambda _: revoke_once(), range(2)))
        self.assertEqual(outcomes, [False, True])
        with self.assertRaises(PermissionError):
            self.logins.authenticate(token)

    def test_connect_requires_persist_raises_value_error(self):
        with self.assertRaises(ValueError) as caught:
            HostLogins._connect(":memory:")
        self.assertEqual(str(caught.exception), "login database requires PERSIST")

    def test_clean_subprocess_without_sitecustomize(self):
        pkg_dir = Path(__file__).resolve().parent
        sub_root = self.root / "clean_sub"
        sub_root.mkdir()
        script = """
import sys
from pathlib import Path

assert "sitecustomize" not in sys.modules
sys.path.insert(0, sys.argv[1])

from host_auth72 import HostLogins
from team_gov67 import TeamGovStore
from workflow_host71 import WorkflowHost

root = Path(sys.argv[2])
paths = {w: root / (w + ".db") for w in ("east", "west")}
for w, path in paths.items():
    team = TeamGovStore(path)
    team.register_bot(bot_id="owner", name="Owner")
    team.register_bot(bot_id="other", name=w)
    team.register_engine(instance_id="local", name="Local", models=[w])

WorkflowHost(paths, lambda ctx: ctx)
logins = HostLogins(paths)
host = WorkflowHost(paths, logins.authenticate)

t1 = logins.issue("east", "owner", ttl_seconds=60)
t2 = logins.issue("east", "other", ttl_seconds=60)
t3 = logins.issue("east", "owner", ttl_seconds=60)
assert logins.authenticate(t1) == ("east", "owner")

steps = [
    {"id": "q", "type": "prompt", "text": "Ready?", "save_as": "ans"},
    {"id": "a", "type": "emit", "text": "done:{ans}"},
]
host.save(t1, name="flow", defaults={}, steps=steps)
pending = host.call(t1, "run_workflow", {"name": "flow"})
assert pending["status"] == "paused"
done = host.call(t1, "run_workflow", {"resume": pending["resume"], "response": "yes"})
assert done["outputs"] == ["done:yes"]

assert logins.revoke(t1) is True
assert logins.revoke(t1) is False
for fn in (lambda: logins.authenticate(t1), lambda: host.call(t1, "run_workflow", {"name": "flow"})):
    try:
        fn()
    except PermissionError:
        pass
    else:
        raise AssertionError("expected PermissionError after revoke")

assert logins.revoke_bot("east", "owner") == 1
assert logins.revoke_bot("east", "owner") == 0
try:
    logins.authenticate(t3)
except PermissionError:
    pass
else:
    raise AssertionError("expected PermissionError after revoke_bot")
assert logins.authenticate(t2) == ("east", "other")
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
