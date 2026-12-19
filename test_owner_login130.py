"""Step 130 (G1): the owner signs in to Home with a passphrase and gets a person token."""
from contextlib import closing
import http.client
import json
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
import unittest

from daemon_host75 import HostLogins75, NotificationStore75
from eventstream92 import EventLog92
from owner_login130 import LOCK_SECONDS, MAX_FAILS, OwnerLocked, OwnerLogins130
from session_daemon112 import SessionDaemon112
from team_gov67 import TeamGovStore
from workflow_host71 import WorkflowHost

WS = "east"
OWNER = "cmeow"
PASS = "魚缸的晚安密語-2026"


class OwnerLoginStoreTests(unittest.TestCase):
    def setUp(self):
        root = Path(mkdtemp(prefix="owner130_"))
        self.db = root / "east.db"
        TeamGovStore(self.db).register_bot(bot_id="alice", name="Alice")
        WorkflowHost({WS: self.db}, lambda ctx: ctx)
        self.now = 1_800_000_000
        self.logins = HostLogins75({WS: self.db}, clock=lambda: self.now)
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        self.logins.register_person(WS, "guest", "客人")
        self.owners = OwnerLogins130(self.logins, clock=lambda: self.now)

    def who(self, token):
        return self.logins.authenticate_principal(token)

    def test_owner_gets_a_person_token(self):
        self.owners.set_passphrase(WS, OWNER, PASS)
        token = self.owners.login(WS, OWNER, PASS)
        ws, who = self.who(token)
        self.assertEqual((ws, who.kind, who.id, who.is_owner), (WS, "person", OWNER, True))
        with self.assertRaises(PermissionError):  # never a bot session
            self.logins.authenticate(token)

    def test_only_a_hash_is_stored(self):
        self.owners.set_passphrase(WS, OWNER, PASS)
        raw = self.db.read_bytes()
        self.assertNotIn(PASS.encode("utf-8"), raw)
        with closing(sqlite3.connect(self.db)) as db:
            salt, digest = db.execute("SELECT salt, hash FROM fish_owner_pass130").fetchone()
        self.assertEqual((len(salt), len(digest)), (16, 32))

    def test_only_the_owner_can_have_one(self):
        for person in ("guest", "alice", "nobody"):
            with self.subTest(person=person), self.assertRaises(ValueError):
                self.owners.set_passphrase(WS, person, PASS)
        with self.assertRaises(ValueError):
            self.owners.set_passphrase(WS, OWNER, "short")

    def test_wrong_inputs_return_none(self):
        self.owners.set_passphrase(WS, OWNER, PASS)
        for person, secret in ((OWNER, PASS + "x"), ("guest", PASS), ("alice", PASS),
                               (OWNER, "short"), (OWNER, None), (None, PASS)):
            with self.subTest(person=person, secret=secret):
                self.assertIsNone(self.owners.login(WS, person, secret))
        self.assertIsNone(OwnerLogins130(self.logins).login(WS, OWNER, PASS + "y"))

    def test_lockout_after_five_wrong_and_reset(self):
        self.owners.set_passphrase(WS, OWNER, PASS)
        for _ in range(MAX_FAILS - 1):
            self.assertIsNone(self.owners.login(WS, OWNER, "wrong-passphrase"))
        self.assertIsNotNone(self.owners.login(WS, OWNER, PASS))  # resets the count
        for _ in range(MAX_FAILS):
            self.assertIsNone(self.owners.login(WS, OWNER, "wrong-passphrase"))
        with self.assertRaises(OwnerLocked) as caught:
            self.owners.login(WS, OWNER, PASS)
        self.assertEqual(caught.exception.retry_after, LOCK_SECONDS)
        self.now += LOCK_SECONDS
        self.assertIsNotNone(self.owners.login(WS, OWNER, PASS))

    def test_removed_or_demoted_owner_cannot_sign_in(self):
        self.owners.set_passphrase(WS, OWNER, PASS)
        self.logins.remove_person(WS, OWNER)
        self.assertIsNone(self.owners.login(WS, OWNER, PASS))
        self.logins.register_person(WS, OWNER, "吸貓")  # back, but not the owner
        self.assertIsNone(self.owners.login(WS, OWNER, PASS))

    def test_new_passphrase_replaces_old_and_clear_disables(self):
        self.owners.set_passphrase(WS, OWNER, PASS)
        self.owners.set_passphrase(WS, OWNER, PASS + "-新")
        self.assertIsNone(self.owners.login(WS, OWNER, PASS))
        self.assertIsNotNone(self.owners.login(WS, OWNER, PASS + "-新"))
        self.assertTrue(self.owners.clear_passphrase(WS, OWNER))
        self.assertIsNone(self.owners.login(WS, OWNER, PASS + "-新"))


class OwnerLoginHttpTests(unittest.TestCase):
    def setUp(self):
        root = Path(mkdtemp(prefix="owner130h_"))
        db = root / "east.db"
        TeamGovStore(db).register_bot(bot_id="alice", name="Alice")
        paths = {WS: db}
        WorkflowHost(paths, lambda ctx: ctx)
        logins = HostLogins75(paths)
        logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        self.host = SessionDaemon112(workspace=WS, logins=logins,
                                     log=EventLog92(root / "events.db"),
                                     notification_store=NotificationStore75(root / "notes.db"),
                                     state_provider=lambda: {"available": True})
        self.addCleanup(self.host.stop)
        self.host.set_owner_passphrase(OWNER, PASS)
        self.host.start()
        self.logins = logins

    def call(self, path, data=None, raw=None, **headers):
        body = raw if raw is not None else (None if data is None else json.dumps(data))
        with closing(http.client.HTTPConnection("127.0.0.1", self.host.port, timeout=10)) as c:
            c.request("GET" if body is None else "POST", path, body, headers)
            with c.getresponse() as r:
                return r.status, json.loads(r.read())

    def test_owner_login_and_logout(self):
        status, data = self.call("/api/v1/owner/login", {"personId": OWNER, "passphrase": PASS})
        self.assertEqual(status, 200)
        _, who = self.logins.authenticate_principal(data["token"])
        self.assertEqual((who.kind, who.is_owner), ("person", True))
        status, events = self.call("/api/v1/events", Authorization="Bearer " + data["token"])
        self.assertEqual(status, 200)
        self.assertEqual(self.call("/api/v1/logout", {}, Authorization="Bearer " + data["token"]),
                         (200, {"ok": True}))
        with self.assertRaises(PermissionError):
            self.logins.authenticate_principal(data["token"])

    def test_browser_and_malformed_requests_rejected(self):
        good = {"personId": OWNER, "passphrase": PASS}
        for headers in ({"Origin": "http://127.0.0.1:5173"}, {"Authorization": "Bearer x"}):
            with self.subTest(headers=headers):
                self.assertEqual(self.call("/api/v1/owner/login", good, **headers)[0], 400)
        for body in ({"personId": OWNER}, {"code": "x", **good}, {"personId": OWNER, "passphrase": 1}):
            with self.subTest(body=body):
                self.assertEqual(self.call("/api/v1/owner/login", body)[0], 400)
        # The bot code route never takes a passphrase.
        self.assertEqual(self.call("/api/v1/login", good)[0], 400)

    def test_wrong_passphrase_then_lockout(self):
        bad = {"personId": OWNER, "passphrase": "wrong-passphrase"}
        for _ in range(MAX_FAILS):
            self.assertEqual(self.call("/api/v1/owner/login", bad),
                             (401, {"ok": False, "error": "unauthorized"}))
        self.assertEqual(self.call("/api/v1/owner/login", {"personId": OWNER, "passphrase": PASS}),
                         (429, {"ok": False, "error": "too many attempts"}))


if __name__ == "__main__":
    unittest.main()
