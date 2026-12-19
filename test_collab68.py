import ast
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
import threading
import unittest

import collab_dispatch68 as d
from collab68 import CollabStore, contains_secret, validate_db_path


class MutableClock:
    def __init__(self, current):
        self.current = current

    def __call__(self):
        return self.current


class Collab68Tests(unittest.TestCase):

    def test_null_flags(self):
        for key in ('consult','rework','in_my_folder'):
            with self.subTest(key=key), self.assertRaises(ValueError):
                d.coordinate_bots({'bot_ids':['worker2'],'message':'work',key:None},store=self.store,caller_bot='worker1')
        self.assertEqual(d.list_assignments({},store=self.store,viewer_bot='worker1')['assignments'],[])

    def test_replay_exact_membership(self):
        bid=d.burst(dict(task='test',instructions='check',items=['a','b']),store=self.store,caller_bot='worker1')['burstId']
        kw=dict(store=self.store,caller_bot='person',is_person=True)
        first=d.approve_burst(dict(burst_id=bid),**kw)['assignments']
        for caller,target in [('worker1','worker2'),('worker2','worker1')]:
            d.coordinate_bots(dict(bot_ids=[target],message='other',dedup_key=f'burst:{bid}:0'),store=self.store,caller_bot=caller)
        again=d.approve_burst(dict(burst_id=bid),**kw)['assignments']
        self.assertEqual([x['assignmentId'] for x in first],[x['assignmentId'] for x in again])

    def test_private_identifiers(self):
        key = 'ghp_' + 'B7a'*10
        for fn, args, auth in [
            (d.coordinate_bots, dict(bot_ids=[key], message='ok'), dict(caller_bot='worker1')),
            (d.approve_burst, dict(burst_id=key), dict(caller_bot='person',is_person=True)),
            (d.decline_burst, dict(burst_id=key), dict(caller_bot='person',is_person=True)),
            (d.get_assignment, dict(assignment_id=key), dict(viewer_bot='worker1')),
            (d.complete_assignment, dict(assignment_id=key,status='completed',summary='ok'),dict(caller_bot='worker1'))]:
            with self.subTest(fn=fn.__name__):
                with self.assertRaises(ValueError) as err:
                    fn(args, store=self.store, **auth)
                self.assertFalse(key in str(err.exception))

    def test_only_explicit_placeholders(self):
        for idx, sample in enumerate(['ghp_'+'ab'+word+'z12'*6 for word in
                ('EXAMPLE','YOUR_','DUMMY','REDACTED','PLACEHOLDER')] +
                ['Bearer '+'A'*20, 'password='+'b'*16, 'token=<opaque-value>']):
            with self.subTest(i=idx), self.assertRaises(ValueError):
                d.coordinate_bots(dict(bot_ids=['worker2'],message=sample),store=self.store,caller_bot='worker1')
        reopened=CollabStore(self.db_path)
        self.assertFalse(d.list_assignments({},store=reopened,viewer_bot='worker1')['assignments'])
        for safe in ('api_key=env:OPENAI_API_KEY','token=<YOUR_KEY>','password=***'):
            self.assertFalse(contains_secret(safe))

    def setUp(self):
        self.clock = MutableClock(datetime(2026, 12, 15, 10, 0, 0, tzinfo=timezone.utc))
        self.tmp_dir = Path(mkdtemp())
        self.db_path = self.tmp_dir / "collab68.sqlite3"
        self.store = CollabStore(self.db_path, clock=self.clock)
        self.store.register_bot(bot_id="chief", name="Chief", chief_of_staff=True)
        self.store.register_bot(bot_id="worker1", name="Worker One")
        self.store.register_bot(bot_id="worker2", name="Worker Two")
        self.store.register_bot(bot_id="person", name="Person")
        self.store.register_bot(bot_id="archived_bot", name="Old", archived=True)
        self.store.register_bot(bot_id="offline_bot", name="Off", reachable=False)

    def test_db_path_validation_persist_mode_clock_reopen_and_headless(self):
        for bad in ("", "   ", ":memory:", "FILE:x.db", "bad\x00.db", "../esc.db", str(self.tmp_dir), None, 12, True):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                validate_db_path(bad)
            with self.subTest(store_bad=bad), self.assertRaises(ValueError):
                CollabStore(bad)
        with self.assertRaises(ValueError):
            CollabStore(self.db_path, clock="not-callable")
        naive_store = CollabStore(self.db_path, clock=lambda: datetime(2026, 1, 1))
        with self.assertRaises(ValueError):
            naive_store.coordinate_bots(caller_bot="worker1", bot_ids=["worker2"], message="hi")
        with self.assertRaises(ValueError):
            self.store.coordinate_bots(
                caller_bot="worker1", bot_ids=["worker2"], message="hi", is_chief="true"
            )
        with self.assertRaises(ValueError):
            self.store.coordinate_bots(
                caller_bot="worker1", bot_ids=["worker2"], message="hi", consult=1
            )
        # Inspect the store connection. A separate sqlite3.connect has its own mode.
        con = self.store._connect()
        try:
            main = con.execute("PRAGMA database_list").fetchone()[2]
            self.assertTrue(self.db_path.samefile(main))
            self.assertEqual(con.execute("PRAGMA journal_mode").fetchone()[0].lower(), "persist")
        finally:
            con.close()
        reopened = CollabStore(self.db_path, clock=self.clock)
        self.assertEqual(d.list_assignments({}, store=reopened, viewer_bot="worker1")["assignments"], [])
        here = Path(__file__).resolve().parent
        forbidden = {"tkinter", "http", "socketserver", "flask", "fastapi", "webview"}
        for fname in ("collab68.py", "collab_dispatch68.py", "test_collab68.py", "test_collab_dispatch68.py"):
            tree = ast.parse((here / fname).read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for a in node.names:
                        self.assertNotIn(a.name.split(".")[0], forbidden)
                elif isinstance(node, ast.ImportFrom) and node.module:
                    self.assertNotIn(node.module.split(".")[0], forbidden)

    def test_coordinate_permissions_kinds_threads_secrets_and_rework(self):
        st = self.store
        # target validation and permissions
        with self.assertRaises(ValueError):
            d.coordinate_bots({"bot_ids": ["worker1"], "message": "hi"}, store=st, caller_bot="worker1")
        with self.assertRaises(ValueError):
            d.coordinate_bots({"bot_ids": ["missing"], "message": "hi"}, store=st, caller_bot="worker1")
        with self.assertRaises(ValueError):
            d.coordinate_bots({"bot_ids": ["archived_bot"], "message": "hi"}, store=st, caller_bot="worker1")
        with self.assertRaises(ValueError):
            d.coordinate_bots({"bot_ids": ["offline_bot"], "message": "hi"}, store=st, caller_bot="worker1")
        with self.assertRaises(PermissionError):
            d.coordinate_bots({"bot_ids": ["chief"], "message": "hi"}, store=st, caller_bot="worker1")
        allowed_chief = d.coordinate_bots(
            {"bot_ids": ["chief"], "message": "report", "reason": "need view"},
            store=st, caller_bot="worker1", is_chief=True,
        )
        self.assertEqual(allowed_chief["assignments"][0]["kind"], "work")
        self.assertEqual(allowed_chief["assignments"][0]["status"], "queued")
        self.assertEqual(len(st.outbox_events()), 1)

        # consult and rework exclusivity, rework precondition
        with self.assertRaises(ValueError):
            d.coordinate_bots(
                {"bot_ids": ["worker2"], "message": "x", "consult": True, "rework": True},
                store=st, caller_bot="worker1",
            )
        with self.assertRaises(ValueError):
            d.coordinate_bots(
                {"bot_ids": ["worker2"], "message": "x", "rework": True}, store=st, caller_bot="worker1"
            )
        consult = d.coordinate_bots(
            {"bot_ids": ["worker2"], "message": "advice", "consult": True},
            store=st, caller_bot="worker1",
        )
        self.assertEqual(consult["assignments"][0]["kind"], "consult")
        self.assertIs(consult["assignments"][0]["consult"], True)

        # threads: new requires title, existing must belong to target, standing default
        with self.assertRaises(ValueError):
            d.coordinate_bots(
                {"bot_ids": ["worker2"], "message": "x", "thread": "new"}, store=st, caller_bot="worker1"
            )
        new_thr = d.coordinate_bots(
            {"bot_ids": ["worker2"], "message": "x", "thread": "new", "title": "Task 1"},
            store=st, caller_bot="worker1",
        )
        tid = new_thr["assignments"][0]["threadId"]
        self.assertTrue(tid.startswith("thr_"))
        reuse = d.coordinate_bots(
            {"bot_ids": ["worker2"], "message": "y", "thread": tid}, store=st, caller_bot="worker1"
        )
        self.assertEqual(reuse["assignments"][0]["threadId"], tid)
        with self.assertRaises(ValueError):
            d.coordinate_bots(
                {"bot_ids": ["worker1"], "message": "z", "thread": tid}, store=st, caller_bot="worker2"
            )

        # file path traversal rejected
        for bad_files in (["../x"], ["a/../../x"], ["/etc/passwd"], ["C:/x"], [r"a\b"], ["a//b"]):
            with self.subTest(bad_files=bad_files), self.assertRaises(ValueError):
                d.coordinate_bots(
                    {"bot_ids": ["worker2"], "message": "x", "files": bad_files},
                    store=st, caller_bot="worker1",
                )

        # secrets rejected with no echo; placeholders allowed
        secrets = [
            "sk-abc1234567890",
            "ｓｋ－ａｂｃ１２３４５６７８",
            "sk-abc\u200b1234567890",
            "Bearer abcdefgh12345",
            "password=hunter2pass",
            "密碼：hunter2pass",
            "-----BEGIN PRIVATE KEY-----",
            "postgres://user:hunter2@db/x",
            "ghp_abcdefgh123456",
        ]
        for s in secrets:
            with self.subTest(secret=s), self.assertRaises(ValueError) as ctx:
                d.coordinate_bots(
                    {"bot_ids": ["worker2"], "message": s}, store=st, caller_bot="worker1"
                )
            self.assertNotIn(s, str(ctx.exception))
            self.assertFalse(contains_secret("api_key=env:OPENAI_API_KEY"))
        with self.assertRaises(ValueError) as ctx:
            d.coordinate_bots(
                {"bot_ids": ["worker2"], "message": "x", "files": ["sk-abc1234567890/a.txt"]},
                store=st, caller_bot="worker1",
            )
        self.assertNotIn("sk-abc1234567890", str(ctx.exception))
        with self.assertRaises(ValueError):
            d.burst(
                {"task": "t", "instructions": "i", "items": ["ok", "ghp_abcdefgh123456"]},
                store=st, caller_bot="worker1",
            )
        ok = d.coordinate_bots(
            {"bot_ids": ["worker2"], "message": "api_key=env:OPENAI_API_KEY", "reply": "none"},
            store=st, caller_bot="worker1",
        )
        self.assertEqual(ok["assignments"][0]["replyRequested"], "none")

        # complete -> rework allowed and points to previous assignment
        aid = consult["assignments"][0]["assignmentId"]
        with self.assertRaises(PermissionError):
            d.complete_assignment(
                {"assignment_id": aid, "status": "completed", "summary": "done"}, store=st, caller_bot="worker1"
            )
        done = d.complete_assignment(
            {"assignment_id": aid, "status": "completed", "summary": "done"}, store=st, caller_bot="worker2"
        )
        self.assertEqual(done["status"], "completed")
        with self.assertRaises(ValueError):
            d.complete_assignment(
                {"assignment_id": aid, "status": "failed", "summary": "twice"}, store=st, caller_bot="worker2"
            )
        # complete the most recent worker1 -> worker2 assignment before requesting rework
        latest_aid = ok["assignments"][0]["assignmentId"]
        d.complete_assignment(
            {"assignment_id": latest_aid, "status": "failed", "summary": "needs redo"}, store=st, caller_bot="worker2"
        )
        rw = d.coordinate_bots(
            {"bot_ids": ["worker2"], "message": "redo", "rework": True}, store=st, caller_bot="worker1"
        )
        self.assertEqual(rw["assignments"][0]["kind"], "rework")
        self.assertEqual(rw["assignments"][0]["reworkOf"], latest_aid)

    def test_dedup_replay_and_conflict(self):
        st = self.store
        args = {"bot_ids": ["worker1", "worker2"], "message": "batch", "dedup_key": "k1"}
        first = d.coordinate_bots(args, store=st, caller_bot="person")
        self.assertFalse(first["reused"])
        count_before = len(st.outbox_events())
        second = d.coordinate_bots(dict(args), store=st, caller_bot="person")
        self.assertTrue(second["reused"])
        self.assertEqual(
            [a["assignmentId"] for a in first["assignments"]],
            [a["assignmentId"] for a in second["assignments"]],
        )
        self.assertEqual(len(st.outbox_events()), count_before)
        with self.assertRaises(ValueError):
            d.coordinate_bots(
                {"bot_ids": ["worker1"], "message": "different", "dedup_key": "k1"},
                store=st, caller_bot="person",
            )
        listed = d.list_assignments({}, store=st, viewer_bot="person")["assignments"]
        self.assertEqual(len(listed), 2)

    def test_burst_pending_approval_decline_and_isolation(self):
        st = self.store
        burst = d.burst(
            {"task": "plan", "instructions": "check items", "items": ["a", "b", "c"]},
            store=st, caller_bot="worker1",
        )
        self.assertEqual(burst["status"], "pending")
        self.assertEqual(burst["partCount"], 3)
        self.assertEqual(burst["card"]["approve"], "person_only")
        self.assertEqual(d.list_assignments({}, store=st, viewer_bot="worker1")["assignments"], [])
        with self.assertRaises(PermissionError):
            d.approve_burst({"burst_id": burst["burstId"]}, store=st, caller_bot="worker1")
        with self.assertRaises(PermissionError):
            d.decline_burst({"burst_id": burst["burstId"]}, store=st, caller_bot="worker1")
        approved = d.approve_burst(
            {"burst_id": burst["burstId"]}, store=st, caller_bot="person", is_person=True
        )
        self.assertFalse(approved["alreadyApproved"])
        self.assertEqual(len(approved["assignments"]), 3)
        self.assertTrue(all(a["targetBotId"] == "worker1" and a["status"] == "queued" for a in approved["assignments"]))
        with self.assertRaises(ValueError):
            d.decline_burst({"burst_id": burst["burstId"]}, store=st, caller_bot="person", is_person=True)
        again = d.approve_burst(
            {"burst_id": burst["burstId"]}, store=st, caller_bot="person", is_person=True
        )
        self.assertTrue(again["alreadyApproved"])
        self.assertEqual(
            [a["assignmentId"] for a in again["assignments"]],
            [a["assignmentId"] for a in approved["assignments"]],
        )
        self.assertEqual(len(d.list_assignments({}, store=st, viewer_bot="worker1")["assignments"]), 3)

        burst2 = d.burst(
            {"task": "plan2", "instructions": "do", "items": ["x", "y"]}, store=st, caller_bot="worker1"
        )
        dec = d.decline_burst(
            {"burst_id": burst2["burstId"]}, store=st, caller_bot="person", is_person=True
        )
        self.assertEqual(dec["status"], "declined")
        with self.assertRaises(ValueError):
            d.approve_burst({"burst_id": burst2["burstId"]}, store=st, caller_bot="person", is_person=True)
        with self.assertRaises(ValueError):
            d.decline_burst({"burst_id": burst2["burstId"]}, store=st, caller_bot="person", is_person=True)

        # cross-member isolation
        self.assertEqual(d.list_assignments({}, store=st, viewer_bot="worker2")["assignments"], [])
        with self.assertRaises(PermissionError):
            d.get_assignment(
                {"assignment_id": approved["assignments"][0]["assignmentId"]}, store=st, viewer_bot="worker2"
            )
        got = d.get_assignment(
            {"assignment_id": approved["assignments"][0]["assignmentId"]}, store=st, viewer_bot="worker1"
        )
        self.assertEqual(got["targetBotId"], "worker1")
        queued = d.list_assignments({"status": "queued"}, store=st, viewer_bot="worker1")["assignments"]
        self.assertEqual(len(queued), 3)

    def test_concurrent_dual_thread_dual_connection_writes(self):
        conc_db = Path(mkdtemp()) / "conc68.sqlite3"
        s1 = CollabStore(conc_db)
        s2 = CollabStore(conc_db)
        for s in (s1, s2):
            s.register_bot(bot_id="boss", name="Boss")
            s.register_bot(bot_id="w1", name="W1")
        errors = []
        lock = threading.Lock()
        barrier = threading.Barrier(2)
        rounds = 25

        def worker(store_inst, tag):
            try:
                barrier.wait(timeout=5)
                for i in range(rounds):
                    d.coordinate_bots(
                        {
                            "bot_ids": ["w1"],
                            "message": f"{tag}-{i}",
                            "dedup_key": f"{tag}-{i}",
                        },
                        store=store_inst,
                        caller_bot="boss",
                    )
            except BaseException as exc:
                with lock:
                    errors.append(exc)

        t1 = threading.Thread(target=worker, args=(s1, "A"))
        t2 = threading.Thread(target=worker, args=(s2, "B"))
        t1.start(); t2.start(); t1.join(timeout=30); t2.join(timeout=30)
        self.assertEqual(errors, [])
        rows = d.list_assignments({}, store=s1, viewer_bot="boss")["assignments"]
        self.assertEqual(len(rows), rounds * 2)
        self.assertEqual(len({r["assignmentId"] for r in rows}), rounds * 2)
        ev = s1.outbox_events()
        self.assertEqual(len(ev), rounds * 2)
        self.assertEqual([e["seq"] for e in ev], list(range(1, rounds * 2 + 1)))


if __name__ == "__main__":
    unittest.main()
