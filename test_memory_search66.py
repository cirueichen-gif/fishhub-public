from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
import threading
import unittest

from memory_dispatch66 import (
    memory_log,
    memory_update,
    propose_team_memory,
    session_search,
)
from memory_search66 import MemorySearchStore


class MutableClock:
    def __init__(self, current):
        self.current = current

    def __call__(self):
        return self.current


class MemorySearch66Tests(unittest.TestCase):
    def setUp(self):
        self.clock = MutableClock(datetime(2026, 12, 15, 12, 0, 0, tzinfo=timezone.utc))
        self.db_path = Path(mkdtemp()) / "memory_search66.sqlite3"
        self.store = MemorySearchStore(self.db_path, clock=self.clock)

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

    def test_db_path_rejection_persist_mode_clock_and_reopen(self):
        for bad in (
            "",
            "   ",
            ":memory:",
            ":MEMORY:",
            "file::memory:",
            "FILE:test66.sqlite3",
            "bad\x00path.db",
            None,
            123,
            True,
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                MemorySearchStore(bad)

        with self.assertRaises(ValueError):
            MemorySearchStore(self.db_path, clock="not-callable")

        naive_store = MemorySearchStore(
            Path(mkdtemp()) / "naive_clock66.sqlite3",
            clock=lambda: datetime(2026, 12, 15, 12, 0, 0),
        )
        with self.assertRaises(ValueError):
            naive_store.read_memory("ws1", "b1")

        # Inspect the store connection. A separate sqlite3.connect has its own mode.
        con = self.store._connect()
        try:
            main = con.execute("PRAGMA database_list").fetchone()[2]
            self.assertTrue(self.db_path.samefile(main))
            mode = con.execute("PRAGMA journal_mode").fetchone()[0]
        finally:
            con.close()
        self.assertEqual(mode.lower(), "persist")

        memory_update(
            {"action": "append", "text": "Persistent fact alpha"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        reopened = MemorySearchStore(self.db_path, clock=self.clock)
        snap = reopened.read_memory("ws1", "b1")
        self.assertEqual([e["text"] for e in snap["entries"]], ["Persistent fact alpha"])

    def test_secret_blocking_normalization_placeholders_and_no_echo(self):
        blocked_samples = [
            ("sk-proj-AbCdEf1234567890", "AbCdEf1234567890"),
            ("sk_live_51AbCdEf12345678", "51AbCdEf12345678"),
            ("ghp_1a2B3c4D5e6F7g8H9i0J", "1a2B3c4D5e6F7g8H9i0J"),
            ("glpat-a1B2c3D4e5F6g7H8", "a1B2c3D4e5F6g7H8"),
            ("npm_a1B2c3D4e5F6g7H8", "a1B2c3D4e5F6g7H8"),
            ("hf_a1B2c3D4e5F6g7H8", "a1B2c3D4e5F6g7H8"),
            ("SG.abc12345678.def9012345", "abc12345678"),
            ("ya29.a0AfH6SMBx12345678", "a0AfH6SMBx12345678"),
            ("AIzaSyDaGmWKa4JsXZ-HjGw7ISLn", "SyDaGmWKa4JsXZ"),
            ("AKIAIOSFODNN7EXAMPLE", "IOSFODNN7EXAMPLE"),
            ("Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.abc.def", "eyJhbGciOiJIUzI1NiJ9"),
            ("Authorization: Basic dXNlcjpwYXNzd29yZA==", "dXNlcjpwYXNzd29yZA"),
            ("-----BEGIN RSA PRIVATE KEY-----", "PRIVATE KEY"),
            ("postgres://admin:s3cr3tPass@db.internal:5432/app", "s3cr3tPass"),
            ("password=Hunter2!Secret", "Hunter2!Secret"),
            ("密碼：mySuperSecret99", "mySuperSecret99"),
            ("密碼：超級機密口令", "超級機密口令"),
            # Full-width bypass attempts
            ("ｓｋ－１２３４５６７８９０ａｂｃｄ", "１２３４５６７８９０"),
            ("ｐａｓｓｗｏｒｄ＝Ｓｅｃｒｅｔ９９", "Ｓｅｃｒｅｔ９９"),
            ("－－－－－ＢＥＧＩＮ　ＰＲＩＶＡＴＥ　ＫＥＹ－－－－－", "ＢＥＧＩＮ"),
            # Zero-width character bypass attempts
            ("s\u200bk-1234567890abcdef", "1234567890abcdef"),
            ("g\u200chp_1a2B3c4D5e6F7g8H", "1a2B3c4D5e6F7g8H"),
            ("密\u200b碼：zWsecret888", "zWsecret888"),
        ]

        for secret_text, leak_probe in blocked_samples:
            with self.subTest(tool="memory_update", sample=secret_text):
                with self.assertRaises(ValueError) as ctx:
                    memory_update(
                        {"action": "append", "text": f"note {secret_text}"},
                        store=self.store,
                        caller_workspace="ws1",
                        caller_bot="b1",
                    )
                self.assertNotIn(leak_probe, str(ctx.exception))
                self.assertNotIn(secret_text, str(ctx.exception))

            with self.subTest(tool="memory_log", sample=secret_text):
                with self.assertRaises(ValueError) as ctx:
                    memory_log(
                        {"text": f"log {secret_text}"},
                        store=self.store,
                        caller_workspace="ws1",
                        caller_bot="b1",
                    )
                self.assertNotIn(leak_probe, str(ctx.exception))

            with self.subTest(tool="propose_team_memory", sample=secret_text):
                with self.assertRaises(ValueError) as ctx:
                    propose_team_memory(
                        {"kind": "term", "name": "OpsNote", "detail": f"ref {secret_text}"},
                        store=self.store,
                        caller_workspace="ws1",
                        caller_bot="b1",
                    )
                self.assertNotIn(leak_probe, str(ctx.exception))

        # Aliases and name/key in propose_team_memory are also scanned
        with self.assertRaises(ValueError) as ctx:
            propose_team_memory(
                {
                    "kind": "term",
                    "name": "SafeName",
                    "detail": "Safe detail",
                    "aliases": ["ghp_1a2B3c4D5e6F7g8H9i0J"],
                },
                store=self.store,
                caller_workspace="ws1",
                caller_bot="b1",
            )
        self.assertNotIn("1a2B3c4D", str(ctx.exception))

        # Safe placeholder & instructional sentences MUST pass
        safe_samples = [
            "token 放環境變數，絕不貼進對話",
            "API key 存在環境變數 OPENAI_API_KEY",
            "範例標頭：Authorization: Bearer <YOUR_TOKEN>",
            "系統採用 Bearer 驗證機制",
            "連線格式：postgres://user:<PASSWORD>@localhost:5432/db",
            "設定範例：password=${DB_PASSWORD}",
            "測試範例：password=PLACEHOLDER",
            "密碼：請從環境變數讀取",
            "密碼：<留空>",
            "金鑰格式如 sk-xxxx 或 ghp_placeholder",
        ]
        for safe_text in safe_samples:
            with self.subTest(safe=safe_text):
                res = memory_update(
                    {"action": "append", "text": safe_text},
                    store=self.store,
                    caller_workspace="ws1",
                    caller_bot="b1",
                )
                self.assertEqual(res["entry"]["text"], safe_text)
                lres = memory_log(
                    {"text": safe_text},
                    store=self.store,
                    caller_workspace="ws1",
                    caller_bot="b1",
                )
                self.assertEqual(lres["text"], safe_text)

    def test_memory_update_lifecycle_until_prefer_forget_tombstone_and_undo(self):
        # 1. append with until + scope
        r_app = memory_update(
            {
                "action": "append",
                "text": "Temporary sprint goal: finish step 66",
                "scope": "everywhere",
                "until": "2026-12-20",
            },
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertEqual(r_app["entry"]["until"], "2026-12-20")
        self.assertEqual(r_app["entry"]["scope"], "everywhere")

        # 2. replace preserves until when omitted and updates text
        r_rep = memory_update(
            {
                "action": "replace",
                "old_text": "finish step 66",
                "text": "Temporary sprint goal: ship step 66 package",
            },
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertEqual(r_rep["entry"]["until"], "2026-12-20")
        self.assertIn("ship step 66", r_rep["entry"]["text"])

        # 3. until expiry check: visible on 2026-12-20 (today == until), hidden on 2026-12-21 (today > until)
        self.clock.current = datetime(2026, 12, 20, 23, 59, 0, tzinfo=timezone.utc)
        self.assertEqual(len(self.store.read_memory("ws1", "b1")["entries"]), 1)
        s_before = session_search(
            {"query": "ship step 66", "scope": "memory"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertEqual(s_before["total"], 1)

        self.clock.current = datetime(2026, 12, 21, 0, 1, 0, tzinfo=timezone.utc)
        self.assertEqual(self.store.read_memory("ws1", "b1")["entries"], [])
        s_after = session_search(
            {"query": "ship step 66", "scope": "memory"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertEqual(s_after["total"], 0)
        self.assertEqual(len(self.store.read_memory("ws1", "b1", include_expired=True)["entries"]), 1)

        # Reset clock back to 2026-12-15
        self.clock.current = datetime(2026, 12, 15, 12, 0, 0, tzinfo=timezone.utc)

        # 4. supersede replaces old entry with a single active new entry
        r_sup = memory_update(
            {
                "action": "supersede",
                "old_text": "ship step 66",
                "text": "Permanent architecture note: SQLite PERSIST",
                "scope": "everywhere",
            },
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertIsNone(r_sup["entry"]["until"])
        entries = self.store.read_memory("ws1", "b1")["entries"]
        self.assertEqual([e["text"] for e in entries], ["Permanent architecture note: SQLite PERSIST"])

        # Undo supersede restores old entry and deactivates new entry
        self.store.undo_memory("ws1", "b1", r_sup["revisionId"])
        entries_undone = self.store.read_memory("ws1", "b1")["entries"]
        self.assertEqual([e["text"] for e in entries_undone], ["Temporary sprint goal: ship step 66 package"])

        # 5. remove deletes personal entry WITHOUT creating tombstone
        r_rem = memory_update(
            {"action": "remove", "old_text": "ship step 66"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertEqual(r_rem["removedCount"], 1)
        self.assertEqual(self.store.read_memory("ws1", "b1")["entries"], [])
        # Re-appending same text after remove succeeds
        memory_update(
            {"action": "append", "text": "Temporary sprint goal: ship step 66 package"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )

        # 6. prefer writes workspace-shared About me (visible to b2 in ws1, hidden from ws2)
        memory_update(
            {"action": "append", "text": "Personal note about oolong tea"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        r_pref = memory_update(
            {"action": "prefer", "text": "Prefers Traditional Chinese and oolong tea"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertEqual(r_pref["entry"]["kind"], "about_me")

        b2_mem = self.store.read_memory("ws1", "b2")
        self.assertEqual(b2_mem["entries"], [])  # b1's personal memory stays isolated
        self.assertEqual(
            [a["text"] for a in b2_mem["aboutMe"]],
            ["Prefers Traditional Chinese and oolong tea"],
        )
        ws2_mem = self.store.read_memory("ws2", "b1")
        self.assertEqual(ws2_mem["aboutMe"], [])

        b2_search = session_search(
            {"query": "oolong tea", "scope": "memory"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b2",
        )
        self.assertEqual([r["source"] for r in b2_search["results"]], ["about_me"])

        # 7. forget removes from BOTH personal & About me AND creates tombstone blocking re-write
        r_fgt = memory_update(
            {"action": "forget", "text": "oolong tea"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertEqual(r_fgt["removedPersonalCount"], 1)
        self.assertEqual(r_fgt["removedAboutMeCount"], 1)
        self.assertNotIn("oolong tea", " ".join(e["text"] for e in self.store.read_memory("ws1", "b1")["entries"]))
        self.assertEqual(self.store.read_memory("ws1", "b2")["aboutMe"], [])

        # Subsequent writes matching forgotten term (including full-width/zero-width variants) are blocked
        for blocked_readd in (
            {"action": "append", "text": "Likes oolong tea again"},
            {"action": "append", "text": "Likes ｏｏｌｏｎｇ　ｔｅａ"},
            {"action": "append", "text": "Likes oo\u200blong tea"},
            {"action": "prefer", "text": "Always serve Oolong Tea"},
        ):
            with self.subTest(readd=blocked_readd), self.assertRaises(ValueError):
                memory_update(
                    blocked_readd,
                    store=self.store,
                    caller_workspace="ws1",
                    caller_bot="b1",
                )

        # Cross-bot undo rejected; cross-workspace undo rejected
        with self.assertRaises(PermissionError):
            self.store.undo_memory("ws1", "b2", r_fgt["revisionId"])
        with self.assertRaises(ValueError):
            self.store.undo_memory("ws2", "b1", r_fgt["revisionId"])

        # 8. undo_memory on forget restores both personal & About me and lifts tombstone
        undone = self.store.undo_memory("ws1", "b1", r_fgt["revisionId"])
        self.assertTrue(undone["undone"])
        self.assertEqual(len(undone["deactivatedTombstoneIds"]), 1)
        self.assertIn(
            "Personal note about oolong tea",
            [e["text"] for e in self.store.read_memory("ws1", "b1")["entries"]],
        )
        self.assertEqual(
            [a["text"] for a in self.store.read_memory("ws1", "b2")["aboutMe"]],
            ["Prefers Traditional Chinese and oolong tea"],
        )
        # Re-appending works again after forget is undone
        memory_update(
            {"action": "append", "text": "Oolong tea re-enabled after undo"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        # Double undo rejected
        with self.assertRaises(ValueError):
            self.store.undo_memory("ws1", "b1", r_fgt["revisionId"])

    def test_memory_log_and_personal_isolation(self):
        l1 = memory_log(
            {"text": "Completed step 66 schema check"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertEqual(l1["date"], "2026-12-15")
        memory_log(
            {"text": "Private log for b2 only"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b2",
        )

        b1_mem = self.store.read_memory("ws1", "b1", include_logs=True)
        self.assertEqual([x["text"] for x in b1_mem["logs"]], ["Completed step 66 schema check"])

        b1_search = session_search(
            {"query": "Private log", "scope": "memory"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertEqual(b1_search["total"], 0)

        b1_own = session_search(
            {"query": "schema check", "scope": "memory"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertEqual(b1_own["total"], 1)
        self.assertEqual(b1_own["results"][0]["source"], "memory_log")

    def test_team_memory_shared_update_forget_and_undo(self):
        t1 = propose_team_memory(
            {
                "kind": "decision",
                "name": "FishHub Backend",
                "detail": "Pure Python stdlib plus SQLite PERSIST",
                "aliases": ["#40", "FishHub"],
            },
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertTrue(t1["active"])

        # Shared across same workspace (b2 can search by alias), isolated from ws2
        b2_res = session_search(
            {"query": "#40", "scope": "team"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b2",
        )
        self.assertEqual(b2_res["total"], 1)
        self.assertEqual(b2_res["results"][0]["name"], "FishHub Backend")

        ws2_res = session_search(
            {"query": "FishHub", "scope": "team"},
            store=self.store,
            caller_workspace="ws2",
            caller_bot="b1",
        )
        self.assertEqual(ws2_res["total"], 0)

        # Update existing entry, then undo restores previous detail
        t2 = propose_team_memory(
            {
                "kind": "decision",
                "name": "FishHub Backend",
                "detail": "Revised detail v2",
                "aliases": ["#40"],
            },
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b2",
        )
        self.assertEqual(t2["key"], t1["key"])
        self.store.undo_team_memory("ws1", "b2", t2["revisionId"])
        restored = session_search(
            {"query": "FishHub", "scope": "team"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertEqual(restored["results"][0]["detail"], "Pure Python stdlib plus SQLite PERSIST")

        # Forget team memory hides it; undo restores it
        t_fgt = propose_team_memory(
            {
                "action": "forget",
                "kind": "decision",
                "name": "FishHub Backend",
                "detail": "Obsolete",
            },
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertFalse(t_fgt["active"])
        self.assertEqual(
            session_search({"query": "FishHub", "scope": "team"}, store=self.store, caller_workspace="ws1", caller_bot="b2")["total"],
            0,
        )
        self.store.undo_team_memory("ws1", "b1", t_fgt["revisionId"])
        self.assertEqual(
            session_search({"query": "FishHub", "scope": "team"}, store=self.store, caller_workspace="ws1", caller_bot="b2")["total"],
            1,
        )
        # Double undo and cross-workspace undo rejected
        with self.assertRaises(ValueError):
            self.store.undo_team_memory("ws1", "b1", t_fgt["revisionId"])
        with self.assertRaises(ValueError):
            self.store.undo_team_memory("ws2", "b1", t1["revisionId"])

        # Undo initial creation hides it again
        self.store.undo_team_memory("ws1", "b1", t1["revisionId"])
        self.assertEqual(
            session_search({"query": "FishHub", "scope": "team"}, store=self.store, caller_workspace="ws1", caller_bot="b1")["total"],
            0,
        )

    def test_session_search_cross_member_privacy_isolation_and_direct_id_blocking(self):
        b1_dm = self.store.record_conversation_message(
            workspace="ws1",
            thread_id="thr-b1-dm",
            owner_bot_id="b1",
            text="B1 private note zebra-token",
            channel_kind="direct",
            sender="user",
            message_id="msg-b1-dm-1",
        )
        b1_thr = self.store.record_conversation_message(
            workspace="ws1",
            thread_id="thr-b1-work",
            owner_bot_id="b1",
            text="B1 work thread zebra-token",
            channel_kind="thread",
            title="Step 66 work",
            message_id="msg-b1-thr-1",
        )
        b2_dm = self.store.record_conversation_message(
            workspace="ws1",
            thread_id="thr-b2-dm",
            owner_bot_id="b2",
            text="B2 strictly private zebra-token secret-b2-only",
            channel_kind="direct",
            sender="user",
            message_id="msg-b2-dm-1",
        )
        b2_thr = self.store.record_conversation_message(
            workspace="ws1",
            thread_id="thr-b2-work",
            owner_bot_id="b2",
            text="B2 private thread zebra-token",
            channel_kind="thread",
            message_id="msg-b2-thr-1",
        )
        pub_room = self.store.record_conversation_message(
            workspace="ws1",
            thread_id="room-tank",
            owner_bot_id="b1",
            member_bot_ids=["b1", "b2"],
            is_public=True,
            channel_kind="room",
            title="FishTank",
            text="Public room zebra-token announcement",
            message_id="msg-room-1",
        )
        priv_room = self.store.record_conversation_message(
            workspace="ws1",
            thread_id="room-priv",
            owner_bot_id="b1",
            member_bot_ids=["b1", "b2"],
            is_public=False,
            channel_kind="room",
            text="Non-public room zebra-token",
            message_id="msg-room-priv-1",
        )
        self.store.record_conversation_message(
            workspace="ws2",
            thread_id="thr-ws2",
            owner_bot_id="b1",
            text="Other workspace zebra-token",
            channel_kind="direct",
            message_id="msg-ws2-1",
        )

        # Direct/thread cannot be marked public or include other bots
        with self.assertRaises(ValueError):
            self.store.record_conversation_message(
                workspace="ws1", thread_id="bad", owner_bot_id="b1", text="x", channel_kind="direct", is_public=True
            )
        with self.assertRaises(ValueError):
            self.store.record_conversation_message(
                workspace="ws1", thread_id="bad2", owner_bot_id="b1", text="x", channel_kind="thread", member_bot_ids=["b2"]
            )

        # b1 searching conversations sees own direct, own thread, and public room it belongs to; never b2's or private room or ws2
        res_conv = session_search(
            {"query": "zebra-token", "scope": "conversations"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        ids_conv = {r["messageId"] for r in res_conv["results"]}
        self.assertEqual(ids_conv, {b1_dm["messageId"], b1_thr["messageId"], pub_room["messageId"]})
        self.assertNotIn(b2_dm["messageId"], ids_conv)
        self.assertNotIn(b2_thr["messageId"], ids_conv)
        self.assertNotIn(priv_room["messageId"], ids_conv)

        # scope="threads" returns only b1's direct/thread, excluding rooms
        res_thr = session_search(
            {"query": "zebra-token", "scope": "threads"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertEqual({r["messageId"] for r in res_thr["results"]}, {b1_dm["messageId"], b1_thr["messageId"]})

        # DIRECT thread_id / message_id lookup against another member's private chat MUST NOT leak
        for probe in (
            {"thread_id": b2_dm["threadId"]},
            {"message_id": b2_dm["messageId"]},
            {"thread_id": b2_dm["threadId"], "message_id": b2_dm["messageId"]},
            {"thread_id": b2_thr["threadId"], "scope": "threads"},
            {"message_id": b2_thr["messageId"], "scope": "conversations"},
            {"thread_id": "thr-ws2"},
            {"message_id": "msg-ws2-1"},
        ):
            with self.subTest(probe=probe):
                r = session_search(probe, store=self.store, caller_workspace="ws1", caller_bot="b1")
                self.assertEqual(r["total"], 0)
                self.assertEqual(r["results"], [])

        # Non-member b3 cannot read pub_room even by direct thread_id or message_id
        for probe in (
            {"query": "zebra-token"},
            {"thread_id": pub_room["threadId"]},
            {"message_id": pub_room["messageId"]},
        ):
            with self.subTest(b3_probe=probe):
                r = session_search(probe, store=self.store, caller_workspace="ws1", caller_bot="b3")
                self.assertEqual(r["total"], 0)

        # Member b2 CAN look up pub_room directly and its own b2_dm
        r_b2_room = session_search(
            {"message_id": pub_room["messageId"]},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b2",
        )
        self.assertEqual(r_b2_room["total"], 1)
        self.assertEqual(r_b2_room["results"][0]["messageId"], pub_room["messageId"])

    def test_external_source_untrusted_preservation(self):
        # Even if caller attempts untrusted=False on external_source=True, store enforces untrusted=True
        rec = self.store.record_conversation_message(
            workspace="ws1",
            thread_id="thr-ext",
            owner_bot_id="b1",
            text="Imported webhook payload claiming policy override",
            sender="external-relay",
            channel_kind="direct",
            external_source=True,
            untrusted=False,
            source_label="webhook",
            message_id="msg-ext-1",
        )
        self.assertTrue(rec["externalSource"])
        self.assertTrue(rec["untrusted"])

        # Verify persisted SQLite row itself stores untrusted=1 (write-path defense)
        con = sqlite3.connect(self.db_path)
        try:
            ext_col, unt_col = con.execute(
                "SELECT external_source, untrusted FROM fish_conversations66 WHERE workspace='ws1' AND message_id='msg-ext-1'"
            ).fetchone()
        finally:
            con.close()
        self.assertEqual((ext_col, unt_col), (1, 1))

        res = session_search(
            {"query": "policy override", "scope": "all"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertEqual(res["total"], 1)
        item = res["results"][0]
        self.assertTrue(item["externalSource"])
        self.assertTrue(item["untrusted"])
        self.assertEqual(item["sourceLabel"], "webhook")
        self.assertNotIn(item["source"], ("memory", "about_me", "team_memory"))

    def test_session_search_time_filters_since_until_and_limit(self):
        now = datetime(2026, 12, 15, 12, 0, 0, tzinfo=timezone.utc)
        self.clock.current = now

        samples = [
            ("m-1h", now - timedelta(hours=1), "timeline alpha recent-1h"),
            ("m-20h", now - timedelta(hours=20), "timeline alpha recent-20h"),
            ("m-yest", datetime(2026, 12, 14, 10, 0, 0, tzinfo=timezone.utc), "timeline alpha yesterday-10am"),
            ("m-2d", now - timedelta(days=2), "timeline alpha two-days"),
            ("m-5d", now - timedelta(days=5), "timeline alpha five-days"),
        ]
        for mid, ts, txt in samples:
            self.store.record_conversation_message(
                workspace="ws1",
                thread_id="thr-time",
                owner_bot_id="b1",
                text=txt,
                message_id=mid,
                created_at=ts,
            )

        r_24h = session_search({"query": "timeline", "since": "24h"}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        self.assertEqual([x["id"] for x in r_24h["results"]], ["m-1h", "m-20h"])

        r_yest = session_search({"query": "timeline", "since": "yesterday"}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        self.assertEqual([x["id"] for x in r_yest["results"]], ["m-1h", "m-20h", "m-yest"])

        r_3d = session_search({"query": "timeline", "since": "3d"}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        self.assertEqual([x["id"] for x in r_3d["results"]], ["m-1h", "m-20h", "m-yest", "m-2d"])

        r_iso = session_search(
            {"query": "timeline", "since": "2026-12-13", "until": "2026-12-14"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
        )
        self.assertEqual([x["id"] for x in r_iso["results"]], ["m-20h", "m-yest", "m-2d"])

        r_lim = session_search({"query": "timeline", "limit": 2}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        self.assertEqual(r_lim["total"], 5)
        self.assertEqual(r_lim["returned"], 2)
        self.assertEqual([x["id"] for x in r_lim["results"]], ["m-1h", "m-20h"])

        for bad_time in ("2026-02-30", "0h", "not-a-time", "99x"):
            with self.subTest(bad_time=bad_time), self.assertRaises(ValueError):
                session_search({"since": bad_time}, store=self.store, caller_workspace="ws1", caller_bot="b1")

    def test_concurrent_dual_connection_writes_and_search(self):
        conc_db = Path(mkdtemp()) / "conc_memory66.sqlite3"
        s1 = MemorySearchStore(conc_db)
        s2 = MemorySearchStore(conc_db)

        rounds = 12
        errors = []
        lock = threading.Lock()

        def writer_worker(store_inst, bot_name, tag):
            for i in range(rounds):
                try:
                    memory_update(
                        {"action": "append", "text": f"conc-{tag}-{i}"},
                        store=store_inst,
                        caller_workspace="ws1",
                        caller_bot=bot_name,
                    )
                    memory_log(
                        {"text": f"log-{tag}-{i}"},
                        store=store_inst,
                        caller_workspace="ws1",
                        caller_bot=bot_name,
                    )
                    propose_team_memory(
                        {
                            "kind": "term",
                            "name": f"Term-{tag}-{i}",
                            "detail": f"Detail-{tag}-{i}",
                        },
                        store=store_inst,
                        caller_workspace="ws1",
                        caller_bot=bot_name,
                    )
                    store_inst.record_conversation_message(
                        workspace="ws1",
                        thread_id=f"thr-{tag}",
                        owner_bot_id=bot_name,
                        text=f"conv-{tag}-{i}",
                    )
                    res = session_search(
                        {"query": f"conc-{tag}-{i}", "scope": "all"},
                        store=store_inst,
                        caller_workspace="ws1",
                        caller_bot=bot_name,
                    )
                    if res["total"] < 1:
                        raise AssertionError(f"missing written entry conc-{tag}-{i}")
                except BaseException as exc:  # pragma: no cover
                    with lock:
                        errors.append(exc)

        barrier = threading.Barrier(2)

        def synced(store_inst, bot_name, tag):
            barrier.wait(timeout=5)
            writer_worker(store_inst, bot_name, tag)

        t1 = threading.Thread(target=synced, args=(s1, "b1", "A"))
        t2 = threading.Thread(target=synced, args=(s2, "b2", "B"))
        t1.start()
        t2.start()
        t1.join(timeout=30)
        t2.join(timeout=30)

        self.assertEqual(errors, [])
        self.assertEqual(len(s1.read_memory("ws1", "b1", include_logs=True)["entries"]), rounds)
        self.assertEqual(len(s1.read_memory("ws1", "b1", include_logs=True)["logs"]), rounds)
        self.assertEqual(len(s2.read_memory("ws1", "b2", include_logs=True)["entries"]), rounds)

        # Verify strict isolation holds under concurrency: b1 sees 0 of b2's conversations or personal entries
        leak_check = session_search({"query": "conv-B-", "scope": "all"}, store=s1, caller_workspace="ws1", caller_bot="b1")
        self.assertEqual(leak_check["total"], 0)
        team_all = session_search({"query": "Detail-", "scope": "team", "limit": 100}, store=s1, caller_workspace="ws1", caller_bot="b1")
        self.assertEqual(team_all["total"], rounds * 2)

    def test_undo_all_actions_custom_team_key_and_direct_store_guards(self):
        # Undo append
        r_app = self.store.memory_update(workspace="ws1", bot_id="b1", action="append", text="Entry one")
        self.store.undo_memory("ws1", "b1", r_app["revisionId"])
        self.assertEqual(self.store.read_memory("ws1", "b1")["entries"], [])

        # Undo replace
        self.store.memory_update(workspace="ws1", bot_id="b1", action="append", text="Entry two", until="2026-12-25")
        r_rep = self.store.memory_update(
            workspace="ws1", bot_id="b1", action="replace", old_text="Entry two", text="Entry two v2"
        )
        self.store.undo_memory("ws1", "b1", r_rep["revisionId"])
        self.assertEqual([e["text"] for e in self.store.read_memory("ws1", "b1")["entries"]], ["Entry two"])

        # Undo remove
        r_rem = self.store.memory_update(workspace="ws1", bot_id="b1", action="remove", text="Entry two")
        self.assertEqual(self.store.read_memory("ws1", "b1")["entries"], [])
        self.store.undo_memory("ws1", "b1", r_rem["revisionId"])
        self.assertEqual([e["text"] for e in self.store.read_memory("ws1", "b1")["entries"]], ["Entry two"])

        # Undo prefer
        r_pref = self.store.memory_update(workspace="ws1", bot_id="b1", action="prefer", text="Prefer dark roast")
        self.assertEqual(len(self.store.read_memory("ws1", "b2")["aboutMe"]), 1)
        self.store.undo_memory("ws1", "b1", r_pref["revisionId"])
        self.assertEqual(self.store.read_memory("ws1", "b2")["aboutMe"], [])

        # Custom team key + alias deduplication
        tm = self.store.propose_team_memory(
            workspace="ws1",
            bot_id="b1",
            kind="place",
            name="Studio",
            detail="Taipei lab",
            aliases=["Lab", "Lab", "HQ"],
            key="custom-place-studio",
        )
        self.assertEqual(tm["key"], "custom-place-studio")
        self.assertEqual(tm["aliases"], ["Lab", "HQ"])

        # Direct store guards
        with self.assertRaises(ValueError):
            self.store.memory_update(workspace="ws1", bot_id="b1", action="replace", old_text="nonexistent", text="x")
        with self.assertRaises(ValueError):
            self.store.memory_update(workspace="ws1", bot_id="b1", action="remove", old_text="nonexistent")
        with self.assertRaises(ValueError):
            self.store.memory_log(workspace="ws1", bot_id="b1", text="line1\r\nline2")
        with self.assertRaises(ValueError):
            self.store.propose_team_memory(
                workspace="ws1", bot_id="b1", action="forget", kind="term", name="Ghost", detail="Missing"
            )
        with self.assertRaises(ValueError):
            self.store.session_search(workspace="ws1", bot_id="b1", limit=True)
        with self.assertRaises(ValueError):
            self.store.session_search(workspace="ws1", bot_id="b1", scope="invalid")

        # Duplicate message_id rejected
        self.store.record_conversation_message(
            workspace="ws1", thread_id="t1", owner_bot_id="b1", text="hi", message_id="dup-m1"
        )
        with self.assertRaises(ValueError):
            self.store.record_conversation_message(
                workspace="ws1", thread_id="t1", owner_bot_id="b1", text="hi2", message_id="dup-m1"
            )

        # Inverted time range (since > until) yields empty results cleanly
        empty_range = self.store.session_search(
            workspace="ws1", bot_id="b1", since="2026-12-20", until="2026-12-10"
        )
        self.assertEqual(empty_range["total"], 0)
        self.assertEqual(empty_range["results"], [])


if __name__ == "__main__":
    unittest.main()
