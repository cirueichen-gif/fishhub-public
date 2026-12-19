from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
import threading
import unittest

from thread_dispatch65 import (
    chat_folders,
    close_thread,
    list_room_targets,
    list_rooms,
    list_threads,
    manage_room,
    post_to_room,
    post_to_thread,
    rename_thread,
    set_main_thread,
    start_thread,
)
from threads65 import ThreadRoomStore


class Threads65Tests(unittest.TestCase):
    def setUp(self):
        self.db_path = Path(mkdtemp()) / "threads65.sqlite3"
        self.store = ThreadRoomStore(self.db_path)

    def test_db_path_rejection_persist_mode_and_reopen(self):
        for bad in (
            "",
            "   ",
            ":memory:",
            ":MEMORY:",
            "file::memory:",
            "FILE:test.sqlite3",
            "bad\x00path.db",
            None,
            123,
            True,
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                ThreadRoomStore(bad)

        # Inspect the store connection. A separate sqlite3.connect has its own mode.
        con = self.store._connect()
        try:
            main = con.execute("PRAGMA database_list").fetchone()[2]
            self.assertTrue(self.db_path.samefile(main))
            mode = con.execute("PRAGMA journal_mode").fetchone()[0]
        finally:
            con.close()
        self.assertEqual(mode.lower(), "persist")

        created = start_thread(
            {
                "title": "Persisted thread",
                "message": "Initial note",
                "helper": True,
                "report_back": True,
                "model_selection": {"instanceId": "inst1", "model": "gemini-4-neon", "effort": "high"},
            },
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
            current_thread="root-0",
        )
        self.assertEqual(created["title"], "Persisted thread")
        self.assertEqual(created["initialMessage"]["message"], "Initial note")
        self.assertEqual(created["modelSelection"], {"instanceId": "inst1", "model": "gemini-4-neon", "effort": "high"})
        self.assertTrue(created["helper"])
        self.assertTrue(created["reportBack"])
        self.assertEqual(created["parentThread"], "root-0")

        reopened = ThreadRoomStore(self.db_path)
        listed = list_threads({}, store=reopened, caller_workspace="ws1", caller_bot="b1")
        self.assertEqual(listed["total"], 1)
        self.assertEqual(listed["threads"][0]["threadId"], created["threadId"])
        self.assertEqual(listed["threads"][0]["modelSelection"]["model"], "gemini-4-neon")

    def test_close_thread_person_owner_and_running_protections(self):
        person_thr = start_thread(
            {"title": "Owner chat", "message": "Hello from person"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
            is_person=True,
        )
        self.assertEqual(person_thr["ownerKind"], "person")

        # Bot (is_person=False) MUST be forbidden from closing a person-owned thread
        with self.assertRaises(PermissionError):
            close_thread(
                {"thread_id": person_thr["threadId"]},
                store=self.store,
                caller_workspace="ws1",
                caller_bot="b1",
                is_person=False,
            )

        # Running thread cannot be closed even by person
        running = self.store.set_thread_status("ws1", person_thr["threadId"], "running")
        self.assertEqual(running["status"], "running")
        with self.assertRaises(ValueError):
            close_thread(
                {"thread_id": person_thr["threadId"]},
                store=self.store,
                caller_workspace="ws1",
                caller_bot="b1",
                is_person=True,
            )

        # Bot-owned running thread also cannot be closed
        bot_thr = start_thread(
            {"title": "Worker job", "message": "Start"},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
            is_person=False,
        )
        self.store.set_thread_status("ws1", bot_thr["threadId"], "running")
        with self.assertRaises(ValueError):
            close_thread(
                {},
                store=self.store,
                caller_workspace="ws1",
                caller_bot="b1",
                current_thread=bot_thr["threadId"],
                is_person=False,
            )

        # Returning to idle lets person close person-owned thread and bot close bot-owned thread
        self.store.set_thread_status("ws1", person_thr["threadId"], "idle")
        closed_person = close_thread(
            {"thread_id": person_thr["threadId"], "archive": True},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
            is_person=True,
        )
        self.assertEqual(closed_person["status"], "closed")
        self.assertTrue(closed_person["archived"])

        self.store.set_thread_status("ws1", bot_thr["threadId"], "idle")
        closed_bot = close_thread(
            {},
            store=self.store,
            caller_workspace="ws1",
            caller_bot="b1",
            current_thread=bot_thr["threadId"],
            is_person=False,
        )
        self.assertEqual(closed_bot["status"], "closed")
        self.assertFalse(closed_bot["archived"])

        # Closed thread cannot be renamed or switched to running
        with self.assertRaises(ValueError):
            rename_thread(
                {"title": "Too late"},
                store=self.store,
                caller_workspace="ws1",
                caller_bot="b1",
                current_thread=bot_thr["threadId"],
            )
        with self.assertRaises(ValueError):
            self.store.set_thread_status("ws1", bot_thr["threadId"], "running")

    def test_rename_and_set_main_thread_invariants_and_isolation(self):
        t1 = start_thread(
            {"title": "Alpha", "message": "m1"},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        t2 = start_thread(
            {"title": "Beta", "message": "m2"},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        t_other_bot = start_thread(
            {"title": "Other bot", "message": "m3"},
            store=self.store, caller_workspace="ws1", caller_bot="b2",
        )
        t_other_ws = start_thread(
            {"title": "Other ws", "message": "m4"},
            store=self.store, caller_workspace="ws2", caller_bot="b1",
        )

        renamed = rename_thread(
            {"title": "Alpha v2"},
            store=self.store, caller_workspace="ws1", caller_bot="b1", current_thread=t1["threadId"],
        )
        self.assertEqual(renamed["title"], "Alpha v2")

        # Cross-bot and cross-workspace rename rejected
        with self.assertRaises(PermissionError):
            rename_thread(
                {"title": "Hijack"},
                store=self.store, caller_workspace="ws1", caller_bot="b1", current_thread=t_other_bot["threadId"],
            )
        with self.assertRaises(ValueError):
            rename_thread(
                {"title": "Cross ws"},
                store=self.store, caller_workspace="ws1", caller_bot="b1", current_thread=t_other_ws["threadId"],
            )

        # set_main_thread enforces at most one main per (workspace, bot_id)
        m1 = set_main_thread(
            {"thread_id": t1["threadId"]},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        self.assertEqual(m1["mainThreadId"], t1["threadId"])
        m2 = set_main_thread(
            {"thread_id": t2["threadId"]},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        self.assertEqual(m2["mainThreadId"], t2["threadId"])

        b1_threads = list_threads({}, store=self.store, caller_workspace="ws1", caller_bot="b1")["threads"]
        mains = [t["threadId"] for t in b1_threads if t["isMain"]]
        self.assertEqual(mains, [t2["threadId"]])

        # Other bot/workspace thread cannot be set as main
        with self.assertRaises(PermissionError):
            set_main_thread(
                {"thread_id": t_other_bot["threadId"]},
                store=self.store, caller_workspace="ws1", caller_bot="b1",
            )
        with self.assertRaises(ValueError):
            set_main_thread(
                {"thread_id": t_other_ws["threadId"]},
                store=self.store, caller_workspace="ws1", caller_bot="b1",
            )

        # Closing a main thread clears its main status, and closed thread cannot become main
        close_thread(
            {"thread_id": t2["threadId"]},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        b1_after_close = list_threads({}, store=self.store, caller_workspace="ws1", caller_bot="b1")["threads"]
        self.assertEqual([t["threadId"] for t in b1_after_close if t["isMain"]], [])
        with self.assertRaises(ValueError):
            set_main_thread(
                {"thread_id": t2["threadId"]},
                store=self.store, caller_workspace="ws1", caller_bot="b1",
            )

        # Set t1 as main then clear
        set_main_thread({"thread_id": t1["threadId"]}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        cleared = set_main_thread({"clear": True}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        self.assertIsNone(cleared["mainThreadId"])
        b1_cleared = list_threads({}, store=self.store, caller_workspace="ws1", caller_bot="b1")["threads"]
        self.assertEqual([t["threadId"] for t in b1_cleared if t["isMain"]], [])

    def test_post_to_thread_idempotency_conflict_and_closed_rejection(self):
        t1 = start_thread(
            {"title": "Delivery", "message": "init"},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        t2 = start_thread(
            {"title": "Delivery 2", "message": "init 2"},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )

        first = post_to_thread(
            {"thread_id": t1["threadId"], "message": "hello", "delivery_id": "deliv-1", "wake": True},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        self.assertFalse(first["deduped"])
        self.assertTrue(first["wake"])

        # Retry same (workspace, thread_id, delivery_id) with identical content -> deduped=True
        dup = post_to_thread(
            {"thread_id": t1["threadId"], "message": "hello", "delivery_id": "deliv-1", "wake": True},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        self.assertTrue(dup["deduped"])
        self.assertEqual(dup["messageId"], first["messageId"])

        # Same delivery_id with different content -> ValueError conflict
        with self.assertRaises(ValueError):
            post_to_thread(
                {"thread_id": t1["threadId"], "message": "DIFFERENT", "delivery_id": "deliv-1"},
                store=self.store, caller_workspace="ws1", caller_bot="b1",
            )

        # Same delivery_id on a different thread is independent
        other = post_to_thread(
            {"thread_id": t2["threadId"], "message": "DIFFERENT", "delivery_id": "deliv-1"},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        self.assertFalse(other["deduped"])

        msgs = self.store.get_thread_messages(workspace="ws1", bot_id="b1", thread_id=t1["threadId"])
        self.assertEqual([m["message"] for m in msgs], ["init", "hello"])

        # Unauthorized bot and cross-workspace post rejected
        with self.assertRaises(PermissionError):
            post_to_thread(
                {"thread_id": t1["threadId"], "message": "intrude"},
                store=self.store, caller_workspace="ws1", caller_bot="b2",
            )
        with self.assertRaises(ValueError):
            post_to_thread(
                {"thread_id": t1["threadId"], "message": "cross"},
                store=self.store, caller_workspace="ws2", caller_bot="b1",
            )

        # Closed thread rejects new posts
        close_thread({"thread_id": t1["threadId"]}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        with self.assertRaises(ValueError):
            post_to_thread(
                {"thread_id": t1["threadId"], "message": "after close", "delivery_id": "deliv-2"},
                store=self.store, caller_workspace="ws1", caller_bot="b1",
            )

    def test_list_threads_pagination_ordering_and_opened_by(self):
        base_t = datetime(2026, 12, 15, 8, 0, 0, tzinfo=timezone.utc)
        created_ids = []
        for i in range(105):
            row = self.store.start_thread(
                workspace="ws1",
                bot_id="b1",
                title=f"T-{i:03d}",
                message=f"M-{i:03d}",
                now=base_t + timedelta(seconds=i),
            )
            created_ids.append(row["threadId"])

        # Thread belonging to b2 but opened_by b1 must also appear for b1 (not b3)
        opened_row = self.store.start_thread(
            workspace="ws1",
            bot_id="b2",
            opened_by="b1",
            title="Delegated",
            message="hi",
            now=base_t + timedelta(seconds=200),
        )
        # Unrelated workspace & bot threads
        self.store.start_thread(workspace="ws2", bot_id="b1", title="OtherWS", message="x", now=base_t + timedelta(seconds=300))
        self.store.start_thread(workspace="ws1", bot_id="b3", title="OtherBot", message="y", now=base_t + timedelta(seconds=300))

        p1 = list_threads({"page": 1}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        p2 = list_threads({"page": 2}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        p3 = list_threads({"page": 3}, store=self.store, caller_workspace="ws1", caller_bot="b1")

        self.assertEqual(p1["total"], 106)
        self.assertEqual(len(p1["threads"]), 100)
        self.assertTrue(p1["hasMore"])
        self.assertEqual(p1["threads"][0]["threadId"], opened_row["threadId"])
        self.assertEqual(p1["threads"][1]["threadId"], created_ids[-1])

        self.assertEqual(len(p2["threads"]), 6)
        self.assertFalse(p2["hasMore"])
        self.assertEqual(p2["threads"][-1]["threadId"], created_ids[0])
        self.assertEqual(p3["threads"], [])

        # b3 only sees its own thread
        b3_list = list_threads({}, store=self.store, caller_workspace="ws1", caller_bot="b3")
        self.assertEqual(b3_list["total"], 1)
        self.assertEqual(b3_list["threads"][0]["title"], "OtherBot")

    def test_chat_folders_isolation_duplicates_and_move(self):
        # Starting thread with non-existent folder fails
        with self.assertRaises(ValueError):
            start_thread(
                {"title": "Bad", "message": "m", "folder": "Missing"},
                store=self.store, caller_workspace="ws1", caller_bot="b1",
            )

        f1 = chat_folders(
            {"action": "create", "name": "Ops", "emoji": "wrench"},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        self.assertEqual(f1["name"], "Ops")
        self.assertEqual(f1["emoji"], "wrench")

        # Duplicate folder name for same (workspace, bot_id) rejected
        with self.assertRaises(ValueError):
            chat_folders(
                {"action": "create", "name": "Ops"},
                store=self.store, caller_workspace="ws1", caller_bot="b1",
            )

        # Same folder name allowed for another bot or workspace (strict isolation)
        chat_folders({"action": "create", "name": "Ops"}, store=self.store, caller_workspace="ws1", caller_bot="b2")
        chat_folders({"action": "create", "name": "Ops"}, store=self.store, caller_workspace="ws2", caller_bot="b1")
        chat_folders({"action": "create", "name": "B2Only"}, store=self.store, caller_workspace="ws1", caller_bot="b2")

        b1_folders = chat_folders({"action": "list"}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        self.assertEqual([f["name"] for f in b1_folders], ["Ops"])

        thr = start_thread(
            {"title": "Job", "message": "go", "folder": "Ops"},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        self.assertEqual(thr["folder"], "Ops")

        # Moving into non-existent or another bot's folder rejected
        with self.assertRaises(ValueError):
            chat_folders(
                {"action": "move", "thread_id": thr["threadId"], "folder": "B2Only"},
                store=self.store, caller_workspace="ws1", caller_bot="b1",
            )

        # Moving out of folder with "" or None succeeds
        moved_out = chat_folders(
            {"action": "move", "thread_id": thr["threadId"], "folder": ""},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        self.assertIsNone(moved_out["folder"])

        # Moving back into Ops succeeds and threadCount updates
        moved_in = chat_folders(
            {"action": "move", "thread_id": thr["threadId"], "folder": "Ops"},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        self.assertEqual(moved_in["folder"], "Ops")
        b1_folders_after = chat_folders({"action": "list"}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        self.assertEqual(b1_folders_after[0]["threadCount"], 1)

        # Other bot cannot move b1's thread
        with self.assertRaises(PermissionError):
            chat_folders(
                {"action": "move", "thread_id": thr["threadId"], "folder": "Ops"},
                store=self.store, caller_workspace="ws1", caller_bot="b2",
            )

    def test_rooms_end_to_end_permissions_mentions_and_manage_actions(self):
        self.store.register_member("ws1", "chief", "Chief", "Lead", is_chief=True)
        self.store.register_member("ws1", "b1", "Bot One", "Memory")
        self.store.register_member("ws1", "b2", "Bot Two", "QA")
        self.store.register_member("ws1", "b3", "Bot Three", "Observer")
        self.store.register_member("ws2", "ext1", "External", "OtherWS")

        # list_room_targets strictly isolates by workspace and preserves registration order even on identical timestamps
        same_ts = datetime(2026, 12, 15, 9, 0, 0, tzinfo=timezone.utc)
        self.store.register_member("ws_tie", "z_first", "Z", "T", now=same_ts)
        self.store.register_member("ws_tie", "a_second", "A", "T", now=same_ts)
        tie_targets = list_room_targets({}, store=self.store, caller_workspace="ws_tie", caller_bot="z_first")
        self.assertEqual([t["botId"] for t in tie_targets], ["z_first", "a_second"])

        self.store.create_folder(workspace="ws_tie", bot_id="z_first", name="z_folder", now=same_ts)
        self.store.create_folder(workspace="ws_tie", bot_id="z_first", name="a_folder", now=same_ts)
        tie_folders = chat_folders({"action": "list"}, store=self.store, caller_workspace="ws_tie", caller_bot="z_first")
        self.assertEqual([f["name"] for f in tie_folders], ["z_folder", "a_folder"])

        targets = list_room_targets({}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        self.assertEqual([t["botId"] for t in targets], ["chief", "b1", "b2", "b3"])

        # Non-chief cannot manage_room
        with self.assertRaises(PermissionError):
            manage_room(
                {"action": "create", "name": "Secret", "member_bot_ids": ["b1"]},
                store=self.store, caller_workspace="ws1", caller_bot="b1", is_chief=False,
            )

        # Creating room with cross-workspace or unregistered member fails
        with self.assertRaises(ValueError):
            manage_room(
                {"action": "create", "name": "Cross", "member_bot_ids": ["b1", "ext1"]},
                store=self.store, caller_workspace="ws1", caller_bot="chief", is_chief=True,
            )
        with self.assertRaises(ValueError):
            manage_room(
                {"action": "create", "name": "Ghost", "member_bot_ids": ["ghost"]},
                store=self.store, caller_workspace="ws1", caller_bot="chief", is_chief=True,
            )

        room = manage_room(
            {
                "action": "create",
                "name": "FishTank",
                "member_bot_ids": ["b1", "b2"],
                "bulletin": "Welcome",
            },
            store=self.store, caller_workspace="ws1", caller_bot="chief", is_chief=True,
        )
        rid = room["roomId"]
        self.assertEqual(room["memberBotIds"], ["b1", "b2"])
        self.assertEqual(room["bulletin"], "Welcome")

        # Visibility: b1 sees room, b3 (non-member) sees [], chief sees room, ws2 chief sees []
        self.assertEqual([r["roomId"] for r in list_rooms({}, store=self.store, caller_workspace="ws1", caller_bot="b1")], [rid])
        self.assertEqual(list_rooms({}, store=self.store, caller_workspace="ws1", caller_bot="b3"), [])
        self.assertEqual(
            [r["roomId"] for r in list_rooms({}, store=self.store, caller_workspace="ws1", caller_bot="chief", is_chief=True)],
            [rid],
        )
        self.assertEqual(
            list_rooms({}, store=self.store, caller_workspace="ws2", caller_bot="ext1", is_chief=True),
            [],
        )

        # Non-member cannot post_to_room or read room messages
        with self.assertRaises(PermissionError):
            post_to_room(
                {"group_id": rid, "message": "sneak in"},
                store=self.store, caller_workspace="ws1", caller_bot="b3",
            )
        with self.assertRaises(PermissionError):
            self.store.get_room_messages(workspace="ws1", bot_id="b3", room_id=rid)

        # Cross-workspace post rejected
        with self.assertRaises(ValueError):
            post_to_room(
                {"group_id": rid, "message": "cross ws"},
                store=self.store, caller_workspace="ws2", caller_bot="ext1",
            )

        # Mentioning non-member (b3) or cross-workspace bot (ext1) rejected
        with self.assertRaises(PermissionError):
            post_to_room(
                {"group_id": rid, "message": "hey", "mention_ids": ["b3"]},
                store=self.store, caller_workspace="ws1", caller_bot="b1",
            )
        with self.assertRaises(PermissionError):
            post_to_room(
                {"group_id": rid, "message": "hey", "mention_ids": ["ext1"]},
                store=self.store, caller_workspace="ws1", caller_bot="b1",
            )

        # Valid member post with mention & voice note -> pure write, wokeTargets == []
        posted = post_to_room(
            {"group_id": rid, "message": "Status ready", "mention_ids": ["b2"], "attach_voice_note": True},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        self.assertEqual(posted["mentionIds"], ["b2"])
        self.assertTrue(posted["attachVoiceNote"])
        self.assertEqual(posted["wokeTargets"], [])

        rooms_for_b2 = list_rooms({}, store=self.store, caller_workspace="ws1", caller_bot="b2")
        self.assertEqual(rooms_for_b2[0]["latestMessage"]["message"], "Status ready")
        self.assertEqual(rooms_for_b2[0]["latestMessage"]["wokeTargets"], [])

        # All remaining manage_room actions: add_members, remove_members, set_members, rename, set_bulletin, new_thread
        added = manage_room(
            {"action": "add_members", "room_id": rid, "member_bot_ids": ["b3"]},
            store=self.store, caller_workspace="ws1", caller_bot="chief", is_chief=True,
        )
        self.assertEqual(added["memberBotIds"], ["b1", "b2", "b3"])

        removed = manage_room(
            {"action": "remove_members", "room_id": rid, "member_bot_ids": ["b2"]},
            store=self.store, caller_workspace="ws1", caller_bot="chief", is_chief=True,
        )
        self.assertEqual(removed["memberBotIds"], ["b1", "b3"])
        # Removed b2 can no longer post or be mentioned
        with self.assertRaises(PermissionError):
            post_to_room({"group_id": rid, "message": "still here?"}, store=self.store, caller_workspace="ws1", caller_bot="b2")
        with self.assertRaises(PermissionError):
            post_to_room({"group_id": rid, "message": "ping", "mention_ids": ["b2"]}, store=self.store, caller_workspace="ws1", caller_bot="b1")

        replaced = manage_room(
            {"action": "set_members", "room_id": rid, "member_bot_ids": ["b1", "b2"]},
            store=self.store, caller_workspace="ws1", caller_bot="chief", is_chief=True,
        )
        self.assertEqual(replaced["memberBotIds"], ["b1", "b2"])

        renamed = manage_room(
            {"action": "rename", "room_id": rid, "name": "FishTank v2"},
            store=self.store, caller_workspace="ws1", caller_bot="chief", is_chief=True,
        )
        self.assertEqual(renamed["name"], "FishTank v2")

        b_set = manage_room(
            {"action": "set_bulletin", "room_id": rid, "bulletin": ""},
            store=self.store, caller_workspace="ws1", caller_bot="chief", is_chief=True,
        )
        self.assertEqual(b_set["bulletin"], "")

        old_rthr = b_set["currentThreadId"]
        new_t = manage_room(
            {"action": "new_thread", "room_id": rid},
            store=self.store, caller_workspace="ws1", caller_bot="chief", is_chief=True,
        )
        self.assertNotEqual(new_t["currentThreadId"], old_rthr)
        self.assertEqual(new_t["previousThreadId"], old_rthr)
        self.assertIsNone(new_t["latestMessage"])

        # Post into new room thread; old room thread retains old message
        post_to_room({"group_id": rid, "message": "Fresh thread msg"}, store=self.store, caller_workspace="ws1", caller_bot="b2")
        old_msgs = self.store.get_room_messages(workspace="ws1", bot_id="b1", room_id=rid, room_thread_id=old_rthr)
        new_msgs = self.store.get_room_messages(workspace="ws1", bot_id="b1", room_id=rid)
        self.assertEqual([m["message"] for m in old_msgs], ["Status ready"])
        self.assertEqual([m["message"] for m in new_msgs], ["Fresh thread msg"])

    def test_concurrent_post_to_thread_same_delivery_id_two_connections(self):
        conc_db = Path(mkdtemp()) / "conc_post65.sqlite3"
        s1 = ThreadRoomStore(conc_db)
        s2 = ThreadRoomStore(conc_db)
        thr = s1.start_thread(workspace="ws1", bot_id="b1", title="ConcPost", message="init")
        tid = thr["threadId"]

        # 10 rounds of concurrent identical delivery_id across 2 independent connections
        for idx in range(10):
            did = f"same-deliv-{idx}"
            barrier = threading.Barrier(2)
            results = []
            errors = []
            lock = threading.Lock()

            def worker(st):
                try:
                    barrier.wait(timeout=5)
                    res = st.post_to_thread(
                        workspace="ws1",
                        bot_id="b1",
                        thread_id=tid,
                        message=f"payload-{idx}",
                        delivery_id=did,
                    )
                    with lock:
                        results.append(res)
                except BaseException as exc:  # pragma: no cover
                    with lock:
                        errors.append(exc)

            t1 = threading.Thread(target=worker, args=(s1,))
            t2 = threading.Thread(target=worker, args=(s2,))
            t1.start()
            t2.start()
            t1.join(timeout=10)
            t2.join(timeout=10)

            self.assertEqual(errors, [])
            self.assertEqual(len(results), 2)
            self.assertEqual(sorted(r["deduped"] for r in results), [False, True])
            self.assertEqual(results[0]["messageId"], results[1]["messageId"])

        msgs = s1.get_thread_messages(workspace="ws1", bot_id="b1", thread_id=tid)
        self.assertEqual(len(msgs), 11)  # 1 init + 10 deduplicated deliveries

        # Concurrent conflict: same delivery_id with DIFFERENT messages -> 1 wins, 1 raises ValueError
        barrier = threading.Barrier(2)
        ok_res = []
        err_res = []
        lock = threading.Lock()

        def conflict_worker(st, text):
            try:
                barrier.wait(timeout=5)
                res = st.post_to_thread(
                    workspace="ws1", bot_id="b1", thread_id=tid, message=text, delivery_id="conflict-did"
                )
                with lock:
                    ok_res.append(res)
            except ValueError as exc:
                with lock:
                    err_res.append(exc)

        c1 = threading.Thread(target=conflict_worker, args=(s1, "version-A"))
        c2 = threading.Thread(target=conflict_worker, args=(s2, "version-B"))
        c1.start()
        c2.start()
        c1.join(timeout=10)
        c2.join(timeout=10)
        self.assertEqual(len(ok_res), 1)
        self.assertEqual(len(err_res), 1)
        self.assertFalse(ok_res[0]["deduped"])

    def test_concurrent_set_main_thread_two_connections(self):
        conc_db = Path(mkdtemp()) / "conc_main65.sqlite3"
        s1 = ThreadRoomStore(conc_db)
        s2 = ThreadRoomStore(conc_db)
        t_a = s1.start_thread(workspace="ws1", bot_id="b1", title="MainA", message="a")["threadId"]
        t_b = s1.start_thread(workspace="ws1", bot_id="b1", title="MainB", message="b")["threadId"]

        for _ in range(10):
            barrier = threading.Barrier(2)
            errors = []
            lock = threading.Lock()

            def worker(st, target_tid):
                try:
                    barrier.wait(timeout=5)
                    st.set_main_thread(workspace="ws1", bot_id="b1", thread_id=target_tid)
                except BaseException as exc:  # pragma: no cover
                    with lock:
                        errors.append(exc)

            w1 = threading.Thread(target=worker, args=(s1, t_a))
            w2 = threading.Thread(target=worker, args=(s2, t_b))
            w1.start()
            w2.start()
            w1.join(timeout=10)
            w2.join(timeout=10)

            self.assertEqual(errors, [])
            listed = s1.list_threads(workspace="ws1", bot_id="b1")["threads"]
            mains = [t["threadId"] for t in listed if t["isMain"]]
            self.assertEqual(len(mains), 1)
            self.assertIn(mains[0], (t_a, t_b))

    def test_trusted_host_helpers_and_direct_store_guards(self):
        # register_member upsert preserves createdAt and updates fields
        m1 = self.store.register_member("ws1", "b1", "Bot One", "Engineer")
        m1_upd = self.store.register_member("ws1", "b1", "Bot One v2", "Lead", is_chief=True)
        self.assertEqual(m1_upd["createdAt"], m1["createdAt"])
        self.assertEqual(m1_upd["name"], "Bot One v2")
        self.assertEqual(m1_upd["title"], "Lead")
        self.assertTrue(m1_upd["isChief"])

        # set_thread_status rejects invalid status, missing thread, and wrong bot_id
        thr = self.store.start_thread(workspace="ws1", bot_id="b1", title="Status", message="init")
        with self.assertRaises(ValueError):
            self.store.set_thread_status("ws1", thr["threadId"], "unknown")
        with self.assertRaises(ValueError):
            self.store.set_thread_status("ws2", thr["threadId"], "running")
        with self.assertRaises(PermissionError):
            self.store.set_thread_status("ws1", thr["threadId"], "running", bot_id="b2")

        # Direct store.manage_room guards: explicit is_chief=False and missing action fields
        with self.assertRaises(PermissionError):
            self.store.manage_room(
                workspace="ws1", bot_id="b1", action="create", name="Denied", is_chief=False
            )
        room = self.store.manage_room(
            workspace="ws1", bot_id="b1", action="create", name="DirectRoom", member_bot_ids=["b1"], is_chief=True
        )
        with self.assertRaises(ValueError):
            self.store.manage_room(workspace="ws1", bot_id="b1", action="add_members", room_id=room["roomId"], member_bot_ids=[])
        with self.assertRaises(ValueError):
            self.store.manage_room(workspace="ws1", bot_id="b1", action="remove_members", room_id=room["roomId"], member_bot_ids=[])
        with self.assertRaises(ValueError):
            self.store.manage_room(workspace="ws1", bot_id="b1", action="set_members", room_id=room["roomId"], member_bot_ids=None)
        with self.assertRaises(ValueError):
            self.store.manage_room(workspace="ws1", bot_id="b1", action="rename", room_id=room["roomId"], name=None)
        with self.assertRaises(ValueError):
            self.store.manage_room(workspace="ws1", bot_id="b1", action="set_bulletin", room_id=room["roomId"], bulletin=None)
        with self.assertRaises(ValueError):
            self.store.manage_room(workspace="ws2", bot_id="b1", action="new_thread", room_id=room["roomId"])


if __name__ == "__main__":
    unittest.main()
