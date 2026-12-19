import unittest
from unittest.mock import Mock
from thread_dispatch65 import (
    chat_folders, close_thread, list_room_targets, list_rooms, list_threads,
    manage_room, post_to_room, post_to_thread, rename_thread, set_main_thread, start_thread,
)


class Dispatch65(unittest.TestCase):
    def setUp(self):
        self.store = Mock()

    def test_thread_and_folder_routing(self):
        start_thread(
            {"title": "Job", "message": "Go", "folder": "Work"},
            store=self.store, caller_workspace="ws1", caller_bot="b1", current_thread="t0",
        )
        self.store.start_thread.assert_called_once()
        list_threads({"page": 2}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        self.store.list_threads.assert_called_once_with(workspace="ws1", bot_id="b1", page=2)
        rename_thread({"title": "New"}, store=self.store, caller_workspace="ws1", caller_bot="b1", current_thread="t0")
        self.store.rename_thread.assert_called_once_with(workspace="ws1", bot_id="b1", thread_id="t0", title="New")
        close_thread({"archive": True}, store=self.store, caller_workspace="ws1", caller_bot="b1", current_thread="t0")
        self.store.close_thread.assert_called_once_with(
            workspace="ws1", bot_id="b1", thread_id="t0", archive=True, is_person=False
        )
        set_main_thread({"clear": True}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        self.store.set_main_thread.assert_called_once_with(workspace="ws1", bot_id="b1", thread_id=None)
        post_to_thread(
            {"thread_id": "t0", "message": "hi", "delivery_id": "d1", "wake": True},
            store=self.store, caller_workspace="ws1", caller_bot="b1",
        )
        self.store.post_to_thread.assert_called_once_with(
            workspace="ws1", bot_id="b1", thread_id="t0", message="hi", delivery_id="d1", wake=True
        )
        chat_folders({"action": "create", "name": "Ops"}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        self.store.create_folder.assert_called_once_with(workspace="ws1", bot_id="b1", name="Ops", emoji=None)

    def test_room_permissions_and_rejections(self):
        with self.assertRaises(PermissionError):
            manage_room(
                {"action": "create", "name": "Room"},
                store=self.store, caller_workspace="ws1", caller_bot="b1", is_chief=False,
            )
        manage_room(
            {"action": "create", "name": "Room", "member_bot_ids": ["b1", "b2"]},
            store=self.store, caller_workspace="ws1", caller_bot="chief", is_chief=True,
        )
        self.store.manage_room.assert_called_once()
        list_rooms({}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        list_room_targets({}, store=self.store, caller_workspace="ws1", caller_bot="b1")
        post_to_room({"group_id": "r1", "message": "hi"}, store=self.store, caller_workspace="ws1", caller_bot="b1")

        with self.assertRaises(ValueError):
            close_thread({"thread_id": "t1"}, store=self.store, caller_workspace="ws1", caller_bot="b1", is_person="false")
        with self.assertRaises(ValueError):
            list_rooms({}, store=self.store, caller_workspace="ws1", caller_bot="b1", is_chief=1)

        for fn, bad in (
            (list_threads, {"page": True}),
            (list_threads, {"page": 0}),
            (set_main_thread, {"clear": True, "thread_id": "t1"}),
            (set_main_thread, {}),
            (chat_folders, {"action": "list", "name": "extra"}),
            (post_to_thread, {"thread_id": "t1", "message": "hi", "workspace": "evil"}),
            (manage_room, {"action": "rename", "name": "x"}),
        ):
            with self.subTest(fn=fn.__name__, bad=bad), self.assertRaises(ValueError):
                if fn is rename_thread:
                    fn(bad, store=self.store, caller_workspace="ws1", caller_bot="b1", current_thread="t0")
                elif fn is manage_room:
                    fn(bad, store=self.store, caller_workspace="ws1", caller_bot="chief", is_chief=True)
                else:
                    fn(bad, store=self.store, caller_workspace="ws1", caller_bot="b1")


if __name__ == "__main__":
    unittest.main()
