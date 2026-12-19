"""Step 156 tests: idle backoff + immediate wake, and 151 using proc_tree152."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import shutil
import socket
import sys
import tempfile
import threading
import time
from unittest import TestCase

import proc_tree152
from daemon_host75 import HeadlessDaemon75, NotificationStore75
from eventapi93 import EventApi93
from eventstream92 import EventLog92
from idle_backoff156 import (
    IdleBackoff156,
    drop_wake_event,
    new_wake_event,
    notify_wake,
    registered_wake_events,
)
from mcp_client151 import (
    McpTimeoutError,
    ProcTreeReaper152,
    StdioMCPClient,
)
from mcp_hub76 import McpHubStore76
from mcp_mount151 import McpMount151
from room_reply143 import RoomReplyWorker143
from schedules141 import ScheduleService141
from threads65 import ThreadRoomStore
from triggers64 import TriggerStore
from work_dispatch139 import WorkDispatch139

ROOT = Path(__file__).resolve().parent
FAKE_TREE = ROOT / "fake_mcp_tree156.py"
TOKEN = "step156-events-token-0123456789"


def _future_schedule():
    at = datetime.now(timezone.utc) + timedelta(hours=2)
    return "0 0 1 1 *"


def _wait_until(pred, timeout=2.0, step=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(step)
    return bool(pred())


class IdleBackoffUnitTests(TestCase):
    def test_backoff_doubles_from_base_to_one_second_and_resets(self):
        backoff = IdleBackoff156(0.05)
        delays = [backoff.next_delay(active=False) for _ in range(8)]
        self.assertEqual(delays, [0.05, 0.1, 0.2, 0.4, 0.8, 1.0, 1.0, 1.0])
        self.assertAlmostEqual(backoff.current_delay, 1.0)
        self.assertEqual(backoff.next_delay(active=True), 0.05)
        self.assertAlmostEqual(backoff.current_delay, 0.05)
        self.assertEqual(backoff.next_delay(active=False), 0.05)
        self.assertEqual(backoff.max_interval, 1.0)

    def test_backoff_respects_larger_base_and_rejects_bad_values(self):
        backoff = IdleBackoff156(2.0)
        self.assertEqual(backoff.next_delay(active=False), 2.0)
        self.assertEqual(backoff.max_interval, 2.0)
        for bad in (0, -1, True, float("nan"), "0.05"):
            with self.assertRaises(ValueError):
                IdleBackoff156(bad)

    def test_wake_event_wakes_waiter_immediately_and_unregisters(self):
        before = registered_wake_events()
        event = new_wake_event()
        self.assertEqual(registered_wake_events(), before + 1)
        result = {}

        def waiter():
            started = time.monotonic()
            result["woke"] = event.wait(5.0)
            result["elapsed"] = time.monotonic() - started

        thread = threading.Thread(target=waiter)
        thread.start()
        time.sleep(0.05)
        notify_wake()
        thread.join(timeout=2.0)
        self.assertTrue(result.get("woke"))
        self.assertLess(result["elapsed"], 0.5)
        event.clear()
        drop_wake_event(event)
        self.assertEqual(registered_wake_events(), before)
        notify_wake()
        self.assertFalse(event.is_set())


class ScheduleLoop156Tests(TestCase):
    def _make(self):
        root = Path(tempfile.mkdtemp(prefix="step156_sched_"))
        self.addCleanup(shutil.rmtree, root, True)
        ws, owner, bot = "ws156", "own156", "bot156"

        class StubDispatch:
            workspace = ws

            def _validate_create(self, data):
                return None

            def create_dispatch(self, **kwargs):
                return {"dispatch": {"status": "queued"},
                        "dispatchId": "d156", "threadId": "th156",
                        "status": "queued"}

            def list_dispatches(self, **kwargs):
                return {"dispatches": []}

        triggers = TriggerStore(root / "triggers.db")
        notifications = NotificationStore75(root / "notifs.db")
        service = ScheduleService141(
            workspace=ws, owner_id=owner, bot_ids=[bot],
            dispatch=StubDispatch(), trigger_store=triggers,
            notifications=notifications, poll_interval=0.05)
        return service, triggers, ws, bot

    def test_schedule_loop_backs_off_when_idle(self):
        service, _triggers, _ws, _bot = self._make()
        ticks = []
        original = service.tick

        def counting_tick(*args, **kwargs):
            ticks.append(time.monotonic())
            return original(*args, **kwargs)

        service.tick = counting_tick
        service.start()
        self.addCleanup(service.stop)
        time.sleep(2.2)
        self.assertGreaterEqual(len(ticks), 2)
        self.assertLessEqual(len(ticks), 10, "idle ticks: %d" % len(ticks))

    def test_schedule_loop_wakes_immediately_on_trigger_write(self):
        service, triggers, ws, bot = self._make()
        ticks = []
        original = service.tick

        def counting_tick(*args, **kwargs):
            ticks.append(time.monotonic())
            return original(*args, **kwargs)

        service.tick = counting_tick
        service.start()
        self.addCleanup(service.stop)
        time.sleep(1.5)
        ticks.clear()
        started = time.monotonic()
        triggers.create(
            workspace=ws, bot_id=bot,
            spec={"when": "schedule", "name": "wake156",
                  "instructions": "x",
                  "schedule": {"type": "cron",
                               "expression": "0 0 1 1 *",
                               "timeZone": "UTC"}})
        self.assertTrue(_wait_until(lambda: len(ticks) >= 1, timeout=1.5))
        elapsed = ticks[0] - started
        self.assertLess(elapsed, 0.4,
                        "wake latency after idle: %.3fs" % elapsed)


class _DummyRunner156:
    def run_turn(self, *args, **kwargs):
        raise AssertionError("not used")

    def resume_turn(self, *args, **kwargs):
        raise AssertionError("not used")


class RoomLoop156Tests(TestCase):
    def test_room_loop_backs_off_and_wakes_on_offer(self):
        root = Path(tempfile.mkdtemp(prefix="step156_room_"))
        self.addCleanup(shutil.rmtree, root, True)
        ws, owner, chief, bot = "ws156", "own156", "chief156", "bot156"
        store = ThreadRoomStore(root / "rooms.db")
        store.register_member(ws, chief, "Chief", "", True)
        store.register_member(ws, bot, "Bot", "", False)
        room = store.manage_room(
            workspace=ws, bot_id=chief, action="create", name="room156",
            member_bot_ids=[chief, bot], is_chief=True)
        rid = room["roomId"]
        worker = RoomReplyWorker143(
            workspace=ws, store=store, runner=_DummyRunner156(),
            model_fn=lambda messages: {"reply": "ok"},
            owner_id=owner, bot_ids=[bot],
            notifications_path=root / "notifs.db", poll_interval=0.05)
        started = []
        done = threading.Event()

        def fake_process(row):
            with closing(worker._connect()) as db:
                db.execute(
                    "UPDATE fish_room_reply_queue143 SET status='done' "
                    "WHERE workspace=? AND room_id=? AND trigger_message_id=? "
                    "AND bot_id=?",
                    (ws, row["roomId"], row["triggerMessageId"], row["botId"]))
            started.append(time.monotonic())
            done.set()

        worker._process_pending = fake_process
        connects = []
        original_connect = worker._connect

        def counting_connect():
            connects.append(time.monotonic())
            return original_connect()

        worker._connect = counting_connect
        worker.start()
        self.addCleanup(worker.stop)
        connects.clear()
        time.sleep(2.2)
        self.assertGreaterEqual(len(connects), 2)
        self.assertLessEqual(len(connects), 10,
                             "idle queue reads: %d" % len(connects))
        posted = store.post_to_room(
            workspace=ws, bot_id=owner, room_id=rid,
            message="@bot156 hello", mention_ids=[bot],
            sender_kind="person", sender_is_owner=True)
        began = time.monotonic()
        created = worker.offer_room(ws, posted)
        self.assertEqual(created, 1)
        self.assertTrue(done.wait(1.5))
        elapsed = started[0] - began
        self.assertLess(elapsed, 0.4,
                        "room wake latency: %.3fs" % elapsed)


class _StubTeam156:
    def get_bot(self, bot_id):
        return {"id": bot_id, "name": "Bot", "deleted": False}


class _StubCollab156:
    def get_assignment(self, **kwargs):
        return None

    def list_assignments(self, **kwargs):
        return []

    def complete_assignment(self, **kwargs):
        return None


class _StubWorkflow156:
    def save(self, *args, **kwargs):
        return None

    def call(self, *args, **kwargs):
        return None


class _StubThreadStore156:
    def __init__(self, path):
        self._path = path

    def start_thread(self, **kwargs):
        raise AssertionError("not used")

    def get_thread_messages(self, **kwargs):
        return []

    def post_host_bridge_message(self, **kwargs):
        raise AssertionError("not used")


class _StubWorker156:
    def __init__(self, ws):
        self.workspace = ws

    def offer(self, *args, **kwargs):
        return True

    def list_jobs(self):
        return []


class _StubGate156:
    def list_approvals(self, *args, **kwargs):
        return []


class DispatchLoop156Tests(TestCase):
    def test_dispatch_loop_backs_off_and_wakes_on_store_insert(self):
        root = Path(tempfile.mkdtemp(prefix="step156_dispatch_"))
        self.addCleanup(shutil.rmtree, root, True)
        ws, owner, bot = "ws156", "own156", "bot156"
        dispatch = WorkDispatch139(
            workspace=ws, owner_id=owner, target_bots={bot: "Bot"},
            team_store=_StubTeam156(), collab_store=_StubCollab156(),
            workflow_host=_StubWorkflow156(),
            store=_StubThreadStore156(root / "rooms.db"),
            worker=_StubWorker156(ws), gate=_StubGate156(),
            dispatch_path=root / "dispatch.db")
        syncs = []
        original = dispatch._sync_all

        def counting_sync():
            syncs.append(time.monotonic())
            return original()

        dispatch._sync_all = counting_sync
        dispatch.start()
        self.addCleanup(dispatch.stop)
        time.sleep(2.8)
        self.assertGreaterEqual(len(syncs), 2)
        self.assertLessEqual(len(syncs), 8,
                             "idle dispatch syncs: %d" % len(syncs))
        syncs.clear()
        now = datetime.now(timezone.utc).isoformat(timespec="microseconds")
        dispatch._store139.insert({
            "dispatch_id": "d156", "workspace": ws, "owner_id": owner,
            "target_bot_id": bot, "title": "t", "message": "m",
            "dedup_key": "k156", "request_hash": "h156",
            "assignment_id": "", "thread_id": None,
            "trigger_message_id": None, "workflow_name": "w156",
            "workflow_version": None, "workflow_prompt": None,
            "status": "completed", "reply": None, "reply_message_id": None,
            "failure_reason": None, "approval_id": None,
            "created_at": now, "updated_at": now, "completed_at": now,
            "source_thread_id": None, "source_delivery_status": None,
            "source_failure_reason": None, "source_reply_message_id": None,
            "source_delivered_at": None,
        })
        began = time.monotonic()
        self.assertTrue(_wait_until(lambda: len(syncs) >= 1, timeout=1.5))
        elapsed = syncs[0] - began
        self.assertLess(elapsed, 0.4,
                        "dispatch wake latency: %.3fs" % elapsed)


class DaemonPump156Tests(TestCase):
    def test_pump_backs_off_and_wakes_on_trigger_write(self):
        root = Path(tempfile.mkdtemp(prefix="step156_pump_"))
        self.addCleanup(shutil.rmtree, root, True)
        triggers = TriggerStore(root / "triggers.db")
        notifications = NotificationStore75(root / "notifs.db")
        polls = []
        original_poll = triggers.poll

        def counting_poll(*args, **kwargs):
            polls.append(time.monotonic())
            return original_poll(*args, **kwargs)

        triggers.poll = counting_poll
        daemon = HeadlessDaemon75(
            host="127.0.0.1", port=0,
            authenticate=lambda token: ("ws156", "bot156"),
            notification_store=notifications, trigger_store=triggers,
            poll_interval=0.05)
        daemon.start()
        self.addCleanup(daemon.stop)
        time.sleep(2.2)
        self.assertGreaterEqual(len(polls), 2)
        self.assertLessEqual(len(polls), 10,
                             "idle pump polls: %d" % len(polls))
        polls.clear()
        began = time.monotonic()
        triggers.create(
            workspace="ws156", bot_id="bot156",
            spec={"when": "schedule", "name": "wake156",
                  "instructions": "x",
                  "schedule": {"type": "cron",
                               "expression": "0 0 1 1 *",
                               "timeZone": "UTC"}})
        self.assertTrue(_wait_until(lambda: len(polls) >= 1, timeout=1.5))
        elapsed = polls[0] - began
        self.assertLess(elapsed, 0.4,
                        "pump wake latency: %.3fs" % elapsed)
        self.assertEqual(daemon.background_errors, [])


class _StreamReader156:
    def __init__(self, port, path):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        request = (
            "GET %s HTTP/1.1\r\nHost: 127.0.0.1:%d\r\n"
            "Authorization: Bearer %s\r\n\r\n" % (path, port, TOKEN))
        self.sock.sendall(request.encode("utf-8"))
        self.buf = b""

    def read_until(self, predicate, timeout=5.0):
        deadline = time.monotonic() + timeout
        while not predicate(self.buf):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            self.sock.settimeout(remaining)
            chunk = self.sock.recv(4096)
            if not chunk:
                break
            self.buf += chunk
        return self.buf

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


class EventSse156Tests(TestCase):
    def test_sse_stream_backs_off_and_wakes_on_event_append(self):
        root = Path(tempfile.mkdtemp(prefix="step156_sse_"))
        self.addCleanup(shutil.rmtree, root, True)
        log = EventLog92(root / "events.db")
        api = EventApi93(
            log=log, workspace="east", token=TOKEN, poll_interval=0.05,
            max_streams=2, heartbeat_interval=None)
        api.start()
        self.addCleanup(api.close)
        reads = []
        original_read = log.read

        def counting_read(*args, **kwargs):
            reads.append(time.monotonic())
            return original_read(*args, **kwargs)

        log.read = counting_read
        reader = _StreamReader156(api.port, "/api/v1/events/stream?after=0")
        self.addCleanup(reader.close)
        self.assertIsNotNone(
            reader.read_until(lambda b: b"\r\n\r\n" in b, timeout=3.0))
        reads.clear()
        time.sleep(1.6)
        self.assertGreaterEqual(len(reads), 2)
        self.assertLessEqual(len(reads), 12,
                             "idle SSE reads: %d" % len(reads))
        reads.clear()
        started = time.monotonic()
        log.append(workspace="east", kind="message",
                   data={"messageId": "m156", "threadId": "t156"})
        raw = reader.read_until(lambda b: b"m156" in b, timeout=1.5)
        self.assertIsNotNone(raw, "SSE event was not delivered")
        elapsed = time.monotonic() - started
        self.assertLess(elapsed, 0.4,
                        "SSE wake latency: %.3fs" % elapsed)


class ProcTree156Tests(TestCase):
    def _temp_root(self):
        root = Path(tempfile.mkdtemp(prefix="step156_mcp_"))
        self.addCleanup(shutil.rmtree, root, True)
        return root

    def _read_pids(self, pidfile):
        self.assertTrue(
            _wait_until(lambda: pidfile.is_file()
                        and len(pidfile.read_text(encoding="utf-8").split()) >= 2,
                        timeout=5.0),
            "tree pid file missing")
        return [int(x) for x in
                pidfile.read_text(encoding="utf-8").split()[:2]]

    def _cleanup_pids(self, pids):
        def kill_leftovers():
            for pid in pids:
                if proc_tree152.is_process_alive(pid):
                    try:
                        os.kill(pid, 15)
                    except Exception:
                        pass
        if pids is not None:
            self.addCleanup(kill_leftovers)

    def test_mount_default_reaper_is_proc_tree152_and_injection_kept(self):
        root = self._temp_root()
        store = McpHubStore76(root / "hub.db")
        mount = McpMount151(
            workspace="home", bot_ids=["bot156"], store=store)
        self.addCleanup(mount.close)
        self.assertIsInstance(mount._reaper, ProcTreeReaper152)
        custom = ProcTreeReaper152()
        mount2 = McpMount151(
            workspace="home", bot_ids=["bot156"], store=store, reaper=custom)
        self.addCleanup(mount2.close)
        self.assertIs(mount2._reaper, custom)

    def test_151_timeout_kills_grandchild_via_proc_tree152(self):
        root = self._temp_root()
        pidfile = root / "tree_pids.txt"
        client = StdioMCPClient(
            sys.executable, ["-B", str(FAKE_TREE)],
            {"FAKE_MCP_TREE156_PIDFILE": str(pidfile)},
            timeout=0.5, grace_seconds=0.3)
        self.addCleanup(client.close)
        self.assertIsInstance(client._reaper, ProcTreeReaper152)
        client.start()
        pids = self._read_pids(pidfile)
        self._cleanup_pids(pids)
        self.assertTrue(proc_tree152.is_process_alive(pids[0]))
        self.assertTrue(proc_tree152.is_process_alive(pids[1]))
        guard = client._tree_guard
        self.assertIsNotNone(guard)
        if os.name == "nt":
            self.assertEqual(
                guard.limit_flags,
                proc_tree152.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE)
            self.assertEqual(
                guard.limit_flags
                & proc_tree152.JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK, 0)
        began = time.monotonic()
        with self.assertRaises(McpTimeoutError):
            client.call_tool("slow", {})
        self.assertLess(time.monotonic() - began, 2.5)
        self.assertIsNotNone(client._process.poll())
        self.assertTrue(
            _wait_until(
                lambda: not proc_tree152.is_process_alive(pids[0])
                and not proc_tree152.is_process_alive(pids[1]),
                timeout=2.0),
            "grandchild tree survived timeout: %r" % pids)

    def test_151_close_kills_grandchild_via_proc_tree152(self):
        root = self._temp_root()
        pidfile = root / "tree_pids2.txt"
        client = StdioMCPClient(
            sys.executable, ["-B", str(FAKE_TREE)],
            {"FAKE_MCP_TREE156_PIDFILE": str(pidfile)},
            timeout=5.0, grace_seconds=0.3)
        self.addCleanup(client.close)
        client.start()
        pids = self._read_pids(pidfile)
        self._cleanup_pids(pids)
        result = client.call_tool("echo", {"text": "alive"})
        self.assertIn("alive", result["content"][0]["text"])
        self.assertTrue(proc_tree152.is_process_alive(pids[0]))
        self.assertTrue(proc_tree152.is_process_alive(pids[1]))
        client.close()
        self.assertTrue(
            _wait_until(
                lambda: not proc_tree152.is_process_alive(pids[0])
                and not proc_tree152.is_process_alive(pids[1]),
                timeout=2.0),
            "grandchild tree survived close: %r" % pids)
