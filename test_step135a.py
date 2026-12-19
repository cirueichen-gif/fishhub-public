"""Step 135a: distinguish unreported cache from explicit zero end to end."""
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from unittest import TestCase
from unittest.mock import patch

from host_auth72 import HostLogins
from host_model134 import HostModel134
from live_model74 import AgyQuotaReader, LocalAgyLoopbackServer
from providers29 import ProviderRegistry, FailoverRouter
from team_gov67 import TeamGovStore
from test_live_model74 import SAMPLE_TSV_EXHAUSTED
from threads65 import ThreadRoomStore
from usage_context127 import current_context
from usage_context127 import largest_contexts
from usage_host82 import bind_metered_worker, reported_usage_counts
from usage_ledger63 import UsageLedger
from usage_receipt84 import CallUsageJournal135, bind_receipted_worker
from workflow_host71 import WorkflowHost
from host_assembly135 import assemble_thread_host135

WS = "home"
CLOUD = "miki-cloud"
LOCAL = "miki-local"
OWNER = "cmeow"
GUEST = "guest"
PASSPHRASE = "correct-horse-battery"
NOW = datetime(2026, 12, 18, 3, 0, tzinfo=timezone.utc)
NOW_EPOCH = NOW.timestamp()


class Step135aTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="step135a_"))
        team_db = self.root / (WS + ".db")
        team = TeamGovStore(team_db)
        team.register_bot(bot_id=CLOUD, name="雲端未晞")
        team.register_bot(bot_id=LOCAL, name="本地未晞")
        team.register_engine(instance_id="local", name="Local", models=["m"])
        WorkflowHost({WS: team_db}, lambda ctx: ctx)
        self.logins = HostLogins({WS: team_db})
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        self.logins.register_person(WS, GUEST, "訪客")
        self.rooms = self.root / "rooms.db"
        store = ThreadRoomStore(self.rooms)
        store.register_member(WS, CLOUD, "雲端未晞", "", True)
        store.register_member(WS, LOCAL, "本地未晞", "", False)
        self.agent = self.root / "agent.db"
        self.events = self.root / "events.db"
        self.usage_db = self.root / "usage.db"
        self.journal = self.root / "usage_journal.db"
        self.notes = self.root / "notes.db"

    def _runtime(self, registry, **overrides):
        kwargs = dict(
            workspace=WS, owner_id=OWNER, owner_name="吸貓", bot_id=LOCAL,
            rooms_path=self.rooms, agent_path=self.agent, events_path=self.events,
            logins=self.logins, registry=registry, model_timeout=3.0,
            usage_path=self.usage_db, journal_path=self.journal,
            usage_clock=lambda: NOW_EPOCH, notifications_path=self.notes)
        kwargs.update(overrides)
        runtime = assemble_thread_host135(**kwargs)
        runtime.set_owner_passphrase(OWNER, PASSPHRASE)
        runtime.start()
        self.addCleanup(runtime.stop)
        return runtime

    def _call(self, runtime, method, path, token=None, body=None, timeout=8):
        import http.client
        headers = {}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        raw = None
        if body is not None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(raw))
        with closing(http.client.HTTPConnection(
                "127.0.0.1", runtime.host.port, timeout=timeout)) as conn:
            conn.request(method, path, raw, headers)
            with conn.getresponse() as resp:
                payload = resp.read()
                return resp.status, (json.loads(payload.decode("utf-8"))
                                     if payload else None)

    def _owner_login(self, runtime):
        status, out = self._call(
            runtime, "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": PASSPHRASE})
        self.assertEqual(status, 200, out)
        return out["token"]

    def _messages(self, runtime, token, thread_id):
        status, page = self._call(
            runtime, "GET",
            "/api/v1/threads/%s/messages?after=0&limit=100" % thread_id, token)
        self.assertEqual(status, 200, page)
        return page["messages"]

    def _reader(self, ledger, member, thread, visible=None):
        visible = [thread] if visible is None else visible
        return ledger.bind_reader(
            workspace=WS, member=member, current_thread=thread,
            visible_threads=lambda: list(visible), clock=lambda: NOW)(
                scope="bot", period="today", thread="this")

    def _registry(self, srv):
        registry = ProviderRegistry()
        registry.add("main", base_url=srv.base_url,
                     model="fake-model-high", priority=1)
        return registry

    def test_providers29_and_reported_usage_counts_cache_unknown_vs_zero(self):
        self.assertEqual(
            reported_usage_counts({"usage": {"prompt_tokens": 8,
                                              "completion_tokens": 3}}),
            (True, (8, 3, None)))
        self.assertEqual(
            reported_usage_counts({"usage": {
                "prompt_tokens": 8, "completion_tokens": 3,
                "prompt_cache_hit_tokens": 0}}),
            (True, (8, 3, 0)))
        self.assertEqual(
            reported_usage_counts({"usage": {
                "prompt_tokens": 8, "completion_tokens": 3,
                "prompt_tokens_details": {"cached_tokens": 0}}}),
            (True, (8, 3, 0)))
        self.assertEqual(
            reported_usage_counts({"usage": {
                "input_tokens": 8, "output_tokens": 3,
                "input_tokens_details": {"cached_tokens": 5}}}),
            (True, (8, 3, 5)))
        self.assertEqual(
            reported_usage_counts({"usage": {
                "prompt_tokens": 8, "completion_tokens": 3,
                "prompt_cache_hit_tokens": -1}}),
            (True, (8, 3, None)))
        self.assertEqual(
            reported_usage_counts({"usage": {
                "prompt_tokens": 8, "completion_tokens": 3,
                "prompt_cache_hit_tokens": "0"}}),
            (True, (8, 3, None)))
        self.assertEqual(
            reported_usage_counts({"usage": {
                "prompt_tokens": 8, "completion_tokens": 3,
                "cache_read_input_tokens": 9}}),
            (True, (8, 3, None)))
        self.assertEqual(
            reported_usage_counts({"usage": {"prompt_tokens": 8}}),
            (False, None))
        self.assertEqual(reported_usage_counts({"usage": {}}), (False, None))
        self.assertEqual(reported_usage_counts({}), (False, None))

        plans = [
            ("missing", {"prompt_tokens": 8, "completion_tokens": 3},
             (True, (8, 3, None))),
            ("zero", {"prompt_tokens": 8, "completion_tokens": 3,
                      "prompt_cache_hit_tokens": 0}, (True, (8, 3, 0))),
            ("nested_nonzero", {"input_tokens": 8, "output_tokens": 3,
                                "input_tokens_details": {"cached_tokens": 5}},
             (True, (8, 3, 5))),
            ("nested_zero", {"prompt_tokens": 8, "completion_tokens": 3,
                             "prompt_tokens_details": {"cached_tokens": 0}},
             (True, (8, 3, 0))),
            ("invalid_negative", {"prompt_tokens": 8, "completion_tokens": 3,
                                  "prompt_cache_hit_tokens": -1},
             (True, (8, 3, None))),
            ("invalid_boolean", {"prompt_tokens": 8, "completion_tokens": 3,
                                 "prompt_cache_hit_tokens": False},
             (True, (8, 3, None))),
            ("invalid_over_input", {"prompt_tokens": 8, "completion_tokens": 3,
                                    "cache_read_input_tokens": 9},
             (True, (8, 3, None))),
        ]
        index = {"n": 0}

        def runner(model_str, messages):
            name, usage, _ = plans[index["n"]]
            index["n"] += 1
            return {"reply": "ok-" + name, "usage": usage}

        with LocalAgyLoopbackServer(runner=runner) as srv:
            registry = ProviderRegistry()
            registry.add("main", base_url=srv.base_url, model="fake-model-high")
            router = FailoverRouter(registry, allow_remote=False)
            for name, usage, expected in plans:
                receipt = router.complete_messages(
                    [{"role": "user", "content": name}])
                self.assertEqual(receipt["provider_id"], "main")
                self.assertEqual(reported_usage_counts(receipt), expected, name)
                self.assertEqual(receipt["reply"], "ok-" + name)

    def test_host_thread_usage_cache_unknown_zero_nested_malformed_and_resend(self):
        plans = [
            ("缺快取", {"prompt_tokens": 8, "completion_tokens": 3}),
            ("快取零", {"prompt_tokens": 8, "completion_tokens": 3,
                        "prompt_cache_hit_tokens": 0}),
            ("巢狀快取", {"prompt_tokens": 8, "completion_tokens": 3,
                          "prompt_tokens_details": {"cached_tokens": 5}}),
            ("異常快取", {"prompt_tokens": 8, "completion_tokens": 3,
                          "prompt_cache_hit_tokens": -1}),
            ("超出快取", {"prompt_tokens": 8, "completion_tokens": 3,
                          "cache_read_input_tokens": 20}),
            ("明確零二", {"prompt_tokens": 8, "completion_tokens": 3,
                          "input_tokens_details": {"cached_tokens": 0}}),
        ]
        calls = []

        def runner(model_str, messages):
            calls.append(messages)
            text, usage = plans[len(calls) - 1]
            return {"reply": "回覆-" + text, "usage": usage}

        with LocalAgyLoopbackServer(runner=runner) as srv:
            runtime = self._runtime(self._registry(srv))
            owner = self._owner_login(runtime)
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "快取", "message": "第一問"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(runtime.worker.wait_idle(5.0))
            for index in (2, 3, 4, 5):
                status, posted = self._call(
                    runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                    {"message": "問題%d" % index, "deliveryId": "u%d" % index})
                self.assertEqual(status, 200, posted)
                self.assertTrue(runtime.worker.wait_idle(5.0))
            self.assertEqual(len(calls), 5)
            # Resend an existing delivery id: no new model call, reply or usage event.
            status, retry = self._call(
                runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                {"message": "問題2", "deliveryId": "u2"})
            self.assertEqual(status, 200, retry)
            self.assertTrue(retry["deduped"])
            self.assertTrue(runtime.worker.wait_idle(5.0))
            self.assertEqual(len(calls), 5)
            rows = runtime.usage_calls(member=LOCAL, thread=tid)
            self.assertEqual(len(rows), 5)
            expected = [
                (True, False, None, None),
                (True, True, 0, 11),
                (True, True, 5, 6),
                (True, False, None, None),
                (True, False, None, None),
            ]
            for row, exp in zip(rows, expected):
                self.assertEqual(
                    (row["usageReported"], row["cacheReported"],
                     row["cachedInputTokens"], row["barTokens"]),
                    exp, row)
                self.assertEqual((row["inputTokens"], row["outputTokens"]),
                                 (8, 3))
                self.assertIsInstance(row["durationMs"], int)
                self.assertIsNone(row["costUsd"])
            events = runtime.usage_events()
            self.assertEqual(len(events), 5)
            self.assertEqual(
                [(e["usageReported"], e["cacheReported"],
                  e["cachedInputTokens"], e["state"]) for e in events],
                [(True, False, None, "done"), (True, True, 0, "done"),
                 (True, True, 5, "done"), (True, False, None, "done"),
                 (True, False, None, "done")])
            ctx = runtime.usage_context(member=LOCAL, thread=tid)
            self.assertEqual(
                (ctx["promptTokens"], ctx["cachedPromptTokens"],
                 ctx["outputTokens"], ctx["usageReported"],
                 ctx["cacheReported"]),
                (8, None, 3, True, False))
            totals = self._reader(runtime.ledger, LOCAL, tid)["totals"]
            self.assertEqual(
                (totals["turns"], totals["reportedTurns"],
                 totals["unreportedTurns"], totals["cacheReportedTurns"],
                 totals["cacheUnreportedTurns"], totals["input"],
                 totals["output"], totals["cachedInput"], totals["barTokens"],
                 totals["cachedInputComplete"], totals["barTokensComplete"],
                 totals["unpricedTurns"], totals["costUsd"]),
                (5, 5, 0, 2, 3, 40, 15, 5, 17, False, False, 5, 0.0))
            self.assertEqual(runtime.usage_failures(), [])
            # Explicit zero in a fresh thread has a known zero context, not None.
            status, zero_opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "零快取", "message": "第六問"})
            self.assertEqual(status, 200, zero_opened)
            self.assertTrue(runtime.worker.wait_idle(5.0))
            tid_zero = zero_opened["threadId"]
            zero_ctx = runtime.usage_context(member=LOCAL, thread=tid_zero)
            self.assertEqual(
                (zero_ctx["promptTokens"], zero_ctx["cachedPromptTokens"],
                 zero_ctx["outputTokens"]),
                (8, 0, 3))
            self.assertEqual(
                set(zero_ctx),
                {"occurredAt", "promptTokens", "cachedPromptTokens",
                 "outputTokens"})
            zero_call = runtime.usage_calls(member=LOCAL, thread=tid_zero)[0]
            self.assertEqual(
                (zero_call["usageReported"], zero_call["cacheReported"],
                 zero_call["cachedInputTokens"], zero_call["barTokens"]),
                (True, True, 0, 11))

    def test_cache_unknown_survives_journal_failure_restart_and_old_data_compat(self):
        plans = [
            ("第一問", {"prompt_tokens": 8, "completion_tokens": 3}),
            ("第二問", {"prompt_tokens": 8, "completion_tokens": 3}),
            ("第三問", {"prompt_tokens": 8, "completion_tokens": 3,
                        "prompt_tokens_details": {"cached_tokens": 0}}),
        ]
        calls = []

        def runner(model_str, messages):
            calls.append(model_str)
            text, usage = plans[len(calls) - 1]
            return {"reply": "回覆", "usage": usage}

        with LocalAgyLoopbackServer(runner=runner) as srv:
            registry = self._registry(srv)
            runtime = self._runtime(registry)
            owner = self._owner_login(runtime)
            status, opened = self._call(
                runtime, "POST", "/api/v1/threads", owner,
                {"botId": LOCAL, "title": "重啟缺快取", "message": "第一問"})
            self.assertEqual(status, 200, opened)
            tid = opened["threadId"]
            self.assertTrue(runtime.worker.wait_idle(5.0))
            with patch.object(runtime.ledger, "record",
                              side_effect=OSError("private detail")):
                status, second = self._call(
                    runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                    {"message": "第二問", "deliveryId": "u2"})
                self.assertEqual(status, 200, second)
                self.assertTrue(runtime.worker.wait_idle(5.0))
                status, retry = self._call(
                    runtime, "POST", "/api/v1/threads/%s/messages" % tid, owner,
                    {"message": "第二問", "deliveryId": "u2"})
                self.assertEqual(status, 200, retry)
                self.assertTrue(retry["deduped"])
                self.assertTrue(runtime.worker.wait_idle(5.0))
                self.assertEqual(len(calls), 2)
                failures = runtime.usage_failures()
                self.assertEqual(len(failures), 1)
                self.assertEqual(failures[0]["failure"], "ledger_write_failed")
                self.assertFalse(failures[0]["cacheReported"])
                self.assertIsNone(failures[0]["cachedInputTokens"])
                events = runtime.usage_events()
                self.assertEqual(len(events), 2)
                self.assertFalse(events[1]["cacheReported"])
                self.assertEqual(events[1]["inputTokens"], 8)
                self.assertEqual(events[1]["outputTokens"], 3)
            runtime.stop()

            runtime2 = self._runtime(registry)
            self.assertEqual(runtime2.usage_failures(), [])
            self.assertEqual(len(calls), 2)
            recovered = runtime2.usage_calls(member=LOCAL, thread=tid)
            self.assertEqual(len(recovered), 2)
            self.assertTrue(all(r["usageReported"] for r in recovered))
            self.assertTrue(all(not r["cacheReported"] for r in recovered))
            self.assertTrue(all(r["cachedInputTokens"] is None for r in recovered))
            self.assertTrue(all(r["inputTokens"] == 8 and r["outputTokens"] == 3
                                for r in recovered))
            self.assertTrue(all(r["barTokens"] is None for r in recovered))
            ctx = runtime2.usage_context(member=LOCAL, thread=tid)
            self.assertEqual(
                (ctx["promptTokens"], ctx["cachedPromptTokens"],
                 ctx["outputTokens"], ctx["usageReported"],
                 ctx["cacheReported"]),
                (8, None, 3, True, False))
            totals = self._reader(runtime2.ledger, LOCAL, tid)["totals"]
            self.assertEqual(
                (totals["turns"], totals["cacheReportedTurns"],
                 totals["cacheUnreportedTurns"], totals["input"],
                 totals["output"], totals["cachedInput"], totals["barTokens"],
                 totals["cachedInputComplete"]),
                (2, 0, 2, 16, 6, 0, 0, False))
            owner2 = self._owner_login(runtime2)
            status, third = self._call(
                runtime2, "POST", "/api/v1/threads/%s/messages" % tid, owner2,
                {"message": "第三問", "deliveryId": "u3"})
            self.assertEqual(status, 200, third)
            self.assertTrue(runtime2.worker.wait_idle(5.0))
            self.assertEqual(len(calls), 3)
            rows = runtime2.usage_calls(member=LOCAL, thread=tid)
            self.assertEqual(len(rows), 3)
            self.assertTrue(rows[2]["cacheReported"])
            self.assertEqual(rows[2]["cachedInputTokens"], 0)
            ctx = runtime2.usage_context(member=LOCAL, thread=tid)
            self.assertEqual(ctx["cachedPromptTokens"], 0)
            totals = self._reader(runtime2.ledger, LOCAL, tid)["totals"]
            self.assertEqual(
                (totals["turns"], totals["cacheReportedTurns"],
                 totals["cacheUnreportedTurns"], totals["cachedInput"],
                 totals["barTokens"], totals["cachedInputComplete"]),
                (3, 1, 2, 0, 11, False))

        # Old Step-134/135 ledger schema without cache_reported migrates in place.
        legacy = self.root / "legacy_usage.db"
        with closing(sqlite3.connect(legacy)) as db, db:
            db.execute("""CREATE TABLE fish_usage63(
                workspace TEXT NOT NULL, member TEXT NOT NULL,
                event_id TEXT NOT NULL, thread TEXT NOT NULL, occurred TEXT NOT NULL,
                input INTEGER NOT NULL, output INTEGER NOT NULL,
                cached_input INTEGER NOT NULL, bar_tokens INTEGER NOT NULL,
                cost_usd REAL, not_billed_usd REAL,
                PRIMARY KEY(workspace, member, event_id))""")
            db.execute("INSERT INTO fish_usage63 VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                       (WS, LOCAL, "old-e1", "thr_old",
                        NOW.isoformat(timespec="microseconds"),
                        9, 2, 4, 7, None, None))
        ledger = UsageLedger(legacy)
        old_calls = ledger.list_calls(
            workspace=WS, member=LOCAL, thread="thr_old")
        self.assertEqual(len(old_calls), 1)
        old = old_calls[0]
        self.assertEqual(
            (old["usageReported"], old["cacheReported"],
             old["inputTokens"], old["outputTokens"],
             old["cachedInputTokens"], old["barTokens"]),
            (True, True, 9,2, 4, 7))
        old_ctx = current_context(legacy, WS, LOCAL, "thr_old")
        self.assertEqual(
            (old_ctx["promptTokens"], old_ctx["cachedPromptTokens"],
             old_ctx["outputTokens"]),
            (9, 4, 2))
        self.assertEqual(set(old_ctx), {"occurredAt", "promptTokens",
                                        "cachedPromptTokens", "outputTokens"})
        old_totals = self._reader(ledger, LOCAL, "thr_old")["totals"]
        self.assertEqual(
            (old_totals["turns"], old_totals["cacheReportedTurns"],
             old_totals["cacheUnreportedTurns"], old_totals["cachedInput"],
             old_totals["barTokens"], old_totals["cachedInputComplete"]),
            (1, 1, 0, 4, 7, True))
        with closing(sqlite3.connect(legacy)) as db:
            items, total = largest_contexts(db, WS)
        self.assertEqual(total, 1)
        self.assertEqual(
            (items[0]["member"], items[0]["thread"],
             items[0]["promptTokens"], items[0]["cachedPromptTokens"],
             items[0]["outputTokens"]),
            (LOCAL, "thr_old", 9, 4, 2))

        # Old journal table without cache_reported also migrates with legacy known cache.
        old_journal = self.root / "legacy_journal.db"
        with closing(sqlite3.connect(old_journal)) as db, db:
            db.execute("""CREATE TABLE call_usage135(
                ws TEXT NOT NULL, event_id TEXT NOT NULL, member TEXT NOT NULL,
                thread TEXT NOT NULL, turn_id TEXT NOT NULL, call_index INTEGER,
                provider_id TEXT, model TEXT, occurred TEXT NOT NULL,
                input_tokens INTEGER, output_tokens INTEGER, cached_input INTEGER,
                duration_ms INTEGER, usage_reported INTEGER NOT NULL,
                state TEXT NOT NULL, failure TEXT,
                attempts INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(ws, event_id))""")
            db.execute("""INSERT INTO call_usage135 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                       (WS, "old-e1", LOCAL, "thr_old", "turn-old", 1,
                        "p1", "m1", NOW.isoformat(timespec="microseconds"),
                        9, 2, 4, 5, 1, "done", None, 1))
        journal = CallUsageJournal135(old_journal, WS, ledger)
        old_events = journal.list_events()
        self.assertEqual(len(old_events), 1)
        self.assertEqual(
            (old_events[0]["usageReported"], old_events[0]["cacheReported"],
             old_events[0]["cachedInputTokens"]),
            (True, True, 4))

    def test_usage_ledger_cache_unknown_zero_validation_and_context(self):
        path = self.root / "meta.db"
        ledger = UsageLedger(path)
        base = dict(workspace=WS, member=LOCAL, thread="thr_meta",
                    event_id="e1", occurred_at=NOW)
        self.assertTrue(ledger.record(
            **base, input_tokens=8, output_tokens=3, cached_input=None,
            cache_reported=False, provider_id="p1", model="m1",
            duration_ms=2, turn_id="turn-1", call_index=1))
        self.assertFalse(ledger.record(
            **base, input_tokens=8, output_tokens=3, cached_input=None,
            cache_reported=False, provider_id="p1", model="m1",
            duration_ms=2, turn_id="turn-1", call_index=1))
        with self.assertRaises(ValueError):
            ledger.record(
                **base, input_tokens=8, output_tokens=3, cached_input=0,
                cache_reported=True)
        rows = ledger.list_calls(workspace=WS, member=LOCAL, thread="thr_meta")
        self.assertEqual(len(rows), 1)
        self.assertEqual(
            (rows[0]["usageReported"], rows[0]["cacheReported"],
             rows[0]["inputTokens"], rows[0]["outputTokens"],
             rows[0]["cachedInputTokens"], rows[0]["barTokens"]),
            (True, False, 8, 3, None, None))
        ctx = current_context(path, WS, LOCAL, "thr_meta")
        self.assertEqual(
            (ctx["promptTokens"], ctx["cachedPromptTokens"],
             ctx["outputTokens"], ctx["usageReported"],
             ctx["cacheReported"]),
            (8, None, 3, True, False))
        self.assertTrue(ledger.record(
            workspace=WS, member=LOCAL, thread="thr_meta", event_id="e2",
            occurred_at=NOW, input_tokens=8, output_tokens=3, cached_input=0,
            cache_reported=True, provider_id="p1", model="m1",
            duration_ms=2, turn_id="turn-2", call_index=1))
        rows = ledger.list_calls(workspace=WS, member=LOCAL, thread="thr_meta")
        self.assertEqual(
            (rows[1]["usageReported"], rows[1]["cacheReported"],
             rows[1]["cachedInputTokens"], rows[1]["barTokens"]),
            (True, True, 0, 11))
        ctx = current_context(path, WS, LOCAL, "thr_meta")
        self.assertEqual(
            (ctx["promptTokens"], ctx["cachedPromptTokens"],
             ctx["outputTokens"]),
            (8, 0, 3))
        self.assertEqual(set(ctx), {"occurredAt", "promptTokens",
                                    "cachedPromptTokens", "outputTokens"})
        totals = self._reader(ledger, LOCAL, "thr_meta")["totals"]
        self.assertEqual(
            (totals["turns"], totals["cacheReportedTurns"],
             totals["cacheUnreportedTurns"], totals["input"],
             totals["output"], totals["cachedInput"], totals["barTokens"],
             totals["cachedInputComplete"]),
            (2, 1, 1, 16, 6, 0, 11, False))
        for bad in (
            dict(input_tokens=8, output_tokens=3, cached_input=0,
                 cache_reported=False),
            dict(input_tokens=8, output_tokens=3, cached_input=None,
                 cache_reported=True),
            dict(input_tokens=8, output_tokens=3, cached_input=0,
                 cache_reported="yes"),
            dict(input_tokens=None, output_tokens=None, cached_input=None,
                 usage_reported=False, cache_reported="yes"),
            dict(input_tokens=8, output_tokens=3, cached_input=0,
                 cache_reported=False, bar_tokens=11),
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                ledger.record(
                    workspace=WS, member=LOCAL, thread="thr_bad",
                    event_id="bad-" + str(len(str(bad))), occurred_at=NOW,
                    **bad)

    def test_metered_and_receipt_workers_preserve_cache_unknown(self):
        def runner(model_str, messages):
            return {"reply": "ok", "usage": {
                "input_tokens": 8, "output_tokens": 3}}

        with LocalAgyLoopbackServer(runner=runner) as srv:
            registry = ProviderRegistry()
            registry.add("p", base_url=srv.base_url,
                         model="fake-model-high")
            quota = AgyQuotaReader(
                "agy.exe", clock=lambda: NOW_EPOCH,
                runner=lambda cmd, cwd: SAMPLE_TSV_EXHAUSTED)
            ledger = UsageLedger(self.root / "metered.db")
            worker = bind_metered_worker(
                registry, self.root / "metered_steps.db", quota,
                {"p": ("agy-p", "local")},
                lambda job: (["p"], "hello", "dest", LOCAL, "thr_metered"),
                lambda j, v, receipt: True,
                workspace=WS, ledger=ledger, clock=lambda: NOW_EPOCH)
            self.assertTrue(worker("job", 1))
            calls = ledger.list_calls(
                workspace=WS, member=LOCAL, thread="thr_metered")
            self.assertEqual(len(calls), 1)
            self.assertEqual(
                (calls[0]["usageReported"], calls[0]["cacheReported"],
                 calls[0]["inputTokens"], calls[0]["outputTokens"],
                 calls[0]["cachedInputTokens"], calls[0]["barTokens"]),
                (True, False, 8, 3, None, None))
            totals = self._reader(ledger, LOCAL, "thr_metered")["totals"]
            self.assertEqual(
                (totals["cacheReportedTurns"], totals["cacheUnreportedTurns"],
                 totals["cachedInput"], totals["cachedInputComplete"]),
                (0, 1, 0, False))

            ledger2 = UsageLedger(self.root / "receipted.db")
            acks = {}

            def deliver(job, version, receipt, ticket):
                acks[(WS, job)] = ticket

            worker2 = bind_receipted_worker(
                registry, self.root / "receipted_steps.db", quota,
                {"p": ("agy-p", "local")},
                lambda job: (["p"], "hello", "dest", LOCAL, "thr_receipted"),
                deliver, workspace=WS, journal=self.root / "receipted_journal.db",
                ledger=ledger2, lookup=lambda ws, job, ticket: acks.get((ws, job)),
                clock=lambda: NOW_EPOCH)
            self.assertTrue(worker2("job", 1))
            calls2 = ledger2.list_calls(
                workspace=WS, member=LOCAL, thread="thr_receipted")
            self.assertEqual(len(calls2), 1)
            self.assertEqual(
                (calls2[0]["usageReported"], calls2[0]["cacheReported"],
                 calls2[0]["inputTokens"], calls2[0]["outputTokens"],
                 calls2[0]["cachedInputTokens"], calls2[0]["barTokens"]),
                (True, False, 8, 3, None, None))


if __name__ == "__main__":
    import unittest
    unittest.main()
