"""Step 154 dedicated tests: long-conversation automatic condensation.

All tests use temporary local SQLite data and provider_host145's
OfflineFakeModel145 subclasses; no network, real model, or external package.
"""
from contextlib import closing
import copy
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import mkdtemp
from unittest import TestCase

from context_condense154 import (
    ContextCondenser154,
    SUMMARY_PREFIX,
    build_view,
)
from provider_host145 import OfflineFakeModel145


class RecordingOfflineFake145(OfflineFakeModel145):
    """Offline fake model that also records the prompt it was given."""

    def __init__(self):
        super().__init__()
        self.prompts = []

    def __call__(self, messages, call_context=None):
        self.prompts.append(copy.deepcopy(messages))
        return super().__call__(messages, call_context=call_context)


class LeakingSummaryFake145(RecordingOfflineFake145):
    """Offline fake model whose summary deliberately contains secrets."""

    def __init__(self, payload=None):
        super().__init__()
        self.payload = payload or (
            "摘要：使用金鑰 sk-abc123SECRET987654321 與 "
            "password=TopSecretPass99，已完成處理。"
        )

    def complete(self, messages, call_context=None):
        receipt = super().complete(messages, call_context=call_context)
        receipt["reply"] = self.payload
        return receipt


class SummaryAwareFake145(RecordingOfflineFake145):
    """Offline fake model used to verify the proposed hook contract."""

    def __call__(self, messages, call_context=None):
        self.prompts.append(copy.deepcopy(messages))
        receipt = super().complete(messages, call_context=call_context)
        if (type(messages) is list and len(messages) == 2
                and messages[0].get("content", "").startswith("你是對話摘要器")):
            receipt["reply"] = "中段摘要"
        else:
            receipt["reply"] = "最終回覆"
        return receipt["reply"]


class FailingOfflineFake145(OfflineFakeModel145):
    """Offline fake model that always fails while summarizing."""

    def complete(self, messages, call_context=None):
        raise RuntimeError("summary model unavailable")


def _raw_message_rows(db_path, stream_key="default"):
    with closing(sqlite3.connect(str(db_path))) as db:
        rows = db.execute(
            """SELECT seq, event_id, role, content FROM fish_context_events154
               WHERE stream_key=? AND kind='message' ORDER BY seq ASC""",
            (stream_key,),
        ).fetchall()
    return [tuple(row) for row in rows]


def _all_raw_text(db_path):
    with closing(sqlite3.connect(str(db_path))) as db:
        rows = db.execute(
            "SELECT event_id, content, summary FROM fish_context_events154"
        ).fetchall()
    return json.dumps(rows, ensure_ascii=False)


def _digest_rows(rows):
    raw = json.dumps([list(row) for row in rows], ensure_ascii=False,
                     separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


class Step154CondenseTests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="step154_"))
        self.db = self.root / "context.db"

    def _condenser(self, model_fn, **options):
        options.setdefault("keep_first", 2)
        options.setdefault("keep_recent", 2)
        options.setdefault("max_size", 100)
        return ContextCondenser154(db_path=self.db, model_fn=model_fn,
                                   **options)

    def _seed(self, condenser, count=8, *, size=30, prefix="訊息"):
        ids = []
        for index in range(count):
            role = ("system" if index == 0 else
                    "user" if index < 2 else
                    "assistant" if index % 2 == 0 else "user")
            content = (f"{prefix}{index:02d}-" + "x" * size)[:size + 5]
            result = condenser.append_message(role, content,
                                              event_id=f"m{index:02d}")
            self.assertTrue(result.get("ok"), result)
            ids.append(result["event"]["event_id"])
        return ids

    def test_below_threshold_does_not_condense(self):
        fake = RecordingOfflineFake145()
        condenser = self._condenser(fake, keep_recent=1, max_size=5000)
        self._seed(condenser, 4, size=20)
        before = condenser.view()
        self.assertTrue(before["ok"])
        result = condenser.condense()
        self.assertTrue(result["ok"])
        self.assertFalse(result["condensed"])
        self.assertEqual(result["reason"], "below_threshold")
        self.assertEqual(fake.prompts, [])
        self.assertEqual(condenser.stats()["condensationCount"], 0)
        self.assertEqual(condenser.view()["messages"], before["messages"])

    def test_exceeds_threshold_condenses_once(self):
        fake = RecordingOfflineFake145()
        condenser = self._condenser(fake, max_size=100)
        ids = self._seed(condenser, 8, size=30)
        result = condenser.condense()
        self.assertTrue(result["ok"], result)
        self.assertTrue(result["condensed"])
        self.assertEqual(result["reason"], "condensed")
        self.assertEqual(len(fake.prompts), 1)
        self.assertEqual(result["event"]["forgotten_event_ids"], ids[2:6])
        self.assertEqual(result["event"]["summary_offset"], 2)
        self.assertEqual(result["event"]["summary"], "離線假模型已回覆。")
        stats = condenser.stats()
        self.assertEqual(stats["messageCount"], 8)
        self.assertEqual(stats["condensationCount"], 1)
        second = condenser.condense()
        self.assertTrue(second["ok"])
        self.assertFalse(second["condensed"])
        self.assertEqual(condenser.stats()["condensationCount"], 1)

    def test_build_view_skips_forgotten_and_inserts_summary_at_offset(self):
        events = [
            {"event_id": "e0", "kind": "message", "role": "system", "content": "sys"},
            {"event_id": "e1", "kind": "message", "role": "user", "content": "task"},
            {"event_id": "e2", "kind": "message", "role": "assistant", "content": "old-a"},
            {"event_id": "e3", "kind": "message", "role": "user", "content": "old-b"},
            {"event_id": "e4", "kind": "message", "role": "assistant", "content": "recent-a"},
            {"event_id": "e5", "kind": "message", "role": "user", "content": "recent-b"},
            {"event_id": "c1", "kind": "condensation",
             "forgotten_event_ids": ["e2", "e3"],
             "summary": "摘要內容", "summary_offset": 2},
        ]
        snapshot = copy.deepcopy(events)
        result = build_view(events)
        self.assertTrue(result["ok"])
        self.assertEqual([m["role"] for m in result["messages"]],
                         ["system", "user", "user", "assistant", "user"])
        self.assertEqual([m["content"] for m in result["messages"]],
                         ["sys", "task", SUMMARY_PREFIX + "摘要內容",
                          "recent-a", "recent-b"])
        self.assertNotIn("old-a", json.dumps(result, ensure_ascii=False))
        self.assertNotIn("old-b", json.dumps(result, ensure_ascii=False))
        self.assertEqual(events, snapshot)
        events.append({
            "event_id": "c2", "kind": "condensation",
            "forgotten_event_ids": ["e2", "e3", "e4"],
            "summary": "新摘要", "summary_offset": 2,
        })
        view2 = build_view(events)
        self.assertTrue(view2["ok"])
        self.assertEqual([m["content"] for m in view2["messages"]],
                         ["sys", "task", SUMMARY_PREFIX + "新摘要", "recent-b"])
        bad = build_view([{"event_id": "x", "kind": "message",
                           "role": "bad", "content": "hi"}])
        self.assertFalse(bad["ok"])
        self.assertEqual(bad["code"], "invalid_events")
        self.assertIn("error", bad)
        bad_offset = build_view([
            {"event_id": "e0", "kind": "message", "role": "user", "content": "a"},
            {"event_id": "c1", "kind": "condensation",
             "forgotten_event_ids": [], "summary": "s", "summary_offset": 5},
        ])
        self.assertFalse(bad_offset["ok"])
        self.assertEqual(bad_offset["code"], "invalid_offset")

    def test_original_rows_and_hash_unchanged(self):
        fake = RecordingOfflineFake145()
        condenser = self._condenser(fake, max_size=100)
        ids = self._seed(condenser, 8, size=30)
        before_rows = _raw_message_rows(self.db)
        before_digest = _digest_rows(before_rows)
        self.assertEqual(condenser.original_hash()["sha256"], before_digest)
        self.assertTrue(condenser.condense()["ok"])
        after_rows = _raw_message_rows(self.db)
        self.assertEqual(after_rows, before_rows)
        self.assertEqual(_digest_rows(after_rows), before_digest)
        self.assertEqual(condenser.original_hash()["sha256"], before_digest)
        self.assertEqual([row[1] for row in after_rows], ids)
        with closing(sqlite3.connect(str(self.db))) as db:
            with self.assertRaises(sqlite3.DatabaseError):
                db.execute("UPDATE fish_context_events154 SET content='changed' "
                           "WHERE event_id='m00'")
        with closing(sqlite3.connect(str(self.db))) as db:
            with self.assertRaises(sqlite3.DatabaseError):
                db.execute("DELETE FROM fish_context_events154 "
                           "WHERE event_id='m00'")
        self.assertEqual(_digest_rows(_raw_message_rows(self.db)), before_digest)

    def test_multiple_condensations_stack(self):
        fake = RecordingOfflineFake145()
        condenser = self._condenser(fake, max_size=100)
        ids = self._seed(condenser, 8, size=30)
        initial_rows = _raw_message_rows(self.db)
        first = condenser.condense()
        self.assertTrue(first["ok"] and first["condensed"])
        self.assertEqual(first["event"]["forgotten_event_ids"], ids[2:6])
        for index in range(8, 12):
            added = condenser.append_message(
                "assistant" if index % 2 == 0 else "user",
                f"訊息{index:02d}-" + "x" * 25, event_id=f"m{index:02d}")
            self.assertTrue(added["ok"])
        before_second_rows = _raw_message_rows(self.db)
        before_second_digest = _digest_rows(before_second_rows)
        self.assertEqual(before_second_rows[:8], initial_rows)
        second = condenser.condense()
        self.assertTrue(second["ok"] and second["condensed"], second)
        self.assertEqual(condenser.stats()["condensationCount"], 2)
        self.assertEqual(condenser.stats()["messageCount"], 12)
        self.assertEqual(second["event"]["forgotten_event_ids"],
                         ids[2:6] + [f"m{i:02d}" for i in range(6, 10)])
        self.assertEqual(second["event"]["summary_offset"], 2)
        view = second["messages"]
        self.assertEqual(len(view), 5)
        self.assertEqual(view[0]["content"], "訊息00-" + "x" * 30)
        self.assertEqual(view[1]["content"], "訊息01-" + "x" * 30)
        self.assertEqual(view[2]["content"], SUMMARY_PREFIX + "離線假模型已回覆。")
        self.assertEqual(view[3]["content"], "訊息10-" + "x" * 25)
        self.assertEqual(view[4]["content"], "訊息11-" + "x" * 25)
        for old in ids[2:10]:
            self.assertNotIn(old, json.dumps(view, ensure_ascii=False))
        second_prompt = json.dumps(fake.prompts[-1], ensure_ascii=False)
        self.assertIn("先前摘要", second_prompt)
        self.assertIn("離線假模型已回覆。", second_prompt)
        self.assertEqual(_raw_message_rows(self.db), before_second_rows)
        self.assertEqual(_digest_rows(_raw_message_rows(self.db)),
                         before_second_digest)

    def test_summary_model_failure_preserves_original(self):
        condenser = self._condenser(FailingOfflineFake145(), max_size=100)
        self._seed(condenser, 8, size=30)
        before_view = condenser.view()
        before_stats = condenser.stats()
        before_rows = _raw_message_rows(self.db)
        result = condenser.condense()
        self.assertFalse(result["ok"])
        self.assertEqual(result["code"], "summary_failed")
        self.assertTrue(result.get("error"))
        self.assertEqual(condenser.stats(), before_stats)
        self.assertEqual(condenser.view()["messages"], before_view["messages"])
        self.assertEqual(_raw_message_rows(self.db), before_rows)
        # The prepare_view hook must also fail safely and leave caller input intact.
        db2 = self.root / "failure2.db"
        hook = ContextCondenser154(db_path=db2,
                                   model_fn=FailingOfflineFake145(),
                                   keep_first=2, keep_recent=2, max_size=100)
        messages = [{"role": "system", "content": "sys"},
                    {"role": "user", "content": "task"}]
        for index in range(6):
            messages.append({
                "role": "assistant" if index % 2 == 0 else "user",
                "content": f"history-{index}-" + "z" * 30})
        snapshot = copy.deepcopy(messages)
        hook_result = hook.prepare_view(messages)
        self.assertFalse(hook_result["ok"])
        self.assertEqual(hook_result["code"], "summary_failed")
        self.assertEqual(messages, snapshot)
        self.assertEqual(hook.view()["messages"], messages)
        self.assertEqual(hook.stats()["messageCount"], len(messages))
        self.assertEqual(hook.stats()["condensationCount"], 0)

    def test_secret_in_summary_and_input_is_redacted(self):
        fake = LeakingSummaryFake145()
        condenser = self._condenser(fake, max_size=50)
        self.assertTrue(condenser.append_message(
            "system", "系統提示", event_id="m0")["ok"])
        self.assertTrue(condenser.append_message(
            "user", "初始任務", event_id="m1")["ok"])
        self.assertTrue(condenser.append_message(
            "user",
            "中段含金鑰 sk-inputSECRET123456789 與 password=InputPass99",
            event_id="m2")["ok"])
        self.assertTrue(condenser.append_message(
            "assistant", "x" * 80, event_id="m3")["ok"])
        self.assertTrue(condenser.append_message(
            "user", "最近訊息一" + "y" * 40, event_id="m4")["ok"])
        self.assertTrue(condenser.append_message(
            "user", "最近訊息二" + "z" * 40, event_id="m5")["ok"])
        result = condenser.condense()
        self.assertTrue(result["ok"], result)
        self.assertTrue(result["condensed"])
        raw_text = _all_raw_text(self.db)
        result_text = json.dumps(result, ensure_ascii=False)
        view_text = json.dumps(condenser.view(), ensure_ascii=False)
        prompt_text = json.dumps(fake.prompts[0], ensure_ascii=False)
        for secret in ("sk-abc123SECRET987654321", "TopSecretPass99",
                       "sk-inputSECRET123456789", "InputPass99"):
            self.assertNotIn(secret, raw_text)
            self.assertNotIn(secret, result_text)
            self.assertNotIn(secret, view_text)
            self.assertNotIn(secret, prompt_text)
        self.assertIn("[REDACTED]", raw_text)
        self.assertIn("[REDACTED]", result["event"]["summary"])

    def test_summary_and_message_outputs_are_capped(self):
        payload = "摘要 sk-abc123SECRET987654321 " + "B" * 600
        fake = LeakingSummaryFake145(payload=payload)
        condenser = self._condenser(fake, max_size=50, max_summary_chars=80)
        self._seed(condenser, 6, size=30)
        result = condenser.condense()
        self.assertTrue(result["ok"], result)
        self.assertTrue(result["condensed"])
        self.assertLessEqual(len(result["event"]["summary"]), 80)
        self.assertIn("[REDACTED]", result["event"]["summary"])
        self.assertNotIn("sk-abc123SECRET987654321",
                         result["event"]["summary"])
        with closing(sqlite3.connect(str(self.db))) as db:
            stored = db.execute(
                "SELECT summary FROM fish_context_events154 "
                "WHERE kind='condensation'").fetchone()[0]
        self.assertLessEqual(len(stored), 80)
        # Message content is also capped and redacted on the way in/out.
        condensed2 = ContextCondenser154(
            db_path=self.root / "cap.db",
            model_fn=RecordingOfflineFake145(), max_message_chars=64)
        append = condensed2.append_message(
            "user", "sk-abc123SECRET987654321 " + "Z" * 200, event_id="cap1")
        self.assertTrue(append["ok"])
        self.assertLessEqual(len(append["event"]["content"]), 64)
        self.assertNotIn("sk-abc123SECRET987654321",
                         append["event"]["content"])
        view = condensed2.view()
        self.assertTrue(view["ok"])
        self.assertLessEqual(len(view["messages"][0]["content"]), 64)

    def test_restart_readback_view_identical(self):
        fake = RecordingOfflineFake145()
        condenser = self._condenser(fake, max_size=200)
        self._seed(condenser, 8, size=30)
        first = condenser.condense()
        self.assertTrue(first["ok"] and first["condensed"])
        view_before = condenser.view()
        stats_before = condenser.stats()
        hash_before = condenser.original_hash()
        self.assertTrue(condenser.close()["ok"])
        reopened = ContextCondenser154(
            db_path=self.db, model_fn=RecordingOfflineFake145(),
            keep_first=2, keep_recent=2, max_size=200)
        self.assertEqual(reopened.view(), view_before)
        self.assertEqual(reopened.stats(), stats_before)
        self.assertEqual(reopened.original_hash(), hash_before)
        again = reopened.condense()
        self.assertTrue(again["ok"])
        self.assertFalse(again["condensed"])
        self.assertEqual(again["reason"], "below_threshold")
        self.assertEqual(reopened.view(), view_before)

    def test_repeated_compression_result_stable(self):
        fake = RecordingOfflineFake145()
        condenser = self._condenser(fake, max_size=100)
        self._seed(condenser, 8, size=30)
        first = condenser.condense()
        self.assertTrue(first["ok"] and first["condensed"])
        snapshot_view = first["messages"]
        snapshot_stats = condenser.stats()
        snapshot_hash = condenser.original_hash()
        snapshot_rows = _raw_message_rows(self.db)
        for _ in range(3):
            repeated = condenser.condense()
            self.assertTrue(repeated["ok"])
            self.assertFalse(repeated["condensed"])
            self.assertIn(repeated["reason"],
                          ("below_threshold", "not_enough_middle"))
            self.assertEqual(repeated["messages"], snapshot_view)
            self.assertEqual(condenser.stats(), snapshot_stats)
            self.assertEqual(condenser.original_hash(), snapshot_hash)
            self.assertEqual(_raw_message_rows(self.db), snapshot_rows)
        self.assertEqual(condenser.stats()["condensationCount"], 1)
        self.assertEqual(len(fake.prompts), 1)

    def test_prepare_view_hook_contract_for_runner_integration(self):
        fake = SummaryAwareFake145()
        condenser = self._condenser(fake, max_size=1000)
        messages = [
            {"role": "system", "content": "系統提示"},
            {"role": "user", "content": "最初任務"},
        ]
        for index in range(20):
            messages.append({
                "role": "assistant" if index % 2 == 0 else "user",
                "content": f"歷史{index:02d}-" + "x" * 90,
            })
        messages.append({"role": "user", "content": "現在的問題"})
        snapshot = copy.deepcopy(messages)
        result = condenser.prepare_view(messages)
        self.assertTrue(result["ok"], result)
        self.assertTrue(result["condensed"])
        self.assertEqual(messages, snapshot)
        view = result["messages"]
        self.assertLess(len(view), len(messages))
        self.assertEqual(view[0], {"role": "system", "content": "系統提示"})
        self.assertEqual(view[1], {"role": "user", "content": "最初任務"})
        self.assertTrue(any(m["content"].startswith(SUMMARY_PREFIX)
                            for m in view))
        self.assertIn("中段摘要", json.dumps(view, ensure_ascii=False))
        self.assertEqual(view[-1], {"role": "user", "content": "現在的問題"})
        self.assertIn("最初任務", json.dumps(view, ensure_ascii=False))
        self.assertNotIn("歷史05-", json.dumps(view, ensure_ascii=False))
        self.assertEqual(result["messageCount"], len(messages))
        self.assertEqual(result["condensationCount"], 1)
        second = condenser.prepare_view(messages)
        self.assertTrue(second["ok"])
        self.assertFalse(second["condensed"])
        self.assertEqual(second["messages"], view)
        self.assertEqual(condenser.stats()["condensationCount"], 1)
        self.assertEqual(len(fake.prompts), 1)
        mismatch = condenser.prepare_view(messages[:-1])
        self.assertFalse(mismatch["ok"])
        self.assertEqual(mismatch["code"], "history_mismatch")

    def test_closed_and_invalid_inputs_return_errors_without_raising(self):
        condenser = self._condenser(RecordingOfflineFake145())
        self._seed(condenser, 3, size=10)
        self.assertTrue(condenser.close()["ok"])
        self.assertTrue(condenser.close()["ok"])
        for result in (
            condenser.view(),
            condenser.condense(),
            condenser.prepare_view([{"role": "user", "content": "x"}]),
            condenser.append_message("user", "x"),
            condenser.append_condensation(
                forgotten_event_ids=[], summary="s", summary_offset=0),
            condenser.original_hash(),
            condenser.stats(),
        ):
            self.assertFalse(result["ok"])
            self.assertEqual(result["code"], "closed")
            self.assertTrue(result["error"])
        bad_ctor = ContextCondenser154(db_path=self.db, model_fn="not-callable")
        result = bad_ctor.view()
        self.assertFalse(result["ok"])
        self.assertEqual(result["code"], "invalid_argument")
        self.assertTrue(result["error"])
        bad_events = build_view("not-a-list")
        self.assertFalse(bad_events["ok"])
        self.assertEqual(bad_events["code"], "invalid_events")
        invalid_message = condenser = ContextCondenser154(
            db_path=self.root / "invalid.db",
            model_fn=RecordingOfflineFake145())
        bad_role = invalid_message.append_message("tool", "x")
        self.assertFalse(bad_role["ok"])
        self.assertEqual(bad_role["code"], "invalid_role")
        empty = invalid_message.append_message("user", "   ")
        self.assertFalse(empty["ok"])
        self.assertEqual(empty["code"], "invalid_content")
        missing = invalid_message.append_condensation(
            forgotten_event_ids=["missing"], summary="s", summary_offset=0)
        self.assertFalse(missing["ok"])
        self.assertEqual(missing["code"], "unknown_forgotten_id")
        bad_offset = invalid_message.append_condensation(
            forgotten_event_ids=[], summary="s", summary_offset=99)
        self.assertFalse(bad_offset["ok"])
        self.assertEqual(bad_offset["code"], "invalid_offset")
