"""Offline 120-turn prefix-stability measurement for Step 158.

Run from the repository root:
    python -B measure_step158.py

Before uses the V1.1 defaults (no condenser, MAX_HISTORY=200).  After enables
ContextCondenser154 and the host's condenser history window (1000) exactly as
the standalone host wires them.  Only local fake models and temporary SQLite
files are used.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
from tempfile import mkdtemp

from agent_loop77 import AgentToolCatalog77, AgentTurnRunner77, ApprovalGateStore77
from context_condense154 import ContextCondenser154, SUMMARY_PREFIX
from conversation_turn128 import build_turn

WORKSPACE = "ws-step158-measure"
BOT_ID = "bot-step158-measure"
OWNER_ID = "owner-step158-measure"
NOW = datetime(2026, 12, 19, 4, 0, tzinfo=timezone.utc)
TURNS = 120


def _run_variant(*, enabled):
    root = Path(mkdtemp(prefix="step158_measure_"))
    gate = ApprovalGateStore77(root / "agent.db", clock=lambda: NOW)
    catalog = AgentToolCatalog77()
    condenser = None
    if enabled:
        def summary_model(_prompt):
            return "摘要：保留最初任務、近期訊息與待辦；略去中段細節。"

        condenser = ContextCondenser154(
            db_path=root / "context.db", model_fn=summary_model,
            stream_key="measure120", keep_first=2, keep_recent=2,
            max_size=12000)
    runner = AgentTurnRunner77(
        gate, catalog, clock=lambda: NOW, context_condenser=condenser)
    max_items = 1000 if enabled else 200
    stored = []
    views = []
    raw_history_lengths = []
    for index in range(1, TURNS + 1):
        stored.append({
            "message": f"第{index:03d}句：" + "甲" * 90,
            "senderKind": "person", "senderId": OWNER_ID,
            "senderBotId": None,
        })
        history, user_message = build_turn(
            stored, bot_id=BOT_ID, max_items=max_items)
        seen = []

        def fake_conversation_model(messages, **_kwargs):
            seen.append([dict(item) for item in messages])
            return f"第{index:03d}句回覆：" + "乙" * 90

        result = runner.run_turn(
            WORKSPACE, BOT_ID, user_message,
            model_fn=fake_conversation_model,
            system_prompt="固定系統提示（step158 前綴量測）",
            history=history, max_steps=1)
        if result.get("status") != "completed":
            raise RuntimeError("measurement turn failed")
        if not seen:
            raise RuntimeError("measurement model was not called")
        views.append(seen[-1])
        raw_history_lengths.append(len(history))
        stored.append({
            "message": result["reply"],
            "senderKind": "bot", "senderId": BOT_ID, "senderBotId": BOT_ID,
        })
    matching = 0
    comparisons = TURNS - 1
    for previous, current in zip(views, views[1:]):
        # The system message is messages[0]; compare the first history item
        # sent after it, i.e. the beginning of the conversation prefix.
        if len(previous) > 1 and len(current) > 1 and previous[1] == current[1]:
            matching += 1
    summary_turns = sum(
        1 for view in views
        if any(str(item.get("content", "")).startswith(SUMMARY_PREFIX)
               for item in view))
    stats = condenser.stats() if condenser is not None else None
    max_view_messages = max(len(view) for view in views)
    min_view_messages = min(len(view) for view in views)
    return {
        "enabled": enabled,
        "turns": TURNS,
        "comparisons": comparisons,
        "matchingFirstHistoryMessage": matching,
        "ratio": matching / comparisons,
        "percent": round(100.0 * matching / comparisons, 2),
        "maxRawHistoryItems": max(raw_history_lengths),
        "maxViewMessages": max_view_messages,
        "minViewMessages": min_view_messages,
        "summaryViewTurns": summary_turns,
        "condensationCount": (stats or {}).get("condensationCount", 0),
        "forgottenCount": (stats or {}).get("forgottenCount", 0),
        "messageCount": (stats or {}).get("messageCount", 0),
    }


def measure_prefix_cache158():
    before = _run_variant(enabled=False)
    after = _run_variant(enabled=True)
    return {
        "metric": (
            "consecutive requests whose first history message after the "
            "system message is byte-identical to the previous request"),
        "before": before,
        "after": after,
        "ratioGain": round(after["ratio"] - before["ratio"], 6),
        "percentagePointGain": round(
            after["percent"] - before["percent"], 2),
    }


def main():
    print(json.dumps(
        measure_prefix_cache158(), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
