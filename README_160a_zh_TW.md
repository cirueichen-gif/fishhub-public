# FishHub #40 第 160a 步｜修正 message.delta 在 standalone 宿主晚於正式訊息

基準：`main`／`f1d3a84`（已含 step160、step161），分支 `step160a`。

## 根因

`ThreadReply133._after_run()` 以 `DeltaSession160.last_streamed`（只檢查 `has_emitted`）決定是否把 `replyId` 傳給 `_deliver_reply()`。短回覆在節流視窗內（未滿 32 字、未滿 50 ms）抵達並全部留在 `DeltaStream160._buffer`，模型回傳時 `has_emitted` 仍為 `False`：

1. `_after_run()` 因此把 `reply_id` 設為 `None`，正式 `message` 事件不帶 `replyId`；
2. 正式訊息先寫出後，`_close_delta()` 才以 `finish_open()` 刷出 pending 片段與 `message.delta.done`；
3. 實機上 selftest 假模型的短回覆（`重開後仍可對話`、快速 4 字 chunk）就是這個順序：`completed` → `message`（無 `replyId`）→ `message.delta` → `message.delta.done`。

## 修正

- `message_delta160.py`：新增 `DeltaStream160.has_content`（已輸出片段或仍有 pending buffer），`DeltaSession160.last_streamed` 改用 `has_content`，短回覆的 pending 文字不再被誤判為沒有串流。
- `thread_reply133.py`：`_wrap_model_fn()` 在模型呼叫成功回傳後、交回 agent loop 之前先 `sink.flush()`，把節流殘量寫入事件流；因此所有 `message.delta` 一定早於 agent loop 的 `completed`，正式 `message` 事件取得同一 `replyId`，`message.delta.done` 仍在正式訊息之後。
- 新增 `test_step160a.py`（2 項，使用真實 standalone 組裝 `initialize_data_dir` + `serve_data_dir` 與本機假 SSE 供應器）：
  1. `test_standalone_slow_chunks_deltas_before_completed_and_message`：6 字 chunk、每 chunk 間隔 120 ms，驗證 ≥2 個 `message.delta` 的 seq 都小於 `completed` 與正式 bot `message` 的 seq、正式 `message.data.replyId` 等於 delta／done 的 `replyId`、訊息只存兩則。
  2. `test_standalone_short_fast_reply_buffered_delta_ordering`：短回覆、快速 chunk（重現實機 selftest 假模型情境），驗證 pending 片段仍在 `completed`／正式訊息之前寫出且正式訊息帶同一 `replyId`。

## 修前／修後

- 修前跑 `python -X utf8 -m unittest -v test_step160a`：`FAILED (failures=1)`；短回覆事件序列為 `3 completed` → `4 message`（`replyId: null`）→ `5 message.delta` → `6 message.delta.done`，完整原文見交付 `step160a_prefix_failure.txt`。
- 修後：`Ran 2 tests ... OK`；慢 chunk 事件序列為 `3..7 message.delta` → `8 completed` → `9 message`（`replyId` 同）→ `10 message.delta.done`，完整原文見 `step160a_postfix.txt`。

## 改動檔案

- 修改 `message_delta160.py`、`thread_reply133.py`、`manifest.json`
- 新增 `test_step160a.py`、`README_160a_zh_TW.md`
- 未放寬既有測試；未 push；未連真實供應商或使用真實金鑰。
