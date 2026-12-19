# FishHub #40 第 160 步｜回覆生成途中的逐字串流事件（message.delta）

基準：tag `v1.2`（commit `86b12cb`），分支 `step160`。本步只修改事件流、模型串流回呼、thread 回覆管線與 HTTP 事件讀取權限的必要接線，新增 `message_delta160.py`、`test_step160.py` 與本文件；未改 manifest 以外的無關模組，未 push，未連真實模型供應商或使用真實金鑰。

## 1. 新增事件與欄位

- `kind="message.delta"`：模型生成途中逐段送出。`data` 欄位：
  - `type`: `"message.delta"`
  - `threadId`: 所屬 thread
  - `botId`: 正在回覆的 bot
  - `replyId`: 同一則回覆內固定不變；單步回覆等於 `turnId`，同一 turn 後續工具步驟為 `<turnId>:<step>`（長度上限 128）
  - `seq`: 該 replyId 的片段序號，從 1 連續遞增
  - `offset`: 已送出的片段字元累計（起始 0）
  - `delta`: 本次新增的文字片段（前端依序串接；不強制在每個事件重送全文，避免 32 KiB 事件上限）
- `kind="message.delta.done"`：收尾事件，與片段同一 `replyId`、`threadId`、`botId`，`seq` 為最後片段序號，`status` 為 `completed` / `failed` / `superseded`；正式訊息已落地且事件成功時另帶 `messageId`。
- 正式 `message` 事件在串流回覆成功時另帶同一 `replyId`（非串流呼叫維持原有 exact payload，不加欄位）。事件順序：所有 `message.delta` → 正式 `message`（含 `replyId`、`messageId`）→ `message.delta.done`（`completed`、`messageId`）。
- 同 turn 若呼叫模型多次（工具呼叫步驟），新步驟開始時前一串流以 `message.delta.done` `status="superseded"` 關閉；模型失敗、取消或送不出正式回覆時以 `failed` 關閉，不留無主的暫時文字。

## 2. 節流數字與原因

- `FLUSH_CHARS = 32`：每累積至少 32 字才寫一次 SQLite 事件，避免供應商每個小 token 都觸發一次交易。
- `FLUSH_INTERVAL_SECONDS = 0.05`：若片段很零碎但持續抵達，距上次寫入滿 50 ms 亦強制刷新，兼顧「生成途中看得到」與每條回覆最多約 20 次事件寫入/秒。
- 模型呼叫結束或交付正式訊息前一定把剩餘片段刷出（正式訊息寫入前先 flush，確保最後片段不會晚於正式訊息）。
- 單一事件最多 `MAX_DELTA_CHARS = 4000` 字，超大供應商片段會切成多筆，避免超過 EventLog92 的 32 KiB payload 上限。

## 3. 不回污染對話、重試與斷線

- 片段只寫 `EventLog92`，完全不呼叫訊息寫入；`GET /api/v1/threads/{tid}/messages` 與 thread store 只有正式使用者訊息與 bot 回覆。
- 正式回覆仍由 `ThreadReply133._deliver_reply` 以既有 `deliveryId="reply:<turnId>"` 與 `post_thread_message` 去重；事件 dedupe key 亦保留，重送同一正式回覆不新增第二則訊息或第二個 message/done 事件。
- 沿用第 157 步行為：串流已吐出片段後斷線預設不重試、不換候選；該回覆以失敗收尾（`message.delta.done` `status="failed"`），不產生正式訊息。
- 模型回覆成功但事件寫入失敗時維持既有稽核（`event_failed`、訊息已落地），不因片段事件失敗而重寫正式訊息。

## 4. 權限與機密遮蔽

- 新增 `message_delta160.event_visible_to_principal()`，沿用 `messagepage97.thread_messages_page` 的 thread 讀取規則：
  - 主人（owner person）可讀全部 thread；
  - thread 的 bot、thread 開啟者（bot 或 person）可讀；
  - 其他受限 principal 一律看不到（fail-closed，rooms store 不存在/無法查詢亦不授權）；
  - 無 principal 的可信主機/token-only 測試模式維持原本可見全部事件。
- 同一規則同時套用於 `message.delta`、`message.delta.done` 與 thread scope 的 `message` 事件；`/api/v1/events` JSON 分頁與 `/api/v1/events/stream` SSE 都會過濾，SSE 遇到不可見事件仍推進 cursor，不會卡住或重播。訪客 person 讀事件路由仍維持 403。
- 機密遮蔽：`provider_host145` 的串流回呼先以 `redact_with_secrets145` 處理供應商解析後的片段，且對「已知憑證前綴」與可能的秘密樣式尾綴做保留（holdback），跨 chunk 切開的金鑰也會整段遮成 `[REDACTED]`，與完成回覆的遮蔽一致；EventLog92 再套 `_safe_redact`。串流事件中不出現原始 token 或 token 片段。

## 5. 接線檔案

- `message_delta160.py`（新增）：`DeltaStream160`（節流、分段、flush/finish）、`DeltaSession160`（單 turn 多次模型呼叫管理）、事件可見性 helper。
- `provider_host145.py`：`complete_messages(..., on_delta=...)`、`_call_chat_stream145`、`_read_response145`、`_read_sse145` 增加可選 `on_delta` 回呼；新增安全切分，callback 例外吞掉不影響模型呼叫；第 157 步 partial-stream 重試守門維持不變。
- `host_model134.py`、`model_settings140.py`：把 `on_delta` 從 `ThreadReply133` 經 `HostModel134` / `PerBotModel140` 傳到 `ProviderRouter145`；不支援 `on_delta` 的模型（如 `OfflineFakeModel145` 或自訂測試 callable）維持原呼叫方式。
- `thread_reply133.py`：每個 turn 建立 `DeltaSession160`，包一層 model_fn 僅對接受 `on_delta` 的模型掛回呼；交付正式回覆前 flush，正式事件後送 done；失敗/取消/等待審批/超步數各以對應狀態收尾；`resume_turn` 同樣支援串流。
- `eventstream92.py`：`STREAM_KINDS` 加入 `message.delta`、`message.delta.done`（`EVENT_KINDS` 仍維持五種 turn state）。
- `message_events126.py`：`message_event` / `emit_message` 新增可選 `reply_id`，只有串流回覆帶入；未帶時 payload 與舊版完全相同。
- `eventapi93.py`：事件 JSON 與 SSE 讀取套用 thread ACL 過濾並正確推進 cursor。
- `test_step160.py`（新增）：8 項專測（節流/切段/收尾、大量小片段合併與超大片段切分、可見性 helper、端到端 live delta 與正式訊息、重送不重複、partial disconnect 不重試不落地、跨 chunk 機密遮蔽、JSON/SSE thread 權限）。

## 6. 舊測試變更（僅一處，非放寬）

- `test_message_events126.py`：`test_kinds_keep_the_five_turn_states` 的 `STREAM_KINDS` 精確等值斷言，加入本步新增的 `DELTA_KIND`、`DELTA_DONE_KIND` 兩個事件種類；仍保留 `len(EVENT_KINDS) == 5` 與完整 tuple 精確比對（比對範圍變大，不是放寬）。其餘舊測試未改。

## 7. 驗證結果

- `python verify_package.py --strict`：通過（SHA-256 OK，詳見交付 `REPORT_step160_zh_TW.md` 與 `STEP160_TEST_RESULTS.txt`）。
- `python -X utf8 -m unittest test_step160`：8 tests OK。
- 完整回歸 `python -X utf8 -m unittest discover -s . -p "test_*.py"`：`Ran 959 tests ... OK (skipped=2)`（957 通過、2 項因 Windows 符號連結權限跳過；≥951 通過）。
- `selftest138.py` 三模式（裸跑、`-X utf8`、`PYTHONUTF8=1`）：三者均 exit 0、`"ok": true`、29 steps 全數完成。

## 8. 未驗證與限制

- 僅以本機迴圈假 SSE 供應器與離線假模型實測，未連任何真實供應商、未用真實金鑰。
- 前端 UI 的「用正式訊息替換暫時文字」畫面未在本步改動（本步交付後端事件與欄位契約）；以事件順序與同一 `replyId` 供前端接線。
- 工具呼叫中間步驟的片段會先串出再以 `superseded` 收尾；若前端不想顯示工具 JSON 的暫時字，可只渲染 `status="completed"` 的 replyId 或收到 `superseded`/`failed` 時清除。
