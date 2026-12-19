# FishHub V1.1 第 154 步：長對話自動壓縮（獨立模組）

## 1. 目標與 Mount Contract V1.1 對齊

`context_condense154.py` 在對話送給模型前，將超過門檻的中段事件摘要成單一摘要訊息；
原始事件只增不刪、不改。僅使用 Python 標準庫。

本模組**不是工具模組**（壓縮不是工具），依 154 補充規格不提供 Mount 形狀（無
`register_tools`）；其餘照 `MOUNT_CONTRACT_V1.1.md` 第 3–5 節辦理：

- 建構時只接收明確參數：`db_path`、`model_fn`、`stream_key`、`keep_first`、
  `keep_recent`、`max_size`、`max_summary_chars`、`max_message_chars`、
  `max_transcript_chars`。不讀全域設定、不讀環境變數或金鑰。
- 所有對外方法（`build_view` 與 `ContextCondenser154` 的公開方法）一律回傳
  `{"ok": true, ...}` 或 `{"ok": false, "code": "<snake_case>", "error": "..."}`，
  **不外拋例外**；內部錯誤一律 `code: "internal_error"`，不含堆疊或路徑。
- 所有字串輸出先經 `providers29.redact_secrets` 並設字元上限；訊息內容與摘要寫入
  SQLite 事件日誌前也先遮蔽與截字，日誌不保留明文憑證。
- 摘要內容另受 `max_summary_chars` 上限（預設 12000）限制；訊息每則受
  `max_message_chars` 上限（預設 32000）限制；送摘要的中段受
  `max_transcript_chars` 上限（預設 28000）限制。
- `close()` 可重複呼叫；關閉後所有公開方法都回傳 `{"ok": false, "code": "closed",
  "error": "module closed"}`。
- **本步未修改** `host_assembly135.py`、`fishhub_standalone138.py`、
  `agent_loop77.py`；由未晞統一整合。

設計概念（未複製原始碼）：OpenHands 的 `Condensation` 事件（`forgotten_event_ids`、
`summary`、`summary_offset`、`build_view`、`keep_first`）。本步禁止連外網，無法在線
重新核對上游目前 LICENSE，因此以附件描述的概念用標準庫自行實作。

## 2. 模組 API（`context_condense154.py`）

- 建構子：
  ```python
  ContextCondenser154(
      *, db_path, model_fn, stream_key="default",
      keep_first=2, keep_recent=2, max_size=12000,
      max_summary_chars=12000, max_message_chars=32000,
      max_transcript_chars=28000,
  )
  ```
  `db_path` 為明確指定的本機 SQLite 路徑；`model_fn` 為可呼叫的摘要模型（離線測試用
  `provider_host145.OfflineFakeModel145` 或其子類）。
- 儲存：SQLite 表 `fish_context_events154`（同一資料庫依 `stream_key` 分開對話）；
  `BEFORE UPDATE` 與 `BEFORE DELETE` 觸發器直接拒絕改寫或刪除，訊息事件只可新增。
- 壓縮事件：記錄累積的 `forgotten_event_ids`、`summary`、`summary_offset`（存活訊息
  列表中的插入索引）；`build_view` 略過被遺忘事件，並將最新摘要以
  `{"role": "user", "content": "[先前對話摘要]\n..."}` 插在 `summary_offset` 前。
- 公開方法（皆回傳標準結果 dict）：
  - `append_message(role, content, *, event_id=None)`：新增原始訊息事件。
  - `append_condensation(*, forgotten_event_ids, summary, summary_offset,
    event_id=None)`：追加壓縮事件。
  - `condense()`：最多嘗試一次壓縮。未過門檻回傳
    `{"ok": true, "condensed": false, "reason": "below_threshold", ...}`；成功回傳
    `{"ok": true, "condensed": true, "reason": "condensed", "event": {...},
    "messages": [...], ...}`；摘要模型失敗回傳
    `{"ok": false, "code": "summary_failed", "error": "..."}`，不寫入任何壓縮事件，
    原事件與 `view()` 完全不變。
  - `prepare_view(messages)`：把角色／內容訊息同步進只增日誌（前綴必須逐筆一致），
    嘗試一次 `condense()`，成功時回傳壓縮後 `messages` view（失敗時回傳
    `{"ok": false, "code": "...", "error": "..."}`；呼叫端保留自己的原 `messages`）。
  - `view()`：回傳目前模型 view（字串已遮蔽並截字）。
  - `original_hash()`、`stats()`、`close()`。
- 純函式 `build_view(events)`：回傳 `{"ok": true, "messages": [...]}` 或錯誤結果，
  不修改輸入事件。
- 多次壓縮可疊加：新壓縮會把先前摘要放進下一次摘要提示，遺忘集合只增不減；同一狀態
  重複呼叫 `condense()`／`prepare_view()` 不會再呼叫模型或改動事件，結果穩定。

## 3. 現有模組查核結論（V1.0 基線）

| 模組 | 原有壓縮／截斷 | 本步處理 |
| :--- | :--- | :--- |
| `usage_context127.py` | 無壓縮、無截斷；僅唯讀統計用量 ledger 的最新 prompt 大小與最大 context 清單（`MAX_CONTEXT_ITEMS=20` 只是清單筆數上限）。 | 未改動。 |
| `thread_reply133.py` | 無自有壓縮；`max_items=self._max_items` 交給 `run_conversation_turn`，由 `speaker_history` 取最後 N 則。 | 未改動。 |
| `room_reply143.py` | 同上，房間回覆也把 `max_items` 交給 `run_conversation_turn`，無摘要。 | 未改動。 |
| `agent_loop77.py` | 無中段摘要；每則訊息上限 32000 字元、工具輸出預覽上限 `_PREVIEW_CHARS=2000`（完整輸出另存，可用 `tool_result_read` 讀取）。 | **未改動**；僅在下方提出掛鉤點。 |
| `conversation_turn128.py`／`identity125.py`（延伸查核） | `MAX_HISTORY=200`，`speaker_history` 只取最後 `max_items` 則，直接丟更早訊息且無摘要（既有截斷）。 | 未改動。 |
| `provider_host145.py`（延伸查核） | `clean_model_messages` 限制 1000 則／單則 32000 字元；`OfflineFakeModel145` 為離線假模型。 | 未改動；作為本步摘要模型測試來源。 |
| `host_assembly135.py`／`fishhub_standalone138.py` | 宿主接線與 CLI。 | **未改動**，依補充規格由未晞統一整合。 |

## 4. 給未晞的最小掛鉤介面草案（未實作於 `agent_loop77`）

建議在 `AgentTurnRunner77.__init__(..., context_condenser=None)` 新增可選參數（預設
`None`，不影響既有行為），並在 `_run_loop()` 呼叫模型前掛鉤：

```python
# draft only — 未修改 agent_loop77.py
view_messages = list(messages)
if self.context_condenser is not None:
    prepared = self.context_condenser.prepare_view(list(messages))
    if (type(prepared) is dict and prepared.get("ok") is True
            and type(prepared.get("messages")) is list
            and prepared["messages"]):
        view_messages = prepared["messages"]
raw_reply = _call_model_interruptible(model_fn, view_messages, cancel_event,
                                      call_context)
```

- 掛鉤物件只需提供 `prepare_view(messages) -> dict`；其餘介面由本模組提供。
- 原始 `messages` 與 `save_turn(...)` 內容保持不變；`prepare_view` 回傳 `ok:false` 或
  非預期形狀時，直接使用原始 `list(messages)`（不得丟資料或中斷 turn）。
- 建議每個 turn／對話以獨立 `stream_key`（例如 `turn_id`）建購一個
  `ContextCondenser154`，或在宿主層維護每對話一個實例；`model_fn` 由宿主明確注入。
- 宿主 `mounts=[...]` 通用參數不強制本模組；若未晞要收納，可用明確參數建立本模組後
  傳入 runner 的 `context_condenser`。

## 5. 專測（`test_step154.py`，12 tests）

1. `test_below_threshold_does_not_condense`：未超過門檻不呼叫模型、不寫壓縮事件。
2. `test_exceeds_threshold_condenses_once`：超過門檻壓縮一次、遺忘中段、摘要位置正確。
3. `test_build_view_skips_forgotten_and_inserts_summary_at_offset`：略過被遺忘事件、
   摘要插在正確位置、輸入不改寫；第二次 Condensation 取代舊摘要；非法輸入回傳錯誤。
4. `test_original_rows_and_hash_unchanged`：原始訊息列壓縮前後逐筆相同，SHA-256 相同；
   SQL `UPDATE`／`DELETE` 被觸發器拒絕。
5. `test_multiple_condensations_stack`：多次壓縮遺忘集合累積、舊摘要併入新摘要提示、
   原始訊息列不變。
6. `test_summary_model_failure_preserves_original`：摘要模型失敗回傳
   `ok:false / summary_failed`、不寫事件、view 與原始列不變；`prepare_view` 失敗也不
   改動呼叫端輸入與原對話。
7. `test_secret_in_summary_and_input_is_redacted`：摘要與輸入金鑰（`sk-...`、
   `password=...`）在 SQLite、回傳值、view、摘要提示中都被 `redact_secrets` 遮蔽。
8. `test_summary_and_message_outputs_are_capped`：摘要與訊息輸出有字元上限且先遮蔽。
9. `test_restart_readback_view_identical`：重新開啟同資料庫後 view、stats、雜湊一致。
10. `test_repeated_compression_result_stable`：同狀態重複 `condense()` 不再呼叫模型、
    不再寫事件，view／stats／雜湊穩定不變。
11. `test_prepare_view_hook_contract_for_runner_integration`：`prepare_view` 回傳壓縮
    view、保留首位任務與結尾訊息、不改動呼叫端 messages；重複呼叫穩定；前綴不符回傳
    `history_mismatch`。
12. `test_closed_and_invalid_inputs_return_errors_without_raising`：關閉後全部回傳
    `closed`、重複 `close()` 成功、非法輸入皆回傳標準錯誤且不外拋例外。

## 6. 驗證指令

```powershell
python -B verify_package.py --strict
python -B -X utf8 -m unittest test_step154 -v
python -B -X utf8 -m unittest discover -p "test_*.py"
python -B selftest138.py
python -B -X utf8 selftest138.py
$env:PYTHONUTF8='1'; python -B selftest138.py
```

## 7. 限制與未驗證事項

- 門檻以字元數估算，未做真實 tokenizer 計算。
- 摘要模型與對話模型在測試中都是 `provider_host145.OfflineFakeModel145` 的離線變體；
  真實 LLM 摘要品質與延遲未驗證。
- 尚未接入 `agent_loop77`／宿主；掛鉤介面如第 4 節草案，待未晞統一整合。
- 既有 `conversation_turn128` 的 `MAX_HISTORY=200` 截斷仍在；未改寫舊測試或放寬條件。
- 上游 OpenHands 目前 LICENSE 未在線上重新確認；本模組未複製其原始碼。
- 未執行任何 push、外部網路連線、真實模型呼叫、MCP／檔案工具／指令執行／CLI 轉接。
