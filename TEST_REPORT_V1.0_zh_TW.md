# FishHub V1.0 測試報告（2026-12-18）

測試對象：tag `v1.0`（commit `d74aeb2`，`FISHHUB_VERSION = fishhub-v1.0`）。
測試環境：雲端 Linux 容器，Python 3.13.18，全程離線（本機假模型、回環假 HTTP 供應商），沒有使用真實金鑰、沒有連外、沒有碰妮莫或正式資料。

本報告只新增文件，沒有修改任何程式碼。為了讓 `verify_package.py --strict` 繼續通過，`manifest.json` 只多加了本檔的一行 SHA-256。

標示方式：
- **實測**：在雲端實際執行並量到數字。
- **讀程式推斷**：從程式碼看出來，還沒用真實供應商驗證。

---

## 1. 總結

- V1.0 能正常運作：封包完整、離線冒煙自測全部通過，模型呼叫沒有重複。
- 「照現在的跑法會浪費約 50% 算力」這個說法，這次**沒有找到直接證據**。每句話只呼叫模型 1 次，沒有任何地方把同一個請求送兩次。
- 找到 4 個會多花錢或耗電的地方（見第 4 節），以及 1 個寫錯的測試、1 份缺少的文件。
- 對照後來加入的模組掛載標準 V1.1：V1.0 自己的 4 個掛載模組不符合，標準的驗收條件也和那個寫錯的測試衝突（見第 6 節）。

## 2. 執行過的檢查

| 檢查 | 結果 | 類型 |
|---|---|---|
| `python -B verify_package.py --strict` | `SHA-256 OK: 213` | 實測 |
| `python -B -X utf8 selftest138.py` | `ok: true`，29 個步驟全過 | 實測 |
| `python -B -X utf8 -m unittest discover -p 'test_*.py'` | 790 個測試，5 個失敗、2 個略過，約 220 秒 | 實測 |
| 獨立啟動 `fishhub138.py init` / `start`，用自製假 OpenAI 相容伺服器記錄每一次模型請求 | 見第 4 節 | 實測 |
| 閒置時量 CPU、執行緒與系統呼叫（`/proc`、`strace`） | 見第 4.4 節 | 實測 |

## 3. 5 個失敗的單元測試

| 測試 | 原因 | 判斷 |
|---|---|---|
| `test_agent_loop77 … test_works_without_and_with_sitecustomize` | 雲端容器的系統 Python 內建 `sitecustomize`，連 `python -I` 都會載入，測試斷言「沒有 sitecustomize」所以失敗 | 環境差異，不是 FishHub 的問題 |
| `test_host_auth72 … test_clean_subprocess_without_sitecustomize` | 同上 | 環境差異 |
| `test_migrate73 … test_clean_subprocess_delete_and_open_wal_migration` | 同上 | 環境差異 |
| `test_browser_tools79 … test_literal_addresses_do_not_use_resolver` | Python 3.13 把 IPv4 對應的 IPv6 位址改印成 `::ffff:8.8.8.8`，測試寫死的是 3.12 的 `::ffff:808:808` | 只是顯示格式不同；README 要求 Python 3.12。之後升級到 3.13 這個測試會失敗 |
| `test_step146 … test_default_off_config_validation_cli_and_tools`（第 531 行） | **測試本身寫錯**，見下方 | 要修測試 |

### 3.1 寫錯的測試：`test_step146.py` 第 531 行

```python
self.assertNotIn(str(cli_root), checked_cli.stdout)
```

測試想確認 `fishhub138.py check` 的輸出不含路徑，但 `check` 的輸出本來就一定有 `"dataDir"`（`fishhub_standalone138.py` 多處 `"dataDir": str(directory)`），而 `dataDir` 就在 `cli_root` 底下。

- 在 **Windows** 上會通過，只是因為 JSON 會把反斜線跳脫成 `\\`，字串比對剛好對不上。
- 在 **Linux / Android**（方案 C 的手機）上路徑沒有反斜線，就會失敗。

建議：改成檢查記憶來源等真正不該出現的路徑，或先把輸出用 `json.loads` 解析、排除 `dataDir` 欄位後再比對。

## 4. 會多花錢或耗電的地方

### 4.1 長對話時提示快取失效（實測）

- `conversation_turn128.MAX_HISTORY = 200`，`identity125.speaker_history` 取 `messages[-max_items:]`。
- 實測同一串連續對話 112 句：每次請求帶的訊息數從 2、4、6… 一路長到第 100 句的 200 則加系統提示，之後固定在 201。
- 從第 101 句起，每句都會丟掉最舊的兩則訊息。送出的內容開頭每次都不一樣，供應商的前綴快取（例如 DeepSeek 的 prompt cache）只剩系統提示能命中，其餘全部算未命中。
- 影響：長串越聊越貴。另外歷史只用「則數」限制，沒有字數上限，單則最多 32,000 字。

建議方向：歷史改成「整批截斷」（例如到 200 則時一次砍到 100 則，之後維持一段時間不動），或加上摘要，讓前綴能穩定一陣子。

### 4.2 串流時可能拿不到用量（讀程式推斷）

- `provider_host145._call_chat_stream145` 送出的請求內容只有 `model`、`messages`、`stream`，沒有 `stream_options: {"include_usage": true}`。
- OpenAI 的串流在沒有這個參數時不會回傳用量；DeepSeek 是否一樣，需要用真實金鑰確認。
- 如果拿不到，用量帳本會記成「未回報」，快取命中與省錢統計都看不到。

### 4.3 重試會整包重送（讀程式）

- `ProviderRouter145.complete_messages`：遇到逾時、斷線、429、5xx、串流不完整，每個候選模型最多送 `1 + maxRetries` 次（預設 3 次），每次都重送完整輸入。
- 串流讀到一半斷掉時，供應商可能已經計費，重試又再算一次輸入。
- 關掉串流（`--no-stream`）時，預設 `timeoutSeconds = 15` 要等完整回覆；長回覆或推理型模型很容易超過，就會一直逾時重試，最後仍失敗。

### 4.4 閒置時一直空轉（實測）

離線啟動、沒有任何請求時量到：

- 7 個執行緒；30 秒內用掉約 1.1 CPU 秒，約一顆核心的 3.7%。
- 10 秒內約 24,600 次系統呼叫、約 1,000 次開檔。主要是 `dispatch.db`、`rooms.db`、`triggers.db` 每秒各被打開十幾次。
- 原因：多個背景迴圈每 0.05 秒輪詢一次（`schedules141`、`room_reply143`、`daemon_host75`、`eventapi93` 等），而且每次輪詢都新開一個 SQLite 連線再關掉。閒置時只有讀，沒有寫。
- 另外 `agent_loop77` 在模型呼叫進行中每 0.01 秒醒來檢查一次取消。

電腦上影響不大，搬到手機（方案 C）會耗電。建議方向：輪詢間隔拉長或改成事件通知，背景迴圈共用長連線。

## 5. 其他發現

- README（第 21、440 行）寫「差異與衝突解法見 `REPORT_V1.0_zh_TW.md`」，但 repo 裡沒有這個檔案。
- 監督程序被強制結束時，子程序不會跟著結束，可能繼續佔著 `fishhub.lock`（README_149 §3.3 已列為已知限制）。

## 6. 對照模組掛載標準 MOUNT_CONTRACT_V1.1（2026-12-19 補充）

`MOUNT_CONTRACT_V1.1.md` 在本報告開 PR 之後才加進 main（commit `47a7aaf`）。它只規定新工具模組怎麼寫，沒有規定報告怎麼放，所以本報告的位置不用改。以下是用它回頭對照 V1.0 的結果，全部是讀程式碼加實跑，沒有改任何程式。

### 6.1 標準本身（實測）

- 把第 8 節的 `wiki_mount.py` 與 `test_wiki_mount.py` 原樣抄到 V1.0（`d74aeb2`）上跑：6 個測試全過。
- 文件對 V1.0 API 的描述和程式碼一致：`AgentToolCatalog77.register` 對同名非內建工具會直接覆寫；`_builtin_use_tool` 遇到 `requires_approval=True` 會丟 `PermissionError`；`providers29.redact_secrets` 回傳字串。

### 6.2 V1.0 自己的 4 個掛載模組不符合標準（讀程式）

對照對象：`MemoryMount142`（記憶查詢）、`AttachmentMount144`（附件）、`MemoryWriteMount146`（記憶寫入）、`CalendarHostMount147`（行事曆）。

| 標準要求（§ 為標準的節號） | 142 記憶查詢 | 144 附件 | 146 記憶寫入 | 147 行事曆 |
|---|---|---|---|---|
| `workspace` 是唯讀屬性（§2） | 一般屬性，可被改 | 一般屬性 | 一般屬性 | 一般屬性 |
| 登記前檢查同名、重複呼叫冪等（§1、§2） | 沒檢查，直接 `register` | 沒檢查 | 沒檢查 | 沒檢查 |
| `parameters` 是完整 JSON Schema（§3） | 說明文字 | 說明文字 | 說明文字 | 說明文字或空 dict |
| 寫入類工具 `requires_approval=True`（§3） | 只讀，符合 | `file_receive` 會寫入附件庫但設 `False`；`file_send` 有設 `True` | `memory_update`、`memory_log`、`propose_team_memory` 都會寫入，全部設 `False` | 只讀，符合 |
| 有 `close()`，關閉後回 `code:"closed"`（§2、§5） | 沒有 `close()` | 有，會關附件庫（關閉後的回傳碼未驗） | 沒有 `close()` | 有，但什麼都不做 |
| 工具名以模組前綴開頭（§3） | `memory_search` 符合；別名 `session_search` 不符合 | 模組叫 attachment，工具叫 `file_*` | 符合 | 符合 |

影響：
- 同名不檢查：之後新模組如果剛好取了 `memory_search`、`calendar_events` 這類名字，誰後登記誰就悄悄蓋掉前一個，不會報錯。新模組照標準會自己先檢查，但 V1.0 這 4 個模組沒有這層保護。
- 寫入不審批：146 的設計是「自己的私人記憶直接寫、共享記憶走主人審核卡」，所以是刻意的；但照 V1.1 標準的字面，寫入類一律要經審批閘門。要嘛改模組，要嘛在標準裡把 146 列為例外並寫明理由。
- 參數只是說明文字：V1.0 執行時本來就不驗參數、系統提示也不列 parameters，所以目前不影響功能；之後若宿主開始依 JSON Schema 驗參或產生工具清單，這 4 個模組會先出問題。

### 6.3 標準第 7 節的驗收條件與寫錯的測試衝突（實測）

標準第 7 節要求「完整回歸全綠、通過數不少於 790」。但 3.1 節那個寫錯的 `test_step146` 斷言在 Linux 與 Android 上一定失敗；用 Python 3.13 跑還會多 4 個環境差異的失敗（第 3 節）。外包的人在 Linux 雲端照標準交付，原有測試就過不了，沒辦法達到「全綠」。

建議（擇一）：
1. 先修好 `test_step146.py` 第 531 行那個斷言（只改測試，不動程式），再要求全綠。
2. 或在標準第 7 節註明驗收環境是 Windows 加 Python 3.12，並列出 Linux／3.13 上已知會失敗的 5 個測試，允許只有這 5 個失敗。

## 7. 沒有測到的部分

- 真實模型供應商（DeepSeek、OpenAI 等）：串流格式、用量欄位、429 / Retry-After、計費。需要真實金鑰。
- 真實 Google 行事曆、推播通道（目前只支援本機假端點）。
- Windows 上的實際行為：工作排程器 / WinSW 範本、`CTRL_BREAK_EVENT`、Windows 路徑。
- 手機（方案 C）上的耗電與效能。
