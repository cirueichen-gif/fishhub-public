# FishHub V1.2 第 158 步：四個 V1.1 模組接進宿主

基準：tag `v1.1`（commit `3791a05`），分支 `step158`。本輪只在隔離副本以本機假資料、離線假模型與回環宿主驗證，沒有 push、沒有連外、沒有碰妮莫或正式資料。

## 1. 本步變更

- `agent_loop77.py`：`AgentTurnRunner77(..., context_condenser=None)` 最小掛鉤。模型呼叫前對 `list(messages)` 執行 `prepare_view`；僅當回傳是 dict、`ok is True`、`messages` 為非空 list 時使用該 view，其餘（`ok:false`、形狀錯誤、例外）退回原始 `list(messages)`。不改寫 `messages`、不改 `save_turn`。未給 condenser 時與 v1.1 相同。
- `host_assembly135.py`：
  - `assemble_thread_host135(..., mounts=None, context_condenser=None)`。
  - `mounts` 先逐一確認 `mount.workspace == workspace`，再依序呼叫 `register_tools(catalog)`；宿主 `stop()`／`close()` 以相反順序呼叫各掛載的 `close()`，最後關閉 condenser（皆可重複呼叫）。
  - `context_condenser` 傳給 runner；啟用時對話 worker 的原始歷史視窗由 200 提高到 1000，實際送模型的內容由 condenser 摘要控制，避免每輪滑動截斷破壞前綴。未啟用時維持 200 與 v1.1 行為。
- `fishhub_standalone138.py`／`fishhub138.py`：四個獨立開關，預設全關，設定寫在隔離 `dataDir/config.json`；工作區、MCP store、condenser DB 路徑都限制在 `dataDir` 底下。
- `host_mounts158.py`：設定驗證與路徑限制、`HostContextCondenser158`（依已綁定的 workspace／bot／thread 或 room 路由到各自的 `ContextCondenser154` stream）。
- `measure_step158.py`：120 句連續對話前綴快取量測。
- `test_step158.py`：16 項離線專測（含子測試），涵蓋預設關閉、四個開關各自啟用、工具登記與呼叫、關閉呼叫、condenser 失敗退回原對話及快取比例。

## 2. 宿主通用掛載介面

```python
from host_assembly135 import assemble_thread_host135

host = assemble_thread_host135(..., mounts=[m1, m2, m3],
                               context_condenser=condenser)
host.close()   # 依序 m3.close()、m2.close()、m1.close()、condenser.close()
```

`mount.workspace` 不一致會在登記任何工具前拋出 `ValueError("mount workspace mismatch")`。既有具名參數（memory／attachment／calendar 等）維持相容。

## 3. 獨立宿主設定（預設全關）

設定頂層鍵：`mcp`、`shell`、`fs`、`contextCondenser`。每項可為 `false`、`true` 或含 `enabled` 的 dict；未啟用時不寫入正規化設定。

| 開關 | 正規化預設值 | 接上的模組 | 工具 |
|---|---|---|---|
| `mcp` | `store=state/mcp_hub76.db`、`timeoutSeconds=10`、`maxResultChars=16000`、`maxStringChars=4000` | `McpMount151` | `mcp_list_tools`、`mcp_call`（後者需審批） |
| `shell` | `workspaceDir=workspace`、`maxOutputChars=4000`、`defaultTimeout=10`、`maxTimeout=60` | `ShellMount152` | `shell_run`（維持原三層預檢） |
| `fs` | `workspaceDir=workspace` | `FsMount153` | `fs_view_file`、`fs_str_replace_editor`、`fs_apply_patch`、`fs_search_files` |
| `contextCondenser` | `dbPath=state/context_condenser.db`、`maxSize=12000`、`keepFirst=2`、`keepRecent=2`、`maxSummaryChars=12000`、`maxMessageChars=32000`、`maxTranscriptChars=28000` | `ContextCondenser154`（每對話 stream） | 非工具，無新增工具名 |

`python fishhub138.py init ... --mcp --shell --fs --context-condenser` 可開啟對應預設設定。設定採嚴格欄位驗證、拒絕祕密樣式值；MCP 伺服器 env 仍只使用 `env:NAME` 參照，於真正啟動子行程才解析。

工作區目錄、MCP store 與 condenser DB 路徑必須是 `dataDir` 內相對路徑；拒絕絕對路徑、磁碟機／UNC、`..`、symlink／reparse point。MCP 伺服器定義存於隔離的 `state/mcp_hub76.db`，以既有 `McpHubStore76` 介面登記（憑證用 `env:NAME`）。

## 4. 120 句前綴快取量測（離線假模型）

指令：`python -B -X utf8 measure_step158.py`

指標：連續兩次請求中，「系統訊息後第一則歷史訊息」與上一次請求完全相同者占 119 次比較的比例（回合 1 無前次可比較）。

| 情境 | 相同次數／比較 | 比例 | 最大 view 訊息數 | 摘要次數 | 被遺忘訊息數 |
|---|---:|---:|---:|---:|---:|
| 改前（v1.1 預設關閉，歷史視窗 200） | 99 / 119 | **83.19%** | 201 | 0 | 0 |
| 改後（condenser 開啟，歷史視窗 1000 + 摘要） | 119 / 119 | **100.00%** | 103 | 2 | 200 |

改後出現摘要的回合有 69 回合；原始事件數 240 則不變，摘要壓縮後最大 view 由 201 降為 103 則。

## 5. 專測與驗證

```powershell
python -B -X utf8 -m unittest -v test_step158
python -B -m unittest discover -p "test*.py"
python -B verify_package.py --strict
python -B selftest138.py
python -B -X utf8 selftest138.py
$env:PYTHONUTF8="1"; python -B selftest138.py
```

## 6. 已知限制

- 量測以固定時鐘與離線假模型進行，未驗證真實供應商 prompt cache；真實環境系統提示含秒級時間，跨秒續談可能使 condenser 前綴比對不符而安全退回原對話。
- MCP 開關只裝載既有 MCP store 中已啟用的本機 stdio 伺服器；本步不新增 MCP 管理介面，也不改 `mcp_client151`。
- `contextCondenser` 的每對話 stream 以宿主綁定的 workspace／bot／thread 或 room 區分；未有上下文的直接 runner 呼叫共用 default stream。
- 實測為 Windows + Python 3.12。所有測試離線，未呼叫真實模型或外部服務。
