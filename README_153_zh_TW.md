# FishHub #40 第 153 步｜FsMount153 工作區檔案工具（V1.1 Mount Contract）

## 1. 範圍與 Mount 形狀

本步在 v1.0（step149）之上新增 `file_tools153.py`，以 100% Python 標準庫提供
`FsMount153` 與四項以 `fs_` 為前綴的 agent 工具；依 `MOUNT_CONTRACT_V1.1.md`
第 1–5 節實作，**不修改 `host_assembly135.py`、`fishhub_standalone138.py`**。

```python
from file_tools153 import FsMount153

mount = FsMount153(workspace="ws-id", root="C:/isolated/workspace",
                   bot_ids=["bot-a"])
# host_assembly135 由未晞統一整合 mounts=[...]：
#   validate workspace -> register_tools(catalog) -> 關閉時 close()
mount.register_tools(catalog)
...
mount.close()
```

- `workspace`：唯讀屬性（無 setter），表示所屬工作區 ID。
- `registered`：布林值，`register_tools()` 成功後為 True；重複呼叫不會重複登記。
- `register_tools(catalog)`：只透過 `catalog.register(...)` 登記；若目標名稱已被
  其他工具佔用，先檢查全部名稱後直接拋 `ValueError` 拒絕，且不會部分登記。
- `close()`：可重複呼叫，清除 undo 歷史並標記已關閉；關閉後所有工具回傳
  `{"ok": false, "code": "closed", ...}`，不再讀寫。
- 建構子只接收明確參數 `workspace`、`root`、`bot_ids`（可選）、`rg_path`（可選），
  不讀全域設定，也不讀環境變數金鑰。

## 2. 工具規格

| 工具名 | 審批 | 用途 |
| :--- | :--- | :--- |
| `fs_view_file` | 免審批（唯讀） | 顯示行號，可指定 `start_line`／`end_line` 與 `max_chars` 上限截斷 |
| `fs_str_replace_editor` | **需人類審批** | `create`、`str_replace`、`insert`、`undo_edit` |
| `fs_apply_patch` | **需人類審批** | 多檔 `*** Begin Patch`（Add／Update／Delete File），依上下文比對 |
| `fs_search_files` | 免審批（唯讀） | 有 `rg` 時解析 `rg --json` NDJSON；沒有時走 `os.walk` + `re` 備案 |

所有工具的 `parameters` 都是完整 JSON Schema：`type: "object"`、明確的
`properties`、`required`，且 `additionalProperties: false`。分級與參數／路徑／
上下文預檢寫在各工具的 `precheck`；寫入類 `requires_approval=True`，由
`agent_loop77.AgentTurnRunner77` 系統層審批閘門在 handler 執行前暫停，駁回時
handler 永遠不會被呼叫。

### 2.1 參數

`fs_view_file({"path": "a.txt", "start_line": 1, "end_line": 20, "max_chars": 20000})`

- `path` 必填；`start_line >= 1`；`end_line >= 0`；`max_chars` 1..200000
  （預設 20000）。輸出含行號，`truncated` 表示被字元上限或後續行截斷，
  `next_start_line` 供續讀。二進位（NUL 或非 UTF-8）回 `code: "binary_file"`。

`fs_str_replace_editor`

- `{"action": "create", "path": "...", "file_text": "..."}`（檔案存在時拒絕）
- `{"action": "str_replace", "path": "...", "old_str": "...", "new_str": "..."}`
  `old_str` 必須在正規化換行後**剛好命中 1 次**；0 次回 `str_replace_no_match`，
  多次回 `str_replace_multiple_matches`，兩者都不寫檔也不推入 undo 堆疊。
- `{"action": "insert", "path": "...", "insert_line": 0, "new_str": "..."}`
- `{"action": "undo_edit", "path": "..."}` 還原上一次內容；create 的 undo 會
  移除剛建立的檔案。歷史堆疊在記憶體內、依掛載物件保存。

`fs_apply_patch({"patch": "*** Begin Patch\n...\n*** End Patch"})`

- 支援 `*** Add File:`（每行 `+`）、`*** Update File:`（`@@` 可含錨點）、
  `*** Delete File:`、`*** End of File`。Update 以整段舊行精確比對，不依賴行號；
  命中 0 次或多次皆拒絕。先驗證全部檔案與 hunk，全部成功才寫入；任一失敗整批不寫。

`fs_search_files({"pattern": "regex", "path": ".", "glob": "*.py",
                  "case_sensitive": true, "max_results": 100,
                  "max_line_chars": 240})`

- 有 `rg` 時執行 `rg --json --no-config --color never --line-number --no-heading
  --regexp PATTERN -- PATH` 並解析 `type=="match"`；回傳碼 1（無命中）視為成功。
- 找不到 `rg` 時以 `os.walk(followlinks=False)` + `re` 掃描 UTF-8 文字檔，跳過
  二進位、`.git`、`__pycache__` 與 symlink/reparse 目錄，回傳 `engine: "fallback"`。
- `max_results` 1..500、`max_line_chars` 20..4000；超限時 `truncated=true`。

## 3. 回傳、遮蔽與上限

- 成功回 `{"ok": true, ...}`；失敗回 `{"ok": false, "code": "<snake_case>",
  "error": "<簡短說明>"}`；任何預期內外例外都不會逃出 handler，未預期例外一律轉為
  `{"ok": false, "code": "internal_error", "error": "internal_error"}`，不帶堆疊或路徑。
- 錯誤訊息只使用相對路徑或固定字串，絕不帶工作區根目錄或外部絕對路徑。
- 所有回傳字串（含 `content`、`path`、搜尋 `matches[].text`、錯誤訊息）都先經過
  `providers29.redact_secrets`，且單一字串上限 200,000 字元、錯誤訊息上限 500 字元；
  `fs_view_file` 另有 `max_chars` 上限，`fs_search_files` 有每行與筆數上限。

## 4. 路徑與編碼安全

- 所有路徑先拒絕空字串、NUL、`:`（磁碟機、ADS、UNC）、開頭 `/` 或 `\`、任何 `..`
  片段，再逐段檢查 symlink／Windows reparse point（含 junction），最後
  `Path.resolve()` 並確認仍在工作區根目錄內。
- 修改既有檔案先以 bytes 讀入、UTF-8 解碼；保留 BOM、UTF-8 位元組與原換行風格
  （CRLF 檔案修改後仍全為 CRLF）。寫入用二進位模式避免 Windows 換行轉譯。
- 編輯與 create 拒絕二進位內容；單檔上限 2,000,000 bytes。

## 5. 專測與驗證

新專測 `test_step153.py`（25 項）涵蓋：view 行號／區間／字元上限、大檔截斷、
二進位、str_replace 0 次與多次拒絕且不改檔、undo、create/insert、UTF-8+CRLF
保留、apply_patch 多檔成功與上下文不符整批不寫、歧義拒絕、`..`／絕對路徑／ADS／
symlink（Windows 以 junction reparse 實測）、search 無 rg 備案、rg JSON 解析、
審批駁回不改檔且 handler 未執行、審批核准才寫入、上下文隔離、純標準庫檢查，
以及 V1.1 共同條件：登記冪等、名稱衝突被拒且不部分登記、金鑰遮蔽、close 後
四工具皆回 `ok:false`、預期外例外轉 `internal_error` 且不洩漏路徑。

```powershell
python -B -m unittest -v test_step153
python -B -m unittest discover -p "test_*.py"
python -B verify_package.py --strict
python -B selftest138.py
python -B -X utf8 selftest138.py
$env:PYTHONUTF8="1"; python -B selftest138.py
```

## 6. 參考來源授權查證（2026-12-19 實際開啟 LICENSE）

| 來源 | 授權結論 | LICENSE 連結 |
| :--- | :--- | :--- |
| anthropics/anthropic-quickstarts | MIT License（Copyright (c) 2023 Anthropic） | https://raw.githubusercontent.com/anthropics/anthropic-quickstarts/main/LICENSE |
| Aider-AI/aider | Apache License 2.0 | https://raw.githubusercontent.com/Aider-AI/aider/main/LICENSE.txt |
| openai/codex | Apache License 2.0（Copyright 2025 OpenAI） | https://raw.githubusercontent.com/openai/codex/main/LICENSE |

本步僅參考上述專案的介面與行為概念，所有程式均以 Python 標準庫原創撰寫，未逐字
複製原始碼；未碰觸 GPL 專案（如 R3n3r0/agent-bridge）。

## 7. 已知限制

- 本機未安裝 `rg`，實際搜尋走 `fallback`；`rg` 路徑以假 `subprocess.run` 回傳
  NDJSON 驗證指令組裝與解析，未在此機執行真正的 ripgrep 二進位。
- Windows 測試帳號無建立 symlink 權限，專測優先嘗試 `os.symlink`，失敗時改用標準庫
  `_winapi.CreateJunction` 建立實際 reparse point 驗證阻擋；junction 為目錄連結。
- undo 歷史僅存於單一 `FsMount153` 實例記憶體，重啟後不保留。
- `fs_apply_patch` 不支援 `*** Move to:`；不提供二進位編輯。
- 既有 `test_step147` 含 1.1 秒時序斷言，在機器高負載時可能抖動；最終回歸需在
  無其他重負載時執行。
