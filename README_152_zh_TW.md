# FishHub #40 第 152 步｜ShellMount152 與 proc_tree152（MOUNT_CONTRACT V1.1）

本文件對應以 **v1.0** 為基線的 step152 封包，符合 `MOUNT_CONTRACT_V1.1.md`
第 1–5 節。本步交付：

- `cmd_exec152.py`：`ShellMount152` 工具掛載（工具名 `shell_run`）、三層分級、
  JSON Schema、環境白名單、輸出上限／`providers29.redact_secrets` 遮蔽、
  `close()` 資源回收。
- `proc_tree152.py`：可單獨 import 的行程樹回收模組（151 MCP 用戶端可直接用），
  不依賴 shell 其他部分。
- `test_step152.py`：49 項離線專測（含 V1.1 共同驗收項目）。
- `agent_loop77.py`：僅新增最小支援——`precheck` 可回傳決策 dict：
  `{"ok": false, "code": ..., "error": ...}` 直接作為工具失敗結果，
  `{"ok": true, "requires_approval": true/false}` 覆寫這一次的審批需求；
  handler 若回傳 `{"ok": false, "code": ..., "error": ...}` 也會保留為失敗結果。
  原本 precheck 拋例外／回傳 None 的舊模組行為不變。
- **未修改** `host_assembly135.py`、`fishhub_standalone138.py`；
  接線由未晞統一以通用 `mounts=[...]` 整合。

## 1. 形狀（MOUNT_CONTRACT §1）

```python
from cmd_exec152 import ShellMount152

mount = ShellMount152(
    workspace="home",          # 所屬工作區 ID（唯讀屬性）
    root_dir=r"C:\path\to\workspace",  # 實際工作目錄，呼叫前必須存在
    max_output_chars=4000,     # 16–200000，預設 4000
    default_timeout=10.0,      # 0.05–60 秒
    max_timeout=60.0,
)
```

- `workspace`：唯讀 `@property`，回傳工作區 ID 字串。
- `registered`：唯讀 `@property` 布林值；`register_tools()` 成功後為 `True`，
  重複呼叫直接回 `self`，不重複登記。
- `register_tools(catalog)`：只使用
  `catalog.register(name, description=, parameters=, handler=, requires_approval=, precheck=)`。
  若 catalog 已有同名 `shell_run`，拋出 `ValueError("tool name conflict: shell_run")`
  且不覆寫既有工具、`registered` 維持 `False`。
- `close()`：可重複呼叫；設定 closed 並終止目前追蹤中的子行程樹。之後呼叫工具或
  `precheck` 一律回 `{"ok": false, "code": "mount_closed", "error": "mount_closed"}`。
- 建構子只接收明確參數；不讀全域設定，也不讀環境變數裡的金鑰；子行程只帶
  白名單環境變數。

## 2. 工具規格（MOUNT_CONTRACT §2）

工具名稱：`shell_run`（`shell_` 前綴，符合 `_TOOL_NAME_RE`）。

`parameters` 為完整 JSON Schema：

```json
{
  "type": "object",
  "properties": {
    "command": {"type": "string", "minLength": 1, "maxLength": 8000,
                "description": "Shell command to execute once in the workspace."},
    "cwd": {"type": "string", "minLength": 1, "maxLength": 512,
            "description": "Optional workspace-relative directory (default '.')."},
    "timeout": {"type": "number", "minimum": 0.05, "maximum": 60.0,
                "description": "Optional timeout in seconds."}
  },
  "required": ["command"],
  "additionalProperties": false
}
```

- `requires_approval=True`（執行類工具，固定為 True）。
- 三層分級與驗證全部在 `precheck(args)`：
  - Tier 0 `auto_allow`（唯讀）：回
    `{"ok": true, "requires_approval": false, "tier": 0, ...}`，由
    `agent_loop77` 的 precheck 決策支援跳過審批直接執行。
  - Tier 1 `ask_approval`（寫入／網路／未知／`python -c`）：
    `{"ok": true, "requires_approval": true, "tier": 1, ...}`，進入既有
    `fish_approvals77` 審批閘門；拒絕就不執行。
  - Tier 2 `hard_deny`：`{"ok": false, "code": "hard_denied", "error": "...", "tier": 2}`，
    在審批與 spawn 之前擋下，不建審批、不執行。
  - 參數不合法／cwd 越界：`{"ok": false, "code": "invalid_args" 或
    "cwd_outside_workspace", "error": ...}`。
- `precheck` 與 `handler` 都不外拋例外；所有例外轉成契約錯誤格式。
- 未來的整合（由未晞統一處理）概念如下：

```python
# host_assembly135 整合端（本步未修改）
mount = ShellMount152(workspace=ws, root_dir=workspace_dir)
mounts = [mount]
# 逐一到 workspace 檢查一致後 mount.register_tools(catalog)
# 宿主關閉時呼叫 mount.close()
```

## 3. 回傳格式（MOUNT_CONTRACT §3）

- 成功：`{"ok": true, "exitCode": ..., "stdout": ..., "stderr": ...,
  "output": ..., "truncated": ..., "timedOut": false, "redacted": ...,
  "tier": ..., "tierName": ..., "reason": ..., "cwd": "...", "durationMs": ...,
  "maxOutputChars": ...}`
- 逾時：`{"ok": false, "code": "timed_out", "error": "command timed out",
  "timedOut": true, ...}`（仍含 stdout／stderr 等資料欄位以便查證）。
- 非零結束碼：`{"ok": false, "code": "nonzero_exit",
  "error": "command exited with code N", ...}`。
- 政策／參數錯誤：`{"ok": false, "code": "...", "error": "..."}`。
- 內部錯誤固定 `{"ok": false, "code": "internal_error", "error": "internal_error"}`，
  不帶堆疊、例外訊息或檔案路徑。
- 所有字串輸出（stdout／stderr／output／各錯誤訊息與 cwd）都先經
  `providers29.redact_secrets`，再套字元上限（預設 4000；錯誤字串 300）。
- 環境白名單只保留 PATH、PATHEXT、SYSTEMROOT、COMSPEC、TEMP、HOME 等
  非敏感變數並強制 `PYTHONUTF8=1`、`PYTHONIOENCODING=utf-8`；金鑰類變數不進子行程。
- cwd 以 `resolve(strict=True)` 後 `is_relative_to(root_dir)` 檢查；`..`、工作區外
  絕對路徑與 symlink 逃逸都拒絕；shell 的 `cd`／`chdir`／`pushd`／
  `Set-Location` 直接 Tier 2 硬封鎖以保證切不出工作區。

## 4. 接線（MOUNT_CONTRACT §4）

- 本步**沒有修改** `host_assembly135.py`、`fishhub_standalone138.py`。
- 交付 `ShellMount152`（`workspace`、`registered`、`register_tools(catalog)`、
  `close()`），由未晞在整合時以通用 `mounts=[...]` 統一檢查 workspace 一致性、
  逐一 `register_tools`、宿主關閉時 `close()`。
- `proc_tree152.py` 可單獨 import，供第 151 步 MCP 用戶端直接使用：

```python
from proc_tree152 import (
    ProcessTreeGuard, create_tree_guard, spawn_process_tree, is_process_alive,
)
proc, guard = spawn_process_tree(argv, stdin=..., stdout=..., stderr=...)
try:
    ...
finally:
    guard.kill(proc)
    guard.close()
```

Windows：`ctypes` Job Object，`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE (0x2000)`，
不設 `SILENT_BREAKAWAY_OK (0x1000)`；所有 Win32 API 明確宣告 `argtypes`／
`restype`。非 Windows：`start_new_session=True` + `os.killpg(SIGKILL)`。
`proc_tree152.py` 只依賴標準庫，不 import `cmd_exec152`／`agent_loop77`。

## 5. 驗收與專測（MOUNT_CONTRACT §5）

`test_step152.py` 49 項涵蓋：

- 登記冪等（重複 `register_tools` 不重複登記）與只使用標準 contract 參數。
- 名稱衝突被拒（既有 `shell_run` 不被覆寫）。
- 審批被拒時不執行（經 `AgentTurnRunner77` 暫停、拒絕、resume 後未產生檔案）。
- 金鑰遮蔽（`providers29.redact_secrets`；stdout／stderr／command echo）。
- `close()` 後呼叫與 precheck 回 `ok:false, code:"mount_closed"`，並終止進行中子行程。
- Tier 0／Tier 1／Tier 2 各至少 3 案例；硬封鎖以 mock 確認完全不 spawn。
- 逾時／正常結束皆回收孫行程（以 PID 驗證 parent／grandchild 已不在）。
- cwd 邊界（`..`、巢狀 `..`、外部絕對路徑、shell `cd`）、環境白名單、
  輸出字元上限、非零結束碼、無狀態、內部錯誤不洩漏路徑／堆疊。
- 僅用 Python 標準庫與本機套件，沒有連外、沒有執行真實刪除／格式化／登錄檔指令。

已知未驗證：本機為 Windows，Windows Job Object 路徑已實測；POSIX 的
process group + killpg 分支依規格實作，但本輪未在 POSIX 主機實跑。
