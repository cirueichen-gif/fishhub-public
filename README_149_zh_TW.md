# FishHub #40 第 149 步｜前景監督（supervisor）使用說明

本文件對應以 **step145** 為基線的 step149 封包。第 149 步新增獨立模組
`supervisor149.py`，並只在共用入口 `fishhub138.py` 加上 `supervise` 子命令的最小接線；
其餘共用檔案（含 `fishhub_standalone138.py`、`selftest138.py`、`README_138_zh_TW.md`）
皆未修改，方便與 146–148 合併。

## 1. 範圍與保證

- 讓獨立宿主（`fishhub138.py start`）能在**前景被監督長駐**：
  - 子程序非正常結束時自動重啟，具**指數退避**、**連續崩潰上限**與停止原因紀錄。
  - 以既有回環 `GET /health`（`{"ok":true,"running":true}`）做啟動就緒與執行期健康檢查；
    連續失敗達門檻會要求子程序正常停止，逾時才強制終止並計入一次失敗重啟。
  - 正常停止：收到 `Ctrl+C`／`SIGTERM`／`SIGBREAK`（Windows 含 `CTRL_BREAK_EVENT`）
    或既有 `fishhub138.py stop` 時，透過既有 `stop.request` 請子程序正常收尾，監督程序再退出。
  - 單一實例鎖：監督程序以既有 `startup89.WorkspaceLock` 取得 `<data-dir>/supervisor.lock`；
    子程序維持原本的 `<data-dir>/fishhub.lock`（同一 `WorkspaceLock` 機制）。
    因此同一資料目錄不能同時跑兩個監督程序，也不能同時跑一般 `start` 與監督程序。
  - 日誌輪替：監督事件寫入 `<data-dir>/logs/supervisor.log`，單檔上限預設 524,288 bytes、
    保留 3 份備份（`.1`…`.3`）。日誌只含固定事件名稱、固定原因代碼與數字欄位，
    **不擷取子程序 stdout/stderr、HTTP 內文、聊天內容、環境變數、通關密語或任何憑證**。
  - 重啟後狀態與待辦不重複：沿用既有持久佇列／審批語意。待批（`paused`）工作在子程序崩潰重啟後
    仍可核准且只完成一次；已完成的結果、通知、用量、訊息不重播；`deliveryId` 去重仍有效。
    （既有語意：崩潰當下標記為 `running` 的執行中工作會標成 `interrupted`，不會自動重跑，
    避免重複副作用；`pending` 會恢復一次、`paused` 待批保留。）
- **只產生設定範本與說明文件**：本步**沒有**實際安裝、註冊、啟動或修改 Windows 工作排程器、
  Windows 服務、登錄檔或任何系統設定。範本檔如下，皆需屋主日後自行檢視後手動使用：
  - `windows_task_scheduler_step149.xml.template`
  - `winsw_service_step149.xml.template`
  - `WINDOWS_SERVICE_STEP149_zh_TW.md`
- 僅監聽／檢查 `127.0.0.1`；監督程序本身不開任何監聽埠，只呼叫子程序回環 `/health`。
- 沒有連外、沒有花錢、沒有使用 GPU、沒有碰妮莫／正式資料／真憑證／正式排程，也沒有推送、
  合併或動 #41。

## 2. CLI 用法

```powershell
python fishhub138.py supervise --data-dir .\fishhub-data
```

前景執行，stdout 逐行輸出 JSON 事件（`supervisor_started`、`child_started`、
`restart_scheduled`、`supervisor_stopped`／`supervisor_failed`）；錯誤沿用既有格式
（`WORKSPACE_BUSY` exit 3、`INVALID_CONFIG` exit 2、`STARTUP_FAILED` exit 1）。
停止方式（任一種）：

```powershell
python fishhub138.py stop --data-dir .\fishhub-data
# 或在監督程序前景按 Ctrl+C；或對 Windows 程序群組送 CTRL_BREAK_EVENT
```

### 2.1 參數（全部可省略）

| 參數 | 預設 | 允許範圍 | 說明 |
|---|---:|---|---|
| `--max-restarts` | 5 | 0–20 | **連續**崩潰後最多重啟次數；0 表示首次崩潰即停止。子程序健康存活達 `--stable-seconds` 後連續失敗計數歸零。 |
| `--backoff-seconds` | 1.0 | 0–300 | 首次重啟前等待秒數（第 n 次連續失敗等待 `backoff × 2^(n-1)`）。 |
| `--max-backoff-seconds` | 30.0 | 0–3600 且 ≥ backoff | 退避上限。 |
| `--stable-seconds` | 60 | 0–86400 | 子程序就緒後健康存活達此秒數，下一次崩潰重新計算連續次數。 |
| `--health-interval` | 5.0 | 0.05–3600 | 執行期健康檢查間隔秒數。 |
| `--health-timeout` | 2.0 | 0.05–120 | 單次 `/health` 連線／讀取逾時秒數。 |
| `--health-failures` | 3 | 1–20 | 連續健康檢查失敗幾次後要求子程序停止並計入重啟。 |
| `--startup-timeout` | 20.0 | 0.5–300 | 子程序啟動就緒（`run.json` 狀態 running 且 `/health` 正常）等待上限；逾時視為失敗並停止子程序。 |
| `--stop-timeout` | 15.0 | 0.5–120 | 正常停止等待秒數；逾時才 `terminate`，再逾時才 `kill`。 |
| `--log-max-bytes` | 524288 | 256–104857600 | 監督日誌單檔位元組上限，超過即輪替。 |
| `--log-backups` | 3 | 1–20 | 保留備份檔數（總量上限約 `(log-backups + 1) × log-max-bytes`）。 |

`--max-restarts` 是「連續」崩潰的重啟次數上限：連續崩潰 `max-restarts + 1` 次即停止，
狀態原因記為 `max_restarts_exceeded`，`lastFailureReason` 記最後一次失敗原因。
例：`--max-restarts 2` 允許第 1、2 次崩潰各重啟一次，第 3 次連續崩潰即停止（總重啟 2 次）。

## 3. 運作細節

### 3.1 子程序啟動

監督程序以目前 Python 直譯器啟動：

```text
python -X utf8 -B <套件目錄>\fishhub138.py start --data-dir <data-dir> --no-stdin-control
```

子程序 stdout/stderr 導向 `DEVNULL`，監督程序**不讀取也不保存**其輸出，避免任何內文或憑證
流入監督日誌。就緒判定：`run.json` 為 `state:"running"`、`pid` 等於本次子程序 PID、
且 `GET http://127.0.0.1:<port>/health` 回 200 且 `ok:true`／`running:true`。

若設定檔 `server.port` 為 `0`（自動挑 port），第一次啟動由系統挑選，之後重啟會以
`--port <上次 port>` 覆蓋以維持位址穩定；若設定檔有固定 port 則沿用設定。

### 3.2 失敗與重啟判定

- 子程序結束碼為 0 且非健康失敗強制停止：視為正常停止（例如 `stop` CLI 或 `SIGINT`），
  監督程序記錄 `child_exit expected=1` 後以 0 結束，不重啟。
- 子程序非 0 結束（崩潰、被終止）、健康檢查連續失敗、啟動逾時或 spawn 失敗：
  連續失敗 +1；未超過 `--max-restarts` 時記錄 `restart_scheduled`（含 `attempt`、
  `delaySeconds`），等待退避後重啟；超過則記錄 `restart_limit_reached` 與
  `supervisor_failed reason=max_restarts_exceeded`，狀態檔記為 `failed`，監督程序以 1 結束。
- 子程序持有 `fishhub.lock` 時（例如已在執行的一般宿主或另一個監督程序的子程序），
  監督程序在任何 DB／子程序變更前以 `WORKSPACE_BUSY`（exit 3）拒絕啟動，
  不影響原服務；啟動中發現鎖被外部占用亦記為 `workspace_busy` 並失敗退出。
- 健康檢查失敗時先寫入既有格式 `stop.request` 等正常停止；逾時才 `terminate`／`kill`，
  強制停止後仍計入失敗重啟（原因 `health_check_failed`）。

### 3.3 停止與訊號

- 監督程序收到 `SIGINT`／`SIGTERM`／`SIGBREAK`：設定停止旗標，對子程序寫入既有
  `stop.request`（沿用 `runId` 比對），等 `--stop-timeout`，正常結束回 0。
- 既有 `fishhub138.py stop` 會請子程序正常停止；監督程序看到子程序以 0 結束即記錄
  `child_exited_zero` 並自行退出，不再重啟。
- 監督程序被硬殺（例如 Windows `TerminateProcess`，含工作管理員強制結束）時，
  子程序不會被自動關聯終止，可能繼續持有 `fishhub.lock` 執行；可用既有 `stop` 指令收尾，
  或由工作排程器／服務管理器重新啟動監督程序（會先檢查 `fishhub.lock`，若仍被占用則拒絕）。
  此為前景監督模式已知限制，請勿以硬殺當作正常停止方式。

### 3.4 狀態檔 `<data-dir>/supervisor.json`

原子寫入（Windows 檔案共享衝突時短暫重試），不含憑證或私聊內容。主要欄位：

| 欄位 | 說明 |
|---|---|
| `state` | `running`／`stopped`／`failed` |
| `phase` | `starting`／`child_starting`／`child_running`／`child_stopping`／`restart_backoff`／`stopped`／`failed` |
| `pid` | 監督程序 PID |
| `childPid` | 目前子程序 PID（停止或備援期間為 null） |
| `childRuns` | 本次監督累計啟動子程序次數 |
| `totalRestarts` | 本次監督累計重啟次數 |
| `consecutiveFailures` | 目前連續失敗次數（穩定存活後歸零） |
| `lastExitCode`／`lastFailureReason` | 最後子程序結束碼／失敗原因代碼 |
| `port` | 最後成功就緒的 port |
| `reason` | 停止或失敗原因代碼（如 `child_exited_zero`、`signal_SIGINT`、`max_restarts_exceeded`、`workspace_busy`） |
| `startedAt`／`updatedAt`／`stoppedAt` | UTC ISO 時間 |
| `exitCode` | 僅結束狀態：監督程序退出碼 |
| `options` | 本次監督政策的非祕密數值摘要 |

### 3.5 日誌 `<data-dir>/logs/supervisor.log`

- JSON Lines，每行含 `ts`（UTC，毫秒）、`component`（`fishhub-supervisor-149`）、`event`
  及受限欄位（`pid`／`childPid`／`port`／`exitCode`／`attempt`／`delaySeconds`／
  `consecutiveFailures`／`totalRestarts`／`childRuns`／`failures`／`durationMs`／
  固定代碼字串 `reason`／`state`／`runId`）。未知欄位、含空白或非安全字元的值會被拒絕寫入。
- 事件包含：`supervisor_started`、`child_spawned`、`child_ready`、`health_check_failed`、
  `health_recovered`、`health_restart`、`child_exit`、`restart_scheduled`、
  `child_restarting`、`restart_limit_reached`、`stop_requested`、`child_terminate`、
  `child_kill`、`supervisor_stop`、`supervisor_failed` 等。
- 寫入前若目前檔案大小加上新行會超過 `--log-max-bytes`，先將 `supervisor.log` →
  `.1`、`.1` → `.2`…最舊備份由 `os.replace` 覆寫淘汰，再寫入新檔。
  備份只在 `<data-dir>/logs` 內，且都是監督程序自己產生的日誌檔。
- 監督日誌**不是**子程序內部事件／通知／審批紀錄的替代品；子程序既有資料仍在
  `<data-dir>/state/*.db`、`run.json`、`stop.request` 等原本位置。

## 4. Windows 工作排程器／服務範本

完整手動步驟與注意事項見 `WINDOWS_SERVICE_STEP149_zh_TW.md`。重點：

- 兩個範本檔都使用 `__PLACEHOLDER__` 佔位符，**未填入前不可直接使用**；
  本步沒有呼叫 `schtasks`、`sc.exe`、`New-Service`、登錄或任何安裝動作。
- 範本不含任何通關密語、API Key、Token 或帳戶密碼。模型供應商金鑰（`keyRef: env:NAME`）
  原本由執行環境提供；請由屋主依既有憑證管理方式在服務／排程帳戶環境設定，
  切勿寫進範本、命令列或日誌。
- 建議先用前景 `python fishhub138.py supervise --data-dir ...` 手動驗證，
  再由屋主自行決定是否建立工作排程器項目或使用外部服務包裝器（例如 WinSW）。
  WinSW 並非本套件隨附程式，本步不提供也不執行安裝。

## 5. 專測與驗證

- `test_step149.py`（7 tests，全部本機暫存資料／回環假模型）：
  1. 前景監督啟動、回環健康檢查、`supervisor.lock` 重複監督拒絕、`fishhub.lock`
     重複一般啟動拒絕、既有 `stop` 正常停止、日誌大小輪替、日誌與狀態檔不含
     管理 token／供應商 token／通關密語／私聊內文、資料樹不含憑證。
  2. 連續崩潰自動重啟、位址保持、退避 `0.1 → 0.15`（上限截斷）、`max-restarts 2`
     第 3 次連續崩潰停止、狀態與日誌記錄 `max_restarts_exceeded` 與最後退出碼。
  3. 注入假子程序與假健康探針：健康檢查失敗觸發正常停止要求、忽略停止要求時
     `terminate`、重新啟動與達上限停止，原因保留 `health_check_failed`。
  4. 真實子程序＋本機假 HTTP 模型：審批待批時硬殺子程序 → 監督自動重啟 →
     待批仍在、核准後只完成一次；重複 `deliveryId` 只留一則；再次正常停止重啟後
     訊息、審批結果與用量不重播、不重算。
  5. 一般宿主持有 `fishhub.lock` 時監督程序以 `WORKSPACE_BUSY` 拒絕且不影響原宿主。
  6. 訊號（Windows `CTRL_BREAK_EVENT`／POSIX `SIGTERM`）正常停止子程序與監督程序。
  7. 參數／日誌欄位驗證與 CLI 非法值拒絕。
- 執行方式（乾淨解壓目錄）：
  ```powershell
  python -B -X utf8 -m unittest test_step149 -v
  python -B verify_package.py --strict
  python -B selftest138.py
  python -B -X utf8 selftest138.py
  $env:PYTHONUTF8='1'; python -B selftest138.py
  ```
- 實測紀錄與完整回歸結果見封包外附的 `STEP149_TEST_RESULTS.txt`／回報；
  本機驗證範圍僅限 Windows 暫存目錄、離線假模型與回環假 HTTP 供應商。

## 6. 限制

- 只做前景監督；**沒有**實作 Windows 原生服務、工作排程器自動註冊、開機自動啟動、
  管理員權限提升或 systemd unit，也沒有實際安裝任何服務。
- 沒有程序樹 Job Object／cgroup：監督程序被硬殺時子程序可能續存（見 §3.3）；
  若需要強化，日後可另評估以服務包裝器或 Windows Job Object 管理。
- 健康檢查只看子程序回環 `/health` 與 `run.json`，不檢查模型供應商外連、磁碟空間、
  資料庫完整性或業務佇列深度；健康檢查失敗只代表端點無回應或回報不健康。
- 監督日誌只記監督生命週期事件，不取代子程序自身事件／通知／審批審計紀錄；
  子程序 stdout/stderr 被丟棄，若子程序啟動失敗，監督只記退出碼與固定原因，
  詳細原因請用 `fishhub138.py check`／`run.json`／子程序既有紀錄排查。
- 重啟不重播已完成結果；崩潰當下既有 `running` 狀態工作沿用原模組語意標為
  `interrupted`，不自動重跑（避免重複副作用）；`pending` 與 `paused` 待批依既有機制恢復／保留。
- 未在真實 Windows 服務帳戶、真實供應商金鑰或外部中斷網路下驗證；相關行為待屋主實際部署時確認。
