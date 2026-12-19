# FishHub V1.2 第 156 步：閒置退避與 151 接上 proc_tree152

基底：tag `v1.1`（main `3791a05`），分支 `step156`。僅使用 Python 標準庫；未改動
`agent_loop77.py`、`host_assembly135.py`、`fishhub_standalone138.py`、
`provider_host145.py`、`memory142`／`attachment144`／`memory_write146`／`calendar147`，
也沒有改任何舊測試斷言。

## 1. 閒置退避（A）

新增 `idle_backoff156.py`：

- `IdleBackoff156(base_interval)`：閒置時延遲由 `base_interval`（預設輪詢 0.05 秒）
  逐次倍增到最長 1 秒（0.05→0.1→0.2→0.4→0.8→1.0），有工作時 `active=True` 或
  `reset()` 立即回到基準值。
- `new_wake_event()`／`drop_wake_event(event)`／`notify_wake()`：每個背景迴圈擁有
  自己的 `threading.Event`；任何寫入或事件呼叫 `notify_wake()`，所有等待中的迴圈
  立刻醒來，不必等退避計時器。事件在迴圈 `finally` 移除，不累積。

接入的迴圈與喚醒點：

| 檔案 | 迴圈 | 喚醒來源 |
|---|---|---|
| `schedules141.py` | `ScheduleService141._loop` | `TriggerStore` 建立／更新／領取、`stop()` |
| `room_reply143.py` | `RoomReplyWorker143._loop` | `offer_room`／`_cond`、模型回合結束 `notify_wake()` |
| `daemon_host75.py` | `HeadlessDaemon75._run_pump` | `TriggerStore`、`Waits`、`stop()` |
| `eventapi93.py` | SSE 串流等待迴圈 | `EventLog92.append()`、`close()`；延遲同時受 heartbeat 與授權重檢時間上限約束 |
| `work_dispatch139.py` | `WorkDispatch139._loop` | `Dispatch139Store.insert/update`、`stop()`；只在狀態有變化時視為有工作 |
| `eventstream92.py`、`threads65.py`、`thread_reply133.py`、`triggers64.py`、`waits58.py` | 寫入路徑 | 交易提交後呼叫 `notify_wake()` |

`agent_loop77` 的 0.01 秒取消檢查未動。

### 改前改後閒置量測（隔離假資料、30 秒、本機 Windows + Python 3.12）

量測腳本 `measure_idle156.py` 只計數 `sqlite3.connect` 呼叫與 CPU 時間，不連外、
不碰正式資料。

| 指標 | 改前（v1.1） | 改後（step156） |
|---|---:|---:|
| 閒置 30 秒 CPU 秒數（process_time） | 2.9844 | 0.3594 |
| 單核百分比 | 9.95% | 1.20% |
| 30 秒 SQLite 連線總數 | 1566 | 120 |
| `dispatch.db` 連線 | 619 | 60 |
| `rooms.db` 連線 | 474 | 30 |
| `triggers.db` 連線 | 473 | 30 |

（另一輪在相同程式的量測：改前 2.83 秒／1565 次，改後 0.22 秒／120 次，趨勢一致。）

## 2. 151 子行程回收改用 proc_tree152（B）

- `mcp_client151.py`：新增 `ProcTreeReaper152`。`StdioMCPClient` 預設以
  `proc_tree152.spawn_process_tree()` 啟動 MCP 子行程，取得 `ProcessTreeGuard`；
  逾時或 `close()` 時經 `ProcTreeReaper152.reap()` 呼叫 `guard.kill(proc)`，
  整棵行程樹（含孫行程）被終止，再 `guard.close()` 釋放 Job Object／process group。
  保留 `reaper=` 與 `popen_factory=` 注入介面；若透過 `popen_factory` 注入假行程或
  舊 `PopenReaper151` 呼叫，沒有 tree guard 時退回父行程 terminate/kill。
- `mcp_mount151.py`：`reaper` 預設改為 `ProcTreeReaper152()`，自訂 `reaper=` 仍原樣
  傳入，`McpMount151` 對外介面不變。

## 3. 新增檔案

- `idle_backoff156.py`：退避與喚醒事件。
- `fake_mcp_tree156.py`：測試用的 MCP stdio 假伺服器，會再產生子行程與孫行程。
- `test_step156.py`：12 項專測（退避單位測試、排程／房間／轉交／背景幫浦／SSE
  的閒置退避與即時喚醒、151 逾時與 close 殺掉孫行程、預設 reaper 與注入保留）。
- `README_156_zh_TW.md`：本文件。

## 4. 驗證指令與結果

```powershell
python -B -X utf8 -m unittest test_step156 -v
python -B -m unittest test_step151 -v
python -B -m unittest discover -p "test*.py"
python -B verify_package.py --strict
python -B selftest138.py
python -B -X utf8 selftest138.py
$env:PYTHONUTF8='1'; python -B selftest138.py
```

- `test_step156`：12 項全過。
- 完整回歸、`--strict`、`selftest138` 三模式：見交付說明與實際輸出檔。
- 限制：量測的閒置數字來自隔離的假資料目錄，未在真實手機或真實長期資料上量測；
  未修改上游 `agent_loop77` 的 0.01 秒取消檢查。
