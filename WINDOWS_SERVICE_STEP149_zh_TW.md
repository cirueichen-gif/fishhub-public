# Windows 工作排程器／服務設定範本說明（第 149 步）

本步**只提供設定範本與手動說明**，沒有安裝、註冊、啟動或修改任何 Windows 工作排程器項目、
Windows 服務、登錄檔或系統設定。下列操作皆需屋主檢視後自行決定與執行。

## 1. 檔案

- `windows_task_scheduler_step149.xml.template`：Windows 工作排程器（開機觸發）XML 範本。
- `winsw_service_step149.xml.template`：外部 WinSW 服務包裝器的 XML 範本（WinSW 不在本套件內）。

兩者皆含 `__PLACEHOLDER__` 佔位符：

| 佔位符 | 含義 |
|---|---|
| `__PYTHON_EXE__` | Python 3.12 `python.exe` 絕對路徑 |
| `__FISHHUB_DIR__` | 本套件解壓後的目錄絕對路徑（含 `fishhub138.py`） |
| `__DATA_DIR__` | 已初始化的獨立資料目錄絕對路徑（含 `config.json`） |
| `__TASK_USER__` | 僅工作排程器範本：執行帳戶（例如 `DOMAIN\User` 或 `.\User`） |

範本不含任何通關密語、API Key、Token 或密碼。請勿把憑證寫入範本或命令列。
若模型設定使用 `keyRef: env:NAME`，請由屋主以既有安全管理方式在執行帳戶環境提供；
本步不處理憑證設定。

## 2. 建議：先用前景模式確認

```powershell
cd "<解壓後的套件目錄>"
python fishhub138.py check --data-dir "<data-dir>"
python fishhub138.py supervise --data-dir "<data-dir>"
# 另一視窗：
python fishhub138.py status --data-dir "<data-dir>"
python fishhub138.py stop --data-dir "<data-dir>"
```

確認啟動、健康、停止與 `<data-dir>\logs\supervisor.log`、`supervisor.json` 都正常後，
再考慮建立工作排程器項目或服務。監督程序本身已處理子程序有限退避重啟；
工作排程器／服務層級的重啟是額外保險，可能延長整體重試時間，請自行取捨。

## 3. Windows 工作排程器（手動）

1. 複製 `windows_task_scheduler_step149.xml.template` 為新檔，替換全部佔位符。
   `Arguments` 內的 `--max-restarts`、`--backoff-seconds`、`--health-interval`、
   `--log-max-bytes` 等可依需求調整（見 `README_149_zh_TW.md` §2.1）。
2. 以「工作排程器 → 匯入工作」匯入範本；若匯入因編碼失敗，先將檔案另存為
   UTF-16 LE 再匯入。範本採開機觸發（延遲 30 秒）、單一實例忽略重複啟動、
   無執行時間上限、失敗每隔 1 分鐘最多重試 3 次。
3. 確認「執行時不論使用者是否登入」與帳戶密碼／環境設定符合屋主需求（範本預設
   `InteractiveToken`，可能需要屋主改成適合的登入類型；本步未驗證服務帳戶環境）。
4. 手動啟動一次並以 `python fishhub138.py status --data-dir "<data-dir>"` 與
   `<data-dir>\supervisor.json` 驗證；停止請用 `fishhub138.py stop`，避免直接強制結束。

等效的 `schtasks` 指令（僅供屋主手動參考，本步未執行）：

```powershell
schtasks /Create /TN "FishHub Supervisor 149" /XML ".\windows_task_scheduler_step149.xml"
schtasks /Run /TN "FishHub Supervisor 149"
schtasks /End /TN "FishHub Supervisor 149"
```

## 4. WinSW 服務包裝器（手動，可選）

WinSW 是外部開源服務包裝器，本套件不包含也不安裝它；若屋主已自行取得並檢視信任該工具，
可使用 `winsw_service_step149.xml.template`：

1. 複製範本、替換佔位符，命名為例如 `fishhub-supervisor149.xml`，與改名後的
   `fishhub-supervisor149.exe` 放在同一目錄。
2. 確認 `<logpath>` 指向監督程序自行建立的 `<data-dir>\logs`（WinSW 日誌檔名不同，不會覆蓋
   `supervisor.log`；若不想共用目錄可改為另一個路徑）。
3. 由屋主手動執行該包裝器的安裝與啟動（例如 `fishhub-supervisor149.exe install` 與 `start`），
   並在完成後以 `status`／`supervisor.json` 驗證。本步沒有執行這些命令。
4. 停止時先用既有 `fishhub138.py stop` 讓監督程序正常收尾，再由服務管理器停止。

## 5. 注意事項與限制

- 兩個範本都是**未安裝、未註冊、未驗證於真實服務環境**的設定參考；匯入／安裝後的行為
  仍需屋主實際驗證。本步測試只涵蓋前景監督模式。
- 監督程序被硬殺時子程序可能續存並持有 `fishhub.lock`；服務管理器重啟監督程序時，
  若舊子程序仍在，監督程序會以 `WORKSPACE_BUSY` 拒絕，需先用既有 `stop` 收尾。
- 服務／排程帳戶需有權讀取套件、讀寫 `<data-dir>`、存取 `127.0.0.1` 回環網路；
  `__PYTHON_EXE__` 建議使用絕對路徑，避免服務帳戶 PATH 不同。
- 不要將通關密語、API Key、Token 放進 XML、命令列或日誌；模型金鑰只經既有 `env:NAME`
  環境變數引用，由屋主自行在安全環境設定。
