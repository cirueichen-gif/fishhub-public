# FishHub #40 第 163 步｜獨立宿主人設與唯讀妮莫記憶

## 設定（只由受信任的宿主／屋主在 `config.json` 設定）

每個 bot 可選填 `personaPath`；`nemoMemory` 設定妮莫記憶根目錄與住戶資料夾對應：

```json
{
  "bots": [
    {"id": "claude", "name": "克勞德", "personaPath": "personas/claude.md"},
    {"id": "mio", "name": "白銀澪", "personaPath": "C:\\personas\\mio.md"}
  ],
  "nemoMemory": {
    "root": "C:\\Users\\cirue\\Desktop\\Mnemosyne-Memory-Management",
    "bots": {"claude": "克勞德", "mio": "白銀澪"},
    "sharedFolder": "共用",
    "summaryChars": 2000
  }
}
```

- `personaPath`：UTF-8 文字檔，單檔上限 64 KiB；相對路徑以資料目錄為基準且不得逃出。
  啟動時讀入（`load_personas163`），以 `bot_prompts` 傳給 `ThreadReply133` 與
  `RoomReplyWorker143`。沒填的 bot 維持原本的預設提示。模型參數、HTTP 訊息或工具
  參數都不能指定／改寫這個路徑。
- `nemoMemory.root`：妮莫根目錄（相對路徑以資料目錄為基準）。住戶目錄解析順序為
  `<root>/住戶/<folder>/記憶`，找不到才試 `<root>/<folder>/記憶`；共用目錄為
  `<root>/<sharedFolder>/記憶` 或 `<root>/<sharedFolder>/共用工作/記憶`（亦支援
  `root` 指到 `住戶` 時讀取其父目錄的 `共用`）。`sharedFolder` 預設 `共用`。
- `nemoMemory.bots`：bot id → 單一住戶資料夾名；必須是已設定的 bot、不得重複、
  不得含路徑分隔符／`..`／`私密`。未列出的 bot 只能讀共用（fail closed）。
- `summaryChars`：每回合自動帶入長期記憶摘要的字數上限（含標頭與標籤的總長），
  100–32000，預設 2000。
- `nemoMemory` 不可與 SQLite 的 `memorySource` 或 `memoryWrite` 併用（工具名稱
  `memory_search`／`session_search` 不可重複註冊）。

## 隔離與唯讀政策

- 私聊（thread）回合：只搜自己的住戶 `記憶` 目錄＋共用 `記憶` 目錄。
- 群組（room）、dispatch、排程（`dispatch139:`）回合：只搜共用 `記憶`。
- 路徑任何一層（含檔名）出現 `私密` 一律排除；符號連結目錄／檔案一律略過；
  解析後路徑必須仍在允許的目錄內。
- 工具參數只接受 `query`、`since`、`until`、`limit`；`additionalProperties: false`。
  身分、workspace、thread/room、模式、路徑全部由受信任的宿主工具 context 決定。
- 讀取僅開檔讀取，不寫入、不建立索引；錯誤與 log 只回固定代碼／訊息，不含記憶
  內容、查詢字串或檔案路徑。
- 每回合在 `run_conversation_turn` 綁定工具 context 後呼叫
  `NemoMemoryMount163.system_context()`：私聊帶入「自己的長期記憶＋共用長期記憶」，
  共用模式只帶共用長期記憶，總長度截斷到 `summaryChars` 以內。其餘短期記憶、日記
  與全文靠 `memory_search`／`session_search` 檢索（只回行級片段、來源與日期）。

## 新增／修改檔案

- 新增 `nemo_memory163.py`：人設載入、`nemoMemory` 設定正規化、唯讀妮莫記憶掛載、
  隔離政策、搜尋工具與每回合摘要。
- 新增 `test_step163.py`：全部使用暫存假資料夾，覆蓋人設設定／大小與編碼限制、
  工具 schema、私聊可讀自己與共用、讀不到別人、讀不到任何含 `私密` 的路徑、群組
  只讀共用、排程只讀共用、摘要字數上限、唯讀不變、錯誤不洩漏路徑／內容。
- 修改 `fishhub_standalone138.py`：設定驗證、啟動載入人設、建立並掛載
  `NemoMemoryMount163`、傳入 `bot_prompts`、狀態與 `check_data_dir` 回報。
- 修改 `host_assembly135.py`、`thread_reply133.py`、`room_reply143.py`、
  `conversation_turn128.py`：傳遞人設提示與每回合摘要回呼，其餘預設行為不變。

## 驗證指令

```powershell
python -B -X utf8 -m unittest -v test_step163
python -B -X utf8 -m unittest discover -p "test*.py"
python -B verify_package.py --strict
python -B selftest138.py
python -B -X utf8 selftest138.py
$env:PYTHONUTF8=1; python -B selftest138.py
```
