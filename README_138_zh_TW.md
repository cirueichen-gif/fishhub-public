# FishHub V1.0｜獨立無前端宿主使用說明（整合 step138a–149）

此目錄可從乾淨解壓直接執行，不需要 OpenMausBot、Home、前端或測試類別。宿主只監聽 `127.0.0.1`；預設拒絕遠端模型端點。Python 3.12 標準函式庫即可（使用既有專案模組）。

本版包含：
- **138a**：子程序與管線雙端明訂 UTF-8；主人審批 pending→paused 過渡時序只續跑一次。
- **139／139a**：工作派工接入獨立入口；跨 bot 派工改走隔離工作串（B 看不到 A 私聊歷史），結果由可信宿主以目標 bot 名義回橋來源串 A 一次，不冒用來源 bot／主人、不觸發自回；支援核准／拒絕、重送、重啟、來源關閉、送達失敗只重試送達、不雙算用量。
- **140**：每 bot 獨立模型設定接入受信任設定／CLI，HTTP 不能選模型；預設相容、沿用同一外連政策。
- **140a**：修正跨 bot 長回覆被截成 28000／32000 字仍標 delivered。正文完整保留到一般上限 32000 字；派工識別改存結構欄位（SQLite `bridge_json`，API 回傳 `bridge` 物件及方便欄位），短訊息仍保留舊文字標頭相容；**落庫讀回逐字驗證全文與中繼資料後才標 delivered**，一般使用者限制沒有放寬。
- **141**：把既有排程（`triggers64.TriggerStore`）與通知（`daemon_host75.NotificationStore75`）接入獨立 FishHub：主人建立／查詢／暫停／恢復一次性與時區 cron 排程，到時觸發指定 bot 工作、以原派工流程回指定串（同 bot 直接或跨 bot 隔離回橋），審批與結果通知可查／可標已讀；重開去重、停用不再觸發、權限隔離；支援注入假時鐘驗證。
- **142**：把既有 `memory_search66`／`memory_dispatch66` 與工具目錄接上獨立 FishHub：可信宿主可**可選**掛載一份隔離的本地唯讀記憶 SQLite（預設關閉）；模型透過 `memory_search`／`session_search` 工具實際檢索後回覆，結果必附來源與日期；單一 bot 私聊只可檢索自身（個人記憶、日誌、當前串私聊）與核准共用（有效團隊共用＋工作區 about-me），跨 bot 派工、排程與房間只可檢索核准共用；HTTP／模型不能更換身分、路徑、範圍或指定來源，無法判斷權限時拒絕；錯誤、通知不洩露內文或路徑。141 停機重開補跑語意見 §6.1。
- **142a**：修正同 bot 排程／受共用限制的派工仍從私聊歷史組模型輸入的漏洞。所有 `dispatch139:` 派工／排程任務（含同 bot 既有私聊串與跨 bot 隔離工作串的首則訊息）從模型第一輪起即以空白歷史開始，先前私聊訊息、工具呼叫結果／私聊回覆都不進入模型 context；審批暫停／續跑、重開、重送皆維持，指定串結果、用量與去重不變，私聊後續仍保留正常歷史與自身私有檢索。
- **143**：獨立 FishHub 房間回覆：主人以 person 憑證在同一房間明確 `mentionIds` 點名已加入且已設定的 bot 才建立持久房間回覆工作；未點名、只有文字 `@`、未加入／未設定 bot、bot 訊息都不觸發（防 bot 互相觸發）。房間上下文只含房間訊息、記憶工具僅核准共用；支援房間審批／拒絕、結果回房間、通知查詢、重啟待處理／待批恢復與不重複送達。
- **143a**：修正房間審批結果 `usage` 為 null：既有 `UsageLedger` 新增 nullable `room_id` 精確歸屬，房間模型呼叫（含審批暫停前、核准／拒絕續跑後、重開）記入真實帳本；`OwnerApproval137` 的 result／decision usage 以 workspace＋bot＋room 過濾並按 turn 記錄，不混同私聊、其他房間或其他 bot；保留未回報未知（None）與已回報零（0）差異，重送不重算，未掛帳本維持 `null`；補雙點名 32000 字長回覆回歸。
- **144**：獨立宿主受權附件工具（`file_receive`、`file_list`、`file_info`、`file_send`）預設關閉，只在隔離資料目錄 `attachments/` 內；僅主人私聊且非排程／派工時可用；模型只給收件匣檔名或受權附件 ID，不能指定路徑／workspace／bot；**`file_receive` 與 `file_send` 均需主人審批**、重送／重開不重複；拒絕越界路徑、symlink／junction、目錄、過大檔與不安全檔名；不開放刪除、打包解壓、任意執行或對外傳送。
- **145**：模型供應商串接接進獨立宿主：沿用 `ProviderRegistry`、`model_security136` 與每 bot 模型設定，新增 OpenAI 相容 HTTP（SSE 串流，伺服器忽略 `stream` 時自動退回 JSON）與可設定上限的重試／指數退避；429、5xx、逾時、斷線、串流不完整與半途中斷只重試至上限，最終只保留一份成功回覆／用量，不重複回覆；憑證只從 `keyRef: env:NAME` 在呼叫當下讀取，所有回執、嘗試原因、錯誤、事件、通知、用量與回應都去識別化；32,000 字串流回覆可完整保存（32,001 字以 `reply_too_long` 拒絕）；**省略 `--models` 時預設使用完全在本程序內、不開 socket、不讀憑證的離線假模型**，不會預設連外。另修正串流時序暴露的派工建立競態：`_finish_creation` 一律在既有 `_create_lock` 內執行，避免背景通知同步同時建立第二個工作串／重複模型呼叫。
- **146**：獨立宿主記憶寫入與共用記憶審核（`memory_write146.py`，**預設關閉**）：`init --memory-write` 在隔離資料目錄建立 `state/memory.db` 與 `state/memory_proposals.db`，模型新增 `memory_update`（個人記憶）、`memory_log`（日誌）、`propose_team_memory`（共用提案）；bot 只能寫自己的私人區，`prefer` 直接寫共用 about-me 一律拒絕，私人 `forget` 也不會動共用 about-me；共用記憶只能提案、待主人以 owner-only 審核卡核准才寫入 `fish_team_mem66`，可拒絕／撤回（含 forget 提案與主人撤回已核准條目）；排程、跨 bot 派工、房間只能提案共用、不能寫私人區；模型不能指定 path／workspace／其他 bot 身分；待審與決定狀態持久化、重送相同提案去重；核准後才可被 142 記憶搜尋找到，撤回後即搜不到；提案內文與審核卡不經搜尋、bot API、通知或房間回覆洩露。
- **147**：唯讀行事曆工具接入獨立宿主：新增獨立模組 `calendar_host147.py`，重用既有 `google_calendar80.GoogleCalendar80`，以受信任宿主固定、僅允許 loopback 的 GET 傳輸掛載 `calendar_list`／`calendar_events`；預設關閉，只限主人私聊，房間、跨 bot 派工、排程與 bot 自有串一律拒絕；模型只能給主機白名單行事曆 ID、時間範圍與筆數上限，不能指定帳號、憑證、端點或主機路徑；憑證只接受 `env:NAME` 參照並在呼叫當下讀取，不寫入設定、日誌、事件、錯誤、通知或工具結果；事件統一轉為 Asia/Taipei（含跨時區與全天事件）；不提供任何新增、修改或刪除事件工具。
- **148**：排程進階與通知推播（獨立模組 `schedule_ext148.py`、`notify_push148.py`，共用檔僅最小接線）：排程新增 `interval`（每 N 分鐘，可帶 `starts_at`／`ends_at`／`never_ends`）與 `limit_reset`（engine／account／repeat）類型；主人限定 `POST /api/v1/schedules/{id}/update`（改時間／名稱／訊息／前後檢查）、`/delete`、`/run`，沿用 `/pause`、`/resume`；可選前置檢查只接受主人設定的內建 allowlist（`flag_file_nonempty`、`always_send`、`always_skip`），回傳不喚醒時該次 fire 記 `noop`，不建派工、不呼叫模型、不記用量，不執行任何命令或 eval；停機重開仍只補一次。通知推播預設關閉，可插拔通道先提供僅 loopback `http://` 的本機假 webhook；只送固定最小摘要（id／kind／通用標題／botId／createdAt），不讀取、不轉送通知內文、排程名稱或 payload；有限重試＋持久指數退避、勿擾時段（IANA 時區，例如台北 01:00–06:00）、重啟不重送已送達或已耗盡項目。
- **149**：前景 supervisor（`supervisor149.py`，`fishhub138.py supervise --data-dir DIR`）：健康檢查、有限退避重啟、壞掉偵測、正常停止、日誌輪替、`<data-dir>/supervisor.json` 狀態；不註冊系統服務；Windows 工作排程器／WinSW 範本與完整說明另見 `README_149_zh_TW.md`、`WINDOWS_SERVICE_STEP149_zh_TW.md`。
- **V1.0**：正式整合版本，整合 146 記憶寫入與審核、147 行事曆唯讀、148 排程進階與通知推播、149 supervisor，保留各自模組與測試；差異與衝突解法見 `REPORT_V1.0_zh_TW.md`。
- **159**：V1.0 四個掛載模組（142／144／146／147）對齊 `MOUNT_CONTRACT_V1.1`：`workspace` 唯讀、登記冪等與同名衝突拒絕（不部分登記）、完整 JSON Schema＋`additionalProperties:false`、可重複 `close()` 且關閉後回 `{ok:false, code:"closed"}`、handler 不拋例外、輸出字串去識別與 `max_chars` 截斷；`file_receive` 改 `requires_approval=True`，146 維持私人直寫／共用審核卡例外；`session_search` 與 `file_*` 名稱維持相容例外。接線與變更清單見 `README_159_zh_TW.md`。

## 快速開始

### 1. 模型設定檔（不含憑證）

建立 `models.json`（可放多個 profile 給不同 bot）：

```json
[
  {"id": "primary-model", "baseUrl": "http://127.0.0.1:9001/v1",
   "model": "fake-primary-high", "priority": 1, "tier": "standard", "keyRef": ""},
  {"id": "worker-model", "baseUrl": "http://127.0.0.1:9002/v1",
   "model": "fake-worker-high", "priority": 2, "tier": "standard", "keyRef": ""}
]
```

- 本機回環端點可直接使用；外部供應商必須 HTTPS，且初始化時明確允許目的地：
  `--allow-remote --allow-destination https://api.example.com`。
- `keyRef` 只允許留空或 `env:ENV_NAME`；不可把明文 API Key、URL 內嵌憑證或查詢字串憑證放進檔案。憑證只於真正呼叫允許端點時從環境變數讀取，不寫日誌／設定。
- 沒有允許清單就拒絕外部端點；每 bot 模型沿用同一政策，沒有繞道。
- 省略 `--models`／`models_path=None` 時，`provider.mode` 為 `offline`、`models` 為 `[]`，宿主使用內建 `OfflineFakeModel145`（固定回覆 `離線假模型已回覆。`，完全不開連線、不解析環境憑證、不記假用量）；`config.json` 的 `provider` 可設定：
  ```json
  "provider": {
    "mode": "http",
    "stream": true,
    "maxRetries": 2,
    "backoffSeconds": 0.25,
    "maxBackoffSeconds": 4.0,
    "timeoutSeconds": 15.0,
    "cooldownSeconds": 30.0
  }
  ```
  `mode` 只能是 `http`（需至少一個模型設定）或 `offline`（不得有模型設定、不得另開遠端）；`stream` 預設 true，SSE 解析支援 UTF-8 跨封包切割與 chunked 傳輸，若供應商回一般 JSON 仍相容；`maxRetries` 為每個候選供應商失敗後的重試上限（0–8，初始嘗試另計，共 `1+maxRetries` 次）；`backoffSeconds` 為指數退避起始秒數（第 n 次失敗後延遲 `backoff × 2^(n-1)`），`maxBackoffSeconds` 為上限；若 429／5xx 有 `Retry-After` 會採其秒數或 HTTP 日期但不超過上限；重試耗盡才標記冷卻 `cooldownSeconds` 並切換下一個候選；`timeoutSeconds` 為單次 HTTP 請求／串流讀取逾時上限。重試只在同一次模型呼叫內進行；成功後只寫一筆用量、只回覆一次；沒有完成回執的失敗嘗試不寫入用量。
- 舊版沒有 `provider` 欄位的 `config.json` 讀取時自動補預設（有 `models` → `http`、串流開啟、`maxRetries=2`）。

### 2. 初始化隔離資料目錄、主人、第二個 bot 與每 bot 模型

```powershell
python fishhub138.py init `
  --data-dir .\fishhub-data `
  --workspace home `
  --owner-id cmeow --owner-name 吸貓 `
  --bot-id miki-local --bot-name 本地未晞 `
  --second-bot-id worker-2 --second-bot-name 第二小幫手 `
  --bot-model miki-local=primary-model `
  --bot-model worker-2=worker-model `
  --models .\models.json `
  --memory-source .\fake-memory.sqlite `
  # 或改用 --memory-write（不可與 --memory-source 同時使用）
  --port 0
```

- `--extra-bot "ID=名稱"` 可重複（最多 16 個）；`--bot-model BOT=PROFILE` 可重複，未指定者使用全部 profiles 的既有路由／failover。
- `--models` 可省略（省略即離線假模型，`--bot-model` 亦必須省略）；可選 `--no-stream`、`--max-retries 0..8`、`--backoff-seconds`、`--max-backoff-seconds`、`--model-timeout 0.05..600`、`--cooldown-seconds 0.05..3600`。
- 主人通關密語以終端隱藏輸入兩次（>=12 字元）；管線由 stdin 讀 UTF-8 兩行；不進命令列／檔案／日誌，DB 只存 scrypt hash+salt。
- `--data-dir` 必須新的空目錄；不覆寫、不刪檔。`--port 0` 由系統挑空閒 port。
- 設定 `"bots":[{"id","name","modelProfile"?}]`；`"bot"` 保留主 bot 相容欄位。
- `--memory-source PATH` 可由可信主人選擇掛載本地唯讀記憶來源（SQLite，`MemorySearchStore` schema）；**預設完全關閉**，省略時不建立也不觸碰記憶檔。省略時 config 不含 `memorySource`；指定時寫入 `"memorySource":{"path":"<絕對路徑>"}`（非祕密；HTTP 不暴露路徑）。
- `--attachments` 在隔離資料目錄內建立／啟用受權附件區（`<data-dir>/attachments/vault.db` 與 `attachments/vault/`）；**預設關閉**，未指定時不建立目錄、不註冊附件工具。`start --attachments` 亦可就本次執行啟用；`serve_data_dir(..., attachments=True)`／`assemble_thread_host135(..., attachment_mount=...)` 為受信任程式入口。
- `--memory-write` 在隔離資料目錄內建立／啟用可寫記憶與提案審核區（`<data-dir>/state/memory.db`、`<data-dir>/state/memory_proposals.db`），並自動掛載 142 的唯讀搜尋介面讀同一份 store；**預設關閉**，未指定時不建立檔案、不註冊寫入工具、不開審核路由。`--memory-write` 不可與 `--memory-source` 同時使用（唯讀外部來源不會被寫入）；`start --memory-write` 可臨時啟用；`serve_data_dir(..., memory_write=True)`／`assemble_thread_host135(..., memory_write=True, memory_write_path=..., memory_write_proposals_path=...)` 為受信任程式入口。
- `--calendar-config PATH` 可選掛載唯讀行事曆工具（JSON 檔，內含本機 loopback 端點、`env:` 憑證引用與行事曆白名單；**預設完全關閉**，未指定時 config 不含 `calendar`、不註冊工具）；設定格式與安全邊界見 §9.1。`initialize_data_dir(..., calendar_config=...)`／`assemble_thread_host135(..., calendar_mount=...)` 為受信任程式入口。
- `--push-webhook URL` 與相關 `--push-*` 參數可於初始化時啟用本機假 webhook 推播（僅 loopback `http://`，預設關閉）；格式與重用見 §6.2。

### 3. 設定、檢查與更新每 bot 模型

```powershell
python fishhub138.py check --data-dir .\fishhub-data
python fishhub138.py status --data-dir .\fishhub-data
python fishhub138.py set-bot-model --data-dir .\fishhub-data --bot-id miki-local --model-profile worker-model
python fishhub138.py set-bot-model --data-dir .\fishhub-data --bot-id miki-local --clear
```

- `check` 唯讀驗證設定、主人登入、所有 bot 的 TeamGov／房間／CollabStore 註冊、DB 結構（含 workflow69／collab／dispatch／triggers／schedule bindings）、模型政策與每 bot 綁定；輸出 `botModelBindings`、`perBotModels:true`、`provider`、`providerMode`、`streaming`、`schedules:true`、`scheduleNotifications:true`、`memorySearchEnabled`、`memorySearchReadOnly:true`、`memoryWriteEnabled`、`attachmentsEnabled`、`calendarEnabled`、`calendarReadOnly:true`、`calendarTools`、`pushEnabled`、`push`；不開服務、不連線、不解析憑證、不輸出路徑、端點或憑證環境變數名稱。
- `start --memory-source PATH` 可就本次執行覆蓋或額外掛載唯讀記憶來源（未指定時沿用 config 的 `memorySource`，兩者都無＝關閉）；`serve_data_dir(..., memory_source=...)`／`assemble_thread_host135(..., memory_source=...)` 為受信任程式入口。
- `start --memory-write` 可於本次執行啟用隔離記憶寫入（沿用 `config.json` 的 `"memoryWrite": true`；未初始化過會自動建立隔離 store）。啟用時搜尋來源固定為同一份 `state/memory.db`，不接受 `--memory-source` 覆蓋。
- `set-bot-model` 是受信任本機 CLI 設定入口，須先 `stop`（執行中 `WORKSPACE_BUSY`）；只改非祕密 `config.json` 的 `modelProfile`，回 `restartRequired:true`，重啟生效；不提供 HTTP 改模型。
- `owner-init --data-dir DIR` 可安全更新主人通關密語（需先停止）。

### 4. 啟動、正常停止與重開

```powershell
python fishhub138.py start --data-dir .\fishhub-data
python fishhub138.py stop --data-dir .\fishhub-data
```

- 前景啟動輸出 `{event:"started", baseUrl, pid, ...}`；正常停止輸出 `event:"stopped"`。也可 `Ctrl+C` 或 stdin 輸入 `stop`。
- 只綁 `127.0.0.1`；登入 `POST /api/v1/owner/login`。
- 同資料目錄重複 `start` 在打開 DB 前以 `WORKSPACE_BUSY`（exit 3）拒絕，原服務不受影響。
- `FISHHUB138_ADMIN_TOKEN` 可選啟用 admin91 fallback（health／snapshot／reload）；token 不落檔、不輸出，未設定就不開管理員埠。

## 5. 主人派工 API（含 139a 跨 bot 隔離來源串、140a 結構化回橋）

所有派工路由只允許主人 person token；未帶 token 401；訪客／其他 person／任一 bot token 403；未掛載維持舊 HTTP 行為。

### 建立派工：`POST /api/v1/dispatches`

```json
{
  "botId": "worker-2",
  "title": "離線派工",
  "message": "請回報工作狀態",
  "dedupKey": "my-dispatch-1",
  "threadId": "可選：來源串／同 bot 既有串"
}
```

- `botId` 必填且已設定可用；`message` 必填（<=12000 字）；`title` 可選。不接受 `ownerId`、`workspace`、`model`、`modelProfile`、`profileId` 等欄位。
- `dedupKey`（或別名 `deliveryId`，不可同時指定）可省略；相同內容重送去重（`deduped:true`）；相同 key 不同內容／目標／來源回 409 `dispatch dedup key conflict`。
- **來源串模式**：
  1. 不指定 `threadId`／`sourceThreadId`：在目標 bot 建立新工作串。
  2. `threadId` 指向同一個 `botId` 的既有主人串：同 bot 直接模式，在原串寫入任務並回覆。
  3. `threadId` 指向不同已設定 bot 的主人串，或明確 `"sourceThreadId":"<A>"`：**隔離工作串**。原檢查保留（主人以 person 開啟、未關閉、來源 bot 已設定）；目標 bot 的新工作串只會收到 `[指派給 <bot名>] <message>`，不含來源串任何私聊歷史。`threadId` 與 `sourceThreadId` 不可同時指定；新派工到關閉來源回 400 `dispatch thread unavailable`，同 key 重送既有派工則回既有狀態。
- 回應含 `dispatchId`、`threadId`／`workThreadId`、`sourceThreadId`、`isolated`、`sourceDeliveryStatus`、`sourceFailureReason`、`sourceReplyMessageId`、`sourceDeliveredAt`、`targetBotId`、`status`、`reply`、`deduped` 與完整 `dispatch`。

### 查狀態／結果

- `GET /api/v1/dispatches?status=all|queued|running|paused|completed|failed`
- `GET /api/v1/dispatches/{dispatchId}`
- `GET /api/v1/threads/{workThreadId}/messages`、`GET /api/v1/threads/{sourceThreadId}/messages`、`GET /api/v1/threads/{id}/usage`。

### 來源串結果回橋（139a／140a）

- 可信宿主以**目標 bot 本人**為 `senderKind="bot"`／`senderId=<目標 bot>`（不是來源串 bot、不是主人）用決定性 `deliveryId="dispatch139-source:<dispatchId>"` 回橋來源串 A 一次；不插回覆佇列、不觸發自回、不重跑模型。
- **結構化中繼資料**：SQLite `fish_thread_messages65.bridge_json` 另存：
  `{"dispatchId","sourceThreadId","workThreadId","fromBot","deliveredBy":"host","status":"completed|denied|failed","failureReason"?}`。
  API 訊息頁與 store 讀取會回傳 `bridge` 物件，並展開方便欄位 `dispatchId`、`sourceThreadId`、`workThreadId`、`fromBot`、`deliveredBy`、`bridgeStatus`、`bridgeFailureReason`。
- **完整正文／短訊息相容**：長回覆（>短訊息相容門檻，實務上 28000、28001、32000 字皆同）訊息 `message` 就是完整正文，原樣保留繁中、換行、Tab、尾碼，長度 <=32000；派工識別只在中繼資料，不占正文額度。短回覆（組裝後 <=2000 字）仍保留舊式人類可讀 `[派工結果] ... reply:` 標頭＋正文，並同時有結構化 `bridge`，既有短訊息顯示／測試相容。一般使用者訊息上限（32000 字；HTTP 寫入 body 上限）未放寬。
- **落庫讀回驗證**：宿主送出回橋後，以 `get_thread_message_by_delivery` 從 SQLite 讀回，逐字比對 `message` 全文、`senderKind/senderId`、`bridge` 中繼資料與 messageId，全部一致才標 `sourceDeliveryStatus="delivered"`。若讀回不一致／被截斷，派工轉 `failed`、`sourceFailureReason="source_delivery_verification_failed"`，不標送達；不重跑模型；同 key 重送只重試回橋（若實際儲存完整，可於重送時通過驗證）。
- **核准／拒絕**：目標 bot 觸發選項卡時派工 `paused` + `approvalId`；主人用 `GET /api/v1/approvals` 與 `POST /api/v1/approvals/{id}/decision` 決定；核准後只續跑一次工具／模型，拒絕不執行工具；結果再回橋一次（status completed／denied）。審批續跑與重啟保留，長回覆同樣全文驗證。
- **來源關閉／送達失敗**：建立後來源關閉，B 工作與 reply 保留在工作串，回橋失敗記 `status:"failed"`、`failureReason`／`sourceFailureReason="source_closed"`、`sourceDeliveryStatus="failed"`；儲存失敗記 `source_delivery_failed`。背景不自動重試；同 key 重送只重試回橋（deduped:true），不重跑模型、不重複用量；成功後轉 completed／delivered，來源串仍只新增一則結果。
- **重啟／用量**：delivered／failed 狀態可讀回，pending／paused／creating 依既有復原。B 模型呼叫只記在目標 bot／工作串；來源串 A 歷史用量不變；回橋／重送不記模型呼叫、不雙算。B token 不能讀 A 串；B 模型上下文沒有 A 私聊歷史。

## 6. 主人排程與通知（141）

所有排程與通知路由都只允許主人 person token（未帶 token 401；訪客／其他 person／bot token 403；未掛載維持舊行為）。排程與通知重用既有 `triggers64.TriggerStore`（持久化、cron／IANA 時區計算、fire claim 去重、暫停／恢復）與 `daemon_host75.NotificationStore75`（持久化、workspace+dedup_id 去重、未讀／已讀）。

### 建立排程：`POST /api/v1/schedules`

一次性：
```json
{
  "botId": "worker-2",
  "threadId": "thr_...",
  "name": "一次性任務",
  "message": "請執行並回報",
  "schedule": {"type": "once", "at": "2026-12-18T10:00:00+08:00"}
}
```
時區 cron：
```json
{
  "botId": "worker-2",
  "threadId": "thr_...",
  "name": "台北九點晨報",
  "message": "請執行並回報",
  "schedule": {"type": "cron", "expression": "0 9 * * *", "timeZone": "Asia/Taipei"}
}
```
- 必填 `botId`、`threadId`、`schedule`；`name` 可省略預設「排程工作」；`message` 或 `instructions` 二擇一（不可同時）；不允許多餘欄位（`ownerId`、`workspace` 等拒 400 `unexpected fields`）。`when` 若有必須是 `"schedule"`；148 另接受 `limit_reset`（見 §6.2）。
- 141 原始支援 `once`（`at` 必須未來、含時區的 ISO 時間）與 `cron`（`expression` 5 欄＋必要 IANA `timeZone`，拒絕 `UTC+8` 之類非 IANA 字串）；148 另加 `interval`、`limit_reset`（見 §6.2）；`daily`／`weekly` 仍未暴露，無效、過去的一次性、未知 bot／主人未開啟或關閉的 thread 均 400。
- 排程不另建新的工作流程：到時以主人身分呼叫既有 `WorkDispatch139.create_dispatch`（dedupKey `schedule141:<triggerId>:<fireKey>`）。`threadId` 屬同一個目標 bot 時走同 bot 直接模式；屬其他已設定 bot 的主人串時走隔離工作串＋可信回橋，結果回到指定來源串。目標 bot token 仍讀不到來源串。
- 建立回應即完整排程 view：`scheduleId`／`id`、`triggerId`、`name`、`botId`、`threadId`、`message`／`instructions`、`schedule`、`enabled`、`paused`、`state`、`nextRunAt`、`latestRun`、`createdAt`、`updatedAt` 等。
- **查詢**：`GET /api/v1/schedules`（可 `?botId=<id>&enabled=true|false`）；`GET /api/v1/schedules/{scheduleId}`；未知 id 404，非法 query 400。
- **暫停／恢復**：`POST /api/v1/schedules/{scheduleId}/pause` 與 `POST /api/v1/schedules/{scheduleId}/resume`，JSON body 必須 `{}`（多欄位 400）。暫停後 `enabled:false`、`nextRunAt:null`，到期不再觸發；恢復以目前時鐘重算下一次（一次性須尚未過期；cron／interval 取現在之後下一次），重新啟用後再度到期觸發。一次性觸發後自動 `enabled:false`、`nextRunAt:null`，不再重複。141 原始未暴露刪除 API；148 起提供主人限定的 update／delete／run（見 §6.2）。

### 通知查詢／已讀

- `GET /api/v1/notifications`：可選 `?unread=true|false&kind=<kind>&triggerId=<id>&limit=1..1000`（預設 200）。回傳 `{"ok":true,"workspace":...,"notifications":[...],"count":N}`；每筆有 `id`／`notificationId`、`kind`、`title`、`body`、`source`、`botId`、`dedupId`、`payload`、`createdAt`、`readAt`、`unread`（另附 snake_case 相容別名）。
- 通知種類：
  - `schedule_fired`：排程觸發、建立派工；payload 有 `triggerId`、`fireKey`、`dispatchId`、`botId`、`threadId`（指定串；跨 bot 時為來源串 A）、`workThreadId`、`sourceThreadId`、`status`、`approvalId`。
  - `approval_pending`：該派工進入主人審批（payload 有 `approvalId`、`dispatchId`、`triggerId`、`threadId` 等），用既有 `GET /api/v1/approvals` 與 `POST /api/v1/approvals/{id}/decision` 決定。
  - `result`：派工完成或失敗（payload 有 `status`、`modelStatus`、`deliveryStatus`、`sourceDeliveryStatus`、`failureReason`、`approvalId` 等；`body` 為目標 bot 回覆全文，最多 32000 字）。
  - `schedule_failed`：排程到期但無法建立工作（例如期間指定串已關閉）；不影響之後的 cron 下一次。
- 已讀：`POST /api/v1/notifications/{notificationId}/ack`（body `{}`）或 `POST /api/v1/notifications/ack`（body `{"notificationId":"..."}`，亦接受 `notification_id`）；回 `{ok:true, acked:true, notificationId}`。已讀再 ack 冪等回 `acked:false, alreadyRead:true`；不存在 404；其他欄位 400。
- **去重／重開**：排程、fire claim、fire 結果與通知皆持久化；通知 dedup 以 `schedule141:fire:<triggerId>:<fireKey>`、`schedule141:approval:<dispatchId>`、`schedule141:result:<dispatchId>` 保證同一 fire／派工只一則。重開後到期未處理才觸發，已處理的 fire／通知不重複；審批中重開可續批後產生結果通知；暫停中重開仍不觸發。
- **假時鐘**：`schedules141.ScheduleService141(..., clock=<callable returning aware datetime>)` 與 `serve_data_dir(..., clock=...)` 可注入假時鐘；`service.tick()` 同步執行 poll＋通知同步，便於確定性測試（`test_step141.py` 以 FakeClock 驗證 Asia/Taipei cron 時區換算、一次性、暫停不觸發、恢復重算、審批重開與去重）。正式 CLI 使用系統 UTC 時鐘，背景每 0.05 秒 poll。

### 6.1 停機與重開補跑語意（141，保留現有語意）

- 排程下一次到期時間持久化在 `fish_triggers64.next_run_at`；主機停機期間不執行任何 poll。重開後第一次 poll（`now`）找出 `enabled=1` 且 `next_run_at <= now` 的排程，**每個排程只補跑一次**（以原本最早的到期時間作為 fire_key，不為停機期間每個錯過時段逐一補跑）。
- 一次性：到期落在停機期間，重開第一次 poll 補跑一次後 `enabled=false`、`nextRunAt=null`，之後不再觸發。
- cron：重開第一次 poll 補跑一次，下一個 `nextRunAt` 以**重開當下時間**重新計算下一個未來時點；停機期間其他已錯過時段不補跑。已暫停（`enabled=false`）的排程停機重開後仍不觸發。
- 驗證案例（`test_step141.py::test_downtime_reopen_catchup_once_no_backfill_semantics`）：假時鐘 2026-12-18 00:00 UTC 建立一次性（12/18 01:00 UTC 到期）與每日台北 09:00 cron（12/18 01:00 UTC 到期）後停止，模擬 12/20 02:00 UTC 重開：兩個排程**各派工一次**（共 2 次）；一次性自動關閉、`nextRunAt=null`；每日下次為 **2026/12/21 09:00 台北＝12/21 01:00 UTC**（12/18、12/19、12/20 已錯過的 09:00 不逐一補跑）；之後 12/20 02:05 UTC 與 12/20 09:00 UTC 兩輪 poll 都為 0 次；再次重開仍讀回 2 次、下一次 12/21 09:00 不變。

### 6.2 排程進階與通知推播（148）

本步新增獨立模組 `schedule_ext148.py`（`ScheduleService148` 繼承 `ScheduleService141`）與 `notify_push148.py`，重用 141 的 trigger／notification 表，不需要資料庫遷移。共用檔接線僅：`eventapi93.py` 排程動作路由、`fishhub_standalone138.py` 啟動／設定／檢查、`fishhub138.py` init 可選參數、`README_138_zh_TW.md`、`manifest.json`。

- **interval**：`schedule: {"type": "interval", "every_minutes": 5}`，`every_minutes` 為整數 1–525600；可選 `starts_at`／`ends_at`／`never_ends`（亦接受 camelCase `startsAt`／`endsAt`／`neverEnds`）。下次以建立時間（或 `starts_at`）為錨點往後推；停機重開沿用 141「只補一次」：只觸發一次，下一次以重開當下時間往後算，不補中間所有時段。`daily`／`weekly` 維持不支援。
- **limit_reset**：可用 `schedule: {"type": "limit_reset", "engine": "codex", "account": "acc-1", "repeat": "once"}`，或 `when: "limit_reset"` 搭配頂層 `engine`／`account`／`repeat`；`repeat` 可 `once`（預設，首次重置觸發後停用）或 `every_reset`。排程檢視的 `when` 為 `limit_reset`、`schedule.type` 為 `limit_reset`、`nextRunAt` 為 `null`。**目前沒有真實額度來源**：由受信任宿主以 `ScheduleService148(..., quota_snapshot_provider=<callable>)`／`serve_data_dir(..., quota_snapshot_provider=...)` 注入本機快照，或直接 `service.tick(quota_snapshot=...)`；沒有快照時不觸發、不報錯。快照格式沿用 `triggers64.poll_limit_resets`（`accounts` 內每筆 `status:"ok"`、`engine`、`account`、`windows[].usedPercent`、`resetsAt`）；未知或未耗盡不觸發，須先觀察到耗盡（100%）再回到未耗盡／重置才觸發一次，去重以重置標記持久化。
- **主人限定更新／刪除／執行**：
  - `POST /api/v1/schedules/{scheduleId}/update`，body 可含 `name`、`message` 或 `instructions`（二擇一）、`schedule`（改時間／`every_minutes`／cron／limit_reset 設定）、`script`（設為 `null` 可清除）與 `scriptArgs`；不可送未知欄位；空 body、同時送 `message` 與 `instructions` 或其他欄位均 400；不可切換 schedule 與 limit_reset 類型；一次性改成過去時間 400；不提供改 `botId`／`threadId`。
  - `POST /api/v1/schedules/{scheduleId}/delete`，body 必須 `{}`；回 `{ok:true, deleted:true, scheduleId}`，同時刪 trigger、fire 紀錄與綁定；之後 GET 404。排程消失後不再觸發。
  - `POST /api/v1/schedules/{scheduleId}/run`，body 必須 `{}`；即使目前暫停也可手動立即執行一次（仍套用前置檢查與派工流程）；回 `{ok:true, scheduleId, ran, run}`。非主人（bot／guest token）一律 403，未帶 token 401；未知 id 404。
- **內建前置檢查**：建立或更新可選 `script` 字串與 `scriptArgs` 物件；只接受 `always_send`（無參數）、`always_skip`（無參數）、`flag_file_nonempty`（`scriptArgs: {"name":"<flat filename>"}`）。未知名稱、任意程式碼、路徑分隔／`..`、額外參數一律 400；執行時再次 allowlist 檢查，失敗即不建立派工。`flag_file_nonempty` 只讀 `<data-dir>/state/precheck/` 下單層一般檔案（拒絕 symlink／目錄／越界；空白視為無），不執行任何命令、不 eval、不匯入動態程式。回傳空（不喚醒）時該次 fire 在 `fish_trigger_fires64` 記 `noop`，不建立 dispatch、不呼叫模型、不記用量、不產生通知。`always_send` 與非空 flag 會以原 `message` 執行。
- **通知推播（預設關閉）**：要在可信 `config.json` 加 `push`（不允許 HTTP 變更）或於 `fishhub138.py init` 傳 `--push-webhook <loopback http URL>`；CLI 可選 `--push-quiet-timezone`（預設 `Asia/Taipei`）、`--push-quiet-start`、`--push-quiet-end`、`--push-max-attempts`（1–8 預設 3）、`--push-backoff-seconds`（預設 1）、`--push-max-backoff-seconds`（預設 30）、`--push-timeout-seconds`（預設 3）。未設定或 `enabled:false` 時不建立推播服務，也不連線。
  ```json
  "push": {
    "enabled": true,
    "channel": "fake-webhook",
    "url": "http://127.0.0.1:18080/hook",
    "maxAttempts": 3,
    "backoffSeconds": 1.0,
    "maxBackoffSeconds": 30.0,
    "timeoutSeconds": 3.0,
    "quietHours": {"timeZone": "Asia/Taipei", "start": "01:00", "end": "06:00"}
  }
  ```
  `channel` 目前只接受 `fake-webhook`（本機假通道）；`url` 必須是 `http://127.0.0.1:<port>`、`localhost` 或 `[::1]`，拒絕外部主機、HTTPS、帳密、fragment、port 0。`NotifyPush148` 接受自訂 `channel` 物件（具 `send(payload, timeout=...)`）以便日後插拔其他通道。每次 `ScheduleService148.tick()` 在通知同步後呼叫 `drain(now)`：掃描既有的 `fish_notifications75`，只讀 `id`／`workspace`／`bot_id`／`kind`／`created_at` 五個非內容欄位，推播內容固定為 `{"type":"fishhub_notification","notificationId","kind","title","botId","createdAt"}`；`title` 只依 kind 給通用繁中標題，**不讀也不送**通知 body、來源 title、payload、私聊內文、排程訊息、回覆或憑證；崩潰前殘留的舊 DB 列也一樣不會外洩。勿擾時段以 IANA 時區換算半開區間 `[start,end)`（支援跨午夜），暫緩期間不增加嘗試次數、保留 `status:"quiet"`，時間過後補送。
- **重試／退避／重啟**：每次 drain 每個項目最多嘗試一次（不阻塞睡眠）；失敗時 `attempts+1`、下次時間為 `now + min(backoff * 2^(attempts-1), maxBackoffSeconds)`，達到 `maxAttempts` 記 `dead`；狀態持久化在 `state/notifications.db` 新表 `fish_notify_push148`（workspace、notificationId、status、attempts、nextAttemptAt、lastAttemptAt、lastError、channel、updatedAt）。重啟後 `sent` 與 `dead` 不再重送；`quiet`／`retry` 到期才繼續。錯誤只存固定代碼（`channel error`／`http_5xx`），不存通道回應或任意例外文字。同一通知重複送達的極窄崩潰窗口仍可能存在（通道端可用 `notificationId` 去重）。
- **驗證**：`test_step148.py` 4 tests（148 專測）覆蓋 interval 建／改／停／恢復／刪除／run／主人限定／停機補一次、limit_reset 兩輪與重複類型、內建 precheck 無喚醒時零模型零用量與未知腳本拒絕、推送 500×2→200 退避、耗盡 dead、勿擾邊界、重開不重送、假 DB 憑證不外洩、預設關閉、外部 URL 拒絕、config／CLI 整合。

## 7. 記憶搜尋與工具派發（142）

### 7.1 可選唯讀本地來源（預設關閉）

- 受信任入口：`init --memory-source PATH`（寫入設定）、`start --memory-source PATH`（本次覆蓋）、`serve_data_dir(..., memory_source=...)`、`assemble_thread_host135(..., memory_source=...)`；`memorySource` 設定只允許 `{"path":"<本地檔案>"}`。HTTP 沒有任何修改來源／路徑／身分的路由。
- 來源必須是本機既有的 SQLite 檔，含 `memory_search66` schema 的 `fish_mem_entries66`、`fish_team_mem66`、`fish_conversations66`、`fish_mem_logs66` 表；以 SQLite `mode=ro` 開啟並設 `PRAGMA query_only=ON`；不呼叫 `MemorySearchStore._init_schema`、不建表、不寫 journal 或內容；寫入方法（`memory_update`／`memory_log`／`propose_team_memory`／`undo_*`／`record_conversation_message`）一律 `PermissionError("read-only memory source")`。檔案不存在、是目錄／symlink、URI／`:memory:`、缺表或不可讀，均在建立資料目錄／啟動前以固定錯誤 `invalid memory source`／`invalid memory mount` 拒絕，不降級成可寫或改掛其他路徑。
- 預設未掛載：模型工具目錄只有 `find_tool`／`use_tool`／`tool_result_read`／`create_options_card`；呼叫記憶工具得到 `unknown tool`，沒有來源開啟、舊行為不變。`check` 輸出 `memorySearchEnabled` 與 `memorySearchReadOnly`（不輸出實際路徑）；admin snapshot 只顯示 `memorySearch` 布林值與唯讀標記，不輸出內容或路徑。

### 7.2 工具與可信上下文

- 掛載時在既有 `AgentToolCatalog77` 註冊 `memory_search`（別名 `session_search`），`requiresApproval=false`（本地唯讀），參數只有 `query`、`since`、`until`、`limit`（1–100）。工具清單與結果都不含來源路徑。
- 工具實際呼叫 `memory_dispatch66.session_search` 做 schema 驗證與 `memory_search66.MemorySearchStore.session_search` 的唯讀搜尋；查詢結果再按可信上下文政策過濾，每筆結果附 `source` 與 `date`（`YYYY-MM-DD`；日誌用日誌日期，其餘用結果時間戳日期），以及 `visibility`（`self`／`self_thread`／`approved_shared`）。`total`／`returned` 以過濾後結果計算，不洩露被排除筆數或內容。
- 模型參數只能提供查詢內容與時間／筆數；`scope`、`thread_id`、`message_id`、`workspace`、`bot_id`、`path`、`source` 等一律不接受（多餘欄位回固定 `invalid search args`），不能更換身分、路徑或擴大範圍。`use_tool` 包裝呼叫仍會回到同一個 handler 與同一套限制。
- 身分與上下文由受信任宿主在 `conversation_turn128.run_conversation_turn`（新一輪）與 `ThreadReply133.resume_turn`（審批後續跑）以 `tool_context142` 綁定：workspace、bot、thread/room、trigger message；工具不從模型輸入取得這些值。模型直接 `AgentTurnRunner77.run_turn` 而沒有宿主上下文、thread/room 不存在、bot 不屬於該 thread/room、dispatch 對不上或無法判定權限時一律拒絕（`memory access denied`）。

### 7.3 政策（預設從嚴）

| 上下文 | 可檢索範圍 |
|---|---|
| 單一 bot 私聊串（一般主人對話） | 自身：該 bot 的個人記憶（`memory`）、日誌（`memory_log`）、**當前串**自身的直接／thread 對話；加上核准共用：有效團隊共用記憶（`team_memory`）與工作區共用 `about_me`。不會看到其他 bot 的個人記憶／私聊、其他串對話、房間對話、已移除團隊條目。 |
| 跨 bot 派工的隔離工作串 | **僅核准共用**（有效團隊記憶＋`about_me`）；不含任何 bot 的個人記憶、日誌、來源串或工作串私聊。 |
| 排程觸發的工作（同 bot 或跨 bot，含工作串） | **僅核准共用**；即使排程寫入原本的 bot 私聊串，該排程回合也不能檢索該串自身內容。 |
| 房間回合（`run_conversation_turn(..., room_id=...)`） | 驗證房間存在且 bot 為成員後，**僅核准共用**；不含房間公開／非公開訊息、個人記憶或其他串。 |

- HTTP 只能透過既有 owner 訊息／派工／排程路由觸發宿主；訊息／派工 body 多餘欄位（如 `workspace`、`memorySource`、`scope`）維持 400 `unexpected fields`；沒有 HTTP 記憶搜尋或工具呼叫路由。工具錯誤訊息固定（`memory access denied`、`invalid search args`、`memory source unavailable`），不包含查詢字串、來源路徑或被拒絕的記憶內文；代理回合事件只記工具名／成敗，通知內容不會包含未授權內容。
- 142 專測（`test_step142.py`，全部自建本機假資料／假模型）：兩 bot 私聊工具實際檢索後回覆、來源／日期、自身與共用可見、跨 bot／跨串／房間／工作串隔離、模型與 HTTP 無法改身分路徑範圍、跨 bot 派工／排程／房間僅共用、重啟後再查、來源檔位元組不變、唯讀寫入拒絕、預設關閉與未掛載相容、錯誤與通知不洩露內文。自測另以 `--memory-source` 掛載自建假資料並實際呼叫工具回覆、重開後仍生效。

### 7.4 142a 共用限制工作的模型上下文隔離

- 所有 WorkDispatch 派工／排程任務訊息（同 bot 既有私聊串、排程寫入私聊串、跨 bot 隔離工作串首則訊息）都帶 `deliveryId="dispatch139:<dispatchId>"`。`conversation_turn128.run_conversation_turn` 看到此受信任 delivery id 時，該回合 `history=[]`：不再把私聊串先前訊息、先前工具呼叫結果／私有回覆放進模型第一輪上下文；AgentTurnRunner 儲存的回合訊息也只有系統提示＋本次派工／排程任務，因此審批暫停後續跑、重開都仍是隔離 context。
- 工具政策仍為共用限制（僅核准共用），模型輸入從第一輪到工具回傳後續呼叫都不得出現私聊內容或先前私有工具結果；指定串仍收到同一則結果，用量／去重／重試行為不變。派工／排程完成後主人後續在同一私聊串一般對話，`history` 恢復正常包含私聊歷史，記憶工具回到自身＋核准共用政策。
- 142a 專測（`test_step142.py` 擴充至 4 tests）：以實際 `_runner` 捕捉每次模型 `messages`，驗證私聊先檢索出 `PRIMARY_PERSONAL_142` 後，同 bot 排程、同 bot 派工、跨 bot 派工工作串的每次模型輸入（含工具結果後與審批續跑）都沒有私聊內容；私聊與排程「審批後才呼叫記憶工具」皆實測（含審批待決時重開、重開後核准、通知、去重、私聊後續正常且歷史恢復）。

### 7.5 143a 房間審批用量歸屬

- `fish_usage63` 新增 nullable `room_id`（thread 列為 NULL；room 列 `thread=""` 且 `room_id=<room>`），房間模型呼叫在 `agent_loop77` 受信任 `tool_context142` 的 room context 下把 `roomId` 放進 call context，經 `CallUsageRecorder135` → `CallUsageJournal135`（新增 `room_id` 欄）→ `UsageLedger` 寫入；thread journal／帳本舊資料 migration 相容。
- `UsageLedger.list_calls` 支援 `room=`；thread 查詢只取 `room_id IS NULL`，room 查詢只取指定 `room_id`，皆固定 workspace＋member，不混同私聊、其他房間或其他 bot。`bind_room_reader` 與 `current_room_context` 按同一範圍計算 totals／currentContext：未回報維持 None／`usageReported:false`、已回報零維持 0、cache 完整度旗標保留。
- `OwnerApproval137` 的 result／decision `usage` 對房間回傳非 null（未掛 ledger 仍為 null），包含 `roomId`、`threadId:null`、`channelKind:"room"`、`member`、`calls`（每筆 workspace／member／roomId／turnId／eventId）、`currentContext`、`totals`；核准、拒絕、續跑、待批重開、decision 重送皆查得到且不雙算。
- 143a／143 專測（`test_step143.py` 擴充至 5 tests）：房間審批待批／核准／拒絕／重開／重送的 usage 數值與歸屬、與同 bot 私聊用量隔離、雙點名各 32000 字長回覆不截斷且重開不重複、帳本未知 vs 零／房間 reader／thread reader 隔離、未掛帳本相容。

## 8. 獨立宿主房間回覆（143）

- 獨立宿主（`serve_data_dir`／CLI `start`）與 `assemble_thread_host135(...)` 預設啟用房間回覆；自訂嵌入端可明確傳 `room_reply=False` 停用。`check` 顯示 `roomReplies:true`、admin snapshot 有 `room-replies` 模組。
- **觸發條件**：只接受主人 person 憑證透過 `POST /api/v1/rooms/{roomId}/messages` 送出的訊息，且 body 的 `mentionIds` **明確包含** 已加入該房間且已設定的 bot（可多個，每個各建立一件工作）。房間必須存在且未封存；被點名者不是房間成員或跨 workspace 時，原房間訊息寫入即回 403／不儲存、不建工作。只寫文字 `@bot` 而沒有 `mentionIds` 不觸發；未點名或點名未設定者不觸發。
- **防 bot 互相觸發**：bot 憑證送出的房間訊息（即使 `mentionIds` 指向其他已加入 bot）只存為 bot 訊息，不建立任何回覆工作；房間回覆以 bot 身分寫入且不帶 mention，也不呼叫 HTTP hook，因此不會自回或喚醒其他 bot。EventApi 只對通過主人驗證的 room message 呼叫 `on_room_message` hook，worker 再重驗訊息 sender、mention、成員與 bot 設定，fail closed。
- **房間上下文與記憶限制**：房間回合以 `run_conversation_turn(..., room_id=...)` 讀該房間目前話題訊息，不混入任何私聊串／其他房間；記憶工具上下文為 `channel_kind="room"`，只可檢索核准共用（有效團隊記憶＋`about_me`）。模型輸入不會有私聊內容或私有工具結果；審批後續跑亦重新綁定 room context，維持共用限制。
- **持久工作與審批**：工作佇列存於 `rooms.db` 的 `fish_room_reply_queue143`（唯一鍵 workspace/room/trigger_message/bot；狀態 pending/running/paused/done/failed/cancelled/interrupted），含 trigger message、bot、turn、model/delivery/event 狀態與回覆 messageId。若模型觸發選項卡，工作在 `paused` 等待既有 `GET /api/v1/approvals`／`POST /api/v1/approvals/{id}/decision`；approval 增加 `roomId`、`channelKind:"room"`、`threadId:null`，結果與決策回應帶 `roomId`。核准／拒絕皆由 `RoomReplyWorker143` 綁定 room context 續跑一次，續跑結果才寫入房間。
- **結果與通知**：房間回覆以被點名 bot 身分（`senderKind:"bot"`）寫入原房間；`fish_room_messages65` 新增 `delivery_id`（唯一索引），送達使用決定性 `room143:reply:<turnId>`，重複呼叫／重開不會重複寫入；寫入後讀回驗證 sender、messageId、全文。通知寫入 `fish_notifications75`（可經既有 `GET /api/v1/notifications` 查）：`room_approval_pending`（待批，含 `roomId`、`triggerMessageId`、`botId`、`turnId`、`approvalId`）、`room_reply_result`（完成或拒絕，body 為回覆全文，含 `approvalId` 與 `replyMessageId`）、`room_reply_failed`（固定失敗訊息，不洩露內文）。通知以 turn／approval／result dedup，重開不重複。
- **重啟／去重**：工作持久化；重開會把中斷 running 標 interrupted、pending 繼續處理一次、paused 待批保留可續；done 不重跑模型、不重送房間訊息、不重複通知。已送出但 worker 尚未更新佇列狀態的極窄窗口由 `room143:reply:<turnId>` 房間訊息 dedup 與事件 messageId dedup 吸收。
- 143 專測（`test_step143.py`，擴充後 5 tests）：主人明示 mention 觸發、未點名／文字 `@` 不觸發、非成員 mention 拒絕、bot 互相 mention 不觸發；房間模型輸入含房間上下文但不含私聊、工具只回核准共用；審批待決時重開再核准、結果回房間、approval/result/notifications 可查、拒絕路徑、重開不重複；pending 工作在重開後只恢復一次且再次重開不重複；雙點名 32000 字長回覆；房間用量歸屬。

## 9. 獨立宿主受權附件（144）

- **預設關閉／隔離目錄**：`init --attachments` 寫入 `"attachments": true`（config 只接受布林 true；未設定或 false＝關閉）；`start --attachments` 或 `serve_data_dir(..., attachments=True)` 可臨時啟用。資料位置固定為 `<data-dir>/attachments/vault.db` 與 `<data-dir>/attachments/vault/`（`inbox/`、`blobs/`、`outbox/`）；preflight 與 `check` 會拒絕資料目錄外的、symlink／junction 的或缺 schema 的附件區；`check` 顯示 `attachmentsEnabled`，start info／admin snapshot 顯示 `attachments`。
- **主人私聊限定**：附件工具註冊在獨立宿主工具目錄，但每次呼叫由受信任 `tool_context142` 解析：必須是 workspace 相符、已設定的 bot、`channel_kind:"thread"`、`room_id:null`、執行緒為該 bot 且 `owner_kind:"person"`／`opened_by` 為主人、trigger 訊息是主人本人送的且沒有 `dispatch139:` delivery id、且該 thread 沒有 `work_dispatch139.source_thread_id`（不是跨 bot 隔離工作串）。房間、跨 bot 私聊／派工、同 bot 排程、bot／guest 訊息、關閉或 bot 自有執行緒一律拒絕，錯誤固定 `attachment access denied`，不洩露路徑或檔名。
- **工具與參數**：
  - `file_receive {"name": "<inbox 檔名>"}`：`requires_approval=True`（159 對齊合約）；precheck 先驗參數與主人私聊 context，才產生主人審批卡；核准前不寫 vault。只從 `<data-dir>/attachments/vault/inbox` 收檔，拒絕 `/`、`\\`、`:`、控制／雙向控制字元、`.`／`..`、空或過長檔名；拒絕 symlink／junction／目錄；超過大小上限（沿用 `workspace_tools78.MAX_VAULT_FILE_BYTES`＝100MB，mount 可用 `max_file_bytes` 設更小）以 lstat 先拒絕；依 bot／workspace 以 SHA-256 去重。
  - `file_list {}`：只回此 bot／workspace 的附件 metadata；拒絕任何額外參數（含 workspace、bot、path）。
  - `file_info {"id": "<授權 ID>", "chars": 選填}`：只查此 bot／workspace 的受權 ID，回傳 metadata 與安全預覽；不接受路徑或他 bot 的 ID。
  - `file_send {"id": "<授權 ID>"}`：`requires_approval=True`；precheck 先驗參數、主人私聊 context、ID 歸屬、大小與檔名，才建立主人審批卡（args 只有 id）。核准前不寫任何訊息；核准後把附件 metadata（無主機路徑、無檔案內容）以 bot 身分寫回**原私聊串**一則附件訊息，再由模型回覆；拒絕不執行；decision 重送／重開單次執行，訊息以 `attach144:return:<turnId>:<fileId>` 決定性 dedup。
- **不開放**：沒有 `file_delete`／`file_pack`／`file_unpack`／`attach_file`（含任意 path）／外部 `file_send`／outbox 匯出／執行工具；mount 的 vault 子類也停用自動 partial 清理與 delete／pack／unpack／export；回傳只寫原私聊串的附件訊息（`fish_thread_messages65.attachments_json`，讀 API 回 `attachments:[{id,name,size,sha256,kind,mime,label}]`），不寫 outbox、不送其他串／房／bot。
- **錯誤／不洩露**：工具錯誤固定訊息；附件 ID／名稱／預覽只回傳 metadata 與安全的預覽，不包含資料目錄、inbox 或檔案路徑；`get_thread_messages` 與訊息分頁對附件訊息輸出結構化 `attachments`。
- 144 專測（`test_step144.py`，4 tests）：預設關閉無工具／不建目錄；啟用後收取／列出／資訊／審批回傳流程、重開待批續跑、重送不重複、完成重開讀回、拒絕不執行、額外 path／未知刪除工具拒絕；跨 bot、房間、跨 bot 派工、同 bot 排程、bot 自有串與 room context 直接拒絕；路徑穿越、絕對路徑、過長／控制／RLO 檔名、symlink／junction、超大稀疏檔、重複內容去重、vault 破壞性方法停用、outbox 維持空、無主機路徑洩露。

### 9.1 唯讀行事曆工具（147）

- **設定與預設**：`init --calendar-config calendar.json` 把驗證後的設定寫入 `config.json` 的 `calendar` 欄位；未指定或 `"enabled": false` 時完全關閉（不註冊工具、`config.json` 不新增 `calendar`）。JSON 只接受下列欄位，禁止多餘欄位：

  ```json
  {
    "enabled": true,
    "endpoint": "http://127.0.0.1:9100/calendar/v3",
    "credentialRef": "env:FISHHUB_CALENDAR_TOKEN",
    "calendars": [
      {"id": "primary", "title": "主要行事曆"},
      {"id": "work@example.test", "title": "工作行事曆"}
    ],
    "timeoutSeconds": 5.0,
    "maxResults": 50
  }
  ```

  - `endpoint` 只接受 `http`／`https` 且主機必須是 loopback IP 字面值（`127.0.0.0/8` 或 `::1`）；拒絕使用者資訊、query／fragment、`..`、外部網域或 `localhost` 名稱。宿主以固定端點加既有的 Google Calendar v3 路徑（`/users/me/calendarList`、`/calendars/{id}/events`）呼叫；傳輸只允許 `GET`、不跟隨 redirect、不使用代理、回應大小沿用 `google_calendar80.JSON_LIMIT` 上限，認證標頭只存在單次連線記憶體。
  - `credentialRef` 只接受 `env:[A-Za-z_][A-Za-z0-9_]{0,63}`，值在真正呼叫時才從 `os.environ` 讀取；缺少環境變數回固定 `token_unavailable`，不送任何 HTTP 請求，不重試。憑證實際值不寫入 `config.json`、日誌、事件、通知、錯誤或工具結果；事件內容若回顯憑證會由既有 `google_calendar80` 與工具的二次去識別遮蔽為 `［已遮罩］`。
  - `calendars` 為 1–20 個 `{"id","title"}` 的主機白名單；模型只能使用白名單內的 `calendar_id`，且 `calendar_list` 只回傳白名單內、遠端也存在的行事曆（依設定的順序），不會露出遠端其他行事曆。
  - `timeoutSeconds` 允許 0.05–60 秒（預設 10）；`maxResults` 允許 1–250（預設 50），模型每次查詢不得超過此上限。
- **工具**：`calendar_list {}`（無參數）與 `calendar_events {"calendar_id"?, "time_min", "time_max", "max_results"?}`；兩者皆 `requiresApproval=false`（唯讀）。時間可為 `YYYY-MM-DD` 或含時區 ISO datetime，沿用 `google_calendar80` 轉為 Asia/Taipei；事件輸出包含 `id`、`title`、`notes`、`location`、`start`、`end`、`all_day`，`start`／`end` 一律為 `+08:00` ISO 字串，全天事件 `all_day=true` 且起訖為台北午夜（結束日為排他）。`calendar_events` 省略 `calendar_id` 只在僅設定一個行事曆時有效。任何多餘欄位（`account`、`credentialRef`、`token`、`path`、`endpoint`、`url`、`headers` 等）固定回 `invalid calendar request`，不會發出請求。
- **主人私聊限定**：每次工具呼叫以受信任 `tool_context142` 解析，必須是 workspace 相符、已設定的 bot、`channel_kind:"thread"`、`room_id:null`、執行緒由主人以 person 開啟且未關閉／封存、trigger 訊息由主人本人送出且不是 `dispatch139:`、且該 thread 沒有 `work_dispatch139.source_thread_id`。房間 mention、跨 bot 隔離派工工作串、同 bot 排程（即使寫在主人私聊串）、bot 自有串、關閉／封存串與沒有可信上下文一律拒絕，固定錯誤 `calendar access denied`，不洩露端點、白名單、路徑或內容。
- **唯讀邊界**：沒有 `calendar_create`／`calendar_update`／`calendar_delete` 等工具，也不暴露 `google_calendar80` 的 `sync`／`fetch_ics`／`run`；傳輸層與適配器都只送 GET。401 回 `unauthorized`（含 `status:401`）、429 回 `rate_limited`（含 `status:429` 與可解析的 `retryAfter` 秒數，不自動重試）、逾時回 `timeout`、連線／格式問題回固定代碼，錯誤不含回應內文或憑證。
- **重啟一致**：`calendar` 設定隨 `config.json` 持久化；`check` 重驗；`serve_data_dir` 每次啟動重建掛載。`test_step147.py` 以真實 CLI init／check 與 `serve_data_dir` 啟停兩次驗證 config 位元組不變、重啟後工具仍可用、事件與訊息 API 無端點／資料目錄／憑證洩露、資料目錄全檔掃描不到憑證值。
- **147 專測（`test_step147.py`，4 tests）**：全用本機 loopback 假 HTTP 行事曆服務（正常分頁、空清單／空事件、401、429＋Retry-After、逾時、UTC／紐約時區與台北全天事件）與本機假模型；涵蓋預設關閉、設定驗證（非 loopback、非 `env:`、重複／過多行事曆、越界 timeout／maxResults）、主人私聊工具流程、模型越權參數與未知寫入／刪除工具、房間／跨 bot 派工／同 bot 排程／bot 自有串拒絕、憑證不回顯與不外洩、重啟設定一致。僅使用假資料與假服務，未連真實 Google 帳號、正式資料或真憑證。

**147 限制**：`endpoint` 目前只允許本機 loopback，因此尚未接真實 `https://www.googleapis.com` 或 OAuth 流程；`google_calendar80.UrllibTransport` 的公開網際網路路徑未暴露。沒有行事曆同步游標、iCalendar（ICS）匯入、寫入／刪除事件、自動重試 429／5xx、事件通知或背景輪詢；`calendar_list` 只列出主機白名單內且遠端存在的行事曆。所有驗證僅以本機假 HTTP 行事曆服務完成，真實 Google API 的配額、認證、TLS 與格式差異尚未實測。

## 10. 記憶寫入與共用提案審核（146）

### 10.1 設定與儲存

- 預設關閉：`config.json` 無 `memoryWrite`、不建立 `state/memory.db`／`state/memory_proposals.db`、工具目錄仍只有既有 4 個內建工具（或 142 搜尋工具）；`memoryWrite` 只接受嚴格布林 `true`，與 `memorySource` 互斥；`init --memory-write` 寫入 `"memoryWrite": true`。
- 可寫記憶沿用 `memory_search66.MemorySearchStore` schema（含 `fish_mem_entries66`／`fish_mem_logs66`／`fish_team_mem66` 等表）；提案另存獨立 SQLite `state/memory_proposals.db` 的 `fish_memory_proposals146` 表（pending／approved／rejected／withdrawn、提案者、內容、指紋、決定者、決定時間、備註、套用修訂 ID、撤回修訂 ID）。兩者都只在 `<data-dir>/state/`，preflight／check 驗證存在、非 symlink／junction、schema 完整；HTTP 與工具結果不輸出任何路徑。
- 啟用時自動同時掛載 142 `MemoryMount142`（以 `mode=ro` 讀同一份 `state/memory.db`）與 146 `MemoryWriteMount146`（唯一可寫入口），因此核准結果與 142 搜尋天然整合，不需要複製資料。

### 10.2 寫入工具與權限（`memory_write146.py`）

- `memory_update`：只允許既有個人記憶動作 `append`／`replace`／`supersede`／`remove`／`forget`，參數只接受既有 `action`／`text`／`old_text`／`scope`／`until`；`prefer` 在 146 直接拒絕（`shared memory requires owner approval`），因為它會寫入工作區共用 `about_me`。私人 `forget` 以 `include_about_me=False` 呼叫既有的 `MemorySearchStore.memory_update`（既有預設行為不變），只刪自己的私人記憶與建立自己的 tombstone，不會影響共用偏好。
- `memory_log`：只接受 `{"text"}` 單行日誌，寫入呼叫 bot 自己的 `fish_mem_logs66`。
- `propose_team_memory`：只接受 `action`（save／forget）、`kind`（person／place／decision／term）、`name`、`detail`、`aliases`（最多 8）、`key`；沿用既有長度／秘密樣式檢查；**一律只寫 pending 提案，不改 `fish_team_mem66`**。回傳給模型的收據只有 `proposalId`／`status`／`action`／`kind`／`deduped`，不含內文 detail／name／aliases，避免工具結果把審核卡內容回顯到共用或房間回覆。
- 所有身分與範圍來自受信任 `tool_context142`＋重用 142 的 `MemoryMount142._resolve_context()`：模型多傳 `workspace`、`botId`、`bot_id`、`path`、`threadId`、`proposalId` 等欄位一律 `invalid ... args` 拒絕；`use_tool` 包裝亦同。私人寫入（`memory_update`／`memory_log`）只在 `channel_kind="thread"`、該串屬於呼叫 bot、不是跨 bot／同 bot 派工或排程工作串、不是房間的 `private` 模式允許；房間、派工、排程工作串的 `shared` 模式一律 `memory write denied`，只能呼叫 `propose_team_memory` 提案共用。無法判定上下文一律拒絕；錯誤字串固定，不含路徑或內容。

### 10.3 主人審核卡 API（僅主人 person token）

- `GET /api/v1/memory-proposals?status=pending|approved|rejected|withdrawn|all`：列出本 workspace 審核卡（預設 pending），回 `count`、`pendingCount`、`proposals`；卡片欄位：`proposalId`、`cardType:"memory_proposal"`、`status`、`action`、`kind`、`name`、`detail`、`aliases`、`key`、`proposerBotId`、`originMode`（private／shared）、`createdAt`、`updatedAt`、`decidedAt`、`decidedBy`、`decisionNote`、`appliedRevisionId`、`withdrawnAt`、`withdrawnBy`、`withdrawalRevisionId`。
- `GET /api/v1/memory-proposals/{proposalId}`：取單張卡；格式不合 400、不存在 404。
- `POST /api/v1/memory-proposals/{proposalId}/decision`：body 只接受 `{"decision":"approve|reject|withdraw","note"?:...}`。對 pending：`approve` 才呼叫 `MemorySearchStore.propose_team_memory` 套用（save／forget），`reject` 只標 rejected，`withdraw` 取消待審提案；對已核准的 save 卡再傳 `withdraw` 由主人撤回共用條目（以 store-level forget 套用並記錄撤回修訂 ID，狀態轉 withdrawn）；已決定／已撤回卡重傳回 409 `proposal already decided`。`note` 最多 1000 字、可含換行／tab，其餘控制字元拒絕。
- 權限：未帶 token 401；非主人 person、訪客與任何 bot token 403 `forbidden`；回應不含內文或路徑；未啟用 146 時路由維持 403／404／405，不暴露模組。審核卡不寫入 notifications／房間／共用訊息；工具回傳收據也不含卡片內文。
- 持久與去重：待審提案存 SQLite，重開後仍在；同一 workspace＋提案者＋內容＋entry key 以 SHA-256 指紋去重，pending 重送回同一 `proposalId` 且 `deduped:true`，已核准且仍有效（save 條目仍啟用且內容一致／forget 條目仍停用）的重送也回原卡，不新增列；pending 另有唯一部分索引避免併發重複。被拒絕／撤回後可重新提案。
- 與 142 整合：pending 不在 `fish_team_mem66`，142 搜尋（`memory_search`／`session_search`）不論私聊或共用模式都搜不到；核准後 `fish_team_mem66` 才生效，兩個 bot 都搜得到且有 `source:"team_memory"` 與日期；撤回（主人 withdraw 或核准 forget 提案）後 `active=0`，不再被搜到。提案內文不會出現在其他 bot 的 `memory_search` 結果、`GET /api/v1/memory-proposals`（403）、通知或房間／派工回覆中。
- 146 專測（`test_step146.py`，3 tests，全部本機隔離假資料／假 loopback 模型）：預設關閉與 config／CLI 驗證；私人記憶／日誌寫入與自身可見、他 bot 不可見；模型越界參數／`prefer`／秘密樣式拒絕；共用提案待審不可搜尋、主人卡完整、bot token 403、重送去重、待審重開保留、核准後可搜尋、拒絕／撤回／forget 提案生效、核准後重開仍在；派工／排程／房間私人寫入拒絕、共用提案可審核且卡片與內文不洩露；個人 forget 不動共用 about_me。

## 11. 主人審批時序（138a）與 UTF-8

- 子程序與管線雙端明訂 UTF-8；`fishhub138.py`／`selftest138.py` 啟動重設 stdio 為 UTF-8 strict；子程序 `-X utf8 -B` 並帶 `PYTHONUTF8=1`、`PYTHONIOENCODING=utf-8`；`subprocess` 的 stdin／stdout／stderr 明確 UTF-8 strict。
- `GET /api/v1/approvals?status=pending` 只在 job 已 `paused` 且 turn `awaiting_approval` 時露出；直接送出決定會等待 `ThreadReply133.wait_turn_ready` 確認 paused／終結才決定與續跑，逾期 409 `approval not ready`，只執行一次。
- 138a 專測以 Event 閘門重現 pending 先於 paused 並立即核准／拒絕。

## 12. 一鍵離線自測

```powershell
python selftest138.py
```

自測只用本機暫存資料與**兩個獨立程序的不同本機假模型**（primary／worker），29 步：初始化（安全主人輸入、第二 bot、每 bot `--bot-model`、`--memory-write` 隔離可寫記憶 store、`--attachments` 隔離附件；再寫入 142 搜尋假 fixture）→ 檢查（含 `memorySearchEnabled`、`memorySearchReadOnly`、`memoryWriteEnabled`、`attachmentsEnabled`、`roomReplies` 且不輸出磁碟路徑）→ 建立離線房間與附件 inbox 假檔 → 啟動（僅回環）→ 同庫重複啟動拒絕 → 主人登入 → 發訊 → 待批 → 核准 → 回覆原串 → 結果與同串用量 → 正常停止 → 重開讀回 → 再對話 → **PRIMARY 來源串跨 bot 派工 SECOND（隔離工作串、結果以可信宿主回橋原串一次、結構化 metadata、主副模型與用量分開）→ 重送去重／衝突／未設定目標拒絕／未帶 token 拒絕 → 正常停止 → 重開讀回派工與原串回橋 → 排程：建立 cron（Asia/Taipei 09:00）暫停→恢復→再暫停、查詢、建立一次性（近未來 1.5 秒）→ 等實際到時觸發 SECOND、結果回指定串、通知可查、一次性停用、cron 維持暫停、用量不雙算 → 重開後模型呼叫已掛載記憶工具，回覆含自身與核准共用、來源與日期，其他 bot 私密內容不在回覆、來源檔雜湊不變 → 主人房間明確點名主要 bot，bot 以房間上下文只回核准共用內容 → 主人新私聊觸發記憶寫入鏈（`memory_update` 個人記憶 → `memory_log` 日誌 → `propose_team_memory` 共用提案），待主人審核卡核准前 `memory_search` 只見私人記憶／日誌、核准後才見共用條目且附來源日期 → 主人新私聊以 `file_receive` 收取假附件、審批後 `file_send` 只回原串一則附件訊息、無主機路徑洩露 → 正常停止**。自測掃描主人密碼與 admin token 不在檔案／輸出；暫存目錄保留供檢查，不刪除；147／148／149 另由 `test_step147.py`／`test_step148.py`／`test_step149.py` 專測。

自測以乾淨解壓驗證 `python -B selftest138.py`、`python -B -X utf8 selftest138.py`、`PYTHONUTF8=1 python -B selftest138.py` 三模式；假時鐘排程細節另由 `test_step141.py` 確定性覆蓋。

## 資料目錄內容

- `config.json`：非祕密設定（workspace、主人、`bot`／`bots` 含可選 `modelProfile`、loopback host/port、安全政策、模型 profiles、用量／審批、146 可選 `memoryWrite`、147 可選 `calendar`、148 可選 `push`）。不含通關密語或金鑰。
- `state/team.db`：TeamGov／登入／主人 scrypt hash+salt／workflow69 版本與 pause／workflow71 marker。
- `state/rooms.db`：對話串、訊息（`fish_thread_messages65.bridge_json` 結構化回橋 metadata、`fish_thread_messages65.attachments_json` 原串附件回傳 metadata、`fish_room_messages65.delivery_id` 房間回覆去重）、thread reply queue、`fish_room_reply_queue143` 房間回覆持久佇列。
- `state/agent.db`：審批與 agent turns。
- `state/notifications.db`：`fish_notifications75` 持久化通知（141 排程／審批／結果通知）＋148 推播狀態 `fish_notify_push148`（狀態、嘗試次數、下次退避時間、固定錯誤代碼；不存推播內容）。
- `state/triggers.db`：`fish_triggers64`、`fish_trigger_fires64`（141 重用排程模組）＋`fish_schedule_threads141`（排程→指定串綁定）＋`fish_schedule_approvals141`（排程派工→審批 ID 對應，跨重開保留）。
- `state/precheck/`：148 選用前置檢查旗標檔目錄（`flag_file_nonempty` 只讀此目錄單層一般檔，不由程式自動建立）。
- 記憶來源（142 可選，**不在資料目錄自動建立**）：由可信主人以 `--memory-source` 指向外部本地唯讀 SQLite（`MemorySearchStore` schema 的自建假資料或未來受控來源）；資料目錄只保存非祕密路徑設定。`memoryWrite` 啟用時改在資料目錄內建立 `state/memory.db`（可寫記憶，142 以唯讀開啟搜尋）與 `state/memory_proposals.db`（146 提案與審核卡）；兩者不可與外部 `memorySource` 混用。
- `attachments/`（144 預設關閉，僅 `--attachments`／`attachments:true` 時建立）：`vault.db`（`vault_files78` metadata）與 `vault/`（`inbox/` 受控收件匣、`blobs/` 以 SHA-256 儲存、`outbox/` 不由 144 工具寫入）；全部位於資料目錄內，拒絕 symlink／junction。
- `state/events.db`、`state/usage.db`、`state/usage_journal.db`、`state/collab.db`、`state/dispatch.db`（139a 欄位遷移，保留舊資料）。
- `fishhub.lock`、`run.json`、`stop.request`：OS 鎖、非祕密執行狀態與停止請求（保留，不刪檔）。

## 後端功能清單（已接入／只存在模組／尚缺）

### 已接入獨立啟動

- **本機 HTTP 宿主**：SessionDaemon112／EventApi93（loopback、Host allowlist、bearer、SSE、訊息／事件去重）；主人登入、owner person token、房間／對話串建立列表管理、owner_reads；state provider 未提供時 `/api/v1/state` 仍 501。
- **多 bot 與每 bot 模型**：bots 設定註冊 TeamGov／房間／CollabStore；`model_settings140` 每 bot 隔離 ProviderRegistry（有 `modelProfile` 只用該 profile；無設定沿用全域 profiles failover）；`PerBotModel140` 依 call_context botId 分派；用量依 bot／thread 歸屬；HTTP 不能選模型；外連政策一致。
- **工作派工與跨 bot 隔離**：主人 dispatches 入口；TeamGov、CollabStore／collab_dispatch68、WorkflowHost／workflow69；同 bot 直接、跨 bot 隔離工作串、可信宿主回橋一次（結構化 metadata、正文全文 32000、讀回驗證後才 delivered、失敗可查、只重試送達、不雙算）、重送、審批、重啟、權限隔離。
- **排程與通知（141）**：`triggers64` 一次性與 IANA 時區 cron 排程（主人建立／查詢／暫停／恢復）、fire claim 與持久去重、到時建立指定 bot 工作並回指定串；`daemon_host75.NotificationStore75` 持久化 `schedule_fired`／`approval_pending`／`result`／`schedule_failed` 通知，主人查詢／已讀、重開去重、停用不觸發；可注入假時鐘；主人專用權限隔離。
- **記憶搜尋與工具派發（142）**：`memory_host142` 可選本地唯讀記憶掛載、`tool_context142` 可信回合上下文、`AgentToolCatalog77` 註冊 `memory_search`／`session_search`、重用 `memory_search66` 搜尋與 `memory_dispatch66` 驗證；私聊自身＋核准共用、派工／排程／房間僅核准共用；來源與日期回傳；只讀（`mode=ro`＋`query_only`）；身分／路徑／範圍由宿主固定；預設關閉、未掛載相容。
- **共用限制工作的模型上下文隔離（142a）**：`dispatch139:` 派工／排程訊息（同 bot 私聊串、排程、跨 bot 隔離工作串首則）以空白歷史起始，私聊訊息與私有工具結果不進模型任何一輪（含審批續跑／重開）；指定串結果、用量、去重不變，私聊後續恢復正常歷史。
- **獨立房間回覆（143）**：主人 person 明確 `mentionIds` 點名已加入且已設定 bot 才觸發；成員／房間／設定重驗；bot 訊息不觸發且回覆不帶 mention；房間上下文隔離、記憶僅核准共用；`RoomReplyWorker143` 持久佇列在 `rooms.db`、審批／拒絕／結果／通知（`room_approval_pending`／`room_reply_result`／`room_reply_failed`）、重啟 pending 恢復與 paused 待批續跑、決定性送達 id 去重；`CompositeReplyWorker143` 與既有 `OwnerApproval137` 接力。
- **房間用量歸屬（143a）**：`fish_usage63.room_id` 與 `call_usage135.room_id` 精確按 workspace／room／bot／turn 記錄；`OwnerApproval137` 房間審批 result／decision `usage` 非 null、核准／拒絕／續跑／重開／重送去重、未知與零差異、與私聊／他房／他 bot 隔離、未掛帳本相容。
- **受權附件工具（144）**：`attachment_host144.AttachmentMount144` 以 `workspace_tools78` 的 `AttachmentVault78`（無自動刪除／破壞性子類）隔離掛載；`file_receive`／`file_list`／`file_info`／`file_send` 僅主人私聊、只收受控 inbox 檔名或受權 ID、原串附件回傳 dedup；`file_receive`／`file_send`（審批）；預設關閉；跨 bot／房／排程／房 context 拒絕；159 起 workspace 唯讀、工具 Schema 完整、handler 錯誤回 dict、close 後回 `closed`。
- **記憶寫入與共用提案審核（146）**：`memory_write146.MemoryWriteMount146` 預設關閉；`memory_update`／`memory_log` 只寫呼叫 bot 自己的私人記憶／日誌（私人 forget 不動共用 about_me、`prefer` 拒絕）；`propose_team_memory` 只寫待審提案；房間／派工／排程僅提案共用；`GET/POST /api/v1/memory-proposals...` 僅主人 person token，可核准／拒絕／撤回（含 forget），核准才寫入 `fish_team_mem66` 並被 142 搜尋看到；待審持久化、重送去重、bot 與他 bot 隔離、卡片內文不進通知／房間／其他 bot 搜尋。
- **唯讀行事曆工具（147）**：`calendar_host147.CalendarHostMount147` 重用 `google_calendar80.GoogleCalendar80`，以受信任 loopback GET 傳輸與 `env:` 憑證掛載 `calendar_list`／`calendar_events`；預設關閉，僅主人私聊，房間／跨 bot 派工／排程／bot 自有串拒絕；模型不能指定帳號、憑證、端點或主機路徑；事件固定 Asia/Taipei，含跨時區與全天事件；不開放寫入／刪除。
- **對話到回覆**：ThreadReply133 持久化佇列、主人訊息觸發、送達驗證、事件補發、同庫單一 worker 鎖、pending 重排、paused 復原、多 bot 白名單。
- **模型供應商串接（145）**：`provider_host145.ProviderRouter145` 重用 ProviderRegistry／model_security136；每 bot 獨立模型設定經 `build_bot_registries140` → `build_per_bot_model140` → `HostModel134`；OpenAI 相容 HTTP SSE 串流（UTF-8 跨 chunk、chunked、JSON 退回）、每候選有限重試與指數／Retry-After 退避、逾時、斷線／串流不完整重試、32,000 字回覆（32,001 以 `reply_too_long` 拒絕）；成功呼叫只寫一筆用量；`keyRef: env:NAME` 呼叫當下才讀環境憑證，回執／嘗試／錯誤／事件／通知／API／設定／日誌全去識別；模型設定與 provider 參數只來自主人 `config.json`／受信任 CLI，HTTP 不能選模型或改設定；省略 `--models` 預設為無網路、無憑證的 OfflineFakeModel145。
- **模型安全／用量**：ProviderRegistry／HostModel134／providers29 loopback 預設與 HTTPS 精確 allowlist；UsageLedger／逐次 receipt／journal／context／快取未知與明確零區分／同串同 bot 歸屬。
- **派工建立競態修正（145）**：`WorkDispatch139._finish_creation` 一律在既有 `_create_lock` 內執行，避免排程通知同步在建立中同時觸發第二次建串／重複模型回覆。
- **排程進階與通知推播（148）**：`ScheduleService148` 新增 interval／limit_reset（快照由受信任宿主注入）、主人限定 update／delete／run、內建前置檢查 allowlist（`flag_file_nonempty`／`always_send`／`always_skip`）；無喚醒記 `noop` 不派工、不呼叫模型、不記用量；保留停機只補一次。`NotifyPush148` 預設關閉，本機假 webhook 僅 loopback，有限重試與持久指數退避、勿擾時段、重啟不重送已送達／已耗盡；推播只送最小摘要欄位，不讀通知內文或憑證。
- **前景監督程序（149）**：`supervisor149.py` 提供健康檢查／有限退避重啟／正常停止／日誌輪替／狀態檔；不註冊系統服務，Windows 服務範本僅文件與模板。
- **主人審批**：OwnerApproval137 待批／詳情／核准／拒絕／續跑原串／結果／同串用量；138a pending→paused 一致性；跨身分拒絕、重送不重跑、重啟續跑、失敗收尾。
- **獨立啟動與維運**：fishhub138.py CLI（init／owner-init／check／status／set-bot-model／start／stop／self-test）、安全主人初始化、資料目錄初始化／唯讀 preflight、OS 跨程序鎖、狀態／停止、UTF-8 雙端子程序自測。
- **管理員備援**：可選 `FISHHUB138_ADMIN_TOKEN` 啟用 admin91 health／snapshot／reload（snapshot 顯示每 bot 模型綁定與 schedules 狀態，不含憑證）。

### 只存在模組（尚未接入獨立啟動）

- **舊 hub／inbox／steps 工作派工／工作流**：core.Hub、worker53、service54、results57、inbox85、inbox_host86、startup88／startup89 舊復原 daemon；不建立 jobs／inbox worker，admin abort／舊 jobs snapshot 無資料。
- **排程進階（148 後尚餘）**：148 已接入 schedule（once／cron／interval）與 limit_reset（需受信任宿主注入快照）、script 內建 precheck、run_now／update／delete API；尚未暴露 app_event、webhook kind、任意腳本、`daily`／`weekly`、`trigger_dispatch64` 完整工具介面、overlap queue／timeout、`run_on_startup`、週期 trigger 狀態查詢。limit_reset 未接真實額度來源（不碰妮莫／正式資料）。
- **通知進階（148 後尚餘）**：NotificationStore75 已接入主人查詢／已讀、排程通知與可選本機假 webhook 推播；舊 daemon_host75／SessionDaemon 的其他通知 API、舊 headless daemon／webhook／trigger daemon 執行器未作為獨立背景服務啟動；無真實郵件／手機／遠端推播、無推送通道管理 API。
- **協作進階**：collab68 burst／consult／rework／files／group／多目標等 coordinate 參數尚未暴露；目前只用單一目標排程／派工子集合。TeamGov 治理（提案、模板、角色團隊設定、模型設定 API）無獨立管理入口；模型選擇只在受信任 init／set-bot-model／config。
- **工作流進階**：WorkflowHost／workflow69 已用於派工版本化查詢與 emit 模板；通用 workflow_edit／自訂工作流編輯／pause 恢復 API 尚未獨立暴露。
- **記憶進階／排程等待／其他工具**：146 已接入 `memory_update`／`memory_log`／`propose_team_memory` 子集，147 已接入唯讀行事曆工具；`undo_memory`／`undo_team_memory`／`record_conversation_message` 與 `memory_search66` 其他管理介面未暴露；waits58／toolwaits60、商業工具 handler、browser_tools79、mcp_hub76、read_bridge79、workspace_tools78 其他功能（資料沙盒／打包解壓／刪除／outbox 匯出）、toolbox.py 仍為模組，無獨立 CLI 設定或憑證；requires_approval 自訂工具未從設定載入。
- **房間進階／身分／通知**：EventApi 基本房間／手動管理與 143 主人 mention 房間回覆已接入；inbox 自動房間派工、bot 自主互聊／未點名回覆、房間工具（打字、按鈕等）未接；只初始化一位主人與設定 bots，其他 person／guest 管理與登入碼簽發未接（測試直接簽發 token）；migrate73 未接。

### 尚缺

- 系統服務註冊（Windows 服務／systemd）；149 已提供前景 supervisor 與 Windows 工作排程器／WinSW 範本，但未實際安裝或註冊服務。
- 多主人／多 workspace 執行期管理；一資料目錄一位主人、一 workspace、多 bot；每 bot 模型／設定需停止重啟，無熱載入；無 per-bot 配額／費率／獨立金鑰設定 UI。
- **真實外部供應商仍未實測**：本步僅以本機 loopback 假 HTTP 供應商（自建 SSE／JSON、429、逾時、斷線、32,000 字）驗證；各家真實 OpenAI 相容格式差異、TLS 憑證、實際 429/Retry-After 行為、真實用量欄位、費率／配額／限流與真實金鑰輪替都尚未連外驗證。
- **串流只到宿主內部**：SSE 在宿主內累積成完整回覆後才寫入對話串／回橋，沒有逐 token 推送給主人前端或 SSE 輸出；重試與等待退避在單一模型呼叫執行緒內同步進行（會阻塞該 worker 的下一則佇列），沒有獨立重試佇列或斷點續傳；沒有完成回執的失敗嘗試不記用量（供應商若已計費仍待帳務核對）；沒有 per-bot 費率／成本／配額控制。
- **離線假模型僅供冒煙**：固定回覆、不呼叫工具、不解析內容，回報未提供用量（帳本記為未回報而不是 0）；需要工具或審批流程時仍以本機假 HTTP 供應商／模擬伺服器驗證。
- 對外 HTTP／TLS 暴露、前端 Home #41、語音／附件／圖片、協作進階 UI、通用工作流編輯、完整工具套件。
- 142 只支援由可信主人明確掛載的本地唯讀記憶 SQLite（`MemorySearchStore` schema），不直接接真實 Mnemosyne 目錄或正式記憶；「核准共用」定義為有效 `fish_team_mem66` 團隊共用條目與工作區 `about_me`，不含房間公開訊息或個人記憶。房間回合政策由 143 的 `RoomReplyWorker143` 經 `run_conversation_turn(..., room_id=...)` 執行。
- 143 房間回覆只由主人 explicit `mentionIds` 觸發，未點名／文字 `@`／bot 訊息／非成員／未設定 bot 都不回、不建工作；不支援 bot 互相對話或自主插話。房間審批／結果的 `usage`（143a 起）以 workspace＋room＋member 彙總當日用量，calls 各自帶精確 turnId；未掛 ledger 時仍為 null。房間回覆不寫入 thread reply queue，而是 `fish_room_reply_queue143`。
- 144 附件工具僅主人私聊且非排程／派工使用；`file_receive` 只從 `<data-dir>/attachments/vault/inbox` 以檔名收取，模型不能指定主機路徑；沒有任意下載二進位內容的 HTTP 路由，附件回傳以原私聊串的結構化 `attachments` metadata 表示（檔案由收件匣進 vault、SHA-256 去重、大小上限沿用 100MB、檔名清理最多 180 字元）；不開放刪除、打包解壓、執行或外部傳送。附件工具預設關閉，須 `--attachments`／`attachments:true` 或可信 host mount。
- 146 只支援隔離資料目錄內的 `MemorySearchStore` 格式記憶 DB 與內建提案表，不接真實妮莫／正式記憶，也沒有跨主機審核同步或推播審核卡；提案核准／撤回以單一宿主程序為準；`undo_*`、工作區 about-me 管理、自訂記憶到期批次清理等未暴露；祕密樣式沿用既有 `memory_search66` 偵測（模型輸出上游若已把憑證改寫為 `[REDACTED]`，寫入的是遮罩文字，不是原憑證）。
- 147 行事曆工具目前只支援受信任設定的本機 loopback 假 HTTP 端點（尚不接真實 Google OAuth／`https://www.googleapis.com`），且只提供 `calendar_list`／`calendar_events` 唯讀查詢；無同步游標、ICS 匯入、事件寫入／刪除、429 自動重試、通知或背景輪詢。憑證僅接受 `env:NAME`，缺環境變數時固定 `token_unavailable`；不提供執行期更換端點、憑證或行事曆白名單的 API（須改受信任 `config.json` 並重啟）。
- 148 推播僅本機 loopback 假 webhook 通道，未接真實外部推送供應商；重試在排程 tick 中每次至多嘗試一次（背景每 0.05 秒 poll），沒有獨立推播 worker 或立即喚醒佇列；`sent` 狀態寫入前的極窄崩潰窗口可能重送（通道可用 notificationId 去重）；推播只送通用摘要與識別碼，不送內文。前置檢查只有三個內建 allowlist，`flag_file_nonempty` 只讀 `state/precheck/` 單層檔；limit_reset 需由受信任宿主注入快照，正式 CLI 尚無額度來源設定。
- 自動更新、備份還原／搬移 CLI；自測與流程保留暫存資料，不自動刪除。

## 13. FishHub V1.0 整合（146＋147＋148＋149）

- 本版以 step145 封包為基線，依序整併 146、147、148、149；四個模組、測試、文件與範本全數保留，未刪測試、未放寬斷言。
- 共用檔（`fishhub138.py`、`fishhub_standalone138.py`、`host_assembly135.py`、`eventapi93.py`、`README_138_zh_TW.md`）採聯集式合併；`manifest.json` 於整合後重新產生並涵蓋全部檔案。
- 149 supervisor 的就緒事件改為先寫入 `phase:"child_running"` 狀態再輸出 `child_started`，消除事件與狀態檔之間的競態；不改變行為契約。
- `FISHHUB_VERSION` 定為 `fishhub-v1.0`、`SUPERVISOR_VERSION` 定為 `fishhub-supervisor-v1.0`；封包與補丁名稱改為 FishHub V1.0。
- 完整衝突點、解法與驗證證據見 `REPORT_V1.0_zh_TW.md`。
