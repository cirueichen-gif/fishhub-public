# FishHub #40 第 162 步｜單一行事曆可寫工具

基準：`main` `a55c05f`；分支 `step162`。未 push、未打 tag、未動 `main`。

## 目的與範圍

- 沿用「預設關閉、只由受信任 host 設定開啟」的行事曆政策。`enabled: true` 且 `calendars` 恰好一本時，除了既有 `calendar_list`、`calendar_events` 外，再開放三個寫入工具：
  - `calendar_create_event`
  - `calendar_update_event`
  - `calendar_delete_event`
- 所有寫入只打設定中的那個 `calendar id`；模型若傳 `calendar_id`，必須等於唯一設定的 id。
- 為了不修改既有 `test_step147`／`test_google_calendar80`／`test_step159`，多重日曆的舊設定維持唯讀（fail closed）：`calendars` 超過一本時不註冊寫入工具，`check_data_dir` 仍回 `calendarReadOnly: true`。本步已拍板全家只用一本，新設定使用單一日曆即為可寫。

## 實作

### `google_calendar80.py`

- 新增 `GoogleCalendar80.create_event(calendar_id, start, end, *, title="", notes="", location="", created_by=..., all_day=None)`：
  - 驗證日期／帶時區時間、文字長度與控制字元；結束必須晚於開始。
  - 建立時寫入 `extendedProperties.private.fishhubCreatedBy = <created_by>`。
- 新增 `update_event(calendar_id, event_id, *, title=None, notes=None, location=None, start=None, end=None, actor=None, principal_owner=False)`：
  - 先 `GET` 該行程，檢查 `extendedProperties.private.fishhubCreatedBy`。
  - 沒有標記、或標記不是 `actor`，回固定錯誤碼 `not_owned`，不送 `PATCH`。
  - `principal_owner=True`（只由受信任 context 傳入）可改任何行程。
  - PATCH 前保留原有 `extendedProperties.private` 內容，標記不遺失。
- 新增 `delete_event(calendar_id, event_id, *, actor=None, principal_owner=False)`：同樣先 `GET` 驗標記；通過才送 `DELETE`。
- `run()` allowlist 加入 `create_event`／`update_event`／`delete_event`；其餘動作仍 `denied`。
- 寫入失敗代碼沿用既有映射（`unauthorized`／`forbidden`／`gone`／`rate_limited`／`upstream_error`／`http_error` 等），加上 `not_owned`／`bad_time`／`bad_args`。
- 預設 `UrllibTransport` 維持 GET-only（既有測試不變）；`LoopbackCalendarTransport147` 負責對設定的本機端點執行寫入。

### `calendar_host147.py`

- `LoopbackCalendarTransport147`：
  - 方法只允許 `GET`、`POST`、`PATCH`、`DELETE`；`PUT`、其他方法、`GET` 帶 body、非 `API + "/"` 路徑、`..` 路徑片段一律 `CalendarError("denied")`。
  - 只連設定中的 loopback endpoint；不跟隨 redirect、不使用 proxy；body 上限 1 MiB；回應 200/201 有界讀取（`JSON_LIMIT`），204 視為成功空 body，其餘只排空 bounded 內容。
  - 只取用 `Authorization: Bearer ...`，每次請求重新解析 `env:NAME`；憑證不寫入 log、事件、錯誤、設定或輸出。
- `CALENDAR_WRITE_TOOLS = ("calendar_create_event", "calendar_update_event", "calendar_delete_event")`；`CALENDAR_TOOLS` 維持既有兩個唯讀工具。`calendar_config_writable147`／`calendar_config_tools147` 供 host 狀態查詢。
- 工具 schema 均為 `{"type":"object","properties":...,"required":[...],"additionalProperties":false}`；皆 `requires_approval=False`，只限主人私聊（沿用 Step 147 的 thread/message/dispatch 信任檢查）。
- 寫入工具參數：
  - `calendar_create_event`：`calendar_id`（可選，必須符合唯一設定）、`title`（必填，≤200）、`notes`（≤4000）、`location`（≤300）、`start`、`end`（必填，ISO 日期或帶時區時間，≤64 字）。
  - `calendar_update_event`：`event_id`（必填）、`calendar_id`（可選），以及至少一項 `title`／`notes`／`location` 或成對的 `start`+`end`。
  - `calendar_delete_event`：`event_id`（必填）、`calendar_id`（可選）。
- 身分只來自受信任 `tool_context142`：`bot_id` 作為 `fishhubCreatedBy`／`actor`；`principal_owner`（或受信任的 person owner 欄位）才可跨擁有者改刪。模型參數不能覆寫 `created_by`、`principal_owner`、`endpoint`、`token`、帳號等，未知欄位一律 `invalid_arguments`。
- 錯誤固定碼：`invalid_arguments`／`access_denied`／`not_owned`／`token_unavailable`／`timeout`／`transport_error`／`upstream_error`／`closed`／`internal_error`。輸出先以實際憑證與 `providers29.redact_secrets` 去識別，再截到 `max_chars`。

### `fishhub_standalone138.py`

- `check_data_dir` 依設定回報：單一日曆可寫時 `calendarReadOnly: false`、`calendarTools` 含五個工具；未設定或設定多本時仍 `calendarReadOnly: true`。
- admin snapshot 狀態同步回報可讀寫狀態，模組列表改列 `calendar-write`。
- 未改 `host_assembly135.py`、`agent_loop77.py`、`session_daemon112.py` 的接線。

## 測試

- 新增 `test_step162.py`（4 tests），全部使用本機 loopback 假 Google Calendar v3 端點，不連外網、不用真金鑰：
  1. 單一日曆設定：狀態、五個工具與 schema、`env:` 憑證參照、建立行程寫入 `fishhubCreatedBy`、讀回與 tree 掃描無 token。
  2. 成員只能改刪自己的；B 改/刪 A 或主人行程回 `not_owned` 且不送 PATCH/DELETE；A 改自己的保留標記；`principal_owner` 可改刪任何行程。
  3. adapter 直接呼叫與 `run()` allowlist；缺 created_by、越權、缺標記、主人覆寫。
  4. 預設關閉、多本唯讀、模型越權欄位、路徑逃逸字元、房間 context 拒絕、缺 env 憑證、上游錯誤與成功回傳遮罩、transport 方法/端點/body 邊界。
- 既有 `test_google_calendar80.py`、`test_step147.py`、`test_step159.py` 未修改。

## 驗證指令

```powershell
python -B -X utf8 -m unittest -v test_step162
python -B -X utf8 -m unittest discover -p "test*.py"
python -B verify_package.py --strict
python -B selftest138.py
```

## 限制（未驗證）

- 未連真實 Google Calendar／OAuth；實際 Google API 的 201/204、配額與時區行為僅依文件與假端點模擬，未實測。
- `principal_owner` 經由受信任工具 context 提供；目前 standalone host 沒有直接給人類 owner 呼叫工具的 API 路徑，未新增 UI/API。
- 舊有多日曆設定仍唯讀，若未來要對多本開放寫入需另行拍板與測試。
