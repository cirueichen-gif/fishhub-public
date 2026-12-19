# FishHub #40 第 159 步｜V1.0 四個掛載模組合約對齊（MOUNT_CONTRACT_V1.1）

基準：tag `v1.1`（commit `3791a05`），分支 `step159`。本步只修改四個既有掛載模組、其對應舊測試的最小必要斷言、自測流程與文件；未改 `agent_loop77.py`、`host_assembly135.py`、`fishhub_standalone138.py`、`provider_host145.py`、背景迴圈、151～154 模組，未 push，只用 Python 標準庫。

## 1. 對齊內容（對照 TEST_REPORT §6.2）

- `workspace` 改為唯讀 `@property`，四個 Mount 均無法再被外部指派覆寫。
- `registered`：初始 `False`，`register_tools()` 成功後 `True`；重複呼叫直接 `return self`，不重複登記、不出錯。
- 登記前先檢查全部工具名：`catalog.get(name) is not None` 即 `ValueError`，且在任何一個工具登記前完成全部名稱檢查，不會只登記一半，也不覆寫既有同名工具。
- `parameters` 全部改為完整 JSON Schema：`{"type":"object","properties":{...},"required":[...],"additionalProperties":false}`；描述字串同步寫明參數名稱、型別、範圍與上限。
- 補 `close()`（可重複呼叫）：關閉後四個模組的所有工具 handler 一律回 `{"ok": false, "code": "closed", "error": "closed"}`；`precheck` 亦以例外拒絕（訊息 `closed`）。
- `file_receive` 改 `requires_approval=True`（`file_send` 維持 `True`）；兩者核准前都不會執行或寫入。`file_list`、`file_info` 仍唯讀不審批。
- `146` 維持合約例外：`memory_update`／`memory_log` 寫呼叫 bot 自己的私人記憶／日誌，直接寫（`requires_approval=False`）、只限主人私聊；`propose_team_memory` 只建立待主人審核的提案卡，不直接改共用記憶，因此同樣不經工具審批閘門；共用內容仍只能由主人審核卡核准後生效。
- 工具 handler 不再把例外丟出：一律回傳可 JSON 序列化 dict；錯誤為 `{"ok":false,"code":"...","error":"固定訊息"}`，未知或非預期例外回 `code:"internal_error"`，不洩露堆疊、絕對路徑或憑證。`precheck` 保留合約允許的拋例外方式（舊版 `ValueError` 等訊息相容），且不執行網路／寫檔副作用。
- 所有字串輸出先經 `providers29.redact_secrets` 去識別，再依 `max_chars`（建構子可選，100–32000，預設 4000）截斷；有截斷時回 `truncated:true`（142 另在單筆結果標 `truncated:true`；144 預覽亦跟隨 `max_chars`）。
- 工具名稱與相容例外：`session_search`（142 的 `memory_search` 別名）與 `file_receive`／`file_list`／`file_info`／`file_send`（模組名 `attachment` 但工具前綴 `file_`）依本步指示**不改名**，列為相容例外；其餘工具名皆以模組前綴開頭。

## 2. 四個模組接線說明

### 2.1 `memory_host142.MemoryMount142`（記憶查詢，唯讀）

- 建構子（全關鍵字）：`path`（本地唯讀 SQLite 記憶來源）、`workspace`、`bot_ids`、`rooms_path`、`dispatch_path`、`clock=None`、`max_chars=4000`。
- 工具：`memory_search`（主名）、`session_search`（相容別名，同一 handler）；兩者 `requires_approval=False`，共用同一個 `precheck`。
- 參數 Schema：`query`（string，1–500）、`since`/`until`（string，1–64）、`limit`（integer，1–100，預設 20）；`required:[]`、`additionalProperties:false`。身分、scope、路徑、thread/room 一律由受信任 `tool_context142` 決定，不接受模型傳入。
- 環境變數：無。
- 輸出上限：每筆結果 `text` 截到 `max_chars`，單筆及頂層 `truncated` 標記；最多回 `limit` 筆（上限 100）。錯誤：`invalid_arguments`／`access_denied`／`source_unavailable`／`internal_error`／`closed`。
- `close()` 後 handler 回 `{ok:false,code:"closed"}`；`precheck` 拋例外。

### 2.2 `attachment_host144.AttachmentMount144`（受權附件）

- 建構子（全關鍵字）：`workspace`、`owner_id`、`bot_ids`、`vault_db`、`vault_dir`、`store`、`dispatch_path`、`events=None`、`max_file_bytes=None`、`max_chars=4000`。
- 工具與審批：
  - `file_receive`：**`requires_approval=True`**；參數 `name`（inbox basename，string 1–255）。precheck 先驗參數、主人私聊 context、路徑安全與大小限制，才產生審批卡；核准前不寫 vault。
  - `file_list`：`requires_approval=False`；空參數物件。
  - `file_info`：`requires_approval=False`；`id`（string 1–64，pattern `^[A-Za-z0-9_-]{1,64}$`）、`chars`（integer 1–20000，預設 4000，輸出再受 `max_chars` 限制）。
  - `file_send`：**`requires_approval=True`**；`id`（string 1–64）。precheck 先驗參數、context、ID 歸屬與大小，核准後只回原主人私聊串一次（既有 dedup）。
- 全部工具的 `workspace` 固定宿主、路徑、owner、bot 皆不由模型指定；`file_*` 名稱維持相容例外。
- 環境變數：無。
- 輸出上限：`max_chars` 截斷字串並標 `truncated:true`；`file_list` 最多 200 筆（超過標 `truncated:true`）；`file_info` 預覽字元上限 20000 且實際受 `max_chars` 限制。錯誤：`invalid_arguments`／`access_denied`／`attachment_unavailable`／`attachment_rejected`／`internal_error`／`closed`。
- `close()` 同時關閉 vault（可重複呼叫），handler 回 `{ok:false,code:"closed"}`、precheck 拋例外。

### 2.3 `memory_write146.MemoryWriteMount146`（記憶寫入＋共用提案）

- 建構子（全關鍵字）：`path`、`proposals_path`、`workspace`、`owner_id`、`bot_ids`、`rooms_path`、`dispatch_path`、`clock=None`、`max_chars=4000`。
- 工具（全部 `requires_approval=False`，合約例外）：
  - `memory_update`：`action`（enum `append`/`replace`/`supersede`/`remove`/`forget`，required）、`text`（string 1–32000）、`old_text`（string 1–32000）、`scope`（enum `thread`/`everywhere`）、`until`（pattern `YYYY-MM-DD`）；只寫呼叫 bot 私人記憶、只限主人私聊；`prefer` 等共用直寫由 precheck 以 `shared memory requires owner approval` 拒絕。
  - `memory_log`：`text`（string 1–32000，required，單行）；只寫呼叫 bot 私人日誌。
  - `propose_team_memory`：`action`（enum `save`/`forget`）、`kind`（enum `person`/`place`/`decision`/`term`，required）、`name`（string 1–120，required）、`detail`（string 1–32000，required）、`aliases`（array，最多 8 個，每項 string 1–120）、`key`（string 1–120）；只建立 `pending` 提案卡，不直接寫共用記憶。
- 環境變數：無。
- 輸出上限：所有字串經去識別並截到 `max_chars`，有截斷標 `truncated:true`；提案回傳最小回執（不重播內文）。錯誤：`invalid_arguments`／`access_denied`／`internal_error`／`closed`。
- `close()` 後 handler 回 `{ok:false,code:"closed"}`、precheck 拋例外；主人審核卡服務（list/decide/withdraw）維持既有入口，不由此步更改。

### 2.4 `calendar_host147.CalendarHostMount147`（唯讀行事曆）

- 建構子（全關鍵字）：`workspace`、`owner_id`、`bot_ids`、`store`、`dispatch_path`、`config`、`max_chars=4000`。`config`：`enabled`、`endpoint`（僅 loopback http/https）、`credentialRef`（只接受 `env:NAME`）、`calendars`（id/title 清單）、`timeoutSeconds`、`maxResults`。
- 工具（皆唯讀、`requires_approval=False`）：
  - `calendar_list`：空參數物件。
  - `calendar_events`：`calendar_id`（string 1–256）、`time_min`/`time_max`（string 1–64，required）、`max_results`（integer 1 至 `config.maxResults`）。
- 環境變數：只用 `config.credentialRef` 指定的 `env:NAME`，在真正呼叫行事曆端點當下才解析；建構子不讀取。祕密值不會出現在 config、日誌、事件、錯誤、輸出或通知。
- 輸出上限：所有字串先以實際憑證精確遮罩（`［已遮罩］`）再經 `providers29.redact_secrets`，截到 `max_chars` 並標 `truncated:true`。錯誤：`invalid_arguments`／`access_denied`／`internal_error`／`closed`。
- `close()`（可重複）後 handler 回 `{ok:false,code:"closed"}`、precheck 拋例外。

## 3. 合約專測（`test_step159.py`，11 tests）

涵蓋：四模組 `workspace` 唯讀；`register_tools` 冪等（第二次不改 catalog）；四個模組各自同名衝突拒絕且不部分登記、不覆寫既有工具；所有工具 Schema 完整與 `additionalProperties:false`、敏感欄位不在 properties；`file_receive`/`file_send` 審批旗標與 `_builtin_use_tool` 對 `file_receive` 的 `PermissionError`；146 私人寫入維持非審批例外；各模組 handler 壞型別／未知欄位／內部錯誤皆回傳 dict 不拋例外；敏感字串（`sk-...`、憑證）去識別與 `[REDACTED]`；長輸出截斷與 `truncated`；`close()` 後所有 handler 回 `{ok:false,code:"closed"}`、precheck 拒絕；建構不讀取行事曆環境憑證、不連網。

## 4. 舊測試／自測變更清單（僅合約明確改變行為處）

1. `test_step144.py`：
   - `_runner` 的 `[APPROVED_TOOL_RESULT]` 分支新增解析 `file_receive` 的核准工具結果、記下 `received_id` 並回「已收取：<id>」；原本直接跑 `file_receive` 的路徑改為等待主人審批後才會有結果——原因：`file_receive` 依合約改 `requires_approval=True`。
   - 新增 `_approve_receive()` 並在三個附件私聊流程（`test_default_off_and_owner_private_attachment_flow`、`test_denied_return_and_path_args_never_run_or_leak`、`test_cross_context_reads_blocked_and_direct_policy`）開串後呼叫，等 `file_receive` 審批卡、驗證 tool/args/threadId 後核准——原因同上。
   - 直接呼叫 handler 的斷言（房間／派工／bot 串 context 的 `mount.list_tool({})`、逃生路徑／symlink／junction／超大檔的 `mount.receive_tool`、`mount.send_tool({"id","path"})`）由 `assertRaises(...)` 改為驗證回傳 dict 的 `ok:false` 與 `code`（欄位非法為 `invalid_arguments`、context 拒絕為 `access_denied`）；有效的 `receive_tool` 另驗 `ok is True`。原因：合約 §4 規定 handler 不得拋例外、一律回傳 dict；`precheck` 仍維持拋例外，原本 `_precheck_*` 的 `assertRaises` 未改。
2. `test_step147.py`：
   - `test_policy_scope_write_denial_and_argument_boundaries` 直接呼叫 `mount.list_tool({})`／`events_tool(...)` 的 5 處 `assertRaises(CalendarAccessDenied/CalendarRejected)` 改為驗證回傳 `{ok:false, code:"access_denied" 或 "invalid_arguments", error:"calendar access denied"/"invalid calendar request"}`。原因：合約 §4 handler 不得拋例外。
3. `selftest138.py`：
   - 假模型的 `[APPROVED_TOOL_RESULT]` 分支新增解析 `file_receive` 核准結果並回「已收取附件：<id>」；附件流程在開串後新增等待 `file_receive` 待批、驗 tool/args/threadId、核准，再等待兩則訊息。原因：`file_receive` 改需審批。步驟數維持 29 不變。
4. `test_step142.py`、`test_step146.py`：**無修改**（舊端到端透過新增的 precheck 例外維持原訊息與行為，全部仍通過）。

## 5. 驗證與限制

- 完整回歸、strict 驗證、三模式自測與實際輸出全文見交付 `REPORT_step159_zh_TW.md` 與 `STEP159_TEST_RESULTS.txt`。
- 未驗證：真實外部日曆／Google OAuth、真實外部網路、`host_assembly135` 是否在最終 V1.2 整合時呼叫四個 Mount 的 `close()`（本步依指示未改宿主檔，只提供可重複呼叫的 `close()` 與關閉後語意；專測以直接呼叫 Mount 驗證）。
