# FishHub #40 第 157 步：供應商用量回報、重試與逾時修正

基底：tag `v1.1`（main `3791a05`）。分支：`step157`。

本步生產程式碼只修改 `provider_host145.py`（未改 `providers29.py`）；新增
`test_step157.py` 與本文件。所有驗證只使用本機回環假 HTTP 伺服器、離線假資料與
暫存 SQLite，沒有連線真實供應商、沒有使用真實金鑰、沒有 push。

## 1. 修正內容

### 1.1 串流用量與快取欄位

- 串流請求（`stream=true`）預設加入 `stream_options: {"include_usage": true}`。
- SSE 最後用量 chunk（例如 `choices: []` 只帶 `usage`）會被解析。`provider`
  不支援 `stream_options` 時，可用設定 `includeUsage: false` 關閉；關閉時請求
  完全不帶 `stream_options`。非串流請求一律不帶 `stream_options`。
- 用量清理保留 DeepSeek 的 `prompt_cache_hit_tokens` 與
  `prompt_cache_miss_tokens`，連同 `prompt_tokens`、`completion_tokens`、
  `input_tokens`、`output_tokens`、`cache_read_input_tokens`、
  `cache_creation_input_tokens` 及 details `cached_tokens`。
- 既有用量鏈 `CallUsageRecorder135`／`UsageLedger` 會把 `prompt_tokens` 記為
  input、`completion_tokens` 記為 output、`prompt_cache_hit_tokens` 記為
  cachedInput；`prompt_cache_miss_tokens` 保留在呼叫回執 `usage` 中（帳本沒有
  獨立 miss 欄位，本步不改 `usage_ledger63`／`usage_host82` schema）。
- 供應商沒有回報 usage 時，回執不含 `usage`，帳本維持未回報，不寫成 0。

### 1.2 串流中斷重試保護

- 新增設定 `retryOnPartialStream`（預設 `false`）。串流已收到至少一個內容
  token（含 `reasoning_content`）之後才發生的斷線、逾時、SSE 不完整或解析
  錯誤，預設不再重送同一個候選，也不自動切換其他候選重送整包輸入，直接失敗
  並記錄嘗試原因，避免重複計費。
- 設定 `retryOnPartialStream: true`（或 `ProviderRouter145(...,
  retry_on_partial_stream=True)`）可恢復部分串流的重試／failover。
- 送出前失敗（連線被拒、回應前斷線、空串流）、HTTP 429／5xx、以及尚未收到
  任何內容 token 的逾時或串流不完整，維持有限重試；`Retry-After` 秒數或 HTTP
  日期會轉成等待時間（仍受 `maxBackoffSeconds` 上限約束）。

### 1.3 連線逾時與讀取逾時分開

- 新增 `connectTimeoutSeconds`（預設 `15.0`）與 `readTimeoutSeconds`
  （預設 `120.0`，範圍 0.05–600 秒）。TCP 連線（含 TLS handshake）用連線
  逾時；連線成功後 socket 切換成讀取逾時，涵蓋送出請求、等待回應標頭與讀取
  JSON／SSE 內容。串流與非串流皆適用。
- `ProviderRouter145` 新參數：`connect_timeout`、`read_timeout`、
  `include_usage`、`retry_on_partial_stream`，皆有預設值與型別／範圍驗證。
- 相容舊呼叫端：`complete_messages(..., timeout=...)` 仍接受原本單一逾時覆寫；
  舊設定 `timeoutSeconds` 保留，舊預設 `15.0` 視為未指定而套用新預設讀取逾時
  `120.0`；自訂小逾時（例如既有測試的 0.12／0.25 秒）照原樣生效。

### 1.4 舊設定相容

- `normalize_provider145` 對缺少新欄位的舊 `provider` 設定補上預設值：
  `includeUsage: true`、`retryOnPartialStream: false`、
  `connectTimeoutSeconds: 15.0`、`readTimeoutSeconds: 120.0`；原有欄位、
  範圍檢查與未知欄位拒絕維持不變。
- 新增 `router_options_from_provider145(provider)`，把正規化的 `provider`
  設定對應成 `ProviderRouter145` 參數。
- 限制：依分派限制未修改 `host_assembly135.py`、`fishhub_standalone138.py`、
  `model_settings140.py`，因此既有獨立宿主的組裝流程尚未把新 `provider`
  欄位接到 `ProviderRouter145`；新欄位目前透過 `normalize_provider145`、
  `router_options_from_provider145` 與 `ProviderRouter145` 參數生效，宿主接線
  留待後續整合步驟。

## 2. 舊測試調整（不改任何斷言）

第 145 步舊測試有兩處依賴「部分串流內容後預設重試」，與本步新預設相反。
依「不改舊測試斷言」，斷言一行未改，只調整測試設定與假伺服器輸入：

- `test_step145` 直接路由的部分串流案例加 `retry_on_partial_stream=True`，
  驗證可選擇恢復重試。
- `test_step145` 宿主中斷案例的假伺服器改送空內容 token 後中斷（尚未收到任何
  內容），驗證新預設下「未收到內容前的中斷仍可重試」；部分內容後不重送由
  `test_step157` 專測涵蓋。

## 3. 專測涵蓋（test_step157.py，共 11 項）

1. `include_usage` 串流預設送出、可關閉、非串流不送。
2. 最後用量 chunk 與 DeepSeek `prompt_cache_hit_tokens`／
   `prompt_cache_miss_tokens` 進回執並入用量帳本（input/output/cachedInput）。
3. 串流缺 usage 時維持未回報，不寫成 0。
4. 非串流 JSON usage 同樣保留 cache hit／miss。
5. 串流收到內容後正常結束但未見 finish／DONE：預設只送 1 次、不 sleep、不切換
   第二候選、無成功紀錄。
6. 串流收到內容後連線截斷（Content-Length 不足）：預設不重送。
7. 開啟 `retry_on_partial_stream=True` 可重試部分串流並取得完整回覆。
8. 送出前失敗、空串流、連線被拒會重試／failover。
9. 429／5xx 尚未收到 token 時重試並遵守 `Retry-After`。
10. 連線與讀取逾時分開（擷取 socket 逾時設定）、讀取預設 120 秒、可設定短逾時
   中止、非串流逾時重試、舊 per-call timeout 相容。
11. 舊設定相容、新欄位預設值、型別／範圍驗證與 `router_options_from_provider145`。

## 4. 實測結果

證據在交付 `evidence` 目錄：
`step157_dedicated_tests.log.txt`、`full_regression_step157.log.txt`、
`verify_strict_step157.log.txt`、`selftest_*_step157.log.txt`。
Python 3.12.10、Windows、離線執行。
