# FishHub V1.1 模組掛載標準（Mount Contract）

版本：V1.1｜2026-12-19｜基準：FishHub v1.0（commit `d74aeb2`）
適用：所有要接進 FishHub 的新工具模組。這份文件可單獨交給開發者或 AI 代理，照著寫就能交出可接上的模組，不需要先讀完整個專案。

---

## 0. 你只需要交三樣東西

1. **模組檔** `xxx_mount.py`：一個純 Python 標準庫寫的 Mount 類別。
2. **專測** `test_xxx.py`：離線可跑，涵蓋第 7 節列出的每一項。
3. **接線說明** `README_xxx.md`：寫明 import 路徑、類別全名、建構子參數、工具名單、每個工具的審批等級、會用到的 `env:NAME` 環境變數、字元上限。

**不要修改** `host_assembly135.py`、`fishhub_standalone138.py`、`agent_loop77.py`，也不要改其他模組或舊測試。接線由整合者統一處理（見第 6 節）。

---

## 1. 宿主既有的 API（你只會用到這幾個）

```python
# agent_loop77.py（V1.0 類別名是 AgentToolCatalog77）
catalog.register(name, *, description="", parameters=None, handler,
                 requires_approval=False, precheck=None) -> None
catalog.get(name) -> ToolSpec77 | None      # 有 .name .description .handler .requires_approval .parameters .precheck
catalog.list_tools() -> list[dict]

# providers29.py
redact_secrets(text, extra_secrets=()) -> str   # 回傳遮蔽後的字串（不是 tuple）
```

- 工具名稱要符合 `^[A-Za-z0-9_.-]{1,64}$`，且不可使用內建名稱：`find_tool`、`use_tool`、`tool_result_read`、`create_options_card`。
- **`catalog.register` 對同名的非內建工具會直接覆寫、不會報錯**，所以模組必須自己先檢查 `catalog.get(name) is not None` 並拒絕（見範例）。
- `parameters` 只要求是 dict。V1.1 統一用完整 JSON Schema（見第 3 節）。
- V1.0 的系統提示只列出 `工具名 [需人類審批]: description`，**不會列出 parameters 的內容**。所以 `description` 裡要把參數名稱、型別、範圍寫清楚，模型才知道怎麼呼叫。
- `handler(args)`：`args` 一律是 dict；回傳可 JSON 序列化的 dict。
- `precheck(args)`：可不給。在審批閘門**之前**被呼叫；丟出例外即擋下呼叫，例外訊息會經宿主遮蔽後回給模型。只做驗證與分級，**不可**做網路、寫檔或任何副作用。
- **V1.1 起（step152 合併後）`precheck` 也可回傳 dict**（回傳 `None` 等同放行，舊寫法照常有效）：
  - `{"ok": False, "code": "...", "error": "..."}`：擋下呼叫，不執行 handler，錯誤經宿主遮蔽後回給模型。
  - `{"requires_approval": True|False}`：**只針對這一次呼叫**覆寫審批旗標。用途是三層分級，例如 `shell_run` 宣告 `True`，唯讀指令在 precheck 判定後回 `False` 自動放行。
  - 降級（`True`→`False`）等於繞過審批閘門，只准用在**分級規則有專測覆蓋**的唯讀路徑；整合時未晞會逐一審查，沒有專測的降級一律退件。
- `requires_approval=True` 的工具若 handler 回傳 `{ok:false, code, error}`，宿主會原樣（遮蔽後、截到 300 字）回給模型，不存入工具結果庫。
- `requires_approval=True` 的工具，由 `AgentTurnRunner77` 的審批閘門負責暫停與放行；`False` 的工具直接執行 handler。

---

## 2. 形狀：Mount 類別

每個工具模組提供一個 `XxxMount<步號>` 類別（沒有步號時用 `XxxMount`；類別全名要寫在 README）。必須具備：

| 成員 | 規格 |
|---|---|
| `workspace` | **唯讀屬性**（用 `@property`），回傳建構時傳入的工作區 ID 字串。 |
| `registered` | 布林值。初始 `False`，`register_tools()` 成功後為 `True`。 |
| `register_tools(catalog)` | 只透過 `catalog.register(...)` 登記工具。重複呼叫要冪等（已登記就直接 `return self`，不能重複登記或出錯）。回傳 `self`。 |
| `close()` | 釋放子行程、檔案控制代碼、連線等資源。可重複呼叫。呼叫後所有工具 handler 回傳 `ok:false`、`code:"closed"`；`precheck` 亦拒絕。 |
| 建構子 | 只收明確的關鍵字參數（例如 `workspace`、路徑、時鐘、transport）。**不得**讀全域設定，也**不得**在建構時讀取環境變數中的金鑰。金鑰只能用 `env:NAME` 字串參照，在真正呼叫的那一刻才解析。 |

其他需求：

- 只用 Python 標準庫，以及既有的 FishHub 模組（例如 `providers29`）。不 import 第三方套件。
- 要能用 `python -B -m unittest` 在沒有外網的環境跑完專測（把網路、時鐘、外部程序做成可注入的參數）。

---

## 3. 工具規格

- 工具名必須以模組前綴開頭，例如 `wiki_search`、`fs_view_file`、`shell_run`、`mcp_call`。
- `parameters` 是完整 JSON Schema 物件：

```python
parameters = {
    "type": "object",
    "properties": {
        "query": {"type": "string", "minLength": 1, "maxLength": 100},
        "limit": {"type": "integer", "minimum": 1, "maximum": 5},
    },
    "required": ["query"],
    "additionalProperties": False,
}
```

- V1.0 執行時不會替你驗參數，所以 handler 與 precheck 要自己驗：型別、範圍、必填、拒絕未知欄位。
- 審批分級：
  - **唯讀、只讀本機（或模組自己的快取）**：`requires_approval=False`，分級判斷寫在 `precheck`。
  - **寫入類、執行類、對外類（對外連線、會把資料送出去或改變外部狀態）**：`requires_approval=True`。
  - **硬封鎖**：在 `precheck` 丟例外直接擋掉，handler 永遠不會被執行。
- 不要把審批判斷寫在 handler 裡等它自己檢查；一律靠 `requires_approval` 旗標交給宿主閘門。
- **已知例外：V1.0 的 `MemoryWriteMount146`**。`memory_update`、`memory_log` 寫的是 bot 自己的私人記憶，刻意不經審批；寫共享記憶的 `propose_team_memory` 會產生主人審核卡，由審核卡把關。這是 V1.0 的設計決定，新模組**不得比照**。V1.0 其他三個模組（142／144／147）與本標準的差距列在 `TEST_REPORT_V1.0_zh_TW.md` §6.2，排在 V1.2 補齊。

---

## 4. 回傳格式

- 成功：`{"ok": True, ...資料}`
- 失敗：`{"ok": False, "code": "<snake_case>", "error": "<同 code 或簡短說明>"}`
- 任何例外都不可丟出 handler。預期錯誤回傳明確 `code`（例如 `invalid_arguments`、`not_found`、`timeout`、`network_error`、`closed`）；未預期的例外一律回 `code: "internal_error"`，不得帶堆疊、絕對路徑或原始例外字串。
- 所有字串輸出（包含錯誤訊息）都要先經過 `providers29.redact_secrets(...)`，並套用字元上限（輸出截斷要有清楚標記，例如 `truncated: True`）。
- 金鑰、Token、密碼永遠不可出現在回傳值、紀錄或錯誤訊息中。

---

## 5. 安全要求（驗收會逐條看）

1. 所有檔案路徑先 `resolve()` 並確認在工作區根目錄內；`..`、絕對路徑、符號連結都逃不出去。錯誤訊息不得帶絕對路徑。
2. 子行程：每次獨立、設逾時、結束時整棵行程樹都要回收；只傳白名單環境變數，金鑰不傳入。
3. 網路：逾時、回應大小上限、只允許必要的端點；網址不可由模型任意指定整串（用允許清單或模板）。
4. 參數：長度、型別、範圍上限；拒絕未知欄位。
5. 關閉後再呼叫：回 `ok:false`、`code:"closed"`，且真的不做事。
6. 只在使用者批准的範圍內動作；審批被拒絕時 handler 一次都不能被呼叫。

---

## 6. 接線方式（V1.1 新規）

- 各模組**不要改** `host_assembly135.py` 與 `fishhub_standalone138.py`，只交模組、專測與 README 接線範例。
- 整合時由未晞在 `host_assembly135` 的 `assemble_thread_host135(...)` 新增通用參數 `mounts=[...]`：逐一檢查 `mount.workspace == workspace`，依序呼叫 `register_tools(catalog)`；宿主關閉時依相反順序呼叫 `close()`。舊的具名參數保留相容。
- 共用基礎設施只能單向依賴。例如 `proc_tree152`（行程樹回收）可被其他模組 import，反向不可以。
- README 接線範例請長這樣：

```python
from wiki_mount import WikiMount

mount = WikiMount(workspace="ws-1", timeout=8.0, max_chars=4000)
host = assemble_thread_host135(..., mounts=[mount])
# 關閉：host.close() 會呼叫 mount.close()
```

---

## 7. 專測與驗收共同條件

專測至少要涵蓋（每一條都要有可失敗的斷言，不能只印 log）：

- [ ] 登記冪等：`register_tools(catalog)` 呼叫兩次不出錯、不重複登記。
- [ ] 名稱衝突被拒：catalog 已有同名工具時丟出錯誤，且不會只登記一半。
- [ ] 審批被拒絕時不執行：`requires_approval=True` 的工具無法繞過閘門直接執行（`_builtin_use_tool` 會拒絕，或經 runner 拒絕後 handler 未被呼叫）。
- [ ] 金鑰會被遮蔽：輸出或錯誤含金鑰樣式（例如 `sk-...`、`Bearer ...`）時變成 `[REDACTED]`。
- [ ] `close()` 後再呼叫回 `ok:false`、`code:"closed"`，`close()` 可重複呼叫。
- [ ] handler 不外拋例外：壞參數、未知欄位、逾時、外部錯誤都回傳規定的 dict。
- [ ] 輸出有字元上限，超過會截斷。
- [ ] 所有測試離線可跑（網路與外部程序用假物件注入）。

完整交付驗收：

1. 專測全過；完整回歸 `python -B -m unittest discover -p "test*.py"` 全綠，通過數不少於 790，V1.0 原有測試一項都不能少、不能改。
   - **驗收環境是 Windows + Python 3.12**（README 要求的版本）。在 Linux 或 Python 3.13 上，V1.0 已知有 5 個與模組無關的失敗：3 個 `sitecustomize` 環境差異、`test_browser_tools79` 的 IPv6 顯示格式、`test_step146` 第 531 行的錯斷言（第 155 步修正中，詳見 `TEST_REPORT_V1.0_zh_TW.md` §3）。在那些環境交付時，**只允許這 5 個失敗**，並在報告中註明環境。
2. `python verify_package.py --strict` 通過（新檔案要列入 `manifest.json`，manifest 本身除外）。
3. `selftest138` 三模式通過：bare、`-X utf8`、`PYTHONUTF8=1`。
4. 只用 Python 標準庫。
5. 交付 step 分支的 git bundle（基於 `v1.0`，clone 時加 `-c core.autocrlf=false`）、程式 zip 與 SHA-256、上述實際指令輸出全文。未經指示不 push、不連外網、不呼叫真實模型。

---

## 8. 完整範例：維基百科模組

把下面存成 `wiki_mount.py` 就能用。它示範了：唯讀屬性、冪等登記、衝突檢查、完整 JSON Schema、審批旗標、precheck 分級、遮蔽、上限、`close()`、例外不出 handler、可注入 transport（測試離線）。

```python
"""wiki_mount.py — FishHub 模組範例：查詢維基百科（MediaWiki API），只用標準庫。"""

from __future__ import annotations

import json
import re
import urllib.error
import urllib.parse
import urllib.request

from providers29 import redact_secrets

_ALLOWED_LANGS = ("zh", "en")
_MAX_BYTES = 512 * 1024
_TAG_RE = re.compile(r"<[^>]+>")


class _ClosedError(Exception):
    pass


class WikiMount:
    """維基百科查詢（對外連線 → 全部工具 requires_approval=True）。"""

    def __init__(self, *, workspace, timeout=8.0, max_chars=4000,
                 transport=None,
                 endpoint_template="https://{lang}.wikipedia.org/w/api.php",
                 user_agent="FishHub/1.1 wiki module"):
        if type(workspace) is not str or not workspace.strip() or len(workspace) > 128:
            raise ValueError("invalid workspace")
        if type(max_chars) is not int or not 100 <= max_chars <= 32000:
            raise ValueError("invalid max_chars")
        if not 0.5 <= float(timeout) <= 60.0:
            raise ValueError("invalid timeout")
        self._workspace = workspace
        self._timeout = float(timeout)
        self._max_chars = max_chars
        self._transport = transport or self._urllib_transport
        self._endpoint_template = endpoint_template
        self._user_agent = user_agent
        self.registered = False
        self._closed = False

    @property
    def workspace(self):
        return self._workspace

    def close(self):
        self._closed = True

    # ---------- 登記 ----------
    def _specs(self):
        common_desc = ("Wikipedia lookup over MediaWiki API (outbound network, needs approval). "
                       "lang: 'zh'|'en' (default 'zh'). ")
        return (
            {
                "name": "wiki_search",
                "description": common_desc + ("Search article titles and snippets. "
                    "Args: query (string 1-100 chars, required), lang (optional), "
                    "limit (integer 1-5, default 3)."),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "lang": {"type": "string", "enum": list(_ALLOWED_LANGS)},
                        "query": {"type": "string", "minLength": 1, "maxLength": 100},
                        "limit": {"type": "integer", "minimum": 1, "maximum": 5},
                    },
                    "required": ["query"],
                    "additionalProperties": False,
                },
                "handler": self._search_tool,
                "requires_approval": True,
                "precheck": self._precheck_search,
            },
            {
                "name": "wiki_summary",
                "description": common_desc + ("Get the plain-text intro of one article. "
                    "Args: title (string 1-200 chars, required), lang (optional)."),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "lang": {"type": "string", "enum": list(_ALLOWED_LANGS)},
                        "title": {"type": "string", "minLength": 1, "maxLength": 200},
                    },
                    "required": ["title"],
                    "additionalProperties": False,
                },
                "handler": self._summary_tool,
                "requires_approval": True,
                "precheck": self._precheck_summary,
            },
        )

    def register_tools(self, catalog):
        if not callable(getattr(catalog, "register", None)) or not callable(getattr(catalog, "get", None)):
            raise ValueError("tool catalog required")
        if self.registered:
            return self
        specs = self._specs()
        # 先全部檢查，再一次登記，避免只登記一半
        for item in specs:
            if catalog.get(item["name"]) is not None:
                raise ValueError("tool name conflict: " + item["name"])
        for item in specs:
            catalog.register(item["name"], description=item["description"],
                             parameters=item["parameters"], handler=item["handler"],
                             requires_approval=item["requires_approval"],
                             precheck=item["precheck"])
        self.registered = True
        return self

    # ---------- 驗參 ----------
    def _check_args(self, args, allowed):
        if type(args) is not dict:
            raise ValueError("args must be an object")
        extra = set(args) - allowed
        if extra:
            raise ValueError("unknown argument: " + sorted(extra)[0])

    def _check_lang(self, args):
        lang = args.get("lang", "zh")
        if lang not in _ALLOWED_LANGS:
            raise ValueError("lang must be zh or en")
        return lang

    def _precheck_search(self, args):
        if self._closed:
            raise _ClosedError("closed")
        self._check_args(args, {"lang", "query", "limit"})
        self._check_lang(args)
        q = args.get("query")
        if type(q) is not str or not 1 <= len(q.strip()) <= 100:
            raise ValueError("query must be 1-100 chars")
        limit = args.get("limit", 3)
        if type(limit) is not int or isinstance(limit, bool) or not 1 <= limit <= 5:
            raise ValueError("limit must be integer 1-5")

    def _precheck_summary(self, args):
        if self._closed:
            raise _ClosedError("closed")
        self._check_args(args, {"lang", "title"})
        self._check_lang(args)
        t = args.get("title")
        if type(t) is not str or not 1 <= len(t.strip()) <= 200:
            raise ValueError("title must be 1-200 chars")

    # ---------- handler ----------
    def _search_tool(self, args):
        try:
            self._precheck_search(args)
            lang = self._check_lang(args)
            data = self._get_json(lang, {
                "action": "query", "list": "search", "format": "json", "utf8": "1",
                "srsearch": args["query"], "srlimit": str(args.get("limit", 3)),
            })
            hits = []
            for item in data.get("query", {}).get("search", [])[:5]:
                if type(item) is dict:
                    hits.append({
                        "title": self._clip(item.get("title", "")),
                        "snippet": self._clip(_TAG_RE.sub("", str(item.get("snippet", "")))),
                    })
            return {"ok": True, "lang": lang, "count": len(hits), "hits": hits,
                    "truncated": False}
        except _ClosedError:
            return self._fail("closed", "closed")
        except ValueError as exc:
            return self._fail("invalid_arguments", exc)
        except Exception as exc:
            return self._map_error(exc)

    def _summary_tool(self, args):
        try:
            self._precheck_summary(args)
            lang = self._check_lang(args)
            data = self._get_json(lang, {
                "action": "query", "prop": "extracts", "explaintext": "1", "exintro": "1",
                "redirects": "1", "format": "json", "utf8": "1", "titles": args["title"],
            })
            pages = data.get("query", {}).get("pages", {})
            page = next(iter(pages.values()), None) if isinstance(pages, dict) else None
            if not isinstance(page, dict) or "missing" in page:
                return {"ok": False, "code": "not_found", "error": "article not found"}
            extract = str(page.get("extract", ""))
            clipped = extract[: self._max_chars]
            return {"ok": True, "lang": lang, "title": self._clip(page.get("title", "")),
                    "summary": self._clip(clipped), "truncated": len(extract) > self._max_chars}
        except _ClosedError:
            return self._fail("closed", "closed")
        except ValueError as exc:
            return self._fail("invalid_arguments", exc)
        except Exception as exc:
            return self._map_error(exc)

    # ---------- 內部工具 ----------
    def _get_json(self, lang, params):
        url = self._endpoint_template.format(lang=lang)
        if not url.startswith("https://"):
            raise ValueError("invalid endpoint")
        raw = self._transport(url, params)
        if isinstance(raw, (bytes, bytearray)):
            raw = bytes(raw[:_MAX_BYTES]).decode("utf-8", errors="replace")
        data = raw if isinstance(raw, dict) else json.loads(str(raw))
        if type(data) is not dict:
            raise ValueError("bad response")
        return data

    def _urllib_transport(self, url, params):
        query = urllib.parse.urlencode(params)
        req = urllib.request.Request(
            url + "?" + query,
            headers={"User-Agent": self._user_agent,
                     "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=self._timeout) as resp:
            return resp.read(_MAX_BYTES)

    def _clip(self, value):
        text = redact_secrets(str(value))
        return text[: self._max_chars]

    def _fail(self, code, exc):
        msg = redact_secrets(str(exc))[:200] or code
        return {"ok": False, "code": code, "error": msg}

    def _map_error(self, exc):
        if isinstance(exc, (TimeoutError, urllib.error.URLError, OSError)):
            return self._fail("network_error", "network request failed")
        if isinstance(exc, json.JSONDecodeError):
            return self._fail("bad_response", "invalid response")
        return self._fail("internal_error", "internal error")
```

對應的離線專測骨架（存成 `test_wiki_mount.py`）：

```python
import unittest
from agent_loop77 import AgentToolCatalog77, AgentTurnRunner77
from wiki_mount import WikiMount

FAKE_RESPONSE = {"query": {"search": [
    {"title": "鯨鯊", "snippet": "鯨鯊是<em>最大</em>的魚類，key sk-abcdefghijklmnopqrstuvwxyz"}]}}


def fake_transport(url, params):
    return FAKE_RESPONSE


class WikiMountTest(unittest.TestCase):
    def make(self):
        return WikiMount(workspace="ws-1", transport=fake_transport, max_chars=200)

    def test_register_idempotent_and_conflict(self):
        cat = AgentToolCatalog77()
        m = self.make()
        self.assertIs(m.register_tools(cat), m)
        m.register_tools(cat)                      # 第二次冪等
        self.assertTrue(m.registered)
        self.assertTrue(cat.get("wiki_search").requires_approval)
        self.assertEqual(cat.get("wiki_search").parameters["additionalProperties"], False)
        other = WikiMount(workspace="ws-1", transport=fake_transport)
        with self.assertRaises(ValueError):
            other.register_tools(cat)              # 名稱衝突被拒
        self.assertFalse(other.registered)

    def test_approval_cannot_be_bypassed(self):
        cat = AgentToolCatalog77()
        m = self.make()
        m.register_tools(cat)
        with self.assertRaises(PermissionError):
            cat._builtin_use_tool({"tool": "wiki_search", "args": {"query": "鯨鯊"}})

    def test_success_redacts_and_clips(self):
        cat = AgentToolCatalog77()
        m = self.make()
        m.register_tools(cat)
        out = cat.get("wiki_search").handler({"query": "鯨鯊"})
        self.assertTrue(out["ok"])
        self.assertIn("[REDACTED]", out["hits"][0]["snippet"])
        self.assertNotIn("sk-abcdefghijklmnopqrstuvwxyz", str(out))
        self.assertLessEqual(len(out["hits"][0]["snippet"]), 200)

    def test_bad_args_do_not_escape(self):
        m = self.make()
        for bad in ({}, {"query": "x", "limit": 99}, {"query": "x", "bogus": 1},
                    {"query": "x", "lang": "fr"}, "not-a-dict"):
            out = m._search_tool(bad)
            self.assertFalse(out["ok"])
            self.assertEqual(out["code"], "invalid_arguments")

    def test_precheck_rejects_unknown_and_closed(self):
        m = self.make()
        with self.assertRaises(ValueError):
            m._precheck_search({"query": "x", "bogus": 1})
        m.close(); m.close()
        with self.assertRaises(Exception):
            m._precheck_search({"query": "x"})
        out = m._search_tool({"query": "x"})
        self.assertEqual((out["ok"], out["code"]), (False, "closed"))

    def test_workspace_readonly(self):
        m = self.make()
        with self.assertRaises(AttributeError):
            m.workspace = "ws-2"


if __name__ == "__main__":
    unittest.main()
```

（範例只示範規格，正式交付時仍要把第 7 節每一條都寫成你自己的專測。`precheck` 被 `close()` 擋下時丟例外，handler 則回傳 `code:"closed"`。）

---

## 9. 常見錯誤

- 把寫入／執行／對外工具設成 `requires_approval=False`，以為 handler 會自己擋 → 直接繞過審批閘門。
- 在 `precheck` 裡連網或寫檔 → 那時審批還沒過。
- 建構子就 `os.environ[...]` 讀金鑰 → 違反規定；金鑰只能 `env:NAME` 參照、呼叫當下才讀。
- `parameters` 寫成扁平說明字串而不是 JSON Schema。
- 直接 `catalog.register` 不看同名衝突 → 會悄悄覆蓋別人的工具。
- 讓例外或堆疊字串流出 handler，或錯誤訊息帶絕對路徑。
- 沒有字元上限，回應一大就塞爆上下文。
- 改了 `host_assembly135.py`、`fishhub_standalone138.py`、`agent_loop77.py` 或舊測試。

---

## 10. 給派工人用的提示詞模板

```text
請照 https://github.com/cirueichen-gif/fishhub 裡的 MOUNT_CONTRACT_V1.1.md 做一個「查維基百科」模組
（zh/en 搜尋與摘要）。只交模組檔、離線專測、README 接線範例與 manifest 更新，不要改宿主檔，
不要 push。完成標準與必附證據都照文件第 7 節，直接用範例的形狀與命名規則。
```

把「查維基百科」換成你要的功能（例如「翻 Gmail 附件」「呼叫天氣 API」），再把需要的工具名、參數、審批等級說清楚即可。
