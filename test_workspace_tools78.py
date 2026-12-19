"""Comprehensive offline unit & security tests for Step 78 (workspace_tools78.py).

Covers:
- CalendarReader78 (`cal_read`)
- DataSandbox78 (`data_load`, `data_describe`, `data_sql`, `data_export`)
- AttachmentVault78 (`attach_file`, `file_receive`, `file_list`, `file_info`,
  `file_pack`, `file_unpack`, `file_delete`, `file_send`)
- SQLite PRAGMA journal_mode=PERSIST with and without sitecustomize.py
- Pure stdlib / zero-UI static verification
"""
import csv
import io
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import struct
import subprocess
import sys
import tempfile
import unittest
import zipfile
import zlib

import workspace_tools78 as m


def _png_bytes(w=3, h=2):
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data) & 0xFFFFFFFF)

    raw = b"".join(b"\x00" + b"\x00" * (w * 3) for _ in range(h))
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(raw))
        + chunk(b"IEND", b"")
    )


def _jpeg_bytes(w=10, h=8):
    sof = b"\xff\xc0" + struct.pack(">HBHHB", 11, 8, h, w, 1) + b"\x01\x11\x00"
    return b"\xff\xd8\xff\xe0" + struct.pack(">H", 16) + b"JFIF\x00\x01\x01\x00\x00\x01\x00\x01\x00\x00" + sof + b"\xff\xd9"


def _gif_bytes(w=4, h=5):
    return b"GIF89a" + struct.pack("<HH", w, h) + b"\x00\x00\x00;"


def _pdf_bytes(pages=2):
    kids = " ".join(f"{3 + i} 0 R" for i in range(pages))
    body = (
        f"%PDF-1.7\n1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n"
        f"2 0 obj << /Type /Pages /Kids [{kids}] /Count {pages} >> endobj\n"
    )
    body += "".join(f"{3 + i} 0 obj << /Type /Page /Parent 2 0 R >> endobj\n" for i in range(pages))
    return (body + "trailer << /Root 1 0 R >>\n%%EOF\n").encode("ascii")


def _zip_bytes(entries, method=zipfile.ZIP_DEFLATED):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", method) as z:
        for item in entries:
            if isinstance(item, zipfile.ZipInfo):
                z.writestr(item, b"target")
            else:
                z.writestr(*item)
    return buf.getvalue()


SAMPLE_ICS = """BEGIN:VCALENDAR
VERSION:2.0
BEGIN:VEVENT
UID:u-utc
SUMMARY:UTC 會議\\, 含逗號
DTSTART:20261214T120000Z
DTEND:20261214T130000Z
END:VEVENT
BEGIN:VEVENT
UID:u-tzid
SUMMARY:台北時區
DTSTART;TZID=Asia/Taipei:20261214T090000
DURATION:PT90M
DESCRIPTION:第一行\\n第二行
BEGIN:VALARM
SUMMARY:ALARM_TITLE_SHOULD_NOT_LEAK
DESCRIPTION:ALARM_DESC
END:VALARM
END:VEVENT
BEGIN:VEVENT
UID:u-float
SUMMARY:浮動時間
DTSTART:20261215T100000
DTEND:20261215T110000
END:VEVENT
BEGIN:VEVENT
UID:u-allday
SUMMARY:整天活動
DTSTART;VALUE=DATE:20261216
DTEND;VALUE=DATE:20261217
END:VEVENT
BEGIN:VEVENT
UID:u-folded
SUMMARY:很長的標題會被折
 行但要接回來
DTSTART:20261217T010000Z
DTEND:20261217T020000Z
END:VEVENT
BEGIN:VEVENT
UID:u-cancel
SUMMARY:已取消
STATUS:CANCELLED
DTSTART:20261214T020000Z
DTEND:20261214T030000Z
END:VEVENT
BEGIN:VEVENT
UID:u-badtz
SUMMARY:未知時區
DTSTART;TZID=Mars/Olympus:20261214T090000
DTEND;TZID=Mars/Olympus:20261214T100000
END:VEVENT
BEGIN:VEVENT
UID:u-nostart
SUMMARY:缺開始時間
END:VEVENT
END:VCALENDAR
"""


class TempDirMixin:
    def make_temp_dir(self):
        d = Path(tempfile.mkdtemp(prefix="step78_"))
        self.addCleanup(lambda: shutil.rmtree(d, ignore_errors=True))
        return d


class CalendarReaderTests(unittest.TestCase):
    def test_ics_parsing_timezone_valarm_cancelled_folding(self):
        r = m.CalendarReader78(SAMPLE_ICS)
        self.assertEqual({s["id"] for s in r.skipped}, {"u-badtz", "u-nostart"})
        rows = r.list_events("2026-12-14", "2026-12-17")
        ids = {x["id"] for x in rows}
        self.assertEqual(ids, {"u-tzid", "u-utc", "u-float", "u-allday", "u-folded"})
        self.assertNotIn("u-cancel", ids)

        g_utc = r.get("u-utc")
        self.assertEqual(g_utc["start"], "2026-12-14T20:00:00+08:00")
        self.assertEqual(g_utc["title"], "UTC 會議, 含逗號")

        g_tz = r.get("u-tzid")
        self.assertEqual(g_tz["start"], "2026-12-14T09:00:00+08:00")
        self.assertEqual(g_tz["end"], "2026-12-14T10:30:00+08:00")
        self.assertEqual(g_tz["title"], "台北時區")
        self.assertEqual(g_tz["notes"], "第一行\n第二行")

        self.assertEqual(r.get("u-float")["start"], "2026-12-15T10:00:00+08:00")
        self.assertEqual(r.get("u-folded")["title"], "很長的標題會被折行但要接回來")
        self.assertEqual(r.get("u-allday")["all_day"], True)

        with self.assertRaises(m.CalError) as cx:
            r.get("u-cancel")
        self.assertEqual(cx.exception.code, "not_found")

    def test_rrule_variants_exdate_and_dst_wall_clock(self):
        ics = (
            "BEGIN:VCALENDAR\n"
            "BEGIN:VEVENT\nUID:d1\nSUMMARY:Daily\nDTSTART:20261201T090000\nDURATION:PT30M\n"
            "RRULE:FREQ=DAILY;INTERVAL=2;UNTIL=20261205\nEXDATE;VALUE=DATE:20261203\nEND:VEVENT\n"
            "BEGIN:VEVENT\nUID:w1\nSUMMARY:Weekly\nDTSTART:20261202T090000\nDURATION:PT30M\n"
            "RRULE:FREQ=WEEKLY;BYDAY=mo,we;COUNT=3\nEND:VEVENT\n"
            "BEGIN:VEVENT\nUID:m1\nSUMMARY:Monthly31\nDTSTART:20260131T090000\nDURATION:PT30M\n"
            "RRULE:FREQ=MONTHLY;COUNT=3\nEND:VEVENT\n"
            "BEGIN:VEVENT\nUID:m2\nSUMMARY:LastFri\nDTSTART:20260130T090000\nDURATION:PT30M\n"
            "RRULE:FREQ=MONTHLY;BYDAY=-1FR;COUNT=2\nEND:VEVENT\n"
            "BEGIN:VEVENT\nUID:y1\nSUMMARY:Yearly\nDTSTART:20251225T090000\nDURATION:PT30M\n"
            "RRULE:FREQ=YEARLY;COUNT=2\nEND:VEVENT\n"
            "BEGIN:VEVENT\nUID:ny\nSUMMARY:NY\nDTSTART;TZID=America/New_York:20260301T090000\nDURATION:PT1H\n"
            "RRULE:FREQ=WEEKLY;COUNT=2\nEND:VEVENT\n"
            "BEGIN:VEVENT\nUID:bad\nSUMMARY:BadRule\nDTSTART:20261201T090000\nDURATION:PT30M\n"
            "RRULE:FREQ=SECONDLY\nEND:VEVENT\n"
            "END:VCALENDAR\n"
        )
        r = m.CalendarReader78(ics)
        d_rows = [x["start"][:10] for x in r.list_events("2026-12-01", "2026-12-10") if x["id"] == "d1"]
        self.assertEqual(d_rows, ["2026-12-01", "2026-12-05"])

        w_rows = [x["start"][:10] for x in r.list_events("2026-12-01", "2026-12-31") if x["id"] == "w1"]
        self.assertEqual(w_rows, ["2026-12-02", "2026-12-07", "2026-12-09"])

        m_rows = [x["start"][:10] for x in r.list_events("2026-01-01", "2026-06-01") if x["id"] == "m1"]
        self.assertEqual(m_rows, ["2026-01-31", "2026-03-31", "2026-05-31"])

        m2_rows = [x["start"][:10] for x in r.list_events("2026-01-01", "2026-06-01") if x["id"] == "m2"]
        self.assertEqual(m2_rows, ["2026-01-30", "2026-02-27"])

        y_rows = [x["start"][:10] for x in r.list_events("2026-12-01", "2026-12-31") if x["id"] == "y1"]
        self.assertEqual(y_rows, ["2026-12-25"])

        try:
            from zoneinfo import ZoneInfo as _Z
            _Z("America/New_York")
            has_ny_tz = True
        except Exception:
            has_ny_tz = False
        if has_ny_tz:
            ny_rows = [x["start"][:16] for x in r.list_events("2026-03-01", "2026-03-15") if x["id"] == "ny"]
            self.assertEqual(ny_rows, ["2026-03-01T22:00", "2026-03-08T21:00"])
        self.assertTrue(any(w["id"] == "bad" for w in r.warnings))

    def test_half_open_range_cap_500_and_366_days(self):
        evs = [
            {
                "id": f"e-{i:03d}",
                "title": "ev",
                "start": "2026-12-14T09:00:00+08:00",
                "end": "2026-12-14T09:30:00+08:00",
            }
            for i in range(510)
        ]
        r = m.CalendarReader78(evs)
        out = m.call_tool(r, "cal_read", {"action": "list", "args": {"start": "2026-12-14", "end": "2026-12-14"}})
        self.assertTrue(out["ok"])
        self.assertEqual(out["tz"], "Asia/Taipei")
        self.assertEqual(len(out["data"]), 500)
        self.assertTrue(out.get("truncated"))

        # Half-open [start, end)
        r2 = m.CalendarReader78(
            [{"id": "x", "title": "t", "start": "2026-12-14T10:00:00", "end": "2026-12-14T11:00:00"}]
        )
        self.assertEqual(r2.list_events("2026-12-14T11:00:00", "2026-12-14T12:00:00"), [])
        self.assertEqual(r2.list_events("2026-12-14T09:00:00", "2026-12-14T10:00:00"), [])
        self.assertEqual(len(r2.list_events("2026-12-14T10:59:00", "2026-12-14T12:00:00")), 1)

        with self.assertRaises(m.CalError) as cx:
            r2.list_events("2026-01-01", "2027-01-05")
        self.assertEqual(cx.exception.code, "range_too_long")

    def test_busy_day_week_free(self):
        evs = [
            {"id": "a", "title": "SECRET_A", "start": "2026-12-14T10:00:00", "end": "2026-12-14T11:00:00"},
            {"id": "b", "title": "SECRET_B", "start": "2026-12-14T10:30:00", "end": "2026-12-14T12:00:00"},
            {"id": "ad", "title": "AllDay", "start": "2026-12-14", "end": "2026-12-15", "all_day": True},
        ]
        r = m.CalendarReader78(evs)
        busy = r.busy("2026-12-14", "2026-12-14")
        self.assertEqual(busy, [{"start": "2026-12-14T10:00:00+08:00", "end": "2026-12-14T12:00:00+08:00"}])
        self.assertNotIn("SECRET", json.dumps(busy))
        self.assertEqual(set(busy[0].keys()), {"start", "end"})

        free = r.free("2026-12-14", "2026-12-14", minutes=60)
        self.assertEqual(
            [(x["start"][11:16], x["end"][11:16]) for x in free],
            [("09:00", "10:00"), ("12:00", "18:00")],
        )
        self.assertEqual(len(r.day("2026-12-14")), 3)
        self.assertEqual(len(r.week("2026-12-16")), 3)

    def test_revoke_disabled_and_write_actions_denied(self):
        disabled = m.CalendarReader78(enabled=False)
        for act in ("list", "get", "busy", "day", "week", "free"):
            out = m.call_tool(disabled, "cal_read", {"action": act, "args": {"start": "BAD_TIME", "end": None}})
            self.assertFalse(out["ok"])
            self.assertEqual(out["code"], "denied")

        r = m.CalendarReader78()
        self.assertTrue(m.call_tool(r, "cal_read", {"action": "day", "args": {"date": "2026-12-14"}})["ok"])
        r.revoke()
        out = m.call_tool(r, "cal_read", {"action": "list", "args": {"start": "BAD", "end": "BAD"}})
        self.assertFalse(out["ok"])
        self.assertEqual(out["code"], "denied")

        r_on = m.CalendarReader78()
        for w_act in ("create", "update", "delete", "send", "invite", "cancel", "import", "save"):
            out = m.call_tool(r_on, "cal_read", {"action": w_act, "args": {"title": "hack"}})
            self.assertFalse(out["ok"])
            self.assertEqual(out["code"], "denied")


class DataSandboxTests(TempDirMixin, unittest.TestCase):
    def setUp(self):
        self.root = self.make_temp_dir()
        self.db_path = self.root / "sandbox.db"
        self.sandbox = m.DataSandbox78(self.db_path)
        self.addCleanup(self.sandbox.close)

    def test_db_path_validation_and_persist_mode(self):
        for bad in (":memory:", "file:x?mode=memory", "../escape.db", str(self.root)):
            with self.assertRaises(ValueError):
                m.DataSandbox78(bad)
        mode = self.sandbox.db.execute("PRAGMA journal_mode").fetchone()[0]
        self.assertEqual(str(mode).lower(), "persist")

    def test_load_csv_cp950_thousands_leading_zero_json_jsonl_sqlite_ro(self):
        csv_p = self.root / "sales.csv"
        csv_p.write_bytes('品名;金額;代碼\n魚飼料;"1,200";007\n水草;30;010\n'.encode("cp950"))
        info = self.sandbox.load("east", csv_p, name="sales")
        self.assertEqual(info["encoding"], "cp950")
        self.assertEqual(info["delimiter"], ";")
        self.assertEqual(info["columns"], {"品名": "TEXT", "金額": "INTEGER", "代碼": "TEXT"})
        res = self.sandbox.sql("east", 'SELECT SUM("金額"), MIN("代碼") FROM sales')
        self.assertEqual(res["rows"], [[1230, "007"]])

        tsv_p = self.root / "items.tsv"
        tsv_p.write_text("k\tv\nx\t1.5\n", encoding="utf-8")
        self.assertEqual(self.sandbox.load("east", tsv_p)["rows"], 1)

        jsonl_p = self.root / "logs.jsonl"
        jsonl_p.write_text('{"id": 1, "tag": "a"}\n{"id": 2, "tag": "b"}\n', encoding="utf-8")
        self.assertEqual(self.sandbox.load("east", jsonl_p)["rows"], 2)

        ext_db = self.root / "external.sqlite"
        con = sqlite3.connect(str(ext_db))
        con.execute("CREATE TABLE stock(item TEXT, qty INTEGER)")
        con.execute("INSERT INTO stock VALUES ('guppy', 12)")
        con.commit()
        con.close()
        before = ext_db.read_bytes()
        s_info = m.call_tool(self.sandbox, "data_load", {"workspace": "east", "path": str(ext_db)})
        self.assertEqual(s_info["kind"], "sqlite")
        self.assertEqual(self.sandbox.sql("east", "SELECT qty FROM stock")["rows"], [[12]])
        self.assertEqual(ext_db.read_bytes(), before)

    def test_describe_marks_untrusted_data_and_workspace_isolation(self):
        p_e = self.root / "east.csv"
        p_w = self.root / "west.csv"
        p_e.write_text("name,secret\nalice,EAST_SECRET\n", encoding="utf-8")
        p_w.write_text("name,secret\nbob,WEST_SECRET\n", encoding="utf-8")
        self.sandbox.load("east", p_e, name="secrets")
        self.sandbox.load("west", p_w, name="secrets")

        desc_e = m.call_tool(self.sandbox, "data_describe", {"workspace": "east", "table": "secrets"})
        self.assertTrue(desc_e["untrusted_data"])
        self.assertEqual(desc_e["sample"], [["alice", "EAST_SECRET"]])
        self.assertTrue(self.sandbox.describe("east")["untrusted_data"])

        self.assertEqual(self.sandbox.sql("east", "SELECT secret FROM secrets")["rows"], [["EAST_SECRET"]])
        self.assertEqual(self.sandbox.sql("west", "SELECT secret FROM secrets")["rows"], [["WEST_SECRET"]])

        # Cross-workspace physical table or metadata table access must be blocked by authorizer
        west_phys = f"__ws_{self.sandbox._ws_hash('west')}_secrets"
        for bad_sql in (
            f'SELECT * FROM "{west_phys}"',
            "SELECT * FROM _ws78_tables",
            "SELECT * FROM sqlite_master",
            f"SELECT * FROM pragma_table_info('{west_phys}')",
            "SELECT * FROM pragma_table_list",
        ):
            with self.assertRaises(m.SqlRejected, msg=bad_sql):
                self.sandbox.sql("east", bad_sql)

    def test_sql_dual_gates_timeout_and_row_cap(self):
        p = self.root / "nums.csv"
        p.write_text("n\n" + "\n".join(str(i) for i in range(15)), encoding="utf-8")
        self.sandbox.load("east", p, name="nums")

        # Gate 1 & Gate 2 checks
        for bad in (
            "DELETE FROM nums",
            "DROP TABLE nums",
            "INSERT INTO nums VALUES (99)",
            "UPDATE nums SET n=0",
            "ATTACH 'x.db' AS x",
            "PRAGMA writable_schema=1",
            "SELECT 1; DROP TABLE nums",
            "WITH x AS (SELECT 1) SELECT * FROM x WHERE (SELECT COUNT(*) FROM pragma_database_list)",
        ):
            with self.assertRaises(m.SqlRejected, msg=bad):
                self.sandbox.sql("east", bad)

        # Authorizer backstop even if Gate 1 bypassed
        nums_phys = f"__ws_{self.sandbox._ws_hash('east')}_nums"
        orig_validate = m.validate_select
        m.validate_select = lambda s: s
        try:
            with self.assertRaises(m.SqlRejected):
                self.sandbox.sql("east", f'DELETE FROM "{nums_phys}"')
        finally:
            m.validate_select = orig_validate
        self.assertEqual(self.sandbox.sql("east", "SELECT COUNT(*) FROM nums")["rows"], [[15]])

        # Valid CTE & EXPLAIN QUERY PLAN
        self.assertEqual(
            self.sandbox.sql("east", "WITH t AS (SELECT n FROM nums) SELECT SUM(n), ';' FROM t;")["rows"],
            [[105, ";"]],
        )
        eqp = self.sandbox.sql("east", "EXPLAIN QUERY PLAN SELECT * FROM nums")
        self.assertTrue(len(eqp["rows"]) >= 1)

        # Row limit truncation
        limited = self.sandbox.sql("east", "SELECT n FROM nums ORDER BY n", limit=5)
        self.assertTrue(limited["truncated"])
        self.assertEqual(len(limited["rows"]), 5)

        # Progress handler timeout
        self.sandbox.query_ms = 40
        with self.assertRaisesRegex(m.DataError, "中斷"):
            self.sandbox.sql(
                "east",
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c) SELECT COUNT(*) FROM c",
            )

    def test_export_json_and_csv_formula_injection_defense(self):
        p = self.root / "inj.csv"
        p.write_text("title,val\nnormal,1\n", encoding="utf-8")
        self.sandbox.load("east", p, name="inj")
        res = m.call_tool(
            self.sandbox,
            "data_sql",
            {
                "workspace": "east",
                "sql": (
                    "SELECT '=CMD()' AS \"=hdr\", '+1+1' AS c_plus, '-2' AS c_minus, "
                    "'@SUM(A1)' AS c_at, char(9) || 'x' AS c_tab, char(10) || 'y' AS c_lf, "
                    "char(13) || 'z' AS c_cr, '＝1' AS c_fw_eq, '＋1' AS c_fw_plus, "
                    "'－1' AS c_fw_minus, '＠1' AS c_fw_at, -42 AS num"
                ),
            },
        )
        out_csv = self.root / "safe.csv"
        m.call_tool(self.sandbox, "data_export", {"workspace": "east", "target": res["id"], "path": str(out_csv)})
        raw = out_csv.read_bytes()
        self.assertTrue(raw.startswith(b"\xef\xbb\xbf"))
        with out_csv.open(encoding="utf-8-sig", newline="") as fh:
            rows = list(csv.reader(fh))
        self.assertEqual(rows[0][0], "'=hdr")
        self.assertEqual(
            rows[1],
            [
                "'=CMD()",
                "'+1+1",
                "'-2",
                "'@SUM(A1)",
                "'\tx",
                "'\ny",
                "'\rz",
                "'＝1",
                "'＋1",
                "'－1",
                "'＠1",
                "-42",
            ],
        )

        out_json = self.root / "safe.json"
        m.call_tool(self.sandbox, "data_export", {"workspace": "east", "target": res["id"], "path": str(out_json)})
        loaded = json.loads(out_json.read_text(encoding="utf-8"))
        self.assertEqual(loaded[0]["num"], -42)
        self.assertEqual(loaded[0]["=hdr"], "=CMD()")

        # Cross-workspace export rejected
        with self.assertRaises(m.DataError):
            self.sandbox.export("west", res["id"], self.root / "leak.json")


class AttachmentVaultTests(TempDirMixin, unittest.TestCase):
    def setUp(self):
        self.root = self.make_temp_dir()
        self.db_path = self.root / "vault.db"
        self.vault_dir = self.root / "vault"
        self.vault = m.AttachmentVault78(self.db_path, self.vault_dir)
        self.addCleanup(self.vault.close)

    def _put_inbox(self, name, data):
        p = self.vault.inbox / name
        p.write_bytes(data)
        return p

    def test_persist_mode_and_db_path_validation(self):
        for bad in (":memory:", "file:v?mode=memory", "../v.db", str(self.root)):
            with self.assertRaises(ValueError):
                m.AttachmentVault78(bad, self.root / "v2")
        self.assertEqual(str(self.vault.db.execute("PRAGMA journal_mode").fetchone()[0]).lower(), "persist")

    def test_workspace_bot_isolation_and_sha256_dedup(self):
        self._put_inbox("a.txt", b"shared-payload")
        self._put_inbox("b.txt", b"shared-payload")

        a1 = m.call_tool(self.vault, "file_receive", {"workspace": "east", "bot_id": "alice", "name": "a.txt"})
        a2 = m.call_tool(self.vault, "file_receive", {"workspace": "east", "bot_id": "alice", "name": "b.txt"})
        self.assertFalse(a1["duplicate"])
        self.assertTrue(a2["duplicate"])
        self.assertEqual(a1["id"], a2["id"])

        # Different bot or different workspace gets its own record while blob is SHA-256 deduplicated
        b1 = m.call_tool(self.vault, "file_receive", {"workspace": "east", "bot_id": "bob", "name": "a.txt"})
        self.assertFalse(b1["duplicate"])
        self.assertNotEqual(b1["id"], a1["id"])
        self.assertEqual(b1["sha256"], a1["sha256"])
        self.assertEqual(len(list(self.vault.blobs_dir.iterdir())), 1)

        # Alice cannot info/pack/send/delete Bob's file
        for tool_name, extra in (
            ("file_info", {"id": b1["id"]}),
            ("file_send", {"id": b1["id"]}),
            ("file_delete", {"id": b1["id"]}),
            ("file_pack", {"ids": [b1["id"]]}),
            ("attach_file", {"id": b1["id"]}),
        ):
            with self.assertRaises(m.FilesError):
                m.call_tool(self.vault, tool_name, {"workspace": "east", "bot_id": "alice", **extra})

        # Deleting Alice's copy preserves Bob's file & blob
        self.assertTrue(m.call_tool(self.vault, "file_delete", {"workspace": "east", "bot_id": "alice", "id": a1["id"]})["ok"])
        self.assertEqual(len(m.call_tool(self.vault, "file_list", {"workspace": "east", "bot_id": "alice"})["files"]), 0)
        self.assertEqual(len(m.call_tool(self.vault, "file_list", {"workspace": "east", "bot_id": "bob"})["files"]), 1)
        self.assertTrue((self.vault.blobs_dir / b1["sha256"]).is_file())


    @unittest.skipUnless(hasattr(os, "symlink"), "symlink unavailable")
    def test_inbox_symlink(self):
        outside = self.root / "outside.txt"
        outside.write_text("secret", encoding="utf-8")
        link = self.vault.inbox / "sym.txt"
        try:
            os.symlink(outside, link)
        except OSError as exc:
            if getattr(exc, "winerror", None) == 1314:
                self.skipTest("symlink privilege 1314")
            raise
        with self.assertRaises(m.FilesError):
            self.vault.receive("east", "alice", link)

    @unittest.skipUnless(os.name == "nt", "Windows junction")
    def test_inbox_junction(self):
        ext_dir = self.root / "ext_dir"
        ext_dir.mkdir()
        (ext_dir / "leak.txt").write_text("leak", encoding="utf-8")
        junc = self.vault.inbox / "junc_dir"
        # Localized cmd output can use a different code page from Python.
        res = subprocess.run(
            ["cmd", "/d", "/c", "mklink", "/J", str(junc), str(ext_dir)],
            capture_output=True, timeout=15,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIsInstance(res.stdout, bytes)
        self.assertTrue((junc / "leak.txt").is_file())
        with self.assertRaises(m.FilesError):
            self.vault.receive("east", "alice", junc / "leak.txt")
        with self.assertRaises(m.FilesError):
            self.vault.receive("east", "alice", junc)

    def test_inbox_outbox_boundaries_no_overwrite_and_reject_links_dirs(self):
        outside = self.root / "outside.txt"
        outside.write_text("secret", encoding="utf-8")
        with self.assertRaises(m.FilesError):
            self.vault.receive("east", "alice", outside)
        with self.assertRaises(m.FilesError):
            m.call_tool(self.vault, "file_receive", {"workspace": "east", "bot_id": "alice", "name": "../outside.txt"})
        with self.assertRaises(m.FilesError):
            m.call_tool(self.vault, "attach_file", {"workspace": "east", "bot_id": "alice", "path": str(outside)})

        # Directory refused
        (self.vault.inbox / "adir").mkdir()
        with self.assertRaises(m.FilesError):
            self.vault.receive("east", "alice", self.vault.inbox / "adir")

        # Outbox export never overwrites
        self._put_inbox("rep.txt", b"hello")
        rec = m.call_tool(self.vault, "attach_file", {"workspace": "east", "bot_id": "alice", "name": "rep.txt"})
        p1 = Path(m.call_tool(self.vault, "file_send", {"workspace": "east", "bot_id": "alice", "id": rec["id"]})["path"])
        p2 = Path(m.call_tool(self.vault, "file_send", {"workspace": "east", "bot_id": "alice", "id": rec["id"]})["path"])
        self.assertEqual(p1.name, "rep.txt")
        self.assertEqual(p2.name, "rep (2).txt")
        self.assertEqual(p1.parent.resolve(), self.vault.outbox.resolve())

    def test_filename_sanitization_rlo_double_ext_and_magic_bytes(self):
        self.assertEqual(m.safe_name("../../etc/passwd"), "passwd")
        self.assertEqual(m.safe_name("CON.txt"), "_CON.txt")
        self.assertEqual(m.safe_name("NUL"), "_NUL")
        self.assertEqual(m.safe_name("a<b>:c?.txt"), "a_b__c_.txt")
        self.assertEqual(m.safe_name("cod\u202egpj.exe"), "codgpj.exe")

        samples = {
            "a.png": (_png_bytes(3, 2), "png"),
            "a.jpg": (_jpeg_bytes(5, 4), "jpeg"),
            "a.gif": (_gif_bytes(2, 2), "gif"),
            "a.webp": (b"RIFF\x00\x00\x00\x00WEBPVP8 ", "webp"),
            "a.pdf": (_pdf_bytes(2), "pdf"),
            "a.zip": (_zip_bytes([("x.txt", "hi")]), "zip"),
            "a.sqlite": (b"SQLite format 3\x00" + b"\x00" * 84, "sqlite"),
            "a.exe": (b"MZ\x90\x00" + b"\x00" * 60, "exe"),
            "a.so": (b"\x7fELF\x02\x01\x01" + b"\x00" * 9, "elf"),
            "a.txt": ("繁體中文".encode("cp950"), "text"),
        }
        for name, (data, expected_kind) in samples.items():
            self._put_inbox(name, data)
            got = m.call_tool(self.vault, "file_receive", {"workspace": "east", "bot_id": "alice", "name": name})
            self.assertEqual(got["kind"], expected_kind, name)

        # RLO + double extension + extension mismatch + PE detection (distinct bytes to avoid dedup)
        rlo_item = self.vault.receive_bytes("east", "alice", b"MZ\x90\x00\x01" + b"\x00" * 59, "invoice.pdf.\u202eexe")
        self.assertEqual(rlo_item["kind"], "exe")
        self.assertNotIn("\u202e", rlo_item["name"])
        joined = " | ".join(rlo_item["warnings"])
        self.assertIn("RLO", joined)
        self.assertIn("禁止自動執行", joined)

        dbl_item = self.vault.receive_bytes("east", "alice", b"MZ\x90\x00\x02" + b"\x00" * 59, "發票.pdf.exe")
        self.assertTrue(any("雙副檔名" in w for w in dbl_item["warnings"]))

        disguised = self.vault.receive_bytes("east", "alice", b"MZ\x90\x00\x03" + b"\x00" * 59, "photo.png")
        self.assertEqual(disguised["kind"], "exe")
        self.assertTrue(any("不符" in w for w in disguised["warnings"]))

    def test_pack_unpack_and_zip_bomb_preflight_zero_landing(self):
        a = self.vault.receive_bytes("east", "alice", b"one", "n.txt")
        b = self.vault.receive_bytes("east", "alice", b"two", "n.txt")
        packed = m.call_tool(
            self.vault,
            "file_pack",
            {"workspace": "east", "bot_id": "alice", "ids": [a["id"], b["id"]], "name": "bundle"},
        )
        self.assertEqual(packed["name"], "bundle.zip")
        unpacked = m.call_tool(self.vault, "file_unpack", {"workspace": "east", "bot_id": "alice", "id": packed["id"]})
        self.assertEqual(len(unpacked["files"]), 2)

        before_ids = {f["id"] for f in self.vault.list_files("east", "alice")}

        # 1) Traversal / absolute paths
        for bad in ("../evil.txt", "/abs.txt", "C:/win.txt", "sub/../../evil.txt"):
            z = self.vault.receive_bytes("east", "alice", _zip_bytes([(bad, "x")]), f"bad_{len(bad)}.zip")
            with self.assertRaises(m.FilesError):
                self.vault.unpack("east", "alice", z["id"])

        # 2) Symlink inside zip
        link = zipfile.ZipInfo("sym")
        link.external_attr = (stat.S_IFLNK | 0o777) << 16
        z_sym = self.vault.receive_bytes("east", "alice", _zip_bytes([link]), "sym.zip")
        with self.assertRaises(m.FilesError):
            self.vault.unpack("east", "alice", z_sym["id"])

        # 3) Encrypted entry
        raw_enc = bytearray(_zip_bytes([("x.txt", "x")], zipfile.ZIP_STORED))
        raw_enc[6] |= 1
        cd = raw_enc.rfind(b"PK\x01\x02")
        raw_enc[cd + 8] |= 1
        z_enc = self.vault.receive_bytes("east", "alice", bytes(raw_enc), "enc.zip")
        with self.assertRaises(m.FilesError):
            self.vault.unpack("east", "alice", z_enc["id"])

        # 4) Duplicate entries (case-insensitive)
        z_dup = self.vault.receive_bytes("east", "alice", _zip_bytes([("A.txt", "1"), ("a.txt", "2")]), "dup.zip")
        with self.assertRaises(m.FilesError):
            self.vault.unpack("east", "alice", z_dup["id"])

        # 5) > 2000 files
        z_many = self.vault.receive_bytes(
            "east",
            "alice",
            _zip_bytes([(f"f{i}.txt", "x") for i in range(2001)], zipfile.ZIP_STORED),
            "many.zip",
        )
        with self.assertRaises(m.FilesError):
            self.vault.unpack("east", "alice", z_many["id"])

        # 6) > 500MB declared size (crafted header)
        raw_500 = bytearray(_zip_bytes([("huge.bin", "x")], zipfile.ZIP_STORED))
        cd_500 = raw_500.rfind(b"PK\x01\x02")
        struct.pack_into("<I", raw_500, cd_500 + 24, 501 * 1024 * 1024)
        struct.pack_into("<I", raw_500, 22, 501 * 1024 * 1024)
        z_500 = self.vault.receive_bytes("east", "alice", bytes(raw_500), "over500.zip")
        with self.assertRaises(m.FilesError):
            self.vault.unpack("east", "alice", z_500["id"])

        # 7) Compression ratio > 100x (>1MB)
        z_bomb = self.vault.receive_bytes(
            "east", "alice", _zip_bytes([("zeros.bin", b"\x00" * (4 * 1024 * 1024))]), "bomb.zip"
        )
        with self.assertRaisesRegex(m.FilesError, "壓縮比"):
            self.vault.unpack("east", "alice", z_bomb["id"])

        # 8) Streaming mismatch / exceeding limit aborts & cleans partial (zero landing)
        raw_liar = bytearray(_zip_bytes([("ok.txt", "safe"), ("liar.bin", b"A" * (2 * 1024 * 1024))]))
        cd_liar = raw_liar.rfind(b"PK\x01\x02")
        struct.pack_into("<I", raw_liar, cd_liar + 24, 500_000)
        z_liar = self.vault.receive_bytes("east", "alice", bytes(raw_liar), "liar.zip")
        with self.assertRaises(m.FilesError):
            self.vault.unpack("east", "alice", z_liar["id"])

        # Streaming written > MAX_UNPACK_BYTES guard when preflight bypassed
        z_stream = self.vault.receive_bytes("east", "alice", _zip_bytes([("ok.txt", "safe"), ("big.txt", "x" * 2048)]), "stream.zip")
        orig_max = m.MAX_UNPACK_BYTES
        orig_prob = m.zip_problems
        m.MAX_UNPACK_BYTES = 512
        m.zip_problems = lambda infos: []
        try:
            with self.assertRaisesRegex(m.FilesError, "超標"):
                self.vault.unpack("east", "alice", z_stream["id"])
        finally:
            m.MAX_UNPACK_BYTES = orig_max
            m.zip_problems = orig_prob

        # Zero partial leftovers & zero leaked unpacked files
        self.assertEqual(list(self.vault.partial.iterdir()), [])
        after_names = {f["name"] for f in self.vault.list_files("east", "alice")} - {
            f["name"] for f in self.vault.list_files("east", "alice") if f["id"] in before_ids
        }
        self.assertNotIn("evil.txt", after_names)
        self.assertNotIn("ok.txt", after_names)
        self.assertNotIn("zeros.bin", after_names)


class IsolationAndStaticTests(TempDirMixin, unittest.TestCase):
    def test_pure_stdlib_and_no_ui_or_network(self):
        src = Path(m.__file__).read_text(encoding="utf-8")
        imports = set(re.findall(r"^\s*(?:from|import)\s+([a-zA-Z_][\w.]*)", src, flags=re.M))
        allowed_stdlib = {
            "__future__", "calendar", "contextlib", "csv", "datetime", "hashlib", "io",
            "json", "os", "pathlib", "re", "secrets", "shutil", "sqlite3", "stat",
            "struct", "threading", "time", "unicodedata", "wave", "xml.etree.ElementTree",
            "zipfile", "zoneinfo", "xml.etree",
        }
        self.assertTrue(imports <= allowed_stdlib, imports - allowed_stdlib)
        code_no_docs = re.sub(r'""".*?"""', "", src, flags=re.S)
        self.assertNotIn("tkinter", code_no_docs)

    def test_clean_subprocess_without_sitecustomize(self):
        pkg_dir = Path(__file__).resolve().parent
        sub_dir = self.make_temp_dir()
        script = """
import sqlite3, sys
from pathlib import Path
assert "sitecustomize" not in sys.modules
sys.path.insert(0, sys.argv[1])
import workspace_tools78 as wt

root = Path(sys.argv[2])
cal = wt.CalendarReader78()
assert wt.call_tool(cal, "cal_read", {"action": "day", "args": {"date": "2026-12-14"}})["ok"]

ds = wt.DataSandbox78(root / "ds.db")
assert str(ds.db.execute("PRAGMA journal_mode").fetchone()[0]).lower() == "persist"
csv_p = root / "d.csv"
csv_p.write_text("a,b\\n1,007\\n", encoding="utf-8")
ds.load("w1", csv_p, name="t1")
assert ds.sql("w1", "SELECT a, b FROM t1")["rows"] == [[1, "007"]]
ds.close()

av = wt.AttachmentVault78(root / "av.db", root / "vault")
assert str(av.db.execute("PRAGMA journal_mode").fetchone()[0]).lower() == "persist"
(av.inbox / "hi.txt").write_text("hi", encoding="utf-8")
rec = wt.call_tool(av, "file_receive", {"workspace": "w1", "bot_id": "b1", "name": "hi.txt"})
assert rec["kind"] == "text"
av.close()
print("CLEAN_SUBPROCESS_OK")
"""
        proc = subprocess.run(
            [sys.executable, "-S", "-c", script, str(pkg_dir), str(sub_dir)],
            cwd=str(sub_dir),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("CLEAN_SUBPROCESS_OK", proc.stdout)

    def test_tool_definitions_complete(self):
        names = {t["name"] for t in m.TOOL_DEFINITIONS}
        expected = {
            "cal_read",
            "data_load", "data_describe", "data_sql", "data_export",
            "attach_file", "file_receive", "file_list", "file_info",
            "file_pack", "file_unpack", "file_send", "file_delete",
        }
        self.assertEqual(names, expected)


if __name__ == "__main__":
    unittest.main()
