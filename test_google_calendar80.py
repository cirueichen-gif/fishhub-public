"""Offline fixtures for GoogleCalendar80. No network requests are made."""
import io
import json
import sqlite3
import tempfile
import unittest
from collections import deque
from contextlib import closing
from datetime import timedelta
from pathlib import Path
from unittest.mock import MagicMock, NonCallableMock, Mock, patch
from urllib.error import HTTPError
from urllib.parse import quote

import google_calendar80 as cal


TOKEN = "fake-token/80+"
MIXED_TOKEN = "fake-token%2f80%2B"
MASK = "［已遮罩］"
START = "2026-12-15"
END = "2026-12-18"
URL = "https://calendar.example/feed.ics"
PUBLIC = "93.184.216.34"
ICS = """BEGIN:VCALENDAR
VERSION:2.0
BEGIN:VEVENT
UID:daily
SUMMARY:Daily
DTSTART:20261215T013000Z
DTEND:20261215T023000Z
RRULE:FREQ=DAILY;COUNT=2
END:VEVENT
BEGIN:VEVENT
UID:holiday
SUMMARY:Holiday
DTSTART;VALUE=DATE:20261215
DTEND;VALUE=DATE:20261216
END:VEVENT
BEGIN:VEVENT
UID:gone
DTSTART;VALUE=DATE:20261216
STATUS:CANCELLED
END:VEVENT
END:VCALENDAR
"""


def page(items=(), *, next_page=None, cursor=None):
    data = {"items": list(items)}
    if next_page is not None:
        data["nextPageToken"] = next_page
    if cursor is not None:
        data["nextSyncToken"] = cursor
    return cal.Response(200, {}, json=data)


def timed(event_id, hour=1, **extras):
    return {
        "id": event_id, "summary": event_id,
        "start": {"dateTime": f"2026-12-15T{hour:02}:00:00Z"},
        "end": {"dateTime": f"2026-12-15T{hour + 1:02}:00:00Z"},
        **extras,
    }


class FakeTransport:
    def __init__(self):
        self.replies = deque()
        self.calls = []
        self.ics_calls = []
        self.ics_response = cal.Response(200, {}, text=ICS)

    def request(self, method, url, headers, params, body):
        self.calls.append((method, url, headers.copy(), params.copy(), body))
        answer = self.replies.popleft()
        if isinstance(answer, Exception):
            raise answer
        if callable(answer):
            return answer()
        return answer

    def fetch_ics(self, url, **options):
        self.ics_calls.append((url, options))
        if isinstance(self.ics_response, Exception):
            raise self.ics_response
        return self.ics_response


class Calendar80Tests(unittest.TestCase):
    def setUp(self):
        for target in ("socket.socket.connect", "socket.socket.connect_ex", "socket.getaddrinfo"):
            guard = patch(target, side_effect=AssertionError("offline test attempted network I/O"))
            guard.start()
            self.addCleanup(guard.stop)
        self.wire = FakeTransport()
        self.resolve = Mock(return_value=[PUBLIC])
        self.state = Path(tempfile.mkdtemp(prefix="calendar80_")) / "sync.sqlite"
        self.reader = self.client()

    def client(self):
        return cal.GoogleCalendar80(
            lambda: TOKEN, transport=self.wire, resolver=self.resolve,
            state_path=self.state, timeout=4,
        )

    def add(self, *replies):
        self.wire.replies.extend(replies)

    def params(self, index=-1):
        return self.wire.calls[index][3]

    def cursor(self, workspace="a", calendar="main"):
        with closing(sqlite3.connect(self.state)) as db:
            return db.execute(
                "SELECT cursor, generation FROM calendar80_sync WHERE workspace=? AND calendar_id=?",
                (workspace, calendar),
            ).fetchone()

    def list_events(self, calendar="main", **options):
        return self.reader.list_events(calendar, START, END, **options)

    def ics(self, url=URL):
        return self.reader.fetch_ics(url, time_min=START, time_max=END)

    def test_calendar_list_paginates_and_uses_get(self):
        self.add(page([{"id": "a"}], next_page="p2"), page([{"id": "b", "summary": "B"}]))
        result = self.reader.list_calendars()
        self.assertEqual([row["id"] for row in result["calendars"]], ["a", "b"])
        self.assertEqual(self.params(0), {"minAccessRole": "reader"})
        self.assertEqual(self.params(1), {"minAccessRole": "reader", "pageToken": "p2"})
        method, url, headers, _, body = self.wire.calls[0]
        self.assertEqual((method, url, body), ("GET", cal.API + "/users/me/calendarList", None))
        self.assertEqual(headers["Authorization"], "Bearer " + TOKEN)

    def test_events_query_pagination_and_encoded_id(self):
        self.add(page([timed("late", 2)], next_page="p"), page([timed("early")]))
        result = self.list_events("person@example.test/a", max_results=23)
        self.assertEqual([row["id"] for row in result["events"]], ["early", "late"])
        self.assertTrue(self.wire.calls[0][1].endswith("/person%40example.test%2Fa/events"))
        self.assertEqual(self.params(0), {
            "timeMin": "2026-12-15T00:00:00+08:00", "timeMax": "2026-12-18T00:00:00+08:00",
            "singleEvents": "true", "timeZone": "Asia/Taipei", "maxResults": 23,
        })
        self.assertEqual(self.params(1), {**self.params(0), "pageToken": "p"})

    def test_dedup_and_cancelled_tombstone(self):
        self.add(
            page([timed("drop"), timed("same", 2)], next_page="p"),
            page([{"id": "drop", "status": "CaNCeLLeD"}, timed("same", 3)]),
        )
        result = self.list_events()
        self.assertEqual([(row["id"], row["start"].hour) for row in result["events"]], [("same", 11)])

    def test_taipei_aware_and_all_day_exclusive_end(self):
        day = {"id": "day", "start": {"date": "2026-12-15"}, "end": {"date": "2026-12-16"}}
        self.add(page([timed("timed"), day]))
        first, second = self.list_events()["events"]
        self.assertTrue(first["all_day"])
        self.assertEqual(first["start"].isoformat(), "2026-12-15T00:00:00+08:00")
        self.assertEqual(first["end"].isoformat(), "2026-12-16T00:00:00+08:00")
        self.assertFalse(second["all_day"])
        self.assertEqual(second["start"].isoformat(), "2026-12-15T09:00:00+08:00")
        self.assertEqual(second["start"].utcoffset(), timedelta(hours=8))

    def test_sync_commits_only_final_token_and_returns_tombstones(self):
        self.add(
            page([timed("x")], next_page="page2", cursor="premature"),
            page([timed("y")], cursor="first"),
            page([{"id": "x", "status": "cancelled"}], next_page="pageB", cursor="also-premature"),
            page([timed("y", 2)], cursor="second"),
            page(cursor="third"),
        )
        first = self.reader.sync("a", "main")
        second = self.client().sync("a", "main")
        third = self.client().sync("a", "main")
        self.assertTrue(first["full"])
        self.assertFalse(second["full"])
        self.assertTrue(third["ok"])
        self.assertEqual(second["removed_ids"], ["x"])
        self.assertEqual([event["id"] for event in second["events"]], ["y"])
        self.assertEqual(self.params(2)["syncToken"], "first")
        self.assertEqual(self.params(3)["syncToken"], "first")
        self.assertEqual(self.params(4)["syncToken"], "second")
        self.assertTrue(all("timeMin" not in entry[3] and "timeMax" not in entry[3] for entry in self.wire.calls))
        self.assertEqual(self.cursor(), ("third", 3))

    def test_missing_final_token_never_advances(self):
        self.add(page(cursor="old"), page(next_page="p", cursor="premature"), page())
        self.assertTrue(self.reader.sync("a", "main")["ok"])
        self.assertEqual(self.reader.sync("a", "main")["code"], "bad_response")
        self.assertEqual(self.cursor(), ("old", 1))

    def test_partial_failure_never_advances(self):
        self.add(page(cursor="old"), page(next_page="p"), cal.Response(503, {}))
        self.reader.sync("a", "main")
        self.assertEqual(self.reader.sync("a", "main")["code"], "upstream_error")
        self.assertEqual(self.cursor(), ("old", 1))

    def test_410_clears_persisted_cursor_before_full_sync(self):
        def full():
            self.assertEqual(self.cursor(), (None, 2))
            return page([timed("new")], cursor="fresh")

        self.add(page(cursor="expired"), cal.Response(410, {}), full)
        self.assertTrue(self.reader.sync("a", "main")["ok"])
        result = self.reader.sync("a", "main")
        self.assertTrue(result["ok"], result)
        self.assertTrue(result["full"], result)
        self.assertEqual(self.params(1)["syncToken"], "expired")
        self.assertNotIn("syncToken", self.params(2))
        self.assertEqual(self.cursor(), ("fresh", 3))

    def test_410_retries_once_and_clear_survives_restart(self):
        self.add(page(cursor="expired"), cal.Response(410, {}), cal.Response(410, {}), page(cursor="new"))
        self.reader.sync("a", "main")
        self.assertEqual(self.reader.sync("a", "main")["status"], 410)
        self.assertEqual(len(self.wire.calls), 3)
        self.assertEqual(self.cursor(), (None, 2))
        self.assertTrue(self.client().sync("a", "main")["full"])
        self.assertNotIn("syncToken", self.params())

    def test_state_isolated_by_workspace_and_calendar(self):
        self.add(*(page(cursor=value) for value in ["alpha", "beta", "other", "alpha2", "beta2", "other2"]))
        for workspace, calendar in (("a", "main"), ("b", "main"), ("a", "alt")) * 2:
            self.assertTrue(self.client().sync(workspace, calendar)["ok"])
        self.assertEqual([entry[3].get("syncToken") for entry in self.wire.calls],
                         [None, None, None, "alpha", "beta", "other"])
        self.assertEqual(self.cursor("b"), ("beta2", 2))
        self.assertEqual(self.cursor("a", "alt"), ("other2", 2))

    def test_stale_concurrent_sync_cannot_overwrite_new_cursor(self):
        def stale():
            self.assertTrue(self.client().sync("a", "main")["ok"])
            return page(cursor="stale")

        self.add(page(cursor="old"), stale, page(cursor="newer"))
        self.reader.sync("a", "main")
        self.assertEqual(self.reader.sync("a", "main").get("code"), "sync_conflict")
        self.assertEqual(self.cursor(), ("newer", 2))

    def test_explicit_persist_on_every_connection(self):
        actual_connect = sqlite3.connect
        queries = []

        def traced(*args, **kwargs):
            db = actual_connect(*args, **kwargs)
            statements = []
            queries.append(statements)
            db.set_trace_callback(statements.append)
            return db

        self.add(page(cursor="cursor"))
        with patch.object(cal.sqlite3, "connect", traced):
            self.assertTrue(self.reader.sync("a", "main")["ok"])
        self.assertEqual(len(queries), 2)
        self.assertTrue(all("PRAGMA journal_mode=PERSIST" in statements for statements in queries))

    def test_persist_mode_must_be_verified(self):
        db = Mock()
        db.execute.return_value.fetchone.return_value = ("delete",)
        with patch.object(cal.sqlite3, "connect", return_value=db):
            self.assertEqual(self.reader.sync("a", "main")["code"], "state_error")
        db.close.assert_called_once()
        self.assertFalse(self.wire.calls)

    def test_http_errors_are_structured_and_never_retried(self):
        for status, code in ((401, "unauthorized"), (403, "forbidden"),
                             (429, "rate_limited"), (500, "upstream_error")):
            with self.subTest(status=status):
                self.add(cal.Response(status, {"retry-after": "42"}, text=TOKEN))
                result = self.reader.list_calendars()
                expected = {"ok": False, "status": status, "code": code, "error": code}
                if status == 429:
                    expected["retryAfter"] = 42
                self.assertEqual(result, expected)
        self.assertEqual(len(self.wire.calls), 4)

    def test_redacts_success_fields_raw_and_url_encoded(self):
        self.add(page([timed("id", summary=TOKEN, description="prefix " + quote(TOKEN, safe=""))]))
        result = self.list_events()
        self.assertTrue(result["ok"])
        self.assertEqual(result["events"][0]["title"], MASK)
        self.assertEqual(result["events"][0]["notes"], "prefix " + MASK)
        self.assertNotIn(TOKEN, repr(result))

    def test_redacts_calendar_summary_with_mixed_percent_hex(self):
        variants = (MIXED_TOKEN, "fake-token%2F80%2b", "fake-token%2f80%2b")
        self.add(page([{"id": "calendar", "summary": f"before {variant} after"} for variant in variants]))
        result = self.reader.list_calendars()
        self.assertEqual([row["title"] for row in result["calendars"]], [f"before {MASK} after"] * 3)

    def test_redacts_event_text_with_optional_percent_escapes(self):
        variant = "%66ake%2d%74oken%2f%38%30+"
        fully_encoded = "%66%61%6b%65%2D%74%6F%6B%65%6e%2F%38%30%2b"
        self.add(page([timed(
            "event", summary=variant, description=f"See https://example.test/?q={fully_encoded}",
            location="FAKE-token%2f80%2B and %2f",
        )]))
        event = self.list_events()["events"][0]
        self.assertEqual(event["title"], MASK)
        self.assertEqual(event["notes"], "See https://example.test/?q=" + MASK)
        self.assertEqual(event["location"], "FAKE-token%2f80%2B and %2f")

    def test_rejects_mixed_percent_hex_in_page_and_sync_tokens(self):
        self.add(page(next_page=f"prefix:{MIXED_TOKEN}"), page(cursor=MIXED_TOKEN))
        self.assertEqual(self.reader.list_calendars().get("code"), "bad_pagination")
        self.assertEqual(len(self.wire.calls), 1)
        self.assertNotIn("pageToken", self.params())
        self.assertEqual(self.reader.sync("a", "main").get("code"), "bad_response")
        self.assertNotIn("syncToken", self.params())
        self.assertIsNone(self.cursor())

    def test_error_body_header_and_exception_hide_mixed_percent_hex(self):
        self.add(cal.Response(429, {"Retry-After": MIXED_TOKEN}, text=MIXED_TOKEN))
        self.add(RuntimeError(f"https://example.test/?q={MIXED_TOKEN}"))
        self.assertEqual(self.reader.list_calendars(), {
            "ok": False, "code": "rate_limited", "error": "rate_limited", "status": 429,
        })
        self.assertEqual(self.reader.list_calendars(), {
            "ok": False, "code": "transport_error", "error": "transport_error",
        })

    def test_mask_keeps_fragments_from_rebuilding_secret_and_normal_text(self):
        secret = "SECRET-80"
        reader = cal.GoogleCalendar80(
            lambda: secret, transport=self.wire, resolver=self.resolve,
            state_path=self.state, timeout=4,
        )
        # Dropping the inner match would have rejoined "SEC" + "RET-80" into the secret.
        spliced = "SECSECRET-80RET-80"
        self.add(page([{"id": "c1", "summary": "Team sync " + spliced},
                       {"id": "c2", "summary": "Team sync"}]))
        titles = [row["title"] for row in reader.list_calendars()["calendars"]]
        self.assertEqual(titles, [f"Team sync SEC{MASK}RET-80", "Team sync"])
        self.assertNotIn(secret, repr(titles))
        self.add(page([timed("e", summary="Plan A", description="Notes: bring laptop", location="Room 5"),
                       timed("f", 3, summary=f"x{secret}y")]))
        events = {row["id"]: row for row in reader.list_events("main", START, END)["events"]}
        self.assertEqual(
            (events["e"]["title"], events["e"]["notes"], events["e"]["location"]),
            ("Plan A", "Notes: bring laptop", "Room 5"),
        )
        self.assertEqual(events["f"]["title"], f"x{MASK}y")

    def test_retry_after_accepts_only_raw_ascii_decimal_seconds(self):
        self.assertEqual(cal._retry_after({"Retry-After": "0"}, TOKEN), 0)
        self.assertEqual(cal._retry_after({"retry-after": "120"}, TOKEN), 120)
        invalid = (" 42", "42 ", "4 2", "+42", "-1", "4_2", "42.0", "", "4e1", "42\n",
                   "\u0664\u0662", "\uff14\uff12", "Wed, 21 Oct 2026 07:28:00 GMT", "9" * 5000)
        for value in invalid:
            with self.subTest(value=value):
                self.assertIsNone(cal._retry_after({"Retry-After": value}, TOKEN))

    def test_retry_after_cannot_be_spliced_from_secret(self):
        for secret in ("7", "99"):
            with self.subTest(secret=secret):
                reader = cal.GoogleCalendar80(
                    lambda secret=secret: secret, transport=self.wire, resolver=self.resolve,
                    state_path=self.state, timeout=4,
                )
                self.add(cal.Response(429, {"Retry-After": "4" + secret + "2"}, text=secret))
                self.assertEqual(reader.list_calendars(), {
                    "ok": False, "status": 429, "code": "rate_limited", "error": "rate_limited",
                })
        self.add(cal.Response(429, {"Retry-After": "42"}, text=TOKEN))
        self.assertEqual(self.reader.list_calendars()["retryAfter"], 42)

    def test_clears_legacy_encoded_cursor_before_request(self):
        self.add(page(cursor="old"))
        self.assertTrue(self.reader.sync("a", "main")["ok"])
        with closing(sqlite3.connect(self.state)) as db, db:
            db.execute(
                "UPDATE calendar80_sync SET cursor=? WHERE workspace=? AND calendar_id=?",
                (MIXED_TOKEN, "a", "main"),
            )
        self.add(cal.Response(503, {}, text="unavailable"), page(cursor="fresh"))
        self.assertEqual(self.reader.sync("a", "main")["code"], "upstream_error")
        self.assertNotIn("syncToken", self.params())
        self.assertEqual(self.cursor(), (None, 2))
        result = self.reader.sync("a", "main")
        self.assertTrue(result["full"])
        self.assertNotIn("syncToken", self.params())
        self.assertEqual(self.cursor(), ("fresh", 3))

    def test_redacts_provider_transport_and_response_exceptions(self):
        self.add(RuntimeError("echo " + TOKEN))
        result = self.reader.list_calendars()
        self.assertEqual(result["code"], "transport_error")
        self.assertNotIn(TOKEN, repr(result))
        provider = NonCallableMock()
        provider.get_token.side_effect = RuntimeError(TOKEN)
        reader = cal.GoogleCalendar80(provider, transport=self.wire)
        self.assertEqual(reader.list_calendars()["code"], "token_unavailable")
        provider.get_token.side_effect = None
        provider.get_token.return_value = TOKEN
        self.add(cal.Response(200, {}, text=json.dumps({"items": []})))
        self.assertEqual(reader.list_calendars(), {"ok": True, "calendars": []})

    def test_rejects_reflected_token_as_cursor_or_pagination(self):
        self.add(page(cursor=TOKEN), page(next_page=TOKEN))
        self.assertEqual(self.reader.sync("a", "main")["code"], "bad_response")
        self.assertIsNone(self.cursor())
        self.assertEqual(self.reader.list_calendars()["code"], "bad_pagination")
        self.assertEqual(len(self.wire.calls), 2)

    def test_detects_repeated_page_token(self):
        self.add(page(next_page="loop"), page(next_page="loop"))
        self.assertEqual(self.reader.list_calendars()["code"], "bad_pagination")
        self.assertEqual(len(self.wire.calls), 2)

    def test_bad_timestamp_or_args_fail_closed(self):
        bad = timed("bad", start={"dateTime": "2026-12-15T01:00:00"})
        self.add(page([bad], cursor="next"))
        self.assertEqual(self.reader.sync("a", "main")["code"], "bad_response")
        self.assertIsNone(self.cursor())
        self.assertEqual(self.list_events(max_results=True)["code"], "bad_args")
        self.assertEqual(self.list_events("..")["code"], "bad_args")
        self.assertEqual(self.reader.list_events("main", END, START)["code"], "bad_range")

    def test_no_write_actions_or_transport_writes(self):
        for action in ("create", "update", "delete", "insert", "patch", "import", "send", []):
            self.assertEqual(self.reader.run(action)["code"], "denied")
        self.assertFalse(self.wire.calls)
        wire = cal.UrllibTransport()
        for verb in ("POST", "PUT", "PATCH", "DELETE"):
            with self.assertRaisesRegex(cal.CalendarError, "denied"):
                wire.request(verb, cal.API + "/calendars/main/events", {}, {}, None)

    def test_ics_parser_on_taipei_days_and_recurring_instances(self):
        result = self.ics()
        self.assertTrue(result["ok"], result)
        holiday, daily, next_daily = result["events"]
        self.assertEqual((holiday["id"], holiday["all_day"]), ("holiday", True))
        self.assertEqual(daily["start"].isoformat(), "2026-12-15T09:30:00+08:00")
        self.assertNotEqual(daily["id"], next_daily["id"])
        self.assertEqual(set(daily), set(cal._google_event(timed("id"), "id")))
        self.assertFalse(self.wire.calls)
        self.resolve.assert_called_once_with("calendar.example", 443)
        self.assertEqual(self.wire.ics_calls, [(URL, {
            "addresses": (PUBLIC,), "timeout": 4, "max_bytes": 5 * 1024 * 1024,
        })])

    def test_ics_blocks_private_mixed_dns_and_special_addresses(self):
        for address in ("127.0.0.1", "10.0.0.8", "100.64.0.1", "169.254.1.2",
                        "192.0.2.1", "224.0.0.1", "::1", "fc00::1",
                        "::ffff:8.8.8.8", "64:ff9b::7f00:1", "2002:7f00:1::"):
            with self.subTest(address=address):
                self.resolve.return_value = [PUBLIC, address]
                self.assertEqual(self.ics().get("code"), "unsafe_url")
        self.assertEqual(self.ics("http://127.0.0.1/feed").get("code"), "unsafe_url")
        self.assertEqual(self.ics("http://[::1]/feed").get("code"), "unsafe_url")
        self.assertFalse(self.wire.ics_calls)

    def test_ics_blocks_schemes_local_names_and_userinfo_before_dns(self):
        for url in (
            "file:///tmp/a.ics", "ftp://calendar.example/f", "https://u:p@calendar.example/x",
            "https://@calendar.example/x", "http://localhost./f", "http://team.local/f",
            "http://name.internal./f", "https://calendar.example/f#fragment", "http://a\\b/x",
        ):
            with self.subTest(url=url):
                self.assertEqual(self.ics(url).get("code"), "unsafe_url")
        self.resolve.assert_not_called()
        self.assertFalse(self.wire.ics_calls)

    def test_ics_rejects_oversize_timeout_and_redirect(self):
        self.wire.ics_response = cal.Response(200, {}, text=b"x" * (5 * 1024 * 1024 + 1))
        self.assertEqual(self.ics().get("code"), "too_large")
        self.wire.ics_response = TimeoutError("subscription URL is sensitive")
        self.assertEqual(self.ics()["code"], "timeout")
        self.wire.ics_response = cal.Response(302, {"location": "http://127.0.0.1/"})
        self.assertEqual(self.ics()["status"], 302)
        self.assertEqual(len(self.wire.ics_calls), 3)

    def test_real_ics_transport_pins_ip_while_retaining_host(self):
        wire = cal.UrllibTransport()
        conn = MagicMock()
        response = Mock(status=200)
        response.getheaders.return_value = []
        response.getheader.return_value = None
        response.read.return_value = ICS.encode()
        conn.getresponse.return_value.__enter__.return_value = response

        def connect():
            conn._create_connection(("calendar.example", 443), 4, None)

        conn.connect.side_effect = connect
        with patch.object(cal.http.client, "HTTPSConnection", return_value=conn) as factory:
            with patch.object(cal.socket, "create_connection") as dial:
                out = wire.fetch_ics(URL, addresses=(PUBLIC,), timeout=4, max_bytes=cal.ICS_LIMIT)
        self.assertEqual(factory.call_args.args, ("calendar.example",))
        self.assertTrue(factory.call_args.kwargs["context"].check_hostname)
        dial.assert_called_once_with((PUBLIC, 443), 4, None)
        conn.request.assert_called_once_with("GET", "/feed.ics", headers={"Accept": "text/calendar"})
        self.assertEqual(out.text, ICS.encode())

    def test_transport_read_limit_and_no_redirect(self):
        response = Mock()
        response.getheader.return_value = str(cal.ICS_LIMIT + 1)
        with self.assertRaisesRegex(cal.CalendarError, "too_large"):
            cal._read_bounded(response, cal.ICS_LIMIT)
        response.read.assert_not_called()
        response.getheader.return_value = None
        response.read.return_value = b"12345"
        with self.assertRaisesRegex(cal.CalendarError, "too_large"):
            cal._read_bounded(response, 4)
        response.read.assert_called_once_with(5)
        self.assertIsNone(cal._NoRedirect().redirect_request(None, None, 302, "", {}, URL))

    def test_urllib_response_and_http_error_are_closed(self):
        wire = cal.UrllibTransport()
        body = io.BytesIO(b"redirect body")
        error = HTTPError(cal.API + "/x", 302, TOKEN, {}, body)
        with patch.object(wire._opener, "open", side_effect=error) as opened:
            result = wire.request("GET", cal.API + "/x", {"Authorization": "Bearer " + TOKEN}, {"a": "b"}, None)
        self.assertEqual(result.status, 302)
        self.assertTrue(body.closed)
        self.assertNotIn(TOKEN, repr(result))
        self.assertEqual(opened.call_args.args[0].full_url, cal.API + "/x?a=b")


if __name__ == "__main__":
    unittest.main()
