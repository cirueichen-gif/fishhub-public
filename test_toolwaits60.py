"""Offline tests for toolwaits60 (fake injected services, injected clock, no thread, no network)."""
import tempfile
import unittest
from pathlib import Path
from core import Hub
from tasks import Tasks
from waits58 import Waits
from service59 import serve
from toolwaits60 import Context, WaitTools, Waits60, parse_when, KINDS

T0 = 1_800_000_000.0
A1, A2, B1 = Context("alice", "c1"), Context("alice", "c2"), Context("bob", "c1")
AF = Context("alice", "c1", follow_up_ok=True)


class Clock:
    def __init__(self, t=T0): self.t = t
    def __call__(self): return self.t


class Svc:
    def __init__(self):
        self.urls, self.files, self.procs, self.bots, self.calls = {}, {}, {}, {}, []
    def fetch_url(self, u): self.calls.append(("url", u)); return self.urls.get(u)
    def file_state(self, p): self.calls.append(("file", p)); return self.files.get(p)
    def process_running(self, p): self.calls.append(("proc", p)); return self.procs.get(p)
    def bot_idle(self, b): self.calls.append(("bot", b)); return self.bots.get(b)


class FakeStop:
    """Finite stand-in: only serve's own is_set() advances ticks; wait() just records."""
    def __init__(self, ticks, on_tick=None):
        self.ticks, self.n, self.waits, self.on_tick = ticks, 0, [], on_tick
    def is_set(self):
        import sys
        if sys._getframe(1).f_code.co_name == "serve":
            self.n += 1
            if self.on_tick: self.on_tick(self.n)
        return self.n > self.ticks
    def wait(self, t=None): self.waits.append(t); return False


class Base(unittest.TestCase):
    def mk(self, path=":memory:", svc=None, clock=None, ids=None):
        h = Hub(path, {"w": lambda _: True}); self.addCleanup(h.db.close)
        svc = Svc() if svc is None else svc
        clock = clock or Clock()
        it = iter(ids or ("w%d" % i for i in range(1, 100)))
        w = Waits60(h, svc, clock=clock, new_id=lambda: next(it))
        return h, w, WaitTools(w), svc, clock

    def ok(self, tools, ctx, tool, args):
        r = tools.call(ctx, tool, args)
        self.assertTrue(r["ok"], r)
        return r

    def bad(self, tools, ctx, tool, args, msg=""):
        r = tools.call(ctx, tool, args)
        self.assertFalse(r["ok"], (tool, args, r))
        return r

    def state(self, w, wid):
        return next(x["state"] for x in w.listing() if x["id"] == wid)


class Strict(Base):
    def test_extra_and_missing_fields_rejected(self):
        h, w, t, s, c = self.mk()
        good = {"kind": "file_exists", "label": "f", "path": "/a"}
        self.ok(t, A1, "wait_until", good)
        for extra in ({"person": "bob"}, {"conversation": "c9"}, {"bot": "x"}, {"url": "http://x"}, {"foo": 1}):
            self.bad(t, A1, "wait_until", dict(good, **extra))
        for drop in ("kind", "label", "path"):
            self.bad(t, A1, "wait_until", {k: v for k, v in good.items() if k != drop})
        self.bad(t, A1, "list_waits", {"x": 1})
        self.bad(t, A1, "cancel_wait", {})
        self.bad(t, A1, "cancel_wait", {"id": "w1", "all": True})
        self.assertEqual(self.ok(t, A1, "check_back", {})["waits"], [])
        self.bad(t, A1, "check_back", {"when": "in 1 hours", "x": 1})
        self.bad(t, A1, "check_back", {"cancel": "w1", "when": "in 1 hours"})
        self.bad(t, A1, "check_back", {"cancel": "w1", "note": "n"})
        self.bad(t, A1, "check_back", {"note": "n"})
        cb = self.ok(t, A1, "check_back", {"when": "in 1 hours"})["id"]
        for extra in ({"note": "n"}, {"when": "in 1 hours"}, {"if": "x"}):
            self.bad(t, A1, "check_back", dict({"cancel": cb}, **extra))
        self.assertEqual(self.state(w, cb), "pending")
        self.assertEqual(len(w.listing()), 2)

    def test_bad_types_and_values(self):
        h, w, t, s, c = self.mk()
        base = {"kind": "bot_idle", "label": "b", "bot": "x"}
        for k, v in (("kind", "nope"), ("kind", 5), ("label", ""), ("label", 5), ("label", "x" * 101), ("label", "a\x00"),
                     ("bot", ""), ("bot", 1), ("hours", True), ("hours", 0), ("hours", 0.5), ("hours", 169),
                     ("hours", float("nan")), ("hours", float("inf")), ("hours", "3"), ("hours", None), ("follow_up", "")):
            self.bad(t, AF, "wait_until", dict(base, **{k: v}))
        for a in (None, [], "x", 5, {1: 2}):
            self.bad(t, A1, "wait_until", a); self.bad(t, A1, "list_waits", a)
            self.bad(t, A1, "cancel_wait", a); self.bad(t, A1, "check_back", a)
        for url in ("ftp://x", "http://", "javascript:1", "http://a b", "", "x" * 600):
            self.bad(t, A1, "wait_until", {"kind": "url_contains", "label": "u", "url": url, "text": "t"})
        self.bad(t, A1, "wait_until", {"kind": "url_contains", "label": "u", "url": "http://x", "text": ""})
        self.bad(t, A1, "wait_until", {"kind": "process_gone", "label": "p", "process": 0})
        self.bad(t, A1, "wait_until", {"kind": "process_gone", "label": "p", "process": True})
        self.ok(t, A1, "wait_until", {"kind": "process_gone", "label": "p", "process": "123"})
        self.ok(t, A1, "wait_until", dict(base, hours=1))
        self.ok(t, A1, "wait_until", dict(base, hours=168))
        self.bad(t, A1, "no_such_tool", {})
        self.assertEqual(len(w.listing()), 3)

    def test_context_must_be_trusted_object(self):
        h, w, t, s, c = self.mk()
        for ctx in (None, {"person": "a", "conversation": "c"}, ("a", "c"), "a"):
            self.assertFalse(t.call(ctx, "list_waits", {})["ok"])
        for args in (("", "c"), ("a", ""), (1, "c"), ("a", "c" * 101), ("a\x00", "c")):
            with self.assertRaises(ValueError):
                Context(*args)
        with self.assertRaises(ValueError):
            Context("a", "c", follow_up_ok=1)
        with self.assertRaises(ValueError):
            WaitTools(object())
        with self.assertRaises(ValueError):
            Waits60(self.mk()[0], clock=5)

    def test_text_is_data_not_executed(self):
        h, w, t, s, c = self.mk()
        txt = "__import__('os').system('echo hi'); rm -rf /"
        self.ok(t, AF, "wait_until", {"kind": "file_exists", "label": txt, "path": "/p", "follow_up": txt})
        self.ok(t, A1, "check_back", {"when": "in 1 hours", "note": txt, "if": txt})
        w.poll(T0 + 99999 * 0)
        for tool in ("list_waits", "check_back"):
            self.assertEqual([x["label"] for x in self.ok(t, A1, tool, {})["waits"]], [txt])
        self.assertEqual(s.calls, [("file", "/p")] * 1 + [("file", "/p")] * (len(s.calls) - 1))


class Conditions(Base):
    def run_kind(self, args, flip, kind_pre=None):
        h, w, t, s, c = self.mk()
        if kind_pre: kind_pre(s)
        r = self.ok(t, A1, "wait_until", dict(args, label="L"))
        self.assertEqual(w.poll(c.t), [])
        self.assertEqual(self.state(w, r["id"]), "pending")
        flip(s)
        self.assertEqual(w.poll(c.t), [r["id"]])
        self.assertEqual(self.state(w, r["id"]), "fired")
        return h, w, t, s, c

    def test_eight_kinds_fire_only_on_their_condition(self):
        U = "http://x/p"
        self.run_kind({"kind": "url_contains", "url": U, "text": "ready"}, lambda s: s.urls.update({U: "all ready now"}),
                      lambda s: s.urls.update({U: "nope"}))
        self.run_kind({"kind": "url_missing", "url": U, "text": "busy"}, lambda s: s.urls.update({U: "done"}),
                      lambda s: s.urls.update({U: "busy"}))
        self.run_kind({"kind": "file_exists", "path": "/f"}, lambda s: s.files.update({"/f": "1"}))
        self.run_kind({"kind": "file_missing", "path": "/f"}, lambda s: s.files.clear(), lambda s: s.files.update({"/f": "1"}))
        self.run_kind({"kind": "file_changed", "path": "/f"}, lambda s: s.files.update({"/f": "2"}), lambda s: s.files.update({"/f": "1"}))
        self.run_kind({"kind": "process_running", "process": "p"}, lambda s: s.procs.update({"p": True}))
        self.run_kind({"kind": "process_gone", "process": "p"}, lambda s: s.procs.update({"p": False}), lambda s: s.procs.update({"p": True}))
        self.run_kind({"kind": "bot_idle", "bot": "b"}, lambda s: s.bots.update({"b": True}))
        self.assertEqual(len(KINDS), 8)

    def test_unknown_or_untruthy_service_answers_never_fire(self):
        h, w, t, s, c = self.mk()
        U = "http://x/p"
        for a in ({"kind": "url_missing", "url": U, "text": "t"},   # fetch failure = unknown
                  {"kind": "url_contains", "url": U, "text": "t"},
                  {"kind": "process_gone", "process": "g"}, {"kind": "process_running", "process": "p"},
                  {"kind": "bot_idle", "bot": "b"}):
            self.ok(t, A1, "wait_until", dict(a, label="L"))
        s.urls[U] = 5          # non-str body
        s.procs["p"] = 1       # truthy but not True/False
        s.bots["b"] = "yes"
        self.assertEqual(w.poll(c.t), [])
        self.assertEqual(w.errors, [])

    def test_file_changed_baseline_and_disappearing(self):
        h, w, t, s, c = self.mk()
        s.files["/f"] = "v1"
        r = self.ok(t, A1, "wait_until", {"kind": "file_changed", "label": "L", "path": "/f"})
        self.assertEqual(w.poll(c.t), [])
        del s.files["/f"]
        self.assertEqual(w.poll(c.t), [r["id"]])
        s.files["/h"] = 123
        self.bad(t, A1, "wait_until", {"kind": "file_changed", "label": "L", "path": "/h"})

    def test_service_error_is_recorded_and_wait_stays_pending(self):
        h, w, t, s, c = self.mk()
        s.fetch_url = lambda u: 1 / 0
        r = self.ok(t, A1, "wait_until", {"kind": "url_contains", "label": "L", "url": "http://x", "text": "t"})
        self.assertEqual(w.poll(c.t), [])
        self.assertEqual(w.errors, [(r["id"], "ZeroDivisionError")])
        self.assertEqual(self.state(w, r["id"]), "pending")

    def test_no_services_refuses_wait_until(self):
        h = Hub(":memory:", {"w": lambda _: True}); self.addCleanup(h.db.close)
        w = Waits60(h, None, clock=Clock()); t = WaitTools(w)
        self.bad(t, A1, "wait_until", {"kind": "bot_idle", "label": "L", "bot": "b"})
        self.assertEqual(w.listing(), [])
        self.ok(t, A1, "check_back", {"when": "in 1 hours"})  # time waits need no service


class Isolation(Base):
    def setUp(self):
        self.h, self.w, self.t, self.s, self.c = self.mk()
        self.a1 = self.ok(self.t, A1, "wait_until", {"kind": "file_exists", "label": "mine", "path": "/a"})["id"]
        self.a1b = self.ok(self.t, A1, "check_back", {"when": "in 2 hours", "note": "cb"})["id"]
        self.a2 = self.ok(self.t, A2, "wait_until", {"kind": "file_exists", "label": "other conv", "path": "/a"})["id"]
        self.b1 = self.ok(self.t, B1, "wait_until", {"kind": "file_exists", "label": "other person", "path": "/a"})["id"]

    def ids(self, ctx): return sorted(x["id"] for x in self.t.list_waits(ctx, {})["waits"])

    def test_list_is_scoped_to_person_and_conversation(self):
        self.assertEqual(self.ids(A1), [self.a1])
        self.assertEqual(self.ids(A2), [self.a2])
        self.assertEqual(self.ids(B1), [self.b1])
        self.assertEqual(self.ids(Context("alice", "c3")), [])
        self.assertEqual(self.ids(Context("carol", "c1")), [])

    def test_cross_person_and_cross_conversation_cancel_refused(self):
        for ctx in (B1, A2, Context("carol", "c9")):
            r = self.bad(self.t, ctx, "cancel_wait", {"id": self.a1})
            self.assertEqual(r["error"], "no such wait")
            self.bad(self.t, ctx, "check_back", {"cancel": self.a1b})
        self.assertEqual(self.state(self.w, self.a1), "pending")
        self.assertEqual(self.state(self.w, self.a1b), "pending")
        self.assertEqual(self.bad(self.t, A1, "cancel_wait", {"id": "ghost"})["error"], "no such wait")

    def test_cancel_all_is_limited_to_own_person_conversation_and_kind(self):
        r = self.ok(self.t, B1, "cancel_wait", {"id": "all"})
        self.assertEqual(r["cancelled"], [self.b1])
        r = self.ok(self.t, A1, "cancel_wait", {"id": "all"})
        self.assertEqual(r["cancelled"], [self.a1])          # not the check_back, not other conversations
        self.assertEqual(self.state(self.w, self.a2), "pending")
        self.assertEqual(self.state(self.w, self.a1b), "pending")
        self.assertEqual(self.ok(self.t, A1, "cancel_wait", {"id": "all"})["cancelled"], [])
        self.assertEqual(self.ok(self.t, A1, "check_back", {"cancel": "all"})["cancelled"], [self.a1b])
        self.assertEqual(self.state(self.w, self.a2), "pending")

    def test_two_kinds_are_kept_apart(self):
        self.assertEqual(self.bad(self.t, A1, "cancel_wait", {"id": self.a1b})["error"], "no such wait")
        self.assertEqual(self.bad(self.t, A1, "check_back", {"cancel": self.a1})["error"], "no such wait")
        for tool, wid, typ in (("list_waits", self.a1, "wait_until"), ("check_back", self.a1b, "check_back")):
            types = {x["id"]: x["type"] for x in self.ok(self.t, A1, tool, {})["waits"]}
            self.assertEqual(types, {wid: typ})

    def test_cancel_one_then_again(self):
        self.assertEqual(self.ok(self.t, A1, "cancel_wait", {"id": self.a1})["cancelled"], [self.a1])
        self.assertEqual(self.state(self.w, self.a1), "cancelled")
        self.assertEqual(self.h.db.execute("SELECT state FROM jobs WHERE id=?", ("wait-" + self.a1,)).fetchone()[0], "cancelled")
        self.assertEqual(self.h.db.execute("SELECT ended FROM wait60 WHERE id=?", (self.a1,)).fetchone()[0], "cancelled")
        self.bad(self.t, A1, "cancel_wait", {"id": self.a1})
        self.assertEqual(self.ids(A1), [])
        self.assertEqual([x["id"] for x in self.ok(self.t, A1, "check_back", {})["waits"]], [self.a1b])


class Listing(Base):
    def test_only_unfinished_with_time_fields(self):
        h, w, t, s, c = self.mk()
        U = "http://x"
        done = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "done", "path": "/d"})["id"]
        gone = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "gone", "path": "/g"})["id"]
        old = self.ok(t, A1, "wait_until", {"kind": "bot_idle", "label": "old", "bot": "b", "hours": 1})["id"]
        keep = self.ok(t, A1, "wait_until", {"kind": "url_contains", "label": "keep", "url": U, "text": "z", "hours": 5})["id"]
        s.files["/d"] = "x"
        self.assertEqual(w.poll(c.t), [done])
        self.ok(t, A1, "cancel_wait", {"id": gone})
        c.t = T0 + 3600                       # `old` ran out; list hides it even before any poll
        got = t.list_waits(A1, {})["waits"]
        self.assertEqual([x["id"] for x in got], [keep])
        x = got[0]
        self.assertEqual((x["type"], x["label"], x["checks"]), ("wait_until", "keep", "url_contains http://x z"))
        self.assertEqual(x["created_at"], "2027-01-15T08:00:00+00:00")
        self.assertEqual(x["expires_at"], "2027-01-15T13:00:00+00:00")
        self.assertEqual(self.state(w, old), "pending")  # not swept yet; listing alone is read-only

    def test_check_back_listing(self):
        h, w, t, s, c = self.mk()
        r = self.ok(t, A1, "check_back", {"when": "in 90 minutes", "note": "n"})
        x = self.ok(t, A1, "check_back", {})["waits"][0]
        self.assertEqual((x["type"], x["label"], x["checks"], r["due_at"]),
                         ("check_back", "n", "at 2027-01-15T09:30:00+00:00", "2027-01-15T09:30:00+00:00"))


class Expiry(Base):
    def test_expired_wait_is_ended_and_never_fires(self):
        h, w, t, s, c = self.mk()
        r = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "L", "path": "/f", "hours": 2})["id"]
        s.files["/f"] = "1"
        self.assertEqual(w.poll(T0 + 7199), [r])
        r2 = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "L2", "path": "/f", "hours": 2})["id"]
        c.t = T0 + 99999
        self.assertEqual(w.poll(T0 + 99999), [])      # condition is true but the wait ran out
        self.assertEqual(self.state(w, r2), "cancelled")
        self.assertEqual(h.db.execute("SELECT ended FROM wait60 WHERE id=?", (r2,)).fetchone()[0], "expired")
        self.assertEqual(h.db.execute("SELECT state FROM jobs WHERE id=?", ("wait-" + r2,)).fetchone()[0], "cancelled")

    def test_expiry_boundary_and_default_24h(self):
        h, w, t, s, c = self.mk()
        s.files["/f"] = "1"
        a = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "L", "path": "/f"})["id"]
        self.assertEqual(w.poll(T0 + 24 * 3600), [])  # exactly at expiry: ended, not fired
        self.assertEqual(self.state(w, a), "cancelled")
        b = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "L", "path": "/f"})["id"]
        self.assertEqual(w.poll(T0 + 24 * 3600 - 1), [b])

    def test_check_back_fires_at_due_and_expires_after_grace(self):
        h, w, t, s, c = self.mk()
        a = self.ok(t, A1, "check_back", {"when": "in 1 hours"})["id"]
        self.assertEqual(w.poll(T0 + 3599), [])
        self.assertEqual(w.poll(T0 + 3600), [a])
        b = self.ok(t, A1, "check_back", {"when": "in 1 hours"})["id"]
        self.assertEqual(w.poll(T0 + 3600 + 86400), [])
        self.assertEqual(self.state(w, b), "cancelled")

    def test_poll_rejects_overflowing_clock(self):
        h, w, t, s, c = self.mk()
        for bad in (10 ** 400, -10 ** 400, float("nan"), True):
            with self.assertRaises(ValueError):
                w.poll(bad)


class FollowUp(Base):
    def test_needs_explicit_authorization(self):
        h, w, t, s, c = self.mk()
        a = {"kind": "file_exists", "label": "L", "path": "/f", "follow_up": "then summarise"}
        r = self.bad(t, A1, "wait_until", a)
        self.assertIn("authorization", r["error"])
        self.assertEqual((w.listing(), h.db.execute("SELECT count(*) FROM wait60").fetchone()[0],
                          h.db.execute("SELECT count(*) FROM jobs").fetchone()[0]), ([], 0, 0))
        self.assertNotIn("follow_up", {k for x in [self.ok(t, A1, "wait_until", {k: v for k, v in a.items() if k != "follow_up"})] for k in x})
        rid = self.ok(t, AF, "wait_until", a)["id"]
        s.files["/f"] = "1"
        w.poll(c.t)
        n = [x for x in w.notices() if x["id"] == rid][0]
        self.assertEqual((n["follow_up"], n["person"], n["conversation"], n["type"]), ("then summarise", "alice", "c1", "wait_until"))
        plain = [x for x in w.notices() if x["id"] != rid][0]
        self.assertIsNone(plain["follow_up"])

    def test_check_back_has_no_follow_up_field(self):
        h, w, t, s, c = self.mk()
        self.bad(t, AF, "check_back", {"when": "in 1 hours", "follow_up": "x"})


class Notices(Base):
    def test_fired_notices_once_until_ack(self):
        h, w, t, s, c = self.mk()
        a = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "L", "path": "/f"})["id"]
        b = self.ok(t, A1, "check_back", {"when": "in 1 hours", "note": "N", "if": "only if raining"})["id"]
        cc = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "C", "path": "/c"})["id"]
        self.ok(t, A1, "cancel_wait", {"id": cc})
        self.assertEqual(w.notices(), [])
        self.assertFalse(w.ack(a))
        s.files["/f"] = "1"
        w.poll(T0 + 3600)
        got = {x["id"]: x for x in w.notices()}
        self.assertEqual(sorted(got), sorted([a, b]))
        self.assertEqual((got[b]["note"], got[b]["if"], got[b]["label"]), ("N", "only if raining", "N"))
        self.assertTrue(w.ack(a)); self.assertFalse(w.ack(a)); self.assertFalse(w.ack(cc)); self.assertFalse(w.ack("ghost"))
        self.assertEqual([x["id"] for x in w.notices()], [b])


class When(Base):
    def test_supported_forms(self):
        n = T0
        self.assertEqual(parse_when("in 2 hours", n), n + 7200)
        self.assertEqual(parse_when("in 90 minutes", n), n + 5400)
        self.assertEqual(parse_when("In 30 seconds", n), n + 30)
        self.assertEqual(parse_when("in 1 day", n), n + 86400)
        self.assertEqual(parse_when("in 1.5 hrs", n), n + 5400)
        self.assertEqual(parse_when("in 2 mins", n), n + 120)
        self.assertEqual(parse_when(" in 5 hours ", n), n + 18000)
        self.assertEqual(parse_when("2027-01-15T18:00:00+08:00", n), n + 7200)   # 10:00 UTC
        self.assertEqual(parse_when("2027-01-15T10:00:00Z", n), n + 7200)
        self.assertEqual(parse_when("2027-01-15T10:00:00+00:00", n), n + 7200)
        self.assertEqual(parse_when("2027-01-22T08:00:00+00:00", n), n + 168 * 3600)

    def test_unsupported_and_invalid_are_refused(self):
        n = T0
        for w in ("Fri 9am", "tomorrow", "in a while", "2027-01-15T10:00:00", "2027-01-16T12:00:00", "2027-01-15", "in 0 minutes", "in -5 hours",
                  "in 2 fortnights", "in  2 hours", "in 169 hours", "in 8 days", "2027-01-15T07:59:59+00:00",
                  "2027-01-15T08:00:00+00:00", "2020-01-01T00:00:00Z", "2027-01-22T08:00:01+00:00", "", "   ", "9" * 200,
                  "in 1e400 hours", "in " + "9" * 400 + " hours", "0001-01-01T00:00:00+00:00", "9999-12-31T23:59:59+23:59"):
            with self.subTest(w), self.assertRaises(ValueError):
                parse_when(w, n)
        for w in (None, 5, b"in 2 hours", ["in 2 hours"]):
            with self.assertRaises(ValueError):
                parse_when(w, n)
        self.assertEqual(parse_when("in 168 hours", n), n + 168 * 3600)

    def test_tool_returns_refusal_for_unsupported(self):
        h, w, t, s, c = self.mk()
        r = self.bad(t, A1, "check_back", {"when": "Fri 9am"})
        self.assertIn("trusted user timezone", r["error"])
        self.assertEqual(w.listing(), [])
        r = self.ok(t, A1, "check_back", {"when": "2027-01-15T19:00:00+08:00"})
        self.assertEqual(r["due_at"], "2027-01-15T11:00:00+00:00")


class Persistence(Base):
    def path(self): return str(Path(tempfile.mkdtemp()) / "p.db")

    def test_restart_recovers_waits_and_fires(self):
        p = self.path()
        h, w, t, s, c = self.mk(p)
        s.files["/c"] = "1"
        a = self.ok(t, A1, "wait_until", {"kind": "file_changed", "label": "L", "path": "/c"})["id"]
        b = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "E", "path": "/e", "hours": 2})["id"]
        d = self.ok(t, A1, "check_back", {"when": "in 3 hours"})["id"]
        h.db.close()
        h2, w2, t2, s2, c2 = self.mk(p, svc=Svc(), ids=iter(["n1"]))
        self.assertEqual(sorted(x["id"] for x in t2.list_waits(A1, {})["waits"]), sorted([a, b]))
        self.assertEqual([x["id"] for x in self.ok(t2, A1, "check_back", {})["waits"]], [d])
        s2.files["/c"] = "1"                       # unchanged vs persisted baseline
        self.assertEqual(w2.poll(T0), [])
        s2.files["/e"] = "1"
        self.assertEqual(w2.poll(T0 + 10), [b])
        s2.files["/c"] = "2"
        self.assertEqual(w2.poll(T0 + 20), [a])
        self.assertEqual(w2.poll(T0 + 3 * 3600), [d])
        self.assertEqual({x["id"] for x in w2.notices()}, {a, b, d})

    def test_restart_without_services_keeps_pending_then_recovers(self):
        p = self.path()
        h, w, t, s, c = self.mk(p)
        a = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "L", "path": "/f"})["id"]
        h.db.close()
        h2 = Hub(p, {"w": lambda _: True}); self.addCleanup(h2.db.close)
        w2 = Waits60(h2, None, clock=Clock())
        self.assertEqual(w2.poll(T0), [])
        self.assertEqual(w2.errors, [(a, "unregistered")])
        self.assertEqual(self.state(w2, a), "pending")
        s3 = Svc(); s3.files["/f"] = "1"
        w3 = Waits60(h2, s3, clock=Clock())
        self.assertEqual(w3.poll(T0), [a])

    def test_expired_across_restart_not_released(self):
        p = self.path()
        h, w, t, s, c = self.mk(p)
        a = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "L", "path": "/f", "hours": 1})["id"]
        h.db.close()
        s2 = Svc(); s2.files["/f"] = "1"
        h2, w2, t2, _, c2 = self.mk(p, svc=s2, clock=Clock(T0 + 7200))
        self.assertEqual(t2.list_waits(A1, {})["waits"], [])
        self.assertEqual(w2.poll(T0 + 7200), [])
        self.assertEqual(self.state(w2, a), "cancelled")

    def test_ids_are_unique_by_default(self):
        h = Hub(":memory:", {"w": lambda _: True}); self.addCleanup(h.db.close)
        w = Waits60(h, Svc()); t = WaitTools(w)
        ids = {self.ok(t, A1, "check_back", {"when": "in 1 hours"})["id"] for _ in range(5)}
        self.assertEqual(len(ids), 5)


class Atomic(Base):
    def test_create_rolls_back_everything_when_metadata_fails(self):
        h, w, t, s, c = self.mk()
        h.db.execute("CREATE TRIGGER x BEFORE INSERT ON wait60 BEGIN SELECT RAISE(ABORT,'boom'); END")
        for args, tool in (({"kind": "file_exists", "label": "L", "path": "/f"}, "wait_until"), ({"when": "in 1 hours"}, "check_back")):
            with self.assertRaises(Exception):
                t.call(A1, tool, args)
            self.assertFalse(h.db.in_transaction)
        self.assertEqual((w.listing(), h.db.execute("SELECT count(*) FROM jobs").fetchone()[0], list(w.conditions)), ([], 0, []))

    def test_cancel_rolls_back_when_metadata_fails(self):
        h, w, t, s, c = self.mk()
        a = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "L", "path": "/f"})["id"]
        h.db.execute("CREATE TRIGGER x BEFORE UPDATE ON wait60 BEGIN SELECT RAISE(ABORT,'boom'); END")
        with self.assertRaises(Exception):
            t.call(A1, "cancel_wait", {"id": a})
        self.assertFalse(h.db.in_transaction)
        self.assertEqual(self.state(w, a), "pending")
        self.assertEqual(h.db.execute("SELECT state FROM jobs WHERE id=?", ("wait-" + a,)).fetchone()[0], "held")
        h.db.execute("DROP TRIGGER x")
        self.assertEqual(self.ok(t, A1, "cancel_wait", {"id": a})["cancelled"], [a])

    def test_expire_rolls_back_when_metadata_fails(self):
        h, w, t, s, c = self.mk()
        a = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "L", "path": "/f", "hours": 1})["id"]
        h.db.execute("CREATE TRIGGER x BEFORE UPDATE ON wait60 BEGIN SELECT RAISE(ABORT,'boom'); END")
        with self.assertRaises(Exception):
            w.poll(T0 + 7200)
        self.assertEqual(self.state(w, a), "pending")
        self.assertFalse(h.db.in_transaction)

    def test_metadata_update_must_hit_one_row(self):
        h, w, t, s, c = self.mk()
        a = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "L", "path": "/f"})["id"]
        h.db.execute("DELETE FROM wait60 WHERE id=?", (a,))
        with self.assertRaises(RuntimeError):
            w.cancel(a, extra=w._end(a, "cancelled"))
        self.assertEqual(self.state(w, a), "pending")

    def test_extra_hook_failure_rolls_back_plain_waits(self):
        h = Hub(":memory:", {"w": lambda _: True}); self.addCleanup(h.db.close)
        w = Waits(h)
        def boom(db): raise KeyError("x")
        with self.assertRaises(KeyError):
            w.create("a", due=5, extra=boom)
        self.assertEqual((w.listing(), h.db.execute("SELECT count(*) FROM jobs").fetchone()[0], h.db.in_transaction), ([], 0, False))
        w.create("a", due=5)
        with self.assertRaises(KeyError):
            w.cancel("a", extra=boom)
        self.assertEqual(w.listing()[0]["state"], "pending")
        self.assertTrue(w.cancel("a", extra=lambda db: db.execute("SELECT 1")))


class Overflow(Base):
    def test_huge_numbers_are_value_errors(self):
        h = Hub(":memory:", {"w": lambda _: True}); self.addCleanup(h.db.close)
        w = Waits(h)
        for v in (10 ** 400, -10 ** 400, float("inf"), float("nan"), True, "5", None):
            if v is None: continue
            with self.subTest(v), self.assertRaises(ValueError):
                w.create("a", due=v)
            with self.subTest(("poll", v)), self.assertRaises(ValueError):
                w.poll(v)
        self.assertEqual(w.listing(), [])
        w.create("ok", due=10 ** 15)
        self.assertEqual(w.poll(10 ** 15), ["ok"])


class WithServe(Base):
    def test_serve_runs_child_after_tool_wait_fires(self):
        h, w, t, s, c = self.mk()
        a = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "L", "path": "/f"})["id"]
        Tasks(h).add("child", "child", [w.gate_id(a)])
        ran = []
        stop = FakeStop(4, on_tick=lambda n: s.files.update({"/f": "1"}) if n == 2 else None)
        r = serve(h, "w", lambda j, v: ran.append(j) or True, stop, w, clock=c, interval=0.25)
        self.assertEqual((r, ran), ((1, 1), ["child"]))
        self.assertEqual([x["id"] for x in w.notices()], [a])
        self.assertEqual(stop.waits, [0.25, 0.25, 0.25])   # idle ticks wait; progress ticks do not

    def test_serve_expires_instead_of_releasing(self):
        h, w, t, s, c = self.mk()
        a = self.ok(t, A1, "wait_until", {"kind": "file_exists", "label": "L", "path": "/f", "hours": 1})["id"]
        Tasks(h).add("child", "child", [w.gate_id(a)])
        s.files["/f"] = "1"
        c.t = T0 + 7200
        ran = []
        r = serve(h, "w", lambda j, v: ran.append(j) or True, FakeStop(2), w, clock=c, interval=0.25)
        self.assertEqual((r, ran, self.state(w, a)), ((0, 0), [], "cancelled"))

    def test_serve_rejects_other_hub_waits60(self):
        h, w, t, s, c = self.mk()
        h2 = Hub(":memory:", {"w": lambda _: True}); self.addCleanup(h2.db.close)
        with self.assertRaises(ValueError):
            serve(h2, "w", lambda *a: True, FakeStop(1), w)


if __name__ == "__main__":
    unittest.main()
