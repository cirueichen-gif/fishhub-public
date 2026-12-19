"""Step 136a: host policy cannot be broadened by a router; intersect or reject conflicts."""
from contextlib import closing
from datetime import datetime, timezone
import http.client
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from unittest import TestCase
from unittest.mock import patch

from host_assembly135 import assemble_thread_host135
from host_auth72 import HostLogins
from host_startup136 import (
    prepare_host136,
    start_host136,
    validate_model_security136,
)
from model_security136 import (
    ModelConnectionPolicy136,
    ModelEndpointDenied136,
    intersect_policies136,
    reconcile_router_policy136,
)
from providers29 import FailoverRouter, ProviderRegistry
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from workflow_host71 import WorkflowHost

WS = "home"
LOCAL = "miki-local"
OWNER = "cmeow"
PASSPHRASE = "correct-horse-battery"
NOW = datetime(2026, 12, 18, 3, 0, tzinfo=timezone.utc)
NOW_EPOCH = NOW.timestamp()
FAKE_ENV = "FAKE_MODEL_KEY_FOR_136A"
FAKE_TOKEN = "offline-test-placeholder-136a"


class Step136aTests(TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="step136a_"))
        team_db = self.root / (WS + ".db")
        team = TeamGovStore(team_db)
        team.register_bot(bot_id=LOCAL, name="本地未晞")
        team.register_engine(instance_id="local", name="Local", models=["m"])
        WorkflowHost({WS: team_db}, lambda ctx: ctx)
        self.logins = HostLogins({WS: team_db})
        self.logins.register_person(WS, OWNER, "吸貓", is_owner=True)
        self.rooms = self.root / "rooms.db"
        store = ThreadRoomStore(self.rooms)
        store.register_member(WS, LOCAL, "本地未晞", "", False)
        self.agent = self.root / "agent.db"
        self.events = self.root / "events.db"
        self.usage_db = self.root / "usage.db"
        self.journal = self.root / "usage_journal.db"
        self.notes = self.root / "notes.db"

    def _kwargs(self, *, registry=None, router=None, **overrides):
        kwargs = dict(
            workspace=WS, owner_id=OWNER, owner_name="吸貓", bot_id=LOCAL,
            rooms_path=self.rooms, agent_path=self.agent, events_path=self.events,
            logins=self.logins, model_timeout=2.0, usage_path=self.usage_db,
            journal_path=self.journal, usage_clock=lambda: NOW_EPOCH,
            notifications_path=self.notes)
        if registry is not None:
            kwargs["registry"] = registry
        if router is not None:
            kwargs["router"] = router
        kwargs.update(overrides)
        return kwargs

    def _registry(self, url="https://api.example.com/v1"):
        registry = ProviderRegistry()
        registry.add("remote", base_url=url, model="remote-model",
                     key_ref="env:" + FAKE_ENV)
        return registry

    def _call(self, runtime, method, path, token=None, body=None, timeout=8):
        headers = {}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        raw = None
        if body is not None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(raw))
        with closing(http.client.HTTPConnection(
                "127.0.0.1", runtime.host.port, timeout=timeout)) as conn:
            conn.request(method, path, raw, headers)
            with conn.getresponse() as resp:
                payload = resp.read()
                return resp.status, (json.loads(payload.decode("utf-8"))
                                     if payload else None)

    def _owner_login(self, runtime):
        runtime.set_owner_passphrase(OWNER, PASSPHRASE)
        status, out = self._call(
            runtime, "POST", "/api/v1/owner/login",
            body={"personId": OWNER, "passphrase": PASSPHRASE})
        self.assertEqual(status, 200, out)
        return out["token"]

    def test_host_closed_cannot_be_broadened_by_router_policy_and_actual_start_matches(self):
        registry = self._registry()
        router = FailoverRouter(
            registry, allow_remote=True,
            allowed_remote_destinations=["https://api.example.com"])
        summary = validate_model_security136(
            router=router, allow_remote=False)
        self.assertEqual(summary, {
            "allowRemote": False, "loopbackOnly": True,
            "allowedHttpsDestinations": [], "externalPlaintext": "blocked",
            "redirects": "blocked", "credentialsInUrl": "blocked"})
        self.assertFalse(router.connection_policy.allow_remote)
        self.assertEqual(router.connection_policy.allowed_destinations, ())
        self.assertFalse(router.allow_remote)
        registry.clear_cooldowns()
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop(FAKE_ENV, None)
            with patch("http.client.HTTPSConnection",
                       side_effect=AssertionError("external connection attempted")), \
                 patch("http.client.HTTPConnection",
                       side_effect=AssertionError("external connection attempted")):
                with self.assertRaises(RuntimeError) as err:
                    router.complete_messages([{"role": "user", "content": "hi"}])
        self.assertIn("REMOTE_DESTINATION_NOT_ALLOWED", str(err.exception))
        self.assertNotIn("MISSING_ENV_KEY", str(err.exception))

        # prepare/assembly/start all use the same effective loopback-only policy.
        router2 = FailoverRouter(
            registry, allow_remote=True,
            allowed_remote_destinations=["https://api.example.com"])
        prepared = prepare_host136(
            router=router2, allow_remote=False, **self._kwargs())
        self.assertEqual(prepared.security_summary, summary)
        self.assertFalse(router2.connection_policy.allow_remote)
        self.assertEqual(router2.connection_policy.allowed_destinations, ())

        router3 = FailoverRouter(
            registry, allow_remote=True,
            allowed_remote_destinations=["https://api.example.com"])
        assembled = assemble_thread_host135(
            router=router3, allow_remote=False, **self._kwargs())
        self.assertEqual(assembled.security_summary, summary)
        self.assertFalse(router3.connection_policy.allow_remote)
        registry.clear_cooldowns()
        with patch("http.client.HTTPSConnection",
                   side_effect=AssertionError("external connection attempted")), \
             patch("http.client.HTTPConnection",
                   side_effect=AssertionError("external connection attempted")):
            with self.assertRaises(RuntimeError) as err:
                assembled.model([{"role": "user", "content": "hi"}])
        self.assertIn("REMOTE_DESTINATION_NOT_ALLOWED", str(err.exception))

        router4 = FailoverRouter(
            registry, allow_remote=True,
            allowed_remote_destinations=["https://api.example.com"])
        runtime = start_host136(
            router=router4, allow_remote=False, **self._kwargs())
        self.addCleanup(runtime.stop)
        self.assertEqual(runtime.security_summary, summary)
        self.assertFalse(router4.connection_policy.allow_remote)
        self.assertEqual(router4.connection_policy.allowed_destinations, ())
        owner = self._owner_login(runtime)
        registry.clear_cooldowns()
        with patch("http.client.HTTPSConnection",
                   side_effect=AssertionError("external connection attempted")), \
             patch("http.client.HTTPConnection",
                   side_effect=AssertionError("external connection attempted")):
            with self.assertRaises(RuntimeError) as err:
                runtime.model([{"role": "user", "content": "hi"}])
        self.assertIn("REMOTE_DESTINATION_NOT_ALLOWED", str(err.exception))
        self.assertIsInstance(owner, str)

    def test_conflicts_intersect_or_reject_and_host_must_explicitly_allow_remote(self):
        broad = FailoverRouter(
            self._registry(), allow_remote=True,
            allowed_remote_destinations=[
                "https://api.example.com",
                "https://other.example.com/v1/private"])
        summary = validate_model_security136(
            router=broad, allow_remote=True,
            allowed_remote_destinations=["https://api.example.com"])
        self.assertTrue(summary["allowRemote"])
        self.assertEqual(summary["allowedHttpsDestinations"],
                         ["https://api.example.com"])
        self.assertFalse(broad.connection_policy.is_allowed(
            "https://other.example.com/v1/private"))
        self.assertTrue(broad.connection_policy.is_allowed(
            "https://api.example.com/v1"))

        path_router = FailoverRouter(
            self._registry(), allow_remote=True,
            allowed_remote_destinations=["https://api.example.com/v1"])
        path_summary = validate_model_security136(
            router=path_router, allow_remote=True,
            allowed_remote_destinations=["https://api.example.com/v1/chat"])
        self.assertEqual(path_summary["allowedHttpsDestinations"],
                         ["https://api.example.com/v1/chat"])
        self.assertTrue(path_router.connection_policy.is_allowed(
            "https://api.example.com/v1/chat"))
        self.assertFalse(path_router.connection_policy.is_allowed(
            "https://api.example.com/v1"))

        # Host enabled remote but did not list any destination: host does not authorize.
        unlisted_host_router = FailoverRouter(
            self._registry(), allow_remote=True,
            allowed_remote_destinations=["https://api.example.com"])
        with self.assertRaisesRegex(
                ValueError, "REMOTE_HTTPS_DESTINATIONS_REQUIRED"):
            validate_model_security136(
                router=unlisted_host_router, allow_remote=True)
        with self.assertRaisesRegex(
                ValueError, "REMOTE_HTTPS_DESTINATIONS_REQUIRED"):
            prepare_host136(
                router=unlisted_host_router, allow_remote=True,
                **self._kwargs())

        # Disjoint host and router destinations reject; no side effects.
        conflict_router = FailoverRouter(
            self._registry(), allow_remote=True,
            allowed_remote_destinations=["https://other.example.com"])
        with self.assertRaises(ModelEndpointDenied136) as err:
            validate_model_security136(
                router=conflict_router, allow_remote=True,
                allowed_remote_destinations=["https://api.example.com"])
        self.assertEqual(err.exception.code, "MODEL_DESTINATION_CONFLICT")
        with self.assertRaises(ModelEndpointDenied136) as err:
            prepare_host136(
                router=conflict_router, allow_remote=True,
                allowed_remote_destinations=["https://api.example.com"],
                **self._kwargs())
        self.assertEqual(err.exception.code, "MODEL_DESTINATION_CONFLICT")
        self.assertFalse(conflict_router.connection_policy.is_allowed(
            "https://api.example.com/v1"))

        # A stricter router still wins even when the host allows remote.
        strict_router = FailoverRouter(self._registry(), allow_remote=False)
        strict_summary = validate_model_security136(
            router=strict_router, allow_remote=True,
            allowed_remote_destinations=["https://api.example.com"])
        self.assertFalse(strict_summary["allowRemote"])
        self.assertEqual(strict_summary["allowedHttpsDestinations"], [])
        self.assertFalse(strict_router.connection_policy.allow_remote)

        # Direct policy helper rejects invalid inputs and empty intersection.
        hp = ModelConnectionPolicy136(
            allow_remote=True,
            allowed_remote_destinations=["https://api.example.com"])
        rp = ModelConnectionPolicy136(
            allow_remote=True,
            allowed_remote_destinations=["https://other.example.com"])
        with self.assertRaises(ModelEndpointDenied136):
            intersect_policies136(hp, rp)
        with self.assertRaises(ValueError):
            intersect_policies136(object(), hp)
        with self.assertRaises(ModelEndpointDenied136) as err:
            reconcile_router_policy136(object(), hp)
        self.assertEqual(err.exception.code, "INSECURE_MODEL_ROUTER")

    def test_existing_assembly_guard_applies_intersection_before_connection_or_key(self):
        router = FailoverRouter(
            self._registry(), allow_remote=True,
            allowed_remote_destinations=[
                "https://api.example.com", "https://other.example.com"])
        # Assembly with explicit host allowlist narrows and enforces the intersection.
        runtime = assemble_thread_host135(
            router=router, allow_remote=True,
            allowed_remote_destinations=["https://api.example.com"],
            **self._kwargs())
        self.assertEqual(runtime.security_summary["allowedHttpsDestinations"],
                         ["https://api.example.com"])
        self.assertTrue(router.connection_policy.is_allowed(
            "https://api.example.com"))
        self.assertFalse(router.connection_policy.is_allowed(
            "https://other.example.com"))
        with self.assertRaises(ModelEndpointDenied136) as err:
            router.connection_policy.authorize_url(
                "https://other.example.com/v1")
        self.assertEqual(err.exception.code, "REMOTE_DESTINATION_NOT_ALLOWED")
        # Disjoint host/router allowlists fail closed at the existing assembly entry.
        router2 = FailoverRouter(
            self._registry(), allow_remote=True,
            allowed_remote_destinations=["https://other.example.com"])
        with self.assertRaises(ModelEndpointDenied136) as err:
            assemble_thread_host135(
                router=router2, allow_remote=True,
                allowed_remote_destinations=["https://api.example.com"],
                **self._kwargs())
        self.assertEqual(err.exception.code, "MODEL_DESTINATION_CONFLICT")
        # Custom router without a connection policy is refused even loopback-only.
        with self.assertRaises(ModelEndpointDenied136) as err:
            assemble_thread_host135(router=object(), **self._kwargs())
        self.assertEqual(err.exception.code, "INSECURE_MODEL_ROUTER")


if __name__ == "__main__":
    import unittest
    unittest.main()
