"""Step 138: standalone CLI/library startup, safe owner init and offline flow."""
from contextlib import redirect_stderr
import io
import json
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
from unittest import TestCase
from unittest.mock import patch

from fishhub_standalone138 import (
    check_data_dir,
    initialize_data_dir,
    load_config,
    preflight_data_dir,
    read_owner_passphrase,
    set_owner_passphrase_data,
    state_paths,
    status_data_dir,
)
from host_auth72 import HostLogins
from model_security136 import ModelEndpointDenied136
from session_auth100 import HomeSessions111
from startup89 import StoreSchemaError

WS = "home"
OWNER = "cmeow"
BOT = "miki-local"


class Step138Tests(TestCase):
    def setUp(self):
        self.root = Path(mkdtemp(prefix="step138_"))
        self.models = self.root / "models.json"
        self.models.write_text(json.dumps([{
            "id": "main", "baseUrl": "http://127.0.0.1:9/v1",
            "model": "fake-model-high", "priority": 1,
            "tier": "standard", "keyRef": "",
        }]), encoding="utf-8")

    def _init(self, name="data", *, models=None, **kwargs):
        params = dict(
            data_dir=self.root / name, workspace=WS,
            owner_id=OWNER, owner_name="吸貓",
            bot_id=BOT, bot_name="本地未晞",
            models_path=models or self.models,
            passphrase="correct-horse-battery-pass",
            port=0)
        params.update(kwargs)
        return initialize_data_dir(**params)

    def _scan(self, directory, secret):
        raw = secret.encode("utf-8")
        for path in Path(directory).rglob("*"):
            if path.is_file() and raw in path.read_bytes():
                return True
        return False

    def test_init_check_reopen_owner_safe_and_no_disk_secret(self):
        password = "correct-horse-battery-pass"
        result = self._init(passphrase=password)
        self.assertTrue(result["ok"])
        self.assertEqual(result["host"], "127.0.0.1")
        self.assertEqual(result["models"], ["main"])
        self.assertTrue(result["ownerApproval"])
        self.assertTrue(result["usage"])
        self.assertFalse(self._scan(self.root / "data", password))
        config_raw = (self.root / "data" / "config.json").read_text(encoding="utf-8")
        self.assertNotIn(password, config_raw)
        self.assertNotIn("passphrase", config_raw.lower())
        checked = check_data_dir(self.root / "data")
        self.assertTrue(checked["ok"])
        self.assertTrue(checked["ownerLoginConfigured"])
        self.assertFalse(checked["security"]["allowRemote"])
        self.assertEqual(checked["security"]["allowedHttpsDestinations"], [])
        self.assertEqual(checked["host"], "127.0.0.1")
        self.assertEqual(checked["ownerApproval"], True)
        self.assertEqual(checked["usage"], True)
        status = status_data_dir(self.root / "data")
        self.assertTrue(status["ok"])
        self.assertFalse(status["running"])
        self.assertEqual(status["state"], "stopped")

        # The owner passphrase verifier stores only a hash/salt and owner-init rotates it.
        paths = state_paths(self.root / "data")
        logins = HostLogins({WS: paths["team"]})
        sessions = HomeSessions111(logins, workspace=WS)
        token = sessions.owner_login(OWNER, password)
        self.assertIsInstance(token, str)
        new_password = "new-correct-horse-battery"
        set_owner_passphrase_data(self.root / "data", new_password)
        self.assertFalse(self._scan(self.root / "data", new_password))
        self.assertIsNone(sessions.owner_login(OWNER, password))
        self.assertIsInstance(sessions.owner_login(OWNER, new_password), str)

    def test_read_owner_passphrase_stdin_not_echoed(self):
        secret = "stdin-secret-owner-pass"
        stdin = io.StringIO(secret + "\n" + secret + "\n")
        err = io.StringIO()
        with patch.object(sys, "stdin", stdin), redirect_stderr(err):
            got = read_owner_passphrase()
        self.assertEqual(got, secret)
        self.assertNotIn(secret, err.getvalue())
        self.assertIn("不寫入檔案或日誌", err.getvalue())
        with patch.object(sys, "stdin", io.StringIO("a" * 12 + "\n" + "b" * 12 + "\n")), \
             redirect_stderr(io.StringIO()):
            with self.assertRaisesRegex(ValueError, "mismatch"):
                read_owner_passphrase()

    def test_remote_policy_and_config_validation_fail_closed(self):
        remote_models = self.root / "remote.json"
        remote_models.write_text(json.dumps([{
            "id": "remote", "baseUrl": "https://api.example.com/v1",
            "model": "remote-model", "priority": 1,
        }]), encoding="utf-8")
        with self.assertRaises(ModelEndpointDenied136) as err:
            self._init("remote_no_allow", models=remote_models)
        self.assertEqual(err.exception.code, "REMOTE_DESTINATION_NOT_ALLOWED")
        self.assertFalse((self.root / "remote_no_allow").exists())
        with self.assertRaisesRegex(ValueError, "REMOTE_HTTPS_DESTINATIONS_REQUIRED"):
            self._init("remote_no_dest", models=remote_models,
                       allow_remote=True)
        result = self._init(
            "remote_allow", models=remote_models, allow_remote=True,
            allowed_remote_destinations=["https://api.example.com"])
        self.assertTrue(result["security"]["allowRemote"])
        checked = check_data_dir(self.root / "remote_allow")
        self.assertEqual(checked["security"]["allowedHttpsDestinations"],
                         ["https://api.example.com"])
        # No network connection is made by init/check.
        bad_models = self.root / "bad.json"
        bad_models.write_text(json.dumps([{
            "id": "main", "baseUrl": "http://127.0.0.1:9/v1",
            "model": "fake-model-high", "apiKey": "plaintext-secret",
        }]), encoding="utf-8")
        with self.assertRaises(ValueError):
            self._init("bad_field", models=bad_models)
        bad_models.write_text(json.dumps([{
            "id": "main", "baseUrl": "http://127.0.0.1:9/v1",
            "model": "fake-model-high", "keyRef": "sk-plaintextsecret123456",
        }]), encoding="utf-8")
        with self.assertRaises(ValueError):
            self._init("bad_key", models=bad_models)
        # A tampered config with non-loopback host or unknown secret field is rejected.
        self._init("tamper")
        cfg_path = self.root / "tamper" / "config.json"
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        cfg["server"]["host"] = "0.0.0.0"
        cfg_path.write_text(json.dumps(cfg), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "127.0.0.1"):
            load_config(self.root / "tamper")
        cfg["server"]["host"] = "127.0.0.1"
        cfg["passphrase"] = "should-not-exist"
        cfg_path.write_text(json.dumps(cfg), encoding="utf-8")
        with self.assertRaises(ValueError):
            load_config(self.root / "tamper")

    def test_preflight_refuses_incomplete_dir_without_creating_stores(self):
        self._init("incomplete")
        # Remove only the config's pointer by using a fresh directory with config only.
        # Build a minimal empty-but-configured directory by copying config text.
        other = self.root / "config_only"
        other.mkdir()
        (other / "config.json").write_text(
            (self.root / "incomplete" / "config.json").read_text(encoding="utf-8"),
            encoding="utf-8")
        with self.assertRaises(StoreSchemaError):
            preflight_data_dir(other)
        self.assertFalse((other / "state").exists())
        with self.assertRaises(StoreSchemaError):
            check_data_dir(other)
        # Owner input validation fails before any data dir is created.
        with self.assertRaises(ValueError):
            self._init("short", passphrase="short")
        self.assertFalse((self.root / "short").exists())

    def test_one_click_offline_selftest_subprocess(self):
        script = Path(__file__).with_name("selftest138.py")
        proc = subprocess.run(
            [sys.executable, str(script)], cwd=str(script.parent),
            capture_output=True, text=True, timeout=90)
        self.assertEqual(proc.returncode, 0, proc.stderr[:500])
        summary = json.loads(proc.stdout.strip().splitlines()[-1])
        self.assertTrue(summary["ok"])
        self.assertEqual(summary["selftest"], "step138-offline")
        for step in (
                "init-owner-safe-input-no-disk-or-log-secret",
                "start-loopback",
                "duplicate-start-refused-original-intact",
                "owner-login",
                "send-and-pending-approval",
                "approve-and-reply-in-thread",
                "result-and-thread-usage",
                "normal-stop",
                "restart-readback-approval-reply-usage",
                "second-normal-stop"):
            self.assertIn(step, summary["steps"])


if __name__ == "__main__":
    import unittest
    unittest.main()
