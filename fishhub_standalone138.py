"""Standalone FishHub #40 host library for Step 138.

No OpenMausBot, Home or test-class dependency. The CLI wrapper is
``fishhub138.py`` inside the clean package directory. Data lives in one
explicit isolated directory; the owner passphrase is read only from an
interactive hidden prompt / stdin and stored as an OwnerLogins130 scrypt hash.
"""
from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
import uuid

from admin91 import AdminFallbackServer
from agent_loop77 import ApprovalGateStore77
from collab68 import CollabStore, contains_secret
from daemon_host75 import NotificationStore75
from eventstream92 import EventLog92
from host_assembly135 import assemble_thread_host135
from host_auth72 import HostLogins
from identity125 import sender_id
from live_model74 import _safe_redact
from model_security136 import ModelConnectionPolicy136
from providers29 import ProviderRegistry
from session_auth100 import HomeSessions111
from startup89 import StoreSchemaError, WorkspaceBusy, WorkspaceLock
from team_gov67 import TeamGovStore
from threads65 import ThreadRoomStore
from usage_host82 import _identity
from usage_ledger63 import UsageLedger
from usage_receipt84 import CallUsageJournal135
from workflow_host71 import WorkflowHost
from workflow69 import WorkflowStore
from work_dispatch139 import Dispatch139Store, WorkDispatch139
from model_settings140 import build_bot_registries140, build_per_bot_model140
from provider_host145 import (
    DEFAULT_BACKOFF_SECONDS,
    DEFAULT_COOLDOWN_SECONDS,
    DEFAULT_MAX_BACKOFF_SECONDS,
    DEFAULT_MAX_RETRIES,
    DEFAULT_TIMEOUT_SECONDS,
    OFFLINE_MODEL_NAME,
    normalize_provider145,
    offline_bindings145,
)
from schedules141 import init_schedule_schema141
from schedule_ext148 import ScheduleService148
from notify_push148 import (
    build_notify_push148,
    normalize_push_config148,
    public_push_config148,
)
from memory_host142 import (
    MemoryMount142,
    validate_readonly_memory_source142,
)
from nemo_memory163 import (
    NemoMemoryMount163,
    load_personas163,
    normalize_nemo_memory_config163,
)
from memory_write146 import (
    MemoryWriteMount146,
    ensure_memory_write_store146,
    memory_write_paths146,
    validate_memory_write_store146,
)
from room_reply143 import init_room_reply_schema143
from attachment_host144 import (
    AttachmentMount144,
    ensure_attachment_vault144,
    validate_attachment_vault144,
)
from calendar_host147 import (
    CALENDAR_TOOLS,
    CalendarHostMount147,
    calendar_config_value147,
    calendar_config_tools147,
    calendar_config_writable147,
    normalize_calendar_config147,
)
from mcp_mount151 import McpMount151
from cmd_exec152 import ShellMount152
from file_tools153 import FsMount153
from host_mounts158 import (
    HostContextCondenser158,
    ensure_workspace_dir158,
    normalize_context_condenser_config158,
    normalize_fs_config158,
    normalize_mcp_config158,
    normalize_shell_config158,
    resolve_data_path158,
)

FISHHUB_VERSION = "fishhub-v1.0"
CONFIG_NAME = "config.json"
RUN_NAME = "run.json"
STOP_NAME = "stop.request"
LOCK_NAME = "fishhub.lock"
STATE_DIR = "state"
MIN_PASSPHRASE = 12
MAX_PASSPHRASE = 256
DEFAULT_STOP_TIMEOUT = 15
ADMIN_TOKEN_ENV = "FISHHUB138_ADMIN_TOKEN"

STATE_FILES = {
    "team": "team.db",
    "rooms": "rooms.db",
    "agent": "agent.db",
    "events": "events.db",
    "notifications": "notifications.db",
    "usage": "usage.db",
    "journal": "usage_journal.db",
    "collab": "collab.db",
    "dispatch": "dispatch.db",
    "triggers": "triggers.db",
}
REQUIRED_TABLES = {
    "team": ("fish_bots67", "fish_people125", "fish_owner_pass130",
             "workflow71_workspace", "workflow69_versions",
             "workflow69_pauses"),
    "rooms": ("fish_threads65", "fish_thread_messages65",
              "fish_thread_reply_queue133", "fish_room_reply_queue143"),
    "agent": ("fish_approvals77", "fish_agent_turns77"),
    "events": ("events92", "stream_state92"),
    "notifications": ("fish_notifications75",),
    "usage": ("fish_usage63",),
    "journal": ("call_usage135",),
    "collab": ("collab_bots68", "collab_assignments68", "collab_threads68",
               "collab_dedup68", "collab_outbox68"),
    "dispatch": ("work_dispatch139",),
    "triggers": ("fish_triggers64", "fish_trigger_fires64",
                 "fish_schedule_threads141"),
}


def utc_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _label(value, field, *, max_len=120):
    if (type(value) is not str or not value.strip() or len(value) > max_len
            or any(ord(ch) < 32 for ch in value) or contains_secret(value)):
        raise ValueError("invalid " + field)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("invalid " + field) from None
    return value


def _atomic_json(path, data):
    path = Path(path)
    temp = path.with_name(path.name + ".tmp." + uuid.uuid4().hex[:8])
    text = json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    with open(temp, "x", encoding="utf-8", newline="\n") as handle:
        handle.write(text)
        handle.flush()
        try:
            os.fsync(handle.fileno())
        except OSError:
            pass
    os.replace(temp, path)


def state_paths(data_dir):
    base = Path(data_dir) / STATE_DIR
    return {role: base / name for role, name in STATE_FILES.items()}


def lock_path(data_dir):
    return Path(data_dir) / LOCK_NAME


def run_path(data_dir):
    return Path(data_dir) / RUN_NAME


def stop_path(data_dir):
    return Path(data_dir) / STOP_NAME


def read_owner_passphrase():
    """Read twice without command line/file/log storage; hidden when TTY."""
    import getpass
    if sys.stdin is not None and sys.stdin.isatty():
        first = getpass.getpass("主人通關密語（至少 12 字元）: ")
        second = getpass.getpass("再輸入一次確認: ")
    else:
        sys.stderr.write("主人通關密語（由標準輸入讀取兩行，不寫入檔案或日誌）:\n")
        sys.stderr.flush()
        try:
            first = sys.stdin.readline() if sys.stdin is not None else ""
            second = sys.stdin.readline() if sys.stdin is not None else ""
        except UnicodeDecodeError:
            raise ValueError("invalid owner passphrase encoding (UTF-8 required)") from None
        if first == "" or second == "":
            raise ValueError("owner passphrase input required")
        first = first.rstrip("\r\n")
        second = second.rstrip("\r\n")
    if first != second:
        raise ValueError("owner passphrase mismatch")
    return validate_passphrase(first)


def validate_passphrase(value):
    if (type(value) is not str
            or not MIN_PASSPHRASE <= len(value) <= MAX_PASSPHRASE
            or "\x00" in value):
        raise ValueError("invalid owner passphrase (12-256 characters)")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("invalid owner passphrase") from None
    return value


def _normalize_profile(item, index):
    if type(item) is not dict:
        raise ValueError("invalid model profile #%d" % index)
    allowed = {"id", "baseUrl", "base_url", "model", "priority", "tier",
               "keyRef", "key_ref"}
    if set(item) - allowed:
        raise ValueError("unexpected model profile field")
    base_url = item.get("baseUrl", item.get("base_url"))
    key_ref = item.get("keyRef", item.get("key_ref", ""))
    priority = item.get("priority", 10)
    if type(priority) is not int or isinstance(priority, bool) or priority < 0:
        raise ValueError("invalid model profile priority")
    tier = item.get("tier", "standard")
    if type(tier) is not str or not tier.strip():
        raise ValueError("invalid model profile tier")
    if type(key_ref) is not str:
        raise ValueError("invalid model key reference")
    profile = {
        "id": item.get("id"),
        "baseUrl": base_url,
        "model": item.get("model"),
        "priority": priority,
        "tier": tier.strip().lower(),
        "keyRef": key_ref,
    }
    registry = ProviderRegistry()
    try:
        registry.add(profile["id"], base_url=profile["baseUrl"],
                     model=profile["model"], tier=profile["tier"],
                     key_ref=profile["keyRef"], priority=profile["priority"])
    except Exception:
        raise ValueError("invalid model profile #%d" % index) from None
    if contains_secret(json.dumps(profile, ensure_ascii=False)):
        raise ValueError("credential rejected in model profile")
    return profile


def load_models_file(path):
    try:
        raw = Path(path).read_text(encoding="utf-8")
        data = json.loads(raw)
    except Exception:
        raise ValueError("invalid models JSON file") from None
    if type(data) is dict:
        keys = set(data)
        if "profiles" in keys and len(keys - {"profiles"}) <= 0:
            data = data["profiles"]
        elif "models" in keys and len(keys - {"models"}) <= 0:
            data = data["models"]
        else:
            raise ValueError("models JSON must be a list or {models:[...]}")
    if type(data) is not list or not data:
        raise ValueError("at least one model profile is required")
    if len(data) > 32:
        raise ValueError("too many model profiles")
    profiles = [_normalize_profile(item, index)
                for index, item in enumerate(data, 1)]
    if len({p["id"] for p in profiles}) != len(profiles):
        raise ValueError("duplicate model profile id")
    return profiles


def _validate_models_list(profiles, *, allow_remote, destinations,
                          allow_empty=False):
    if type(profiles) is not list or (not profiles and not allow_empty):
        raise ValueError("at least one model profile is required")
    registry = ProviderRegistry()
    normalized = []
    for index, raw in enumerate(profiles, 1):
        profile = _normalize_profile(raw, index)
        if profile in normalized:
            raise ValueError("duplicate model profile")
        normalized.append(profile)
        registry.add(profile["id"], base_url=profile["baseUrl"],
                     model=profile["model"], tier=profile["tier"],
                     key_ref=profile["keyRef"], priority=profile["priority"])
    if len({p["id"] for p in normalized}) != len(normalized):
        raise ValueError("duplicate model profile id")
    policy = ModelConnectionPolicy136(
        allow_remote=allow_remote,
        allowed_remote_destinations=destinations)
    policy.validate_configuration()
    policy.validate_registry(registry)
    return normalized, policy


def build_registry(config):
    profiles, policy = _validate_models_list(
        config["models"],
        allow_remote=config["security"]["allowRemote"],
        destinations=config["security"]["allowedRemoteDestinations"])
    registry = ProviderRegistry()
    for profile in profiles:
        registry.add(profile["id"], base_url=profile["baseUrl"],
                     model=profile["model"], tier=profile["tier"],
                     key_ref=profile["keyRef"], priority=profile["priority"])
    return registry, policy


def _normalize_bots(primary, raw_bots, owner_id, allowed_profiles):
    items = [primary] if raw_bots is None else raw_bots
    if type(items) is not list or not 1 <= len(items) <= 16:
        raise ValueError("invalid bots config")
    bots = []
    seen = set()
    for item in items:
        if (type(item) is not dict
                or not {"id", "name"} <= set(item) <= {
                    "id", "name", "modelProfile", "personaPath"}):
            raise ValueError("invalid bot config")
        try:
            bid = sender_id(item.get("id"))
        except Exception:
            raise ValueError("invalid bot id") from None
        name = _label(item.get("name"), "bot name", max_len=100)
        if bid == owner_id or bid in seen:
            raise ValueError("invalid bot id")
        seen.add(bid)
        entry = {"id": bid, "name": name}
        if "modelProfile" in item:
            profile_id = item["modelProfile"]
            if (type(profile_id) is not str or not profile_id.strip()
                    or profile_id not in allowed_profiles):
                raise ValueError("unknown model profile for bot")
            entry["modelProfile"] = profile_id
        if "personaPath" in item:
            persona_path = item["personaPath"]
            if (type(persona_path) is not str or not persona_path.strip()
                    or len(persona_path) > 1024 or "\x00" in persona_path
                    or any(ord(ch) < 32 for ch in persona_path)):
                raise ValueError("invalid persona path")
            entry["personaPath"] = persona_path
        bots.append(entry)
    primary_rows = [entry for entry in bots if entry["id"] == primary["id"]]
    if (len(primary_rows) != 1
            or primary_rows[0]["name"] != primary["name"]):
        raise ValueError("primary bot must be listed in bots")
    return bots


def validate_config(config):
    if type(config) is not dict:
        raise ValueError("invalid config")
    expected = {"apiVersion", "workspace", "owner", "bot", "server",
                "security", "ownerApproval", "usage", "models"}
    if not expected <= set(config) <= expected | {
            "bots", "memorySource", "memoryWrite", "attachments", "provider",
            "nemoMemory", "calendar", "push", "mcp", "shell", "fs",
            "contextCondenser"}:
        raise ValueError("invalid config fields")
    if config.get("apiVersion") != 1:
        raise ValueError("unsupported config apiVersion")
    ws = _identity(config.get("workspace"))
    owner = config.get("owner")
    bot = config.get("bot")
    if type(owner) is not dict or set(owner) != {"id", "name"}:
        raise ValueError("invalid owner config")
    if type(bot) is not dict or set(bot) != {"id", "name"}:
        raise ValueError("invalid bot config")
    try:
        owner_id = sender_id(owner.get("id"))
        bot_id = sender_id(bot.get("id"))
    except Exception:
        raise ValueError("invalid owner or bot id") from None
    if owner_id == bot_id:
        raise ValueError("owner id must differ from bot id")
    owner_name = _label(owner.get("name"), "owner name", max_len=120)
    bot_name = _label(bot.get("name"), "bot name", max_len=100)
    primary_bot = {"id": bot_id, "name": bot_name}
    server = config.get("server")
    if type(server) is not dict or set(server) != {"host", "port"}:
        raise ValueError("invalid server config")
    if server.get("host") != "127.0.0.1":
        raise ValueError("server host must be 127.0.0.1")
    if (type(server.get("port")) is not int or isinstance(server.get("port"), bool)
            or not 0 <= server.get("port") <= 65535):
        raise ValueError("invalid server port")
    security = config.get("security")
    if type(security) is not dict or set(security) != {
            "allowRemote", "allowedRemoteDestinations"}:
        raise ValueError("invalid security config")
    if type(security.get("allowRemote")) is not bool:
        raise ValueError("invalid allowRemote")
    destinations = security.get("allowedRemoteDestinations")
    if type(destinations) is not list:
        raise ValueError("invalid allowedRemoteDestinations")
    if config.get("ownerApproval") is not True or config.get("usage") is not True:
        raise ValueError("standalone host requires ownerApproval and usage")
    models_raw = config.get("models")
    provider_raw = config.get("provider")
    offline_mode = (
        (type(provider_raw) is dict and provider_raw.get("mode") == "offline")
        or (provider_raw is None and type(models_raw) is list
            and len(models_raw) == 0))
    normalized_models, _policy = _validate_models_list(
        models_raw,
        allow_remote=security["allowRemote"],
        destinations=destinations,
        allow_empty=offline_mode)
    normalized_provider = normalize_provider145(
        config.get("provider"),
        has_models=bool(normalized_models),
        allow_remote=security["allowRemote"],
        destinations=destinations)
    normalized_bots = _normalize_bots(
        primary_bot, config.get("bots"), owner_id,
        {profile["id"] for profile in normalized_models})
    if contains_secret(json.dumps(config, ensure_ascii=False)):
        raise ValueError("credential rejected in config")
    out = {
        "apiVersion": 1,
        "workspace": ws,
        "owner": {"id": owner_id, "name": owner_name},
        "bot": primary_bot,
        "bots": normalized_bots,
        "server": {"host": "127.0.0.1", "port": server["port"]},
        "security": {
            "allowRemote": security["allowRemote"],
            "allowedRemoteDestinations": list(destinations),
        },
        "ownerApproval": True,
        "usage": True,
        "models": normalized_models,
        "provider": normalized_provider,
    }
    if "memorySource" in config:
        ms = config.get("memorySource")
        if (type(ms) is not dict or set(ms) != {"path"}
                or type(ms.get("path")) is not str or not ms["path"].strip()
                or "\x00" in ms["path"]
                or ms["path"].strip().lower().startswith(("file:", ":memory:"))
                or "://" in ms["path"]):
            raise ValueError("invalid memory source")
        out["memorySource"] = {"path": ms["path"]}
    if "attachments" in config:
        if type(config.get("attachments")) is not bool:
            raise ValueError("invalid attachments setting")
        if config.get("attachments") is True:
            out["attachments"] = True
    if "memoryWrite" in config:
        if config.get("memoryWrite") is not True:
            raise ValueError("invalid memory write setting")
        if "memorySource" in out:
            raise ValueError("memoryWrite cannot be combined with memorySource")
        out["memoryWrite"] = True
    if "nemoMemory" in config:
        if "memorySource" in out:
            raise ValueError("nemoMemory cannot be combined with memorySource")
        if config.get("memoryWrite") is True:
            raise ValueError("nemoMemory cannot be combined with memoryWrite")
        out["nemoMemory"] = normalize_nemo_memory_config163(
            config.get("nemoMemory"),
            bot_ids=[entry["id"] for entry in normalized_bots])
    if "calendar" in config:
        calendar_cfg = normalize_calendar_config147(config.get("calendar"))
        if calendar_cfg is not None:
            out["calendar"] = calendar_cfg
    if "push" in config:
        out["push"] = normalize_push_config148(config.get("push"))
    if "mcp" in config:
        mcp_cfg = normalize_mcp_config158(config.get("mcp"))
        if mcp_cfg is not None:
            out["mcp"] = mcp_cfg
    if "shell" in config:
        shell_cfg = normalize_shell_config158(config.get("shell"))
        if shell_cfg is not None:
            out["shell"] = shell_cfg
    if "fs" in config:
        fs_cfg = normalize_fs_config158(config.get("fs"))
        if fs_cfg is not None:
            out["fs"] = fs_cfg
    if "contextCondenser" in config:
        condenser_cfg = normalize_context_condenser_config158(
            config.get("contextCondenser"))
        if condenser_cfg is not None:
            out["contextCondenser"] = condenser_cfg
    return out


def load_config(data_dir):
    directory = Path(data_dir).expanduser().resolve()
    if not directory.is_dir():
        raise ValueError("data directory not initialized")
    path = directory / CONFIG_NAME
    if not path.is_file() or path.is_symlink():
        raise ValueError("data directory not initialized")
    if path.stat().st_size > 1_000_000:
        raise ValueError("invalid config size")
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        raise ValueError("invalid config") from None
    return directory, validate_config(raw)


def _read_only(path):
    return sqlite3.connect(Path(path).as_uri() + "?mode=ro", uri=True)


def _read_tables(path):
    try:
        with closing(_read_only(path)) as db:
            return {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
    except sqlite3.Error:
        raise StoreSchemaError("store unreadable: " + Path(path).name) from None


def preflight_data_dir(data_dir, *, require_owner=True):
    directory, config = load_config(data_dir)
    if "memorySource" in config:
        validate_readonly_memory_source142(config["memorySource"]["path"])
    if config.get("memoryWrite") is True:
        validate_memory_write_store146(directory)
    if config.get("attachments") is True:
        validate_attachment_vault144(directory)
    if "calendar" in config:
        normalize_calendar_config147(config["calendar"])
    paths = state_paths(directory)
    for role, path in paths.items():
        if not path.is_file() or path.is_symlink():
            raise StoreSchemaError("store missing: " + role)
        tables = _read_tables(path)
        missing = [name for name in REQUIRED_TABLES[role] if name not in tables]
        if missing:
            raise StoreSchemaError(
                "store schema incomplete: %s: missing %s" % (role, ", ".join(missing)))
    ws = config["workspace"]
    owner_id = config["owner"]["id"]
    bots = config["bots"]
    try:
        with closing(_read_only(paths["team"])) as db:
            marker = db.execute(
                "SELECT name FROM workflow71_workspace WHERE id=1").fetchone()
            if marker != (ws,):
                raise StoreSchemaError("workspace marker mismatch")
            for entry in bots:
                bot = db.execute(
                    "SELECT 1 FROM fish_bots67 WHERE id=? AND deleted=0",
                    (entry["id"],)).fetchone()
                if bot is None:
                    raise StoreSchemaError("configured bot is not registered")
            if require_owner:
                owner = db.execute(
                    """SELECT u.is_owner FROM fish_people125 u
                       JOIN fish_owner_pass130 p ON p.person=u.id
                       WHERE u.id=? AND u.deleted=0""", (owner_id,)).fetchone()
                if owner is None or owner[0] != 1:
                    raise ValueError("owner login not initialized")
    except sqlite3.Error:
        raise StoreSchemaError("team store unreadable") from None
    try:
        with closing(_read_only(paths["rooms"])) as db:
            for entry in bots:
                member = db.execute(
                    "SELECT 1 FROM fish_members65 WHERE workspace=? AND bot_id=?",
                    (ws, entry["id"])).fetchone()
                if member is None:
                    raise StoreSchemaError("configured bot thread member missing")
    except sqlite3.Error:
        raise StoreSchemaError("rooms store unreadable") from None
    try:
        with closing(_read_only(paths["collab"])) as db:
            for entry in bots:
                row = db.execute(
                    "SELECT reachable, archived FROM collab_bots68 WHERE bot_id=?",
                    (entry["id"],)).fetchone()
                if row is None or not bool(row[0]) or bool(row[1]):
                    raise StoreSchemaError("configured bot unavailable in collab store")
    except sqlite3.Error:
        raise StoreSchemaError("collab store unreadable") from None
    load_personas163(config, directory)
    if "nemoMemory" in config:
        probe = NemoMemoryMount163(
            config=config["nemoMemory"], data_dir=directory,
            workspace=ws, bot_ids=[entry["id"] for entry in bots],
            rooms_path=paths["rooms"], dispatch_path=paths["dispatch"])
        probe.close()
    return directory, config


def initialize_data_dir(*, data_dir, workspace, owner_id, owner_name,
                        bot_id, bot_name, models_path=None, passphrase,
                        port=0, allow_remote=False,
                        allowed_remote_destinations=None, extra_bots=None,
                        bot_models=None, memory_source=None,
                        attachments=False, memory_write=False,
                        calendar_config=None, provider_stream=True,
                        provider_max_retries=DEFAULT_MAX_RETRIES,
                        provider_backoff_seconds=DEFAULT_BACKOFF_SECONDS,
                        provider_max_backoff_seconds=DEFAULT_MAX_BACKOFF_SECONDS,
                        provider_timeout_seconds=DEFAULT_TIMEOUT_SECONDS,
                        provider_cooldown_seconds=DEFAULT_COOLDOWN_SECONDS,
                        push=None, mcp=None, shell=None, fs=None,
                        context_condenser=None, bot_personas=None,
                        nemo_memory=None):
    ws = _identity(workspace)
    owner_id = sender_id(owner_id)
    bot_id = sender_id(bot_id)
    if owner_id == bot_id:
        raise ValueError("owner id must differ from bot id")
    owner_name = _label(owner_name, "owner name", max_len=120)
    bot_name = _label(bot_name, "bot name", max_len=100)
    if extra_bots is None:
        extra_bots = []
    if type(extra_bots) is not list:
        raise ValueError("invalid extra bots")
    if bot_models is None:
        bot_models = {}
    if type(bot_models) is not dict:
        raise ValueError("invalid bot model settings")
    clean_bot_models = {}
    for key, value in bot_models.items():
        try:
            bid = sender_id(key)
        except Exception:
            raise ValueError("invalid bot model settings") from None
        if type(value) is not str or not value.strip():
            raise ValueError("invalid bot model profile")
        clean_bot_models[bid] = value
    raw_bots = [{"id": bot_id, "name": bot_name}]
    for entry in extra_bots:
        if type(entry) is not dict or set(entry) != {"id", "name"}:
            raise ValueError("invalid extra bot config")
        raw_bots.append({"id": entry.get("id"), "name": entry.get("name")})
    known_bot_ids = set()
    for entry in raw_bots:
        try:
            known_bot_ids.add(sender_id(entry.get("id")))
        except Exception:
            pass
    if not set(clean_bot_models) <= known_bot_ids:
        raise ValueError("unknown bot in bot model settings")
    for entry in raw_bots:
        if entry.get("id") in clean_bot_models:
            entry["modelProfile"] = clean_bot_models[entry["id"]]
    if bot_personas is None:
        bot_personas = {}
    if type(bot_personas) is not dict:
        raise ValueError("invalid bot persona settings")
    clean_personas = {}
    for key, value in bot_personas.items():
        try:
            bid = sender_id(key)
        except Exception:
            raise ValueError("invalid bot persona settings") from None
        if (type(value) is not str or not value.strip()
                or len(value) > 1024 or "\x00" in value
                or any(ord(ch) < 32 for ch in value)):
            raise ValueError("invalid bot persona settings")
        clean_personas[bid] = value
    if not set(clean_personas) <= known_bot_ids:
        raise ValueError("unknown bot in persona settings")
    for entry in raw_bots:
        if entry.get("id") in clean_personas:
            entry["personaPath"] = clean_personas[entry["id"]]
    passphrase = validate_passphrase(passphrase)
    if type(allow_remote) is not bool:
        raise ValueError("invalid allowRemote")
    if type(attachments) is not bool:
        raise ValueError("invalid attachments setting")
    if type(memory_write) is not bool:
        raise ValueError("invalid memory write setting")
    if memory_write and memory_source is not None:
        raise ValueError("memoryWrite cannot be combined with memorySource")
    mcp_cfg = normalize_mcp_config158(mcp)
    shell_cfg = normalize_shell_config158(shell)
    fs_cfg = normalize_fs_config158(fs)
    condenser_cfg = normalize_context_condenser_config158(context_condenser)
    destinations = ([] if allowed_remote_destinations is None
                    else list(allowed_remote_destinations))
    if models_path is None:
        if clean_bot_models:
            raise ValueError("offline provider has no model profiles")
        profiles = []
        provider_raw = {
            "mode": "offline",
            "stream": provider_stream,
            "maxRetries": provider_max_retries,
            "backoffSeconds": provider_backoff_seconds,
            "maxBackoffSeconds": provider_max_backoff_seconds,
            "timeoutSeconds": provider_timeout_seconds,
            "cooldownSeconds": provider_cooldown_seconds,
        }
    else:
        profiles = load_models_file(models_path)
        profiles, _policy = _validate_models_list(
            profiles, allow_remote=allow_remote, destinations=destinations)
        provider_raw = {
            "mode": "http",
            "stream": provider_stream,
            "maxRetries": provider_max_retries,
            "backoffSeconds": provider_backoff_seconds,
            "maxBackoffSeconds": provider_max_backoff_seconds,
            "timeoutSeconds": provider_timeout_seconds,
            "cooldownSeconds": provider_cooldown_seconds,
        }
    if (type(port) is not int or isinstance(port, bool)
            or not 0 <= port <= 65535):
        raise ValueError("invalid port")
    raw_config = {
        "apiVersion": 1,
        "workspace": ws,
        "owner": {"id": owner_id, "name": owner_name},
        "bot": {"id": bot_id, "name": bot_name},
        "bots": raw_bots,
        "server": {"host": "127.0.0.1", "port": port},
        "security": {"allowRemote": allow_remote,
                     "allowedRemoteDestinations": destinations},
        "ownerApproval": True,
        "usage": True,
        "models": profiles,
        "provider": provider_raw,
    }
    if memory_source is not None:
        raw_config["memorySource"] = {
            "path": validate_readonly_memory_source142(memory_source)}
    if memory_write:
        raw_config["memoryWrite"] = True
    if nemo_memory is not None:
        raw_config["nemoMemory"] = nemo_memory
    if attachments:
        raw_config["attachments"] = True
    calendar_cfg = calendar_config_value147(calendar_config)
    if calendar_cfg is not None:
        raw_config["calendar"] = calendar_cfg
    if push is not None:
        raw_config["push"] = normalize_push_config148(push)
    if mcp_cfg is not None:
        raw_config["mcp"] = mcp_cfg
    if shell_cfg is not None:
        raw_config["shell"] = shell_cfg
    if fs_cfg is not None:
        raw_config["fs"] = fs_cfg
    if condenser_cfg is not None:
        raw_config["contextCondenser"] = condenser_cfg
    config = validate_config(raw_config)
    directory = Path(data_dir).expanduser().resolve()
    if directory.exists():
        if not directory.is_dir():
            raise ValueError("data path is not a directory")
        if any(directory.iterdir()):
            raise ValueError("data directory not empty")
    else:
        if os.name == "nt":
            directory.mkdir(parents=True)
        else:
            directory.mkdir(parents=True, mode=0o700)
    paths = state_paths(directory)
    if os.name == "nt":
        paths["team"].parent.mkdir(exist_ok=True)
    else:
        paths["team"].parent.mkdir(mode=0o700, exist_ok=True)
    # Build the isolated stores and enroll the owner; config is written last.
    team = TeamGovStore(paths["team"])
    for entry in config["bots"]:
        team.register_bot(bot_id=entry["id"], name=entry["name"])
    team.register_engine(
        instance_id="standalone", name="Standalone",
        models=([OFFLINE_MODEL_NAME] if config["provider"]["mode"] == "offline"
                else sorted({p["model"] for p in config["models"]})))
    WorkflowHost({ws: paths["team"]}, lambda ctx: ctx)
    WorkflowStore(paths["team"], team_store=team)
    logins = HostLogins({ws: paths["team"]})
    logins.register_person(ws, owner_id, owner_name, is_owner=True)
    rooms_store = ThreadRoomStore(paths["rooms"])
    for entry in config["bots"]:
        rooms_store.register_member(ws, entry["id"], entry["name"], "", False)
    init_room_reply_schema143(paths["rooms"])
    collab = CollabStore(paths["collab"])
    for entry in config["bots"]:
        collab.register_bot(bot_id=entry["id"], name=entry["name"])
    Dispatch139Store(paths["dispatch"])
    init_schedule_schema141(paths["triggers"])
    ApprovalGateStore77(paths["agent"])
    EventLog92(paths["events"])
    NotificationStore75(paths["notifications"])
    ledger = UsageLedger(paths["usage"])
    CallUsageJournal135(paths["journal"], ws, ledger)
    if attachments:
        ensure_attachment_vault144(directory)
    if memory_write:
        ensure_memory_write_store146(directory)
    if "shell" in config:
        ensure_workspace_dir158(directory, config["shell"]["workspaceDir"])
    if "fs" in config:
        ensure_workspace_dir158(directory, config["fs"]["workspaceDir"])
    HomeSessions111(logins, workspace=ws).set_owner_passphrase(owner_id, passphrase)
    _atomic_json(directory / CONFIG_NAME, config)
    return {
        "ok": True,
        "event": "initialized",
        "dataDir": str(directory),
        "workspace": ws,
        "ownerId": owner_id,
        "botId": bot_id,
        "bots": [{"id": entry["id"], "name": entry["name"]}
                 | ({"modelProfile": entry["modelProfile"]}
                    if "modelProfile" in entry else {})
                 for entry in config["bots"]],
        "host": "127.0.0.1",
        "port": config["server"]["port"],
        "models": [p["id"] for p in config["models"]],
        "provider": dict(config["provider"]),
        "providerMode": config["provider"]["mode"],
        "ownerApproval": True,
        "usage": True,
        "security": config["security"],
        "memorySearchEnabled": (
            "memorySource" in config or "nemoMemory" in config
            or config.get("memoryWrite") is True),
        "nemoMemoryEnabled": "nemoMemory" in config,
        "personaConfigured": [
            entry["id"] for entry in config["bots"]
            if "personaPath" in entry],
        "memoryWriteEnabled": config.get("memoryWrite") is True,
        "attachmentsEnabled": config.get("attachments") is True,
        "calendarEnabled": "calendar" in config,
        "pushEnabled": normalize_push_config148(
            config.get("push"))["enabled"],
        "push": public_push_config148(config.get("push")),
        "mcpEnabled": "mcp" in config,
        "shellEnabled": "shell" in config,
        "fsEnabled": "fs" in config,
        "contextCondenserEnabled": "contextCondenser" in config,
    }


def set_owner_passphrase_data(data_dir, passphrase):
    passphrase = validate_passphrase(passphrase)
    directory, config = preflight_data_dir(data_dir, require_owner=False)
    lock = WorkspaceLock(lock_path(directory)).acquire()
    try:
        logins = HostLogins({config["workspace"]: state_paths(directory)["team"]})
        HomeSessions111(logins, workspace=config["workspace"]).set_owner_passphrase(
            config["owner"]["id"], passphrase)
    finally:
        lock.release()
    return {"ok": True, "event": "owner-initialized",
            "dataDir": str(directory), "workspace": config["workspace"],
            "ownerId": config["owner"]["id"]}


def set_bot_model_data(data_dir, bot_id, model_profile):
    """Trusted host CLI only: set or clear one bot's model profile setting."""
    directory = Path(data_dir).expanduser().resolve()
    bot_id = sender_id(bot_id)
    if model_profile is not None:
        if type(model_profile) is not str or not model_profile.strip():
            raise ValueError("invalid model profile")
        model_profile = model_profile.strip()
    lock = WorkspaceLock(lock_path(directory)).acquire()
    try:
        directory, config = load_config(directory)
        bots = []
        found = False
        for entry in config["bots"]:
            item = {"id": entry["id"], "name": entry["name"]}
            if "personaPath" in entry:
                item["personaPath"] = entry["personaPath"]
            if entry["id"] == bot_id:
                found = True
                if model_profile is not None:
                    item["modelProfile"] = model_profile
            elif "modelProfile" in entry:
                item["modelProfile"] = entry["modelProfile"]
            bots.append(item)
        if not found:
            raise ValueError("target bot not configured")
        if model_profile is not None and model_profile not in {
                profile["id"] for profile in config["models"]}:
            raise ValueError("unknown model profile for bot")
        updated = dict(config)
        updated["bots"] = bots
        validated = validate_config(updated)
        _atomic_json(directory / CONFIG_NAME, validated)
    finally:
        lock.release()
    return {
        "ok": True,
        "event": "bot-model-updated",
        "dataDir": str(directory),
        "workspace": validated["workspace"],
        "botId": bot_id,
        "modelProfile": model_profile,
        "restartRequired": True,
    }


def check_data_dir(data_dir):
    directory, config = load_config(data_dir)
    _directory, config = preflight_data_dir(directory, require_owner=True)
    provider = dict(config["provider"])
    if provider["mode"] == "offline":
        policy = ModelConnectionPolicy136(allow_remote=False)
        policy.validate_configuration()
        bindings = offline_bindings145(
            [entry["id"] for entry in config["bots"]])
    else:
        registry, policy = build_registry(config)
        _bot_registries, _bot_policy, bindings = build_bot_registries140(config)
    memory_write_enabled = config.get("memoryWrite") is True
    nemo_memory_enabled = "nemoMemory" in config
    memory_enabled = (memory_write_enabled or "memorySource" in config
                      or nemo_memory_enabled)
    if memory_write_enabled:
        validate_memory_write_store146(directory)
    elif "memorySource" in config:
        validate_readonly_memory_source142(config["memorySource"]["path"])
    attachments_enabled = config.get("attachments") is True
    if attachments_enabled:
        validate_attachment_vault144(directory)
    calendar_enabled = "calendar" in config
    calendar_writable = False
    if calendar_enabled:
        normalized_calendar = normalize_calendar_config147(config["calendar"])
        calendar_writable = calendar_config_writable147(normalized_calendar)
    mcp_enabled = "mcp" in config
    shell_enabled = "shell" in config
    fs_enabled = "fs" in config
    context_condenser_enabled = "contextCondenser" in config
    if mcp_enabled:
        resolve_data_path158(directory, config["mcp"]["store"], "mcp store")
    if shell_enabled:
        resolve_data_path158(
            directory, config["shell"]["workspaceDir"],
            "shell workspace directory")
    if fs_enabled:
        resolve_data_path158(
            directory, config["fs"]["workspaceDir"],
            "fs workspace directory")
    if context_condenser_enabled:
        resolve_data_path158(
            directory, config["contextCondenser"]["dbPath"],
            "condenser database path")
    push_view = public_push_config148(config.get("push"))
    return {
        "ok": True,
        "config": "ok",
        "stores": "ok",
        "ownerLoginConfigured": True,
        "dataDir": str(directory),
        "workspace": config["workspace"],
        "ownerId": config["owner"]["id"],
        "botId": config["bot"]["id"],
        "bots": [
            {"id": entry["id"], "name": entry["name"]}
            | ({"modelProfile": entry["modelProfile"]}
               if "modelProfile" in entry else {})
            for entry in config["bots"]
        ],
        "botModelBindings": bindings,
        "host": config["server"]["host"],
        "port": config["server"]["port"],
        "models": [{
            "id": profile["id"], "baseUrl": profile["baseUrl"],
            "model": profile["model"], "priority": profile["priority"],
            "tier": profile["tier"],
            "keyRef": ("set" if profile["keyRef"] else ""),
        } for profile in config["models"]],
        "provider": provider,
        "providerMode": provider["mode"],
        "streaming": provider["stream"],
        "security": policy.summary(),
        "ownerApproval": True,
        "usage": True,
        "workDispatch": True,
        "workflow": True,
        "perBotModels": True,
        "schedules": True,
        "scheduleNotifications": True,
        "memorySearchEnabled": memory_enabled,
        "memorySearchReadOnly": True,
        "memoryWriteEnabled": memory_write_enabled,
        "nemoMemoryEnabled": nemo_memory_enabled,
        "personaConfigured": [
            entry["id"] for entry in config["bots"]
            if "personaPath" in entry],
        "roomReplies": True,
        "attachmentsEnabled": attachments_enabled,
        "calendarEnabled": calendar_enabled,
        "calendarReadOnly": not calendar_writable,
        "calendarTools": (calendar_config_tools147(config["calendar"])
                          if calendar_enabled else []),
        "pushEnabled": push_view["enabled"],
        "push": push_view,
        "mcpEnabled": mcp_enabled,
        "mcpTools": ["mcp_list_tools", "mcp_call"] if mcp_enabled else [],
        "shellEnabled": shell_enabled,
        "shellTools": ["shell_run"] if shell_enabled else [],
        "fsEnabled": fs_enabled,
        "fsTools": (["fs_view_file", "fs_str_replace_editor",
                      "fs_apply_patch", "fs_search_files"]
                     if fs_enabled else []),
        "contextCondenserEnabled": context_condenser_enabled,
    }


def read_run(data_dir):
    path = run_path(data_dir)
    if not path.is_file() or path.is_symlink():
        return None
    if path.stat().st_size > 200_000:
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None
    return data if type(data) is dict else None


def write_run(data_dir, data):
    _atomic_json(run_path(data_dir), data)


def _lock_is_held(directory):
    path = lock_path(directory)
    if not path.exists():
        return False
    try:
        lock = WorkspaceLock(path).acquire()
    except WorkspaceBusy:
        return True
    except Exception:
        return False
    lock.release()
    return False


def status_data_dir(data_dir):
    directory, config = load_config(data_dir)
    running = _lock_is_held(directory)
    run = read_run(directory) or {}
    base = {
        "ok": True,
        "dataDir": str(directory),
        "workspace": config["workspace"],
        "host": "127.0.0.1",
    }
    if running:
        base.update({
            "state": "running",
            "running": True,
            "lockHeld": True,
            "pid": run.get("pid"),
            "port": run.get("port"),
            "baseUrl": run.get("baseUrl"),
            "adminBaseUrl": run.get("adminBaseUrl"),
            "runId": run.get("runId"),
            "startedAt": run.get("startedAt"),
            "staleRunFile": bool(run and run.get("state") != "running"),
        })
    else:
        base.update({
            "state": "stopped",
            "running": False,
            "lockHeld": False,
            "lastPid": run.get("lastPid", run.get("pid")),
            "lastPort": run.get("lastPort", run.get("port")),
            "startedAt": run.get("startedAt"),
            "stoppedAt": run.get("stoppedAt"),
            "staleRunFile": bool(run and run.get("state") == "running"),
        })
    return base


def _stop_requested(directory, run_id):
    data = None
    path = stop_path(directory)
    if path.is_file() and not path.is_symlink() and path.stat().st_size <= 4096:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            data = None
    return type(data) is dict and data.get("runId") == run_id


def stop_data_dir(data_dir, *, timeout=DEFAULT_STOP_TIMEOUT):
    directory, config = load_config(data_dir)
    if (type(timeout) not in (int, float) or isinstance(timeout, bool)
            or not 0 < timeout <= 120):
        raise ValueError("invalid stop timeout")
    running = _lock_is_held(directory)
    run = read_run(directory) or {}
    if not running and run.get("state") != "running":
        return {"ok": True, "event": "stopped", "state": "stopped",
                "alreadyStopped": True, "dataDir": str(directory),
                "workspace": config["workspace"]}
    if run.get("state") != "running" or type(run.get("runId")) is not str:
        raise RuntimeError("running host has no valid run state; use Ctrl+C")
    _atomic_json(stop_path(directory), {
        "runId": run["runId"], "requestedAt": utc_iso(), "requestedBy": "cli",
    })
    deadline = time.monotonic() + float(timeout)
    while time.monotonic() < deadline:
        if not _lock_is_held(directory):
            time.sleep(0.05)
            final = read_run(directory) or {}
            return {
                "ok": True, "event": "stopped", "state": "stopped",
                "alreadyStopped": False, "dataDir": str(directory),
                "workspace": config["workspace"], "pid": run.get("pid"),
                "port": run.get("port"),
                "stoppedAt": final.get("stoppedAt"),
            }
        time.sleep(0.1)
    raise TimeoutError("stop request timed out")


def _admin_snapshot(runtime, config):
    return {
        "apiVersion": 1,
        "hubVersion": FISHHUB_VERSION,
        "workspace": config["workspace"],
        "generatedAt": utc_iso(),
        "modules": [
            "standalone-cli", "session-daemon", "event-api",
            "thread-reply", "owner-approval", "usage-ledger",
            "host-model", "model-security", "admin-fallback",
            "work-dispatch", "workflow", "collab",
            "per-bot-model",
            "schedules", "notifications",
            "memory-search",
            "memory-write",
            "room-replies",
            "attachments",
            "calendar-write",
            "model-provider",
            "schedule-advanced",
            "notify-push",
            "mcp-mount",
            "shell-mount",
            "fs-mount",
            "context-condenser",
            "nemo-memory",
            "personas",
        ],
        "status": {
            "running": True,
            "host": "127.0.0.1",
            "port": runtime.host.port,
            "ownerApproval": True,
            "usage": True,
            "workDispatch": runtime.dispatch_service is not None,
            "schedules": getattr(
                getattr(runtime.host, "_events", None),
                "_schedule_service", None) is not None,
            "memorySearch": (
                getattr(runtime, "memory_mount", None) is not None
                or getattr(runtime, "nemo_memory", None) is not None),
            "memoryReadOnly": True,
            "nemoMemory": getattr(runtime, "nemo_memory", None) is not None,
            "memoryWrite": getattr(runtime, "memory_write", None) is not None,
            "personaConfigured": getattr(runtime, "persona_configured", []),
            "roomReplies": True,
            "attachments": getattr(runtime, "attachment_mount", None) is not None,
            "calendar": getattr(runtime, "calendar_mount", None) is not None,
            "calendarReadOnly": not bool(getattr(
                getattr(runtime, "calendar_mount", None), "writable", False)),
            "mcp": getattr(runtime, "mcp_mount", None) is not None,
            "shell": getattr(runtime, "shell_mount", None) is not None,
            "fs": getattr(runtime, "fs_mount", None) is not None,
            "contextCondenser": getattr(
                runtime, "context_condenser", None) is not None,
            "providerMode": config["provider"]["mode"],
            "streaming": config["provider"]["stream"],
            "notificationPush": (config.get("push") or {}).get(
                "enabled") is True,
            "security": runtime.security_summary,
        },
        "config": {
            "ownerId": config["owner"]["id"],
            "botId": config["bot"]["id"],
            "botIds": [entry["id"] for entry in config["bots"]],
            "botModels": {entry["id"]: entry.get("modelProfile", "default")
                          for entry in config["bots"]},
            "modelProfileIds": [p["id"] for p in config["models"]],
            "provider": dict(config["provider"]),
        },
    }


def serve_data_dir(data_dir, *, port_override=None, stop_event=None,
                   admin_token=None, on_started=None, on_stopped=None,
                   clock=None, memory_source=None, memory_clock=None,
                   attachments=None, memory_write=None, provider_sleep=None,
                   provider_now=None, quota_snapshot_provider=None,
                   mcp=None, shell=None, fs=None, context_condenser=None):
    """Lock, preflight, assemble, start, wait for stop, cleanly stop."""
    import threading
    directory, config = load_config(data_dir)
    if attachments is not None and type(attachments) is not bool:
        raise ValueError("invalid attachments setting")
    if memory_write is not None and type(memory_write) is not bool:
        raise ValueError("invalid memory write setting")
    port = config["server"]["port"]
    if port_override is not None:
        if (type(port_override) is not int or isinstance(port_override, bool)
                or not 0 <= port_override <= 65535):
            raise ValueError("invalid port")
        port = port_override
    lock = WorkspaceLock(lock_path(directory)).acquire()
    runtime = None
    admin = None
    dispatch = None
    schedules = None
    mounts = []
    host_condenser = None
    run_id = uuid.uuid4().hex
    started_at = utc_iso()
    run_pid = os.getpid()
    try:
        _directory, config = preflight_data_dir(directory, require_owner=True)
        bot_prompts = load_personas163(config, directory)
        provider = dict(config["provider"])
        paths = state_paths(directory)
        bot_ids = [entry["id"] for entry in config["bots"]]
        if provider["mode"] == "offline":
            bot_registries = None
            policy = ModelConnectionPolicy136(allow_remote=False)
            policy.validate_configuration()
            model_bindings = offline_bindings145(bot_ids)
        else:
            bot_registries, policy, model_bindings = build_bot_registries140(
                config)
        logins = HostLogins({config["workspace"]: paths["team"]})
        source_path = memory_source
        memory_write_enabled = (
            config.get("memoryWrite") is True if memory_write is None
            else memory_write)
        if memory_write_enabled and memory_source is not None:
            raise ValueError("memoryWrite uses isolated memory store")
        if (not memory_write_enabled and source_path is None
                and "memorySource" in config):
            source_path = config["memorySource"]["path"]
        memory_mount = None
        memory_write_mount = None
        if memory_write_enabled:
            mw_paths = ensure_memory_write_store146(directory)
            memory_mount = MemoryMount142(
                path=mw_paths["memory"], workspace=config["workspace"],
                bot_ids=bot_ids, rooms_path=paths["rooms"],
                dispatch_path=paths["dispatch"], clock=memory_clock)
            memory_write_mount = MemoryWriteMount146(
                path=mw_paths["memory"],
                proposals_path=mw_paths["proposals"],
                workspace=config["workspace"],
                owner_id=config["owner"]["id"], bot_ids=bot_ids,
                rooms_path=paths["rooms"], dispatch_path=paths["dispatch"],
                clock=memory_clock)
        elif source_path is not None:
            memory_mount = MemoryMount142(
                path=source_path, workspace=config["workspace"],
                bot_ids=bot_ids, rooms_path=paths["rooms"],
                dispatch_path=paths["dispatch"], clock=memory_clock)
        nemo_mount = None
        if "nemoMemory" in config:
            nemo_mount = NemoMemoryMount163(
                config=config["nemoMemory"], data_dir=directory,
                workspace=config["workspace"], bot_ids=bot_ids,
                rooms_path=paths["rooms"], dispatch_path=paths["dispatch"],
                clock=memory_clock)
            mounts.append(nemo_mount)
        attachments_enabled = (
            config.get("attachments") is True if attachments is None
            else attachments)
        attachment_mount = None
        if attachments_enabled:
            attach_paths = ensure_attachment_vault144(directory)
            attachment_mount = AttachmentMount144(
                workspace=config["workspace"],
                owner_id=config["owner"]["id"],
                bot_ids=bot_ids,
                vault_db=attach_paths["db"],
                vault_dir=attach_paths["vaultDir"],
                store=paths["rooms"],
                dispatch_path=paths["dispatch"],
                events=EventLog92(paths["events"]))
        calendar_mount = None
        if "calendar" in config:
            calendar_mount = CalendarHostMount147(
                workspace=config["workspace"],
                owner_id=config["owner"]["id"],
                bot_ids=bot_ids,
                store=paths["rooms"],
                dispatch_path=paths["dispatch"],
                config=config["calendar"])
        mcp_cfg = (normalize_mcp_config158(mcp) if mcp is not None
                   else config.get("mcp"))
        shell_cfg = (normalize_shell_config158(shell) if shell is not None
                     else config.get("shell"))
        fs_cfg = (normalize_fs_config158(fs) if fs is not None
                  else config.get("fs"))
        condenser_cfg = (
            normalize_context_condenser_config158(context_condenser)
            if context_condenser is not None
            else config.get("contextCondenser"))
        mcp_mount = None
        shell_mount = None
        fs_mount = None
        if mcp_cfg is not None:
            mcp_store = resolve_data_path158(
                directory, mcp_cfg["store"], "mcp store")
            mcp_store.parent.mkdir(parents=True, exist_ok=True)
            mcp_mount = McpMount151(
                workspace=config["workspace"], bot_ids=bot_ids,
                store=str(mcp_store),
                timeout_seconds=mcp_cfg["timeoutSeconds"],
                max_result_chars=mcp_cfg["maxResultChars"],
                max_string_chars=mcp_cfg["maxStringChars"])
            mounts.append(mcp_mount)
        if shell_cfg is not None:
            shell_root = ensure_workspace_dir158(
                directory, shell_cfg["workspaceDir"])
            shell_mount = ShellMount152(
                workspace=config["workspace"], root_dir=str(shell_root),
                max_output_chars=shell_cfg["maxOutputChars"],
                default_timeout=shell_cfg["defaultTimeout"],
                max_timeout=shell_cfg["maxTimeout"])
            mounts.append(shell_mount)
        if fs_cfg is not None:
            fs_root = ensure_workspace_dir158(
                directory, fs_cfg["workspaceDir"])
            fs_mount = FsMount153(
                workspace=config["workspace"], root=str(fs_root),
                bot_ids=bot_ids)
            mounts.append(fs_mount)
        summary_holder = {}
        if condenser_cfg is not None:
            condenser_db = resolve_data_path158(
                directory, condenser_cfg["dbPath"],
                "condenser database path")
            condenser_db.parent.mkdir(parents=True, exist_ok=True)

            def _summary_model(messages):
                model = summary_holder.get("model")
                if model is None:
                    raise RuntimeError("summary model unavailable")
                return model(messages)

            host_condenser = HostContextCondenser158(
                db_path=str(condenser_db), model_fn=_summary_model,
                keep_first=condenser_cfg["keepFirst"],
                keep_recent=condenser_cfg["keepRecent"],
                max_size=condenser_cfg["maxSize"],
                max_summary_chars=condenser_cfg["maxSummaryChars"],
                max_message_chars=condenser_cfg["maxMessageChars"],
                max_transcript_chars=condenser_cfg["maxTranscriptChars"])
        multi_bot = len(bot_ids) > 1
        runtime = assemble_thread_host135(
            workspace=config["workspace"],
            owner_id=config["owner"]["id"],
            owner_name=config["owner"]["name"],
            bot_id=(None if multi_bot else config["bot"]["id"]),
            bot_ids=(bot_ids if multi_bot else None),
            logins=logins,
            registry=None,
            bot_registries=bot_registries,
            offline_model=(provider["mode"] == "offline"),
            provider_stream=provider["stream"],
            provider_max_retries=provider["maxRetries"],
            provider_backoff_seconds=provider["backoffSeconds"],
            provider_max_backoff_seconds=provider["maxBackoffSeconds"],
            provider_sleep=provider_sleep,
            provider_now=provider_now,
            model_timeout=provider["timeoutSeconds"],
            default_cooldown=provider["cooldownSeconds"],
            allow_remote=config["security"]["allowRemote"],
            allowed_remote_destinations=config["security"]["allowedRemoteDestinations"],
            rooms_path=paths["rooms"],
            agent_path=paths["agent"],
            events_path=paths["events"],
            notifications_path=paths["notifications"],
            usage_path=paths["usage"],
            journal_path=paths["journal"],
            allow_writes=True,
            owner_reads=True,
            owner_manages=True,
            mount_owner_approval=True,
            room_reply=True,
            memory_mount=memory_mount,
            memory_write_mount=memory_write_mount,
            nemo_memory=nemo_mount,
            bot_prompts=(bot_prompts or None),
            attachment_mount=attachment_mount,
            calendar_mount=calendar_mount,
            mounts=mounts,
            context_condenser=host_condenser,
            host_options={"port": port, "poll_interval": 0.05},
        )
        if host_condenser is not None:
            summary_holder["model"] = runtime.model
        runtime.mcp_mount = mcp_mount
        runtime.shell_mount = shell_mount
        runtime.fs_mount = fs_mount
        runtime.persona_configured = sorted(bot_prompts)
        ws = config["workspace"]
        allowed_targets = frozenset(bot_ids)

        def _workflow_auth(context):
            if type(context) is not str or context not in allowed_targets:
                raise PermissionError("workflow access denied")
            return (ws, context)

        workflow_host = WorkflowHost({ws: paths["team"]}, _workflow_auth)
        team_store = TeamGovStore(paths["team"])
        collab_store = CollabStore(paths["collab"])
        dispatch = WorkDispatch139(
            workspace=ws,
            owner_id=config["owner"]["id"],
            target_bots={entry["id"]: entry["name"] for entry in config["bots"]},
            team_store=team_store,
            collab_store=collab_store,
            workflow_host=workflow_host,
            store=runtime.store,
            worker=runtime.worker,
            gate=runtime.runner.store,
            dispatch_path=paths["dispatch"],
            log=runtime.log,
        )
        runtime.attach_dispatch(dispatch)
        push_cfg = normalize_push_config148(config.get("push"))
        push_service = build_notify_push148(
            paths["notifications"], config.get("push"), clock=clock)
        schedules = ScheduleService148(
            workspace=ws,
            owner_id=config["owner"]["id"],
            bot_ids=bot_ids,
            dispatch=dispatch,
            trigger_path=paths["triggers"],
            notifications_path=paths["notifications"],
            clock=clock,
            quota_snapshot_provider=quota_snapshot_provider,
            push=push_service,
        )
        runtime.attach_schedule(schedules)
        if admin_token is not None:
            def _reload():
                _, latest = load_config(directory)
                preflight_data_dir(directory, require_owner=True)
                return {"config": "ok", "stores": "ok",
                        "note": "restart host to apply config changes"}
            admin = AdminFallbackServer(
                token=admin_token,
                snapshot=lambda: _admin_snapshot(runtime, config),
                reload=_reload)
        runtime.start()
        dispatch.start()
        schedules.start()
        if admin is not None:
            admin.start()
        write_run(directory, {
            "apiVersion": 1,
            "state": "running",
            "runId": run_id,
            "pid": run_pid,
            "workspace": config["workspace"],
            "host": "127.0.0.1",
            "port": runtime.host.port,
            "baseUrl": "http://127.0.0.1:%d" % runtime.host.port,
            "adminBaseUrl": admin.base_url if admin is not None else None,
            "startedAt": started_at,
            "ownerApproval": True,
            "usage": True,
            "workDispatch": True,
            "schedules": True,
            "memorySearch": (memory_mount is not None or nemo_mount is not None),
            "nemoMemoryEnabled": nemo_mount is not None,
            "memoryWrite": memory_write_mount is not None,
            "personaConfigured": sorted(bot_prompts),
            "roomReplies": True,
            "attachments": attachment_mount is not None,
            "calendarEnabled": calendar_mount is not None,
            "mcpEnabled": mcp_mount is not None,
            "shellEnabled": shell_mount is not None,
            "fsEnabled": fs_mount is not None,
            "contextCondenserEnabled": host_condenser is not None,
            "bots": [entry["id"] for entry in config["bots"]],
            "botModels": {entry["id"]: entry.get("modelProfile", "default")
                          for entry in config["bots"]},
            "provider": provider,
            "providerMode": provider["mode"],
            "streaming": provider["stream"],
            "notificationPush": push_cfg["enabled"],
            "security": policy.summary(),
        })
        info = {
            "ok": True,
            "event": "started",
            "dataDir": str(directory),
            "workspace": config["workspace"],
            "host": "127.0.0.1",
            "port": runtime.host.port,
            "baseUrl": "http://127.0.0.1:%d" % runtime.host.port,
            "adminBaseUrl": admin.base_url if admin is not None else None,
            "pid": run_pid,
            "runId": run_id,
            "startedAt": started_at,
            "workDispatch": True,
            "schedules": True,
            "memorySearch": (memory_mount is not None or nemo_mount is not None),
            "memoryWrite": memory_write_mount is not None,
            "roomReplies": True,
            "attachments": attachment_mount is not None,
            "calendarEnabled": calendar_mount is not None,
            "mcpEnabled": mcp_mount is not None,
            "shellEnabled": shell_mount is not None,
            "fsEnabled": fs_mount is not None,
            "contextCondenserEnabled": host_condenser is not None,
            "bots": [entry["id"] for entry in config["bots"]],
            "botModels": {entry["id"]: entry.get("modelProfile", "default")
                          for entry in config["bots"]},
            "provider": provider,
            "providerMode": provider["mode"],
            "streaming": provider["stream"],
            "notificationPush": push_cfg["enabled"],
            "push": public_push_config148(config.get("push")),
            "security": policy.summary(),
            "version": FISHHUB_VERSION,
        }
        if on_started is not None:
            on_started(info)
        if stop_event is None:
            stop_event = threading.Event()
        try:
            while not stop_event.is_set():
                if _stop_requested(directory, run_id):
                    stop_event.set()
                    break
                host_stop = getattr(runtime.host, "_stop_event", None)
                if host_stop is not None and host_stop.is_set():
                    stop_event.set()
                    break
                stop_event.wait(0.2)
        finally:
            if schedules is not None:
                try:
                    schedules.stop()
                except Exception:
                    pass
                schedules = None
            if dispatch is not None:
                try:
                    dispatch.stop()
                except Exception:
                    pass
                dispatch = None
            if admin is not None:
                try:
                    admin.close()
                finally:
                    admin = None
            stop_error = None
            if runtime is not None:
                try:
                    runtime.stop()
                except Exception as exc:
                    stop_error = exc
            stopped_at = utc_iso()
            write_run(directory, {
                "apiVersion": 1,
                "state": "stopped",
                "runId": run_id,
                "pid": None,
                "port": None,
                "workspace": config["workspace"],
                "host": "127.0.0.1",
                "baseUrl": None,
                "adminBaseUrl": None,
                "startedAt": started_at,
                "stoppedAt": stopped_at,
                "lastPid": run_pid,
                "lastPort": info["port"],
                "ownerApproval": True,
                "usage": True,
            })
            stopped = {
                "ok": True, "event": "stopped", "dataDir": str(directory),
                "workspace": config["workspace"], "pid": run_pid,
                "port": info["port"], "startedAt": started_at,
                "stoppedAt": stopped_at,
            }
            if on_stopped is not None:
                on_stopped(stopped)
            if stop_error is not None:
                raise stop_error
        return info
    except BaseException:
        if schedules is not None:
            try:
                schedules.stop()
            except Exception:
                pass
        if dispatch is not None:
            try:
                dispatch.stop()
            except Exception:
                pass
        if admin is not None:
            try:
                admin.close()
            except Exception:
                pass
        if runtime is not None:
            try:
                runtime.stop()
            except Exception:
                pass
        else:
            for mount in reversed(mounts):
                try:
                    closer = getattr(mount, "close", None)
                    if callable(closer):
                        closer()
                except Exception:
                    pass
            if host_condenser is not None:
                try:
                    host_condenser.close()
                except Exception:
                    pass
        raise
    finally:
        lock.release()


def read_admin_token_from_env():
    value = os.environ.get(ADMIN_TOKEN_ENV)
    if value is None or value == "":
        return None
    return value
