"""Standalone host attachment tools (Step 144).

Reuses workspace_tools78.AttachmentVault78 for receive/list/info storage while
mounting only a safe subset into the independent FishHub host:
- default disabled; enabled explicitly by standalone config/flag or trusted
  host assembly mount, with all vault files under one isolated data directory;
- owner private single-bot thread only (owner person message trigger);
  rooms, cross-bot/work threads, schedules/dispatches and bot/guest triggers
  are refused;
- model args may contain only an inbox basename for receive or an authorized
  attachment id for list/info/return; workspace, bot, paths, folders and
  outbox/delete/pack/unpack/external-send are never accepted;
- file_send returns the stored attachment to the originating thread only,
  requires owner approval via requires_approval=True, and is idempotent by
  turn/file id so approval resend/restart cannot duplicate the thread message.

All errors are fixed strings without host paths or file contents.
"""
from contextlib import closing
import os
from pathlib import Path
import re
import sqlite3
import unicodedata

from identity125 import PERSON, sender_id
from message_events126 import emit_message
from providers29 import redact_secrets
from threads65 import ThreadRoomStore
import workspace_tools78 as wt_dependency
from workspace_tools78 import (
    AttachmentVault78,
    FilesError,
    MAX_VAULT_FILE_BYTES,
    safe_name,
)
from tool_context142 import current_tool_context
from usage_host82 import _identity

ATTACHMENTS_DIRNAME = "attachments"
MAX_NAME_CHARS = 255
_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_MAX_OUTPUT_CHARS = 4000
_MAX_LIST_ITEMS = 200


def _sanitize_output(value, limit):
    cut = [False]

    def walk(item):
        if type(item) is str:
            text = redact_secrets(item)
            if len(text) > limit:
                cut[0] = True
                return text[:limit]
            return text
        if type(item) is dict:
            return {key: walk(val) for key, val in item.items()}
        if type(item) is list:
            return [walk(val) for val in item]
        if type(item) is tuple:
            return tuple(walk(val) for val in item)
        return item

    return walk(value), cut[0]


def _schema(properties, required=()):
    return {
        "type": "object",
        "properties": properties,
        "required": list(required),
        "additionalProperties": False,
    }


class AttachmentAccessDenied(PermissionError):
    pass


class AttachmentRejected(ValueError):
    pass


class HostAttachmentVault144(AttachmentVault78):
    """AttachmentVault78 without automatic cleanup and without destructive
    or external-export host methods exposed to the model."""

    def _sweep_partial(self):
        # Never delete files automatically for the standalone host.
        return None

    def delete(self, *args, **kwargs):
        raise FilesError("disabled")

    def pack(self, *args, **kwargs):
        raise FilesError("disabled")

    def unpack(self, *args, **kwargs):
        raise FilesError("disabled")

    def export(self, *args, **kwargs):
        raise FilesError("disabled")


def attachment_paths144(data_dir):
    directory = Path(data_dir).expanduser().resolve()
    root = directory / ATTACHMENTS_DIRNAME
    vault_dir = root / "vault"
    return {
        "root": root,
        "vaultDir": vault_dir,
        "db": root / "vault.db",
        "inbox": vault_dir / "inbox",
    }


def _ensure_no_links(directory, paths):
    if not directory.is_dir() or wt_dependency._is_link_or_reparse(directory):
        raise ValueError("invalid attachment vault")
    for path in (paths["root"], paths["vaultDir"], paths["db"],
                 paths["inbox"]):
        if path.exists() and wt_dependency._is_link_or_reparse(path):
            raise ValueError("invalid attachment vault")


def ensure_attachment_vault144(data_dir):
    """Create/verify the isolated vault under data_dir/attachments."""
    directory = Path(data_dir).expanduser().resolve()
    if not directory.is_dir():
        raise ValueError("invalid attachment vault")
    paths = attachment_paths144(directory)
    root = paths["root"]
    if root.exists() and wt_dependency._is_link_or_reparse(root):
        raise ValueError("invalid attachment vault")
    if (root.exists() and not root.is_dir()) or (
            paths["vaultDir"].exists()
            and wt_dependency._is_link_or_reparse(paths["vaultDir"])):
        raise ValueError("invalid attachment vault")
    root.mkdir(parents=True, exist_ok=True)
    paths["vaultDir"].mkdir(parents=True, exist_ok=True)
    _ensure_no_links(directory, paths)
    try:
        vault = HostAttachmentVault144(paths["db"], paths["vaultDir"])
        vault.close()
    except Exception:
        raise ValueError("invalid attachment vault") from None
    _ensure_no_links(directory, paths)
    return paths


def validate_attachment_vault144(data_dir):
    directory = Path(data_dir).expanduser().resolve()
    if not directory.is_dir() or wt_dependency._is_link_or_reparse(directory):
        raise ValueError("invalid attachment vault")
    paths = attachment_paths144(directory)
    try:
        _ensure_no_links(directory, paths)
        root, vault_dir, db, inbox = (
            paths["root"], paths["vaultDir"], paths["db"], paths["inbox"])
        if (not root.is_dir() or not vault_dir.is_dir() or not db.is_file()
                or not inbox.is_dir()):
            raise ValueError("invalid attachment vault")
        for child in (vault_dir / "blobs", vault_dir / "outbox"):
            if child.exists() and (not child.is_dir()
                                   or wt_dependency._is_link_or_reparse(child)):
                raise ValueError("invalid attachment vault")
        with closing(sqlite3.connect(
                db.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
            tables = {row[0] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if "vault_files78" not in tables:
                raise ValueError("invalid attachment vault")
            conn.execute("SELECT 1 FROM vault_files78 LIMIT 1").fetchone()
    except ValueError:
        raise
    except Exception:
        raise ValueError("invalid attachment vault") from None
    return paths


def _safe_name_arg(name):
    if type(name) is not str or not name or len(name) > MAX_NAME_CHARS:
        raise AttachmentRejected("invalid attachment request")
    if name in (".", "..") or name.strip() != name:
        raise AttachmentRejected("invalid attachment request")
    if any(ch in name for ch in ("/", "\\", ":", "\x00")):
        raise AttachmentRejected("invalid attachment request")
    for ch in name:
        if ord(ch) < 32 or ord(ch) == 127:
            raise AttachmentRejected("invalid attachment request")
        if unicodedata.category(ch) in ("Cc", "Cf"):
            raise AttachmentRejected("invalid attachment request")
    clean = safe_name(name)
    if not clean or len(clean) > 180 or clean in (".", ".."):
        raise AttachmentRejected("invalid attachment request")
    return name, clean


def _safe_id_arg(value):
    if (type(value) is not str or not _ID_RE.fullmatch(value)):
        raise AttachmentRejected("invalid attachment request")
    return value


def _safe_item(item, *, preview=False, extra=None):
    if type(item) is not dict:
        raise AttachmentRejected("attachment unavailable")
    out = {
        "id": item.get("id"),
        "name": item.get("name"),
        "size": item.get("size"),
        "sha256": item.get("sha256"),
        "kind": item.get("kind"),
        "mime": item.get("mime"),
        "label": item.get("label"),
        "warnings": list(item.get("warnings") or []),
    }
    if preview:
        out["preview"] = item.get("preview")
    if "duplicate" in item:
        out["duplicate"] = bool(item.get("duplicate"))
    if type(item.get("created_at")) in (int, float):
        out["createdAt"] = item.get("created_at")
    if extra:
        out.update(extra)
    return out


class AttachmentMount144:
    """Trusted host mount: tool registration + policy + thread delivery."""

    def __init__(self, *, workspace, owner_id, bot_ids, vault_db, vault_dir,
                 store, dispatch_path, events=None, max_file_bytes=None,
                 max_chars=_MAX_OUTPUT_CHARS):
        self._workspace = _identity(workspace)
        self.owner_id = sender_id(owner_id)
        if (type(max_chars) is not int or isinstance(max_chars, bool)
                or not 100 <= max_chars <= 32000):
            raise ValueError("invalid max_chars")
        self._max_chars = max_chars
        if type(bot_ids) not in (list, tuple, set, frozenset) or not bot_ids:
            raise ValueError("invalid attachment mount")
        bots = []
        for item in bot_ids:
            bid = sender_id(item)
            if bid not in bots:
                bots.append(bid)
        if not bots:
            raise ValueError("invalid attachment mount")
        self._bot_ids = frozenset(bots)
        if isinstance(store, ThreadRoomStore):
            self._store = store
        elif isinstance(store, (str, bytes)) or hasattr(store, "__fspath__"):
            self._store = ThreadRoomStore(store)
        else:
            raise ValueError("invalid attachment mount")
        self._dispatch_path = str(Path(dispatch_path).expanduser().resolve())
        if not self._dispatch_path or not Path(self._dispatch_path).is_file():
            raise ValueError("invalid attachment mount")
        if max_file_bytes is None:
            max_file_bytes = MAX_VAULT_FILE_BYTES
        if (type(max_file_bytes) is not int or isinstance(max_file_bytes, bool)
                or not 1 <= max_file_bytes <= MAX_VAULT_FILE_BYTES):
            raise ValueError("invalid attachment limit")
        self._max_file_bytes = max_file_bytes
        self._events = events
        try:
            self._vault = HostAttachmentVault144(vault_db, vault_dir)
        except Exception:
            raise ValueError("invalid attachment mount") from None
        self.registered = False
        self.enabled = True
        self._closed = False

    @property
    def workspace(self):
        return self._workspace

    def close(self):
        if self._closed:
            return None
        self._closed = True
        self._vault.close()
        return None

    @staticmethod
    def _closed_result():
        return {"ok": False, "code": "closed", "error": "closed"}

    @staticmethod
    def _fail(code, error):
        text = redact_secrets(str(error or code))[:300] or code
        return {"ok": False, "code": code, "error": text}

    def register_tools(self, catalog):
        if (not callable(getattr(catalog, "register", None))
                or not callable(getattr(catalog, "get", None))):
            raise ValueError("tool catalog required")
        if self.registered:
            return self
        names = ("file_receive", "file_list", "file_info", "file_send")
        for name in names:
            if catalog.get(name) is not None:
                raise ValueError("tool name conflict: " + name)
        id_schema = {"type": "string", "minLength": 1, "maxLength": 64,
                     "pattern": r"^[A-Za-z0-9_-]{1,64}$"}
        catalog.register(
            "file_receive",
            description=("Receive one file from the host-isolated attachment "
                         "inbox into this bot's private vault (owner private "
                         "thread only; requires owner approval; name is a "
                         "basename, never a path). Args: name (string, required, "
                         "1-255 chars)."),
            parameters=_schema({
                "name": {"type": "string", "minLength": 1,
                         "maxLength": MAX_NAME_CHARS},
            }, ["name"]),
            handler=self.receive_tool, requires_approval=True,
            precheck=self._precheck_receive)
        catalog.register(
            "file_list",
            description=("List authorized attachment metadata for this bot in "
                         "the owner private thread only. No arguments."),
            parameters=_schema({}),
            handler=self.list_tool, requires_approval=False,
            precheck=self._precheck_list)
        catalog.register(
            "file_info",
            description=("Read authorized attachment metadata/preview by id "
                         "(owner private thread only). Args: id (string, "
                         "required, 1-64 chars), chars (integer, optional, "
                         "1-20000; default 4000)."),
            parameters=_schema({
                "id": id_schema,
                "chars": {"type": "integer", "minimum": 1, "maximum": 20000},
            }, ["id"]),
            handler=self.info_tool, requires_approval=False,
            precheck=self._precheck_info)
        catalog.register(
            "file_send",
            description=("Return one authorized attachment to the originating "
                         "owner private thread only; requires owner approval, "
                         "never external send/delete/execute. Args: id "
                         "(string, required, 1-64 chars)."),
            parameters=_schema({"id": id_schema}, ["id"]),
            handler=self.send_tool, requires_approval=True,
            precheck=self._precheck_send)
        self.registered = True
        return self

    # -- trusted context ---------------------------------------------------

    def _resolve_context(self, *, require_turn=False):
        ctx = current_tool_context()
        if type(ctx) is not dict:
            raise AttachmentAccessDenied("attachment access denied")
        ws = ctx.get("workspace")
        if ws != self.workspace:
            raise AttachmentAccessDenied("attachment access denied")
        bot = ctx.get("bot_id")
        if type(bot) is not str or bot not in self._bot_ids:
            raise AttachmentAccessDenied("attachment access denied")
        if ctx.get("channel_kind") != "thread":
            raise AttachmentAccessDenied("attachment access denied")
        if ctx.get("room_id") is not None:
            raise AttachmentAccessDenied("attachment access denied")
        tid = ctx.get("thread_id")
        trig = ctx.get("trigger_message_id")
        for value, limit in ((tid, 100), (trig, 100)):
            if (type(value) is not str or not value.strip()
                    or len(value) > limit
                    or any(ord(ch) < 32 for ch in value)):
                raise AttachmentAccessDenied("attachment access denied")
        turn_id = ctx.get("turn_id")
        if require_turn and (
                type(turn_id) is not str or not turn_id.strip()
                or len(turn_id) > 128
                or any(ord(ch) < 32 for ch in turn_id)):
            raise AttachmentAccessDenied("attachment access denied")
        try:
            with closing(self._store._connect()) as db:
                thread = db.execute(
                    """SELECT bot_id, opened_by, owner_kind, status, archived
                       FROM fish_threads65 WHERE workspace=? AND thread_id=?""",
                    (ws, tid)).fetchone()
                if (thread is None or thread[0] != bot
                        or thread[1] != self.owner_id
                        or thread[2] != PERSON or thread[3] == "closed"
                        or bool(thread[4])):
                    raise AttachmentAccessDenied("attachment access denied")
                msg = db.execute(
                    """SELECT sender_kind, sender_id, delivery_id
                       FROM fish_thread_messages65
                       WHERE workspace=? AND thread_id=? AND message_id=?""",
                    (ws, tid, trig)).fetchone()
                if (msg is None or msg[0] != PERSON
                        or msg[1] != self.owner_id):
                    raise AttachmentAccessDenied("attachment access denied")
                if (type(msg[2]) is str
                        and msg[2].startswith("dispatch139:")):
                    raise AttachmentAccessDenied("attachment access denied")
            with closing(sqlite3.connect(
                    Path(self._dispatch_path).resolve().as_uri()
                    + "?mode=ro", uri=True)) as ddb:
                rows = ddb.execute(
                    """SELECT dispatch_id, source_thread_id
                       FROM work_dispatch139
                       WHERE workspace=? AND thread_id=?""",
                    (ws, tid)).fetchall()
            if any(type(row[1]) is str and row[1] for row in rows):
                raise AttachmentAccessDenied("attachment access denied")
        except AttachmentAccessDenied:
            raise
        except Exception:
            raise AttachmentAccessDenied("attachment access denied") from None
        return {"workspace": ws, "bot_id": bot, "thread_id": tid,
                "trigger_message_id": trig, "turn_id": turn_id}

    # -- prechecks (before approval gate) ---------------------------------

    def _precheck_receive(self, args):
        if self._closed:
            raise AttachmentRejected("closed")
        if type(args) is not dict or set(args) != {"name"}:
            raise AttachmentRejected("invalid attachment request")
        _safe_name_arg(args.get("name"))
        self._resolve_context()

    def _precheck_list(self, args):
        if self._closed:
            raise AttachmentRejected("closed")
        if type(args) is not dict or args:
            raise AttachmentRejected("invalid attachment request")
        self._resolve_context()

    def _precheck_info(self, args):
        if self._closed:
            raise AttachmentRejected("closed")
        if type(args) is not dict or not set(args) <= {"id", "chars"}:
            raise AttachmentRejected("invalid attachment request")
        if "id" not in args:
            raise AttachmentRejected("invalid attachment request")
        _safe_id_arg(args.get("id"))
        if "chars" in args:
            chars = args.get("chars")
            if (type(chars) is not int or isinstance(chars, bool)
                    or not 1 <= chars <= 20_000):
                raise AttachmentRejected("invalid attachment request")
        ctx = self._resolve_context()
        try:
            item = self._vault.info(
                ctx["workspace"], ctx["bot_id"], args["id"])
            self._check_item_allowed(item)
        except AttachmentRejected:
            raise
        except Exception:
            raise AttachmentRejected("attachment unavailable") from None

    def _precheck_send(self, args):
        if self._closed:
            raise AttachmentRejected("closed")
        if type(args) is not dict or set(args) != {"id"}:
            raise AttachmentRejected("invalid attachment request")
        _safe_id_arg(args.get("id"))
        ctx = self._resolve_context()
        try:
            item = self._vault.info(
                ctx["workspace"], ctx["bot_id"], args["id"])
            self._check_item_allowed(item)
        except FilesError:
            raise AttachmentRejected("attachment unavailable") from None
        except AttachmentRejected:
            raise

    def _check_item_allowed(self, item):
        if type(item) is not dict:
            raise AttachmentRejected("attachment unavailable")
        if (type(item.get("size")) is not int
                or not 0 <= item["size"] <= self._max_file_bytes):
            raise AttachmentRejected("attachment rejected")
        if (type(item.get("name")) is not str or not item["name"]
                or len(item["name"]) > 180
                or any(ord(ch) < 32 for ch in item["name"])):
            raise AttachmentRejected("attachment rejected")
        if (type(item.get("sha256")) is not str
                or len(item["sha256"]) != 64):
            raise AttachmentRejected("attachment rejected")
        return item

    # -- tools -------------------------------------------------------------

    def _error_result(self, exc):
        if isinstance(exc, AttachmentAccessDenied):
            return self._fail("access_denied", "attachment access denied")
        if isinstance(exc, AttachmentRejected):
            message = str(exc) or "attachment request rejected"
            if message == "invalid attachment request":
                return self._fail("invalid_arguments", message)
            if "unavailable" in message:
                return self._fail("attachment_unavailable", message)
            return self._fail("attachment_rejected", message)
        if isinstance(exc, FilesError):
            return self._fail("attachment_rejected", "attachment rejected")
        if isinstance(exc, (ValueError, TypeError)):
            return self._fail(
                "invalid_arguments", str(exc) or "invalid attachment request")
        return self._fail("internal_error", "internal_error")

    def _finish(self, result):
        clean, cut = _sanitize_output(result, self._max_chars)
        if cut and type(clean) is dict:
            clean["truncated"] = True
        return clean

    def receive_tool(self, args):
        try:
            if self._closed:
                return self._closed_result()
            ctx = self._resolve_context()
            if type(args) is not dict or set(args) != {"name"}:
                raise AttachmentRejected("invalid attachment request")
            raw_name, clean_name = _safe_name_arg(args.get("name"))
            inbox = self._vault.inbox.resolve(strict=True)
            candidate = self._vault.inbox / raw_name
            if wt_dependency._is_link_or_reparse(candidate):
                raise AttachmentRejected("attachment rejected")
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(inbox)
            if resolved.name != raw_name and os.name == "nt":
                # On Windows paths are case-insensitive; ensure the opened
                # path is still an immediate child file of this inbox.
                if resolved.parent != inbox:
                    raise AttachmentRejected("attachment rejected")
            st = os.lstat(candidate)
            if not os.path.isfile(candidate):
                raise AttachmentRejected("attachment rejected")
            if st.st_size > self._max_file_bytes:
                raise AttachmentRejected("attachment rejected")
            item = self._vault.receive(
                ctx["workspace"], ctx["bot_id"], candidate,
                source="host_inbox144", name=clean_name)
            self._check_item_allowed(item)
            return self._finish({"ok": True, **_safe_item(item)})
        except Exception as exc:
            return self._error_result(exc)

    def list_tool(self, args):
        try:
            if self._closed:
                return self._closed_result()
            ctx = self._resolve_context()
            if type(args) is not dict or args:
                raise AttachmentRejected("invalid attachment request")
            items = self._vault.list_files(ctx["workspace"], ctx["bot_id"])
            truncated = len(items) > _MAX_LIST_ITEMS
            files = [_safe_item(i) for i in items[:_MAX_LIST_ITEMS]]
            return self._finish({
                "ok": True, "files": files, "truncated": truncated})
        except Exception as exc:
            return self._error_result(exc)

    def info_tool(self, args):
        try:
            if self._closed:
                return self._closed_result()
            ctx = self._resolve_context()
            if type(args) is not dict or not set(args) <= {"id", "chars"}:
                raise AttachmentRejected("invalid attachment request")
            if "id" not in args:
                raise AttachmentRejected("invalid attachment request")
            fid = _safe_id_arg(args.get("id"))
            chars = args.get("chars", 4000)
            if (type(chars) is not int or isinstance(chars, bool)
                    or not 1 <= chars <= 20_000):
                raise AttachmentRejected("invalid attachment request")
            limit = min(chars, self._max_chars)
            item = self._vault.info(
                ctx["workspace"], ctx["bot_id"], fid,
                preview=True, chars=limit)
            self._check_item_allowed(item)
            out = self._finish(
                {"ok": True, **_safe_item(item, preview=True)})
            preview = item.get("preview")
            preview_truncated = (
                isinstance(preview, dict)
                and preview.get("truncated") is True)
            if chars > self._max_chars or preview_truncated:
                out["truncated"] = True
            return out
        except Exception as exc:
            if isinstance(exc, FilesError):
                return self._fail(
                    "attachment_unavailable", "attachment unavailable")
            return self._error_result(exc)

    def send_tool(self, args):
        try:
            if self._closed:
                return self._closed_result()
            ctx = self._resolve_context(require_turn=True)
            if type(args) is not dict or set(args) != {"id"}:
                raise AttachmentRejected("invalid attachment request")
            fid = _safe_id_arg(args.get("id"))
            item = self._vault.info(
                ctx["workspace"], ctx["bot_id"], fid)
            self._check_item_allowed(item)
            meta = _safe_item(item)
            attachment = {
                "id": meta["id"], "name": meta["name"],
                "size": meta["size"], "sha256": meta["sha256"],
                "kind": meta["kind"], "mime": meta["mime"],
                "label": meta["label"],
            }
            text = "附件：%s（%d bytes）" % (attachment["name"],
                                            attachment["size"])
            delivery_id = ("attach144:return:" + ctx["turn_id"] + ":"
                           + fid)
            if len(delivery_id) > 100:
                import hashlib
                delivery_id = "attach144:return:" + hashlib.sha256(
                    (ctx["turn_id"] + "\x00" + fid).encode("utf-8")
                ).hexdigest()[:48]
            stored = self._store.post_host_attachment_message(
                workspace=ctx["workspace"], thread_id=ctx["thread_id"],
                sender_bot_id=ctx["bot_id"], message=text,
                delivery_id=delivery_id, attachments=[attachment])
            message_id = stored.get("messageId")
            if (type(message_id) is not str or not message_id
                    or stored.get("senderKind") != "bot"
                    or stored.get("senderId") != ctx["bot_id"]
                    or stored.get("message") != text
                    or stored.get("attachments") != [attachment]):
                raise AttachmentRejected("attachment unavailable")
            if self._events is not None:
                try:
                    emit_message(self._events, workspace=ctx["workspace"],
                                 scope="thread", result=stored)
                except Exception:
                    pass
            return self._finish({
                "ok": True,
                "returned": True,
                "threadId": ctx["thread_id"],
                "messageId": message_id,
                "attachment": attachment,
                "deduped": bool(stored.get("deduped")),
            })
        except Exception as exc:
            if isinstance(exc, FilesError):
                return self._fail(
                    "attachment_unavailable", "attachment unavailable")
            return self._error_result(exc)
