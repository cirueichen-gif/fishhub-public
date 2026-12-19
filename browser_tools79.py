"""Browser tool policy and workspace handling for an injected browser adapter."""

from __future__ import annotations

import ipaddress
import math
import os
import re
import stat
import unicodedata
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from functools import wraps
from inspect import signature
from pathlib import Path
from threading import RLock
from typing import Protocol
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4


MAX_TABS = 8
MAX_SNAPSHOT = 32_000
MAX_UPLOAD = 50 * 1024 * 1024
MAX_DOWNLOAD = 500 * 1024 * 1024
MAX_DOWNLOAD_WAIT = 600
_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_NUMERIC_LABEL = re.compile(r"(?:[0-9]+|0x[0-9a-f]*)")
_ESCAPED_UNSAFE = re.compile(r"%(?:0[0-9a-f]|1[0-9a-f]|7f|5c)", re.I)
_LOCAL_SUFFIXES = (".localhost", ".local", ".localdomain", ".internal", ".lan", ".home", ".home.arpa")
_RESERVED_NAMES = {"CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"} | {
    f"{prefix}{number}" for prefix in ("COM", "LPT") for number in range(1, 10)
}
_SPECIAL_V4 = ipaddress.ip_network("192.0.0.0/24")
_GLOBAL_V6 = ipaddress.ip_network("2000::/3")
_SPECIAL_V6 = tuple(map(ipaddress.ip_network, ("2001::/23", "2002::/16", "3fff::/20")))
_KEYS = frozenset({
    "Enter", "Tab", "Escape", "Backspace", "ArrowUp", "ArrowDown", "ArrowLeft",
    "ArrowRight", "PageUp", "PageDown", "Space",
})
_ERRORS = {
    "invalid_argument": "Invalid browser tool arguments.",
    "url_syntax": "Malformed or ambiguous HTTP(S) URL.",
    "url_scheme": "Only HTTP and HTTPS URLs are allowed.",
    "url_userinfo": "URL credentials are prohibited.",
    "local_host": "Local hostnames are prohibited.",
    "resolution_failed": "The host could not be resolved to validated addresses.",
    "non_public_ip": "Every target address must be public.",
    "unsafe_path": "The workspace path or file name is unsafe.",
    "upload_unavailable": "The upload is missing or is not an ordinary workspace file.",
    "upload_too_large": "The upload exceeds the allowed size.",
    "download_too_large": "The download exceeds the allowed size.",
    "file_error": "The workspace operation failed.",
    "no_tab": "There is no matching browser tab.",
    "tab_limit": "The browser tab limit has been reached.",
    "closed": "The browser session is closed.",
    "timeout": "The browser operation timed out.",
    "backend_error": "The browser backend could not complete the operation.",
}


class BrowserError79(Exception):
    def __init__(self, code: str):
        self.code = code if code in _ERRORS else "backend_error"
        super().__init__(_ERRORS[self.code])


@dataclass(frozen=True)
class BrowserTarget79:
    url: str
    host: str
    port: int
    addresses: tuple[str, ...]


def _public_ip(address):
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        address = address.ipv4_mapped
    if isinstance(address, ipaddress.IPv6Address):
        if address not in _GLOBAL_V6 or any(address in net for net in _SPECIAL_V6):
            return False
    elif address in _SPECIAL_V4:
        return False
    return address.is_global and not (
        address.is_loopback or address.is_private or address.is_link_local
        or address.is_multicast or address.is_reserved or address.is_unspecified
    )


class UrlGuard79:
    """Validate targets using a resolver that returns all addresses as IP strings."""

    def __init__(self, resolver: Callable[[str], Iterable[str]]):
        self.resolver = resolver

    def check(self, url: str) -> BrowserTarget79:
        if not isinstance(url, str) or not url or "\\" in url or _ESCAPED_UNSAFE.search(url):
            raise BrowserError79("url_syntax")
        if any(char.isspace() or unicodedata.category(char) in {"Cc", "Cf", "Cs"} for char in url):
            raise BrowserError79("url_syntax")
        try:
            parts = urlsplit(url)
        except ValueError:
            raise BrowserError79("url_syntax") from None
        if parts.scheme not in {"http", "https"}:
            raise BrowserError79("url_scheme")
        if "@" in parts.netloc:
            raise BrowserError79("url_userinfo")
        authority = re.fullmatch(r"(\[[0-9a-fA-F:.]+\]|[^\[\]:%]+)(?::([0-9]{1,5}))?", parts.netloc)
        if authority is None:
            raise BrowserError79("url_syntax")
        raw_host, raw_port = authority.groups()
        port = int(raw_port) if raw_port else (443 if parts.scheme == "https" else 80)
        if not 1 <= port <= 65535:
            raise BrowserError79("url_syntax")
        if raw_host.startswith("["):
            try:
                literal = ipaddress.IPv6Address(raw_host[1:-1])
            except ValueError:
                raise BrowserError79("url_syntax") from None
            host = str(literal)
            authority_host = f"[{host}]"
        else:
            try:
                host = raw_host.encode("idna").decode("ascii").lower().removesuffix(".")
            except UnicodeError:
                raise BrowserError79("url_syntax") from None
            authority_host = host
            try:
                literal = ipaddress.IPv4Address(host)
            except ValueError:
                literal = None
            if literal is None:
                labels = host.split(".")
                if (
                    len(host) > 253 or _NUMERIC_LABEL.fullmatch(labels[-1])
                    or any(not _LABEL.fullmatch(label) for label in labels)
                ):
                    raise BrowserError79("url_syntax")
                if len(labels) == 1 or host.endswith(_LOCAL_SUFFIXES):
                    raise BrowserError79("local_host")
            elif raw_host != str(literal):
                raise BrowserError79("url_syntax")
        addresses = (literal,) if literal is not None else self._resolve(host)
        if not all(_public_ip(address) for address in addresses):
            raise BrowserError79("non_public_ip")
        netloc = f"{authority_host}:{port}" if raw_port else authority_host
        canonical_url = urlunsplit((parts.scheme, netloc, parts.path or "/", parts.query, parts.fragment))
        return BrowserTarget79(canonical_url, host, port, tuple(map(str, addresses)))

    def _resolve(self, host):
        try:
            records = self.resolver(host)
            if isinstance(records, (str, bytes)):
                raise ValueError
            addresses = []
            for record in records:
                if not isinstance(record, str) or "%" in record:
                    raise ValueError
                addresses.append(ipaddress.ip_address(record))
            if not addresses:
                raise ValueError
            return tuple(dict.fromkeys(addresses))
        except Exception:
            raise BrowserError79("resolution_failed") from None


def _unsafe_entry(info):
    return stat.S_ISLNK(info.st_mode) or bool(
        getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    )


def safe_name(name: str) -> str:
    """Convert an untrusted download suggestion to a single portable file name."""
    if not isinstance(name, str):
        raise BrowserError79("invalid_argument")
    cleaned = "".join(
        "_" if char in '<>:"/\\|?*' else char
        for char in unicodedata.normalize("NFKC", name)
        if unicodedata.category(char) not in {"Cc", "Cf", "Cs"}
    )
    cleaned = re.sub(r"\.{2,}", "_", cleaned)[:100]
    cleaned = re.sub(r"^[\s.]+|[\s.]+$", "", cleaned) or "download"
    if cleaned.partition(".")[0].rstrip(" ").upper() in _RESERVED_NAMES:
        cleaned = "_" + cleaned
    return cleaned


class BrowserWorkspace79:
    def __init__(self, root, *, upload_limit=MAX_UPLOAD, download_limit=MAX_DOWNLOAD):
        for limit, maximum in ((upload_limit, MAX_UPLOAD), (download_limit, MAX_DOWNLOAD)):
            if type(limit) is not int or not 0 <= limit <= maximum:
                raise BrowserError79("invalid_argument")
        self.upload_limit = upload_limit
        self.download_limit = download_limit
        self.root = Path(os.path.abspath(root))
        try:
            self._check_ancestors(self.root)
            self.root.mkdir(parents=True, exist_ok=True)
            self._check_ancestors(self.root)
            self.root = self.root.resolve(strict=True)
            for kind in ("uploads", "downloads", "shots"):
                self._directory(kind, create=True)
        except OSError:
            raise BrowserError79("file_error") from None

    @staticmethod
    def _check_ancestors(path):
        for part in (*reversed(path.parents), path):
            try:
                info = part.lstat()
            except FileNotFoundError:
                continue
            if _unsafe_entry(info) or not stat.S_ISDIR(info.st_mode):
                raise BrowserError79("unsafe_path")

    def _directory(self, kind, *, create=False):
        self._check_ancestors(self.root)
        path = self.root / kind
        if create:
            path.mkdir(exist_ok=True)
        self._check_ancestors(path)
        resolved = path.resolve(strict=True)
        if resolved.parent != self.root:
            raise BrowserError79("unsafe_path")
        return path

    def read_upload(self, filename):
        if not isinstance(filename, str) or safe_name(filename) != filename:
            raise BrowserError79("unsafe_path")
        try:
            folder = self._directory("uploads")
            path = folder / filename
            before = path.lstat()
            if (
                _unsafe_entry(before) or not stat.S_ISREG(before.st_mode)
                or before.st_nlink != 1 or path.resolve(strict=True).parent != folder
            ):
                raise BrowserError79("unsafe_path")
            if before.st_size > self.upload_limit:
                raise BrowserError79("upload_too_large")
            flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
            with os.fdopen(os.open(path, flags), "rb") as stream:
                after = os.fstat(stream.fileno())
                current = path.lstat()
                if (
                    _unsafe_entry(current) or not stat.S_ISREG(after.st_mode)
                    or after.st_nlink != 1 or not os.path.samestat(before, after)
                    or not os.path.samestat(after, current)
                ):
                    raise BrowserError79("unsafe_path")
                content = stream.read(self.upload_limit + 1)
        except OSError:
            raise BrowserError79("upload_unavailable") from None
        if len(content) > self.upload_limit:
            raise BrowserError79("upload_too_large")
        return content

    def store_download(self, name, chunks):
        return self._store("downloads", safe_name(name), chunks, self.download_limit)

    def store_screenshot(self, content):
        return self._store("shots", f"shot-{uuid4().hex}.png", (content,), None)

    def _store(self, kind, name, chunks, limit):
        try:
            folder = self._directory(kind)
            staging_dir = folder / ".staging"
            staging_dir.mkdir(exist_ok=True)
            self._check_ancestors(staging_dir)
            if staging_dir.resolve(strict=True).parent != folder:
                raise BrowserError79("unsafe_path")
            staging = staging_dir / f"browser79-{uuid4().hex}.part"
            with staging.open("xb") as output:
                try:
                    self._write_chunks(output, chunks, limit)
                    size = output.tell()
                except BaseException:
                    output.seek(0)
                    output.truncate()
                    raise
            self._directory(kind)
            self._check_ancestors(staging_dir)
            target = self._publish(staging, folder, name)
        except OSError:
            raise BrowserError79("file_error") from None
        return {"name": target.name, "path": f"{kind}/{target.name}", "size": size}

    @staticmethod
    def _write_chunks(output, chunks, limit):
        stream = iter(chunks)
        size = 0
        completed = False
        try:
            for chunk in stream:
                if not isinstance(chunk, bytes):
                    raise BrowserError79("backend_error")
                size += len(chunk)
                if limit is not None and size > limit:
                    raise BrowserError79("download_too_large")
                output.write(chunk)
            completed = True
        finally:
            try:
                close = getattr(stream, "close", None)
                if close is not None:
                    close()
            except Exception:
                # Report close failures only when there is no earlier stream error.
                if completed:
                    raise

    @staticmethod
    def _publish(staging, folder, name):
        stem, suffix = os.path.splitext(name)
        for number in range(1, 10_001):
            candidate = name if number == 1 else f"{stem} ({number}){suffix}"
            target = folder / candidate
            try:
                if os.name == "nt":
                    os.rename(staging, target)
                else:
                    os.link(staging, target)
            except FileExistsError:
                continue
            return target
        raise BrowserError79("file_error")


@dataclass(frozen=True)
class BrowserDownload79:
    name: str
    chunks: Iterable[bytes]


class BrowserBackend79(Protocol):
    """Adapters enforce authorize before redirects and every browser-initiated request."""

    def new_tab(self, authorize: Callable[[str], BrowserTarget79]) -> object: ...
    def navigate(self, handle: object, target: BrowserTarget79) -> None: ...
    def read(self, handle: object, limit: int) -> str:
        """Return a snapshot prefix, honoring the requested limit in characters."""
        ...
    def click(self, handle: object, ref: str) -> None: ...
    def fill(self, handle: object, ref: str, text: str) -> None: ...
    def select(self, handle: object, ref: str, value: str) -> None: ...
    def press(self, handle: object, key: str) -> None: ...
    def screenshot(self, handle: object, full_page: bool) -> bytes: ...
    def upload(self, handle: object, ref: str, name: str, content: bytes) -> None: ...
    def downloads(self, wait: bool, timeout: float) -> Iterable[BrowserDownload79]: ...
    def close_tab(self, handle: object) -> None: ...
    def close(self) -> None: ...


def _tool(method):
    parameters = signature(method)
    topic = "browser." + method.__name__.removeprefix("browser_")

    @wraps(method)
    def run(self, *args, **kwargs):
        with self._lock:
            try:
                parameters.bind(self, *args, **kwargs)
            except TypeError:
                result = self._failure("invalid_argument")
            else:
                try:
                    if self._closed and topic != "browser.close":
                        raise BrowserError79("closed")
                    result = {"ok": True, **method(self, *args, **kwargs)}
                except BrowserError79 as error:
                    result = self._failure(error.code)
                except TimeoutError:
                    result = self._failure("timeout")
                except Exception:
                    result = self._failure("backend_error")
        if self.bus is not None:
            try:
                self.bus.emit(topic, {"ok": result["ok"]}, source="browser_tools79")
            except Exception:
                pass  # A failing telemetry listener must not cause the operation to be retried.
        return result

    return run


class BrowserSession79:
    def __init__(self, guard: UrlGuard79, workspace: BrowserWorkspace79, backend: BrowserBackend79, bus=None):
        self.guard = guard
        self.workspace = workspace
        self.backend = backend
        self.bus = bus
        self._lock = RLock()
        self._tabs = {}
        self._active = None
        self._closed = False
        self._next_tab = 1
        self._downloads = []

    @staticmethod
    def _failure(code):
        return {"ok": False, "code": code, "error": _ERRORS[code]}

    @staticmethod
    def _validate(*, strings=(), flags=()):
        if any(not isinstance(value, str) for value in strings) or any(type(flag) is not bool for flag in flags):
            raise BrowserError79("invalid_argument")

    def _new_tab(self):
        if len(self._tabs) >= MAX_TABS:
            raise BrowserError79("tab_limit")
        handle = self.backend.new_tab(self.guard.check)
        tab = f"tab-{self._next_tab}"
        self._next_tab += 1
        self._tabs[tab] = handle
        self._active = tab
        return tab

    def _tab(self, tab):
        if tab is not None and not isinstance(tab, str):
            raise BrowserError79("invalid_argument")
        selected = self._active if tab is None else tab
        if selected not in self._tabs:
            raise BrowserError79("no_tab")
        return selected, self._tabs[selected]

    @_tool
    def browser_open(self, url, *, new_tab=False, tab=None):
        self._validate(flags=(new_tab,))
        if new_tab and tab is not None:
            raise BrowserError79("invalid_argument")
        target = self.guard.check(url)
        previous = self._active
        created = new_tab or (tab is None and previous is None)
        selected, handle = self._tab(self._new_tab() if created else tab)
        try:
            self.backend.navigate(handle, target)
        except Exception:
            if created:
                try:
                    self.backend.close_tab(handle)
                except Exception:
                    pass  # Keep the tab tracked if the backend could not close it.
                else:
                    del self._tabs[selected]
                    self._active = previous
            raise
        return {"tab": selected}

    @_tool
    def browser_read(self, *, tab=None):
        selected, handle = self._tab(tab)
        text = self.backend.read(handle, MAX_SNAPSHOT + 1)
        self._validate(strings=(text,))
        return {"tab": selected, "text": text[:MAX_SNAPSHOT], "truncated": len(text) > MAX_SNAPSHOT}

    @_tool
    def browser_click(self, ref, *, tab=None):
        self._validate(strings=(ref,))
        selected, handle = self._tab(tab)
        self.backend.click(handle, ref)
        return {"tab": selected}

    @_tool
    def browser_fill(self, ref, text, *, submit=False, tab=None):
        self._validate(strings=(ref, text), flags=(submit,))
        selected, handle = self._tab(tab)
        self.backend.fill(handle, ref, text)
        if submit:
            self.backend.press(handle, "Enter")
        return {"tab": selected}

    @_tool
    def browser_select(self, ref, value, *, tab=None):
        self._validate(strings=(ref, value))
        selected, handle = self._tab(tab)
        self.backend.select(handle, ref, value)
        return {"tab": selected}

    @_tool
    def browser_press(self, key, *, tab=None):
        self._validate(strings=(key,))
        if key not in _KEYS:
            raise BrowserError79("invalid_argument")
        selected, handle = self._tab(tab)
        self.backend.press(handle, key)
        return {"tab": selected}

    @_tool
    def browser_screenshot(self, *, full_page=False, tab=None):
        self._validate(flags=(full_page,))
        selected, handle = self._tab(tab)
        shot = self.workspace.store_screenshot(self.backend.screenshot(handle, full_page))
        return {"tab": selected, **shot}

    @_tool
    def browser_tabs(self, action="list", tab=None):
        if action == "new" and tab is None:
            self._new_tab()
        elif action == "switch" and tab is not None:
            self._active, _ = self._tab(tab)
        elif action == "close":
            selected, handle = self._tab(tab)
            self.backend.close_tab(handle)
            del self._tabs[selected]
            if selected == self._active:
                self._active = next(reversed(self._tabs), None)
        elif action != "list" or tab is not None:
            raise BrowserError79("invalid_argument")
        return {"tabs": list(self._tabs), "active": self._active}

    @_tool
    def browser_upload(self, ref, file, *, tab=None):
        self._validate(strings=(ref, file))
        selected, handle = self._tab(tab)
        self.backend.upload(handle, ref, file, self.workspace.read_upload(file))
        return {"tab": selected}

    @_tool
    def browser_downloads(self, *, wait=False, timeout=MAX_DOWNLOAD_WAIT):
        self._validate(flags=(wait,))
        if (
            type(timeout) not in (int, float) or not 0 <= timeout <= MAX_DOWNLOAD_WAIT
            or not math.isfinite(timeout)
        ):
            raise BrowserError79("invalid_argument")
        for download in self.backend.downloads(wait, timeout):
            try:
                record = self.workspace.store_download(download.name, download.chunks)
            except BrowserError79 as error:
                record = self._failure(error.code)
            except Exception:
                record = self._failure("backend_error")
            self._downloads.append(record)
        return {"downloads": [dict(record) for record in self._downloads]}

    @_tool
    def browser_close(self):
        if not self._closed:
            self.backend.close()
            self._tabs.clear()
            self._active = None
            self._closed = True
        return {}
