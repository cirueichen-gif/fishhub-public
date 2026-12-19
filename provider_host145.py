"""Model provider connection for the standalone FishHub host (Step 145).

Reuses providers29.ProviderRegistry, model_security136 connection policy and
host_model134 message validation. Adds:

- OpenAI-compatible HTTP chat completions with SSE streaming and a JSON-body
  fallback when a server ignores ``stream``;
- bounded retries with exponential backoff per candidate profile, then
  failover to the next candidate;
- credentials resolved only from ``env:NAME`` key references at call time and
  redacted from every receipt, attempt reason, error string and stored record;
- exact 32,000-character reply assembly (streamed UTF-8 split across chunks)
  with bounded overflow detection;
- a deterministic in-process offline fake model used when no provider profile
  is configured. The offline model never opens a socket or reads credentials.
"""
from collections import deque
import codecs
from email.utils import parsedate_to_datetime
import http.client
import json
from math import isfinite
import os
import re
import socket
import threading
import time

from host_model134 import clean_model_messages
from model_security136 import (
    ModelConnectionPolicy136,
    ModelEndpointDenied136,
)
from providers29 import ProviderRegistry, redact_secrets

MAX_REPLY_CHARS = 32000
STREAM_REPLY_BUFFER_CHARS = MAX_REPLY_CHARS + 1
MAX_RESPONSE_BYTES = 8_000_000
MAX_ERROR_BODY_BYTES = 4096
MAX_COOLDOWN_SECONDS = 3600.0
DEFAULT_MAX_RETRIES = 2
DEFAULT_BACKOFF_SECONDS = 0.25
DEFAULT_MAX_BACKOFF_SECONDS = 4.0
DEFAULT_TIMEOUT_SECONDS = 15.0
DEFAULT_CONNECT_TIMEOUT_SECONDS = 15.0
DEFAULT_READ_TIMEOUT_SECONDS = 120.0
DEFAULT_INCLUDE_USAGE = True
DEFAULT_RETRY_ON_PARTIAL_STREAM = False
DEFAULT_COOLDOWN_SECONDS = 30.0
OFFLINE_PROFILE_ID = "offline-fake"
OFFLINE_MODEL_NAME = "offline-fake-model"
OFFLINE_REPLY = "離線假模型已回覆。"
PROVIDER_FIELDS = frozenset({
    "mode", "stream", "maxRetries", "backoffSeconds", "maxBackoffSeconds",
    "timeoutSeconds", "cooldownSeconds", "includeUsage",
    "retryOnPartialStream", "connectTimeoutSeconds", "readTimeoutSeconds",
})
USAGE_INT_KEYS = (
    "prompt_tokens", "completion_tokens", "input_tokens", "output_tokens",
    "prompt_cache_hit_tokens", "prompt_cache_miss_tokens",
    "cache_read_input_tokens",
    "cache_creation_input_tokens",
)
USAGE_DETAIL_KEYS = ("prompt_tokens_details", "input_tokens_details")


def _is_number(value):
    return (type(value) in (int, float) and not isinstance(value, bool)
            and isfinite(value))


def normalize_provider145(raw, *, has_models, allow_remote=False,
                          destinations=()):
    """Validate and fill the trusted ``provider`` config section."""
    if destinations is None:
        destinations = ()
    if raw is None:
        raw = {}
    if type(raw) is not dict:
        raise ValueError("invalid provider config")
    if set(raw) - PROVIDER_FIELDS:
        raise ValueError("unexpected provider config field")
    default_mode = "http" if has_models else "offline"
    mode = raw.get("mode", default_mode)
    if mode not in ("http", "offline"):
        raise ValueError("invalid provider mode")
    if mode == "offline":
        if has_models:
            raise ValueError("offline provider mode requires no model profiles")
        if allow_remote is True or len(destinations) > 0:
            raise ValueError("offline provider mode cannot allow remote")
    elif not has_models:
        raise ValueError("at least one model profile is required")
    stream = raw.get("stream", True)
    if type(stream) is not bool:
        raise ValueError("invalid provider stream setting")
    max_retries = raw.get("maxRetries", DEFAULT_MAX_RETRIES)
    if (type(max_retries) is not int or isinstance(max_retries, bool)
            or not 0 <= max_retries <= 8):
        raise ValueError("invalid provider maxRetries")
    backoff = raw.get("backoffSeconds", DEFAULT_BACKOFF_SECONDS)
    if not _is_number(backoff) or not 0 <= float(backoff) <= 30:
        raise ValueError("invalid provider backoffSeconds")
    max_backoff = raw.get("maxBackoffSeconds", DEFAULT_MAX_BACKOFF_SECONDS)
    if (not _is_number(max_backoff)
            or not 0.01 <= float(max_backoff) <= 60
            or float(max_backoff) < float(backoff)):
        raise ValueError("invalid provider maxBackoffSeconds")
    timeout = raw.get("timeoutSeconds", DEFAULT_TIMEOUT_SECONDS)
    if not _is_number(timeout) or not 0.05 <= float(timeout) <= 600:
        raise ValueError("invalid provider timeoutSeconds")
    include_usage = raw.get("includeUsage", DEFAULT_INCLUDE_USAGE)
    if type(include_usage) is not bool:
        raise ValueError("invalid provider includeUsage")
    retry_on_partial = raw.get(
        "retryOnPartialStream", DEFAULT_RETRY_ON_PARTIAL_STREAM)
    if type(retry_on_partial) is not bool:
        raise ValueError("invalid provider retryOnPartialStream")
    connect_timeout = raw.get(
        "connectTimeoutSeconds", DEFAULT_CONNECT_TIMEOUT_SECONDS)
    if (not _is_number(connect_timeout)
            or not 0.05 <= float(connect_timeout) <= 600):
        raise ValueError("invalid provider connectTimeoutSeconds")
    read_timeout = raw.get(
        "readTimeoutSeconds", DEFAULT_READ_TIMEOUT_SECONDS)
    if (not _is_number(read_timeout)
            or not 0.05 <= float(read_timeout) <= 600):
        raise ValueError("invalid provider readTimeoutSeconds")
    cooldown = raw.get("cooldownSeconds", DEFAULT_COOLDOWN_SECONDS)
    if not _is_number(cooldown) or not 0.05 <= float(cooldown) <= 3600:
        raise ValueError("invalid provider cooldownSeconds")
    return {
        "mode": mode,
        "stream": stream,
        "maxRetries": max_retries,
        "backoffSeconds": float(backoff),
        "maxBackoffSeconds": float(max_backoff),
        "timeoutSeconds": float(timeout),
        "cooldownSeconds": float(cooldown),
        "includeUsage": include_usage,
        "retryOnPartialStream": retry_on_partial,
        "connectTimeoutSeconds": float(connect_timeout),
        "readTimeoutSeconds": float(read_timeout),
    }


def provider_options_from_config145(config):
    """Return normalized provider options for any validated or legacy config."""
    if type(config) is not dict:
        raise ValueError("invalid config")
    models = config.get("models")
    has_models = type(models) is list and len(models) > 0
    security = config.get("security")
    allow_remote = False
    destinations = ()
    if type(security) is dict:
        allow_remote = security.get("allowRemote") is True
        raw_dest = security.get("allowedRemoteDestinations")
        if type(raw_dest) is list:
            destinations = tuple(raw_dest)
    return normalize_provider145(
        config.get("provider"), has_models=has_models,
        allow_remote=allow_remote, destinations=destinations)


def router_options_from_provider145(provider):
    """Map a normalized provider section to ProviderRouter145 keyword args."""
    if type(provider) is not dict:
        raise ValueError("provider options required")
    include_usage = provider.get("includeUsage", DEFAULT_INCLUDE_USAGE)
    if type(include_usage) is not bool:
        raise ValueError("invalid provider includeUsage")
    retry_on_partial = provider.get(
        "retryOnPartialStream", DEFAULT_RETRY_ON_PARTIAL_STREAM)
    if type(retry_on_partial) is not bool:
        raise ValueError("invalid provider retryOnPartialStream")
    connect_timeout = provider.get(
        "connectTimeoutSeconds", DEFAULT_CONNECT_TIMEOUT_SECONDS)
    if (not _is_number(connect_timeout)
            or not 0.05 <= float(connect_timeout) <= 600):
        raise ValueError("invalid provider connectTimeoutSeconds")
    read_timeout = provider.get(
        "readTimeoutSeconds", DEFAULT_READ_TIMEOUT_SECONDS)
    if (not _is_number(read_timeout)
            or not 0.05 <= float(read_timeout) <= 600):
        raise ValueError("invalid provider readTimeoutSeconds")
    return {
        "include_usage": include_usage,
        "retry_on_partial_stream": retry_on_partial,
        "connect_timeout": float(connect_timeout),
        "read_timeout": float(read_timeout),
    }


def redact_with_secrets145(text, secrets=()):
    """Redact literal resolved credentials plus the shared secret patterns."""
    out = str(text or "")
    clean_secrets = [s for s in (secrets or ()) if type(s) is str and s]
    for secret in clean_secrets:
        out = out.replace(secret, "[REDACTED]")
    out = redact_secrets(out)
    for secret in clean_secrets:
        out = out.replace(secret, "[REDACTED]")
    return out


_PARTIAL_DELTA_SECRET_RE = re.compile(
    r"(?:sk-|AIza|gh[pousr]_|xox[baprs]-|hf_|AKIA|gsk_|Bearer\s+"
    r"|(?:api[_-]?key|access[_-]?token|token|secret|password)"
    r"\s*[=:]\s*)[A-Za-z0-9._-]*$",
    re.IGNORECASE)


def _split_safe_delta145(buffer, secrets=(), *, final=False):
    """Split a stream delta into a redacted prefix and an unsafe tail.

    A suffix that is still a prefix of a known credential (or a possible
    secret token pattern) is held back until the next chunk or the final
    flush so a credential split across provider chunks is redacted as one
    secret, matching the redaction of the completed reply.
    """
    if final:
        return redact_with_secrets145(buffer, secrets), ""
    hold = 0
    text = str(buffer or "")
    for secret in secrets or ():
        if type(secret) is not str or not secret:
            continue
        for k in range(min(len(secret) - 1, len(text)), 0, -1):
            if text.endswith(secret[:k]):
                hold = max(hold, k)
                break
    match = _PARTIAL_DELTA_SECRET_RE.search(text)
    if match is not None:
        hold = max(hold, len(text) - match.start())
    if hold >= len(text):
        return "", text
    release = text[:len(text) - hold] if hold else text
    if not release:
        return "", text
    safe = redact_with_secrets145(release, secrets)
    return safe, (text[len(release):] if hold else "")


def _call_delta145(on_delta, piece):
    if on_delta is None or not piece:
        return
    try:
        on_delta(piece)
    except Exception:
        pass


def _sanitize_usage145(raw):
    if type(raw) is not dict:
        return {}
    counts = {}
    for key in USAGE_INT_KEYS:
        value = raw.get(key)
        if (type(value) is int and not isinstance(value, bool)
                and 0 <= value < 2 ** 63):
            counts[key] = value
    for key in USAGE_DETAIL_KEYS:
        details = raw.get(key)
        value = details.get("cached_tokens") if isinstance(details, dict) else None
        if (type(value) is int and not isinstance(value, bool)
                and 0 <= value < 2 ** 63):
            counts[key] = {"cached_tokens": value}
    return counts


class ProviderCallError145(Exception):
    """Fixed provider failure; code is safe to record after redaction."""

    def __init__(self, code, *, status=None, retry_after=None, retryable=False,
                 secrets=(), content_received=False):
        super().__init__(str(code))
        self.code = str(code)
        self.status = status
        self.retry_after = retry_after
        self.retryable = bool(retryable)
        self.secrets = list(secrets or ())
        self.content_received = bool(content_received)


def _resolve_key145(profile):
    ref = profile.get("key_ref") or ""
    if not ref:
        return None
    if type(ref) is not str or not ref.startswith("env:"):
        raise ProviderCallError145("INVALID_KEY_REFERENCE", retryable=False)
    env_name = ref.split(":", 1)[1]
    token = os.environ.get(env_name, "").strip()
    if not token:
        raise ProviderCallError145("MISSING_ENV_KEY", retryable=False)
    return token


def _retry_after_seconds145(raw, ts):
    if raw is None:
        return None
    value = str(raw).strip()
    if not value:
        return None
    try:
        seconds = float(value)
    except ValueError:
        try:
            dt = parsedate_to_datetime(value)
            seconds = dt.timestamp() - float(ts)
        except Exception:
            return None
    if not isfinite(seconds):
        return None
    return max(0.0, min(MAX_COOLDOWN_SECONDS, seconds))


def _read_chunk145(resp, size=4096):
    try:
        return resp.read1(size)
    except (TimeoutError, socket.timeout):
        raise ProviderCallError145("TIMEOUT", retryable=True) from None
    except (OSError, http.client.HTTPException):
        raise ProviderCallError145("STREAM_DISCONNECTED", retryable=True) from None


def _parse_json_response145(raw_bytes, secrets):
    try:
        data = json.loads(raw_bytes.decode("utf-8"))
    except Exception:
        raise ProviderCallError145(
            "INVALID_JSON_RESPONSE", status=200, retryable=True,
            secrets=secrets) from None
    if type(data) is not dict:
        raise ProviderCallError145(
            "INVALID_JSON_RESPONSE", status=200, retryable=True,
            secrets=secrets)
    error = data.get("error")
    if type(error) is dict:
        message = str(error.get("message") or "provider error")[:160]
        raise ProviderCallError145(
            "MODEL_ERROR: " + redact_with_secrets145(message, secrets),
            status=200, retryable=True, secrets=secrets)
    choices = data.get("choices")
    content = ""
    finish_reason = None
    if type(choices) is list and choices and type(choices[0]) is dict:
        first = choices[0]
        message = first.get("message")
        if type(message) is dict and type(message.get("content")) is str:
            content = message["content"]
        if type(first.get("finish_reason")) is str:
            finish_reason = first["finish_reason"]
    return {
        "reply": content,
        "usage": _sanitize_usage145(data.get("usage")),
        "reported_model": data.get("model"),
        "finish_reason": finish_reason,
        "streamed": False,
        "over_limit": False,
    }


def _read_json_response145(resp, first, secrets):
    parts = [first]
    total = len(first)
    while True:
        chunk = _read_chunk145(resp, 65536)
        if not chunk:
            break
        total += len(chunk)
        if total > MAX_RESPONSE_BYTES:
            raise ProviderCallError145(
                "RESPONSE_TOO_LARGE", status=200, retryable=False,
                secrets=secrets)
        parts.append(chunk)
    return _parse_json_response145(b"".join(parts), secrets)


def _read_sse145(resp, first, secrets, on_delta=None):
    decoder = codecs.getincrementaldecoder("utf-8")("strict")
    buffer = ""
    data_lines = []
    reply_parts = []
    reply_len = 0
    over_limit = False
    usage = {}
    reported_model = None
    finish_reason = None
    saw_done = False
    content_seen = False
    total_bytes = 0
    delta_buffer = ""

    def mark(exc):
        if content_seen:
            exc.content_received = True
        return exc

    def decode_piece(raw_bytes):
        try:
            return decoder.decode(raw_bytes, final=False)
        except UnicodeDecodeError:
            raise mark(ProviderCallError145(
                "INVALID_RESPONSE_ENCODING", status=200, retryable=False,
                secrets=secrets)) from None

    def process_event():
        nonlocal over_limit, usage, reported_model, finish_reason, saw_done
        nonlocal reply_len, content_seen, delta_buffer
        if not data_lines:
            return False
        payload = "\n".join(data_lines)
        data_lines.clear()
        if not payload.strip():
            return False
        if payload.strip() == "[DONE]":
            saw_done = True
            return True
        try:
            data = json.loads(payload)
        except ValueError:
            raise mark(ProviderCallError145(
                "INVALID_JSON_RESPONSE", status=200, retryable=True,
                secrets=secrets)) from None
        if type(data) is not dict:
            raise mark(ProviderCallError145(
                "INVALID_JSON_RESPONSE", status=200, retryable=True,
                secrets=secrets))
        error = data.get("error")
        if type(error) is dict:
            message = str(error.get("message") or "provider error")[:160]
            raise mark(ProviderCallError145(
                "MODEL_ERROR: " + redact_with_secrets145(message, secrets),
                status=200, retryable=True, secrets=secrets))
        if type(data.get("model")) is str:
            reported_model = data["model"]
        seen_usage = _sanitize_usage145(data.get("usage"))
        if seen_usage:
            usage.update(seen_usage)
        choices = data.get("choices")
        if type(choices) is list and choices:
            for choice in choices:
                if type(choice) is not dict:
                    continue
                if type(choice.get("finish_reason")) is str and choice["finish_reason"]:
                    finish_reason = choice["finish_reason"]
                piece = None
                delta = choice.get("delta")
                if type(delta) is dict and type(delta.get("content")) is str:
                    piece = delta["content"]
                if (type(delta) is dict
                        and type(delta.get("reasoning_content")) is str
                        and delta["reasoning_content"]):
                    content_seen = True
                message = choice.get("message")
                if (piece is None and type(message) is dict
                        and type(message.get("content")) is str):
                    piece = message["content"]
                if type(piece) is str and piece:
                    content_seen = True
                    take_piece = ""
                    if not over_limit:
                        remaining = STREAM_REPLY_BUFFER_CHARS - reply_len
                        if remaining > 0:
                            take_piece = piece if len(piece) <= remaining else piece[:remaining]
                            reply_parts.append(take_piece)
                            reply_len += len(take_piece)
                        if len(piece) > remaining or reply_len > MAX_REPLY_CHARS:
                            over_limit = True
                    if (on_delta is not None and take_piece and not over_limit):
                        delta_buffer += take_piece
                        safe, delta_buffer = _split_safe_delta145(
                            delta_buffer, secrets, final=False)
                        if safe:
                            _call_delta145(on_delta, safe)
        return False

    def feed_lines(text):
        nonlocal buffer
        buffer += text
        while "\n" in buffer:
            line, buffer = buffer.split("\n", 1)
            line = line.rstrip("\r")
            if line == "":
                try:
                    if process_event():
                        return True
                except ProviderCallError145 as exc:
                    raise mark(exc) from None
                continue
            if line.startswith(":"):
                continue
            if line.startswith("data:"):
                value = line[5:]
                if value.startswith(" "):
                    value = value[1:]
                data_lines.append(value)
        if len(buffer) > MAX_RESPONSE_BYTES:
            raise mark(ProviderCallError145(
                "RESPONSE_TOO_LARGE", status=200, retryable=False,
                secrets=secrets))
        return False

    pending = first
    while True:
        if pending:
            total_bytes += len(pending)
            if total_bytes > MAX_RESPONSE_BYTES:
                raise mark(ProviderCallError145(
                    "RESPONSE_TOO_LARGE", status=200, retryable=False,
                    secrets=secrets))
            stop = feed_lines(decode_piece(pending))
            pending = b""
            if stop or over_limit:
                break
        try:
            chunk = _read_chunk145(resp, 4096)
        except ProviderCallError145 as exc:
            raise mark(exc) from None
        if not chunk:
            break
        pending = chunk

    if not over_limit:
        try:
            tail = decoder.decode(b"", final=True)
        except UnicodeDecodeError:
            raise mark(ProviderCallError145(
                "INVALID_RESPONSE_ENCODING", status=200, retryable=False,
                secrets=secrets)) from None
        if tail:
            try:
                feed_lines(tail)
            except ProviderCallError145 as exc:
                raise mark(exc) from None
        if buffer.strip():
            line = buffer.strip().rstrip("\r")
            if line.startswith("data:"):
                value = line[5:]
                if value.startswith(" "):
                    value = value[1:]
                data_lines.append(value)
            try:
                process_event()
            except ProviderCallError145 as exc:
                raise mark(exc) from None

    if not over_limit and not (saw_done or finish_reason):
        raise ProviderCallError145(
            "STREAM_INCOMPLETE", status=200, retryable=True,
            content_received=content_seen,
            secrets=secrets)

    if on_delta is not None and delta_buffer and not over_limit:
        safe, delta_buffer = _split_safe_delta145(
            delta_buffer, secrets, final=True)
        _call_delta145(on_delta, safe)

    return {
        "reply": "".join(reply_parts),
        "usage": usage,
        "reported_model": reported_model,
        "finish_reason": finish_reason,
        "streamed": True,
        "over_limit": over_limit,
    }


def _read_response145(resp, secrets, on_delta=None):
    first = _read_chunk145(resp, 4096)
    if not first:
        raise ProviderCallError145(
            "INVALID_JSON_RESPONSE", status=200, retryable=True,
            secrets=secrets)
    stripped = first.lstrip(b"\xef\xbb\xbf \t\r\n")
    if (stripped.startswith(b"data:") or stripped.startswith(b"event:")
            or stripped.startswith(b":")):
        return _read_sse145(resp, first, secrets, on_delta=on_delta)
    return _read_json_response145(resp, first, secrets)


def _call_chat_stream145(profile, messages, *, timeout=None, policy=None,
                         stream=True, include_usage=DEFAULT_INCLUDE_USAGE,
                         connect_timeout=None, read_timeout=None,
                         on_delta=None):
    if connect_timeout is None:
        connect_timeout = (timeout if timeout is not None
                           else DEFAULT_CONNECT_TIMEOUT_SECONDS)
    if read_timeout is None:
        read_timeout = (timeout if timeout is not None
                        else DEFAULT_READ_TIMEOUT_SECONDS)
    if policy is None:
        policy = ModelConnectionPolicy136(allow_remote=False)
    endpoint = policy.authorize_profile(profile)
    token = _resolve_key145(profile)
    secrets = [token] if token else []
    path = ((endpoint.path.rstrip("/") + "/chat/completions")
            if endpoint.path else "/v1/chat/completions")
    headers = {
        "Content-Type": "application/json",
        "Accept": ("text/event-stream, application/json" if stream
                   else "application/json"),
    }
    if token:
        headers["Authorization"] = "Bearer " + token
    payload = {
        "model": profile["model"],
        "messages": messages,
        "stream": bool(stream),
    }
    if stream and include_usage:
        payload["stream_options"] = {"include_usage": True}
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    cls = (http.client.HTTPSConnection if endpoint.scheme == "https"
           else http.client.HTTPConnection)
    con = cls(endpoint.host, endpoint.port, timeout=float(connect_timeout))
    try:
        try:
            con.connect()
            if getattr(con, "sock", None) is not None:
                con.sock.settimeout(float(read_timeout))
            con.request("POST", path, body, headers)
            resp = con.getresponse()
        except (TimeoutError, socket.timeout):
            raise ProviderCallError145(
                "TIMEOUT", retryable=True, secrets=secrets) from None
        except (OSError, http.client.HTTPException):
            raise ProviderCallError145(
                "CONNECTION_ERROR", retryable=True, secrets=secrets) from None
        status = resp.status
        retry_after = resp.getheader("Retry-After")
        if 300 <= status < 400:
            raise ProviderCallError145(
                "REDIRECT_BLOCKED", status=status, retryable=False,
                secrets=secrets)
        if status != 200:
            try:
                raw = resp.read(MAX_ERROR_BODY_BYTES)
            except Exception:
                raw = b""
            text = raw.decode("utf-8", "replace")[:160]
            if text:
                text = redact_with_secrets145(text, secrets)
                code = "HTTP %d: %s" % (status, text)
            else:
                code = "HTTP %d" % status
            retryable = status in (408, 425, 429) or 500 <= status <= 599
            raise ProviderCallError145(
                code, status=status, retry_after=retry_after,
                retryable=retryable, secrets=secrets)
        try:
            result = _read_response145(resp, secrets, on_delta=on_delta)
        except ProviderCallError145 as exc:
            # Reading helpers raise without the resolved secret list; attach it.
            exc.secrets = list(dict.fromkeys(list(exc.secrets) + secrets))
            raise
        result["secrets"] = secrets
        return result
    finally:
        try:
            con.close()
        except Exception:
            pass


class ProviderRouter145:
    """Streaming, retrying failover router over a ProviderRegistry."""

    def __init__(self, registry, *, connection_policy=None, allow_remote=False,
                 allowed_remote_destinations=None, default_cooldown=30.0,
                 stream=True, max_retries=DEFAULT_MAX_RETRIES,
                 backoff_seconds=DEFAULT_BACKOFF_SECONDS,
                 max_backoff_seconds=DEFAULT_MAX_BACKOFF_SECONDS,
                 sleep=None, now_fn=None, max_history=200,
                 include_usage=DEFAULT_INCLUDE_USAGE,
                 retry_on_partial_stream=DEFAULT_RETRY_ON_PARTIAL_STREAM,
                 connect_timeout=None, read_timeout=None):
        if not isinstance(registry, ProviderRegistry):
            raise ValueError("registry must be a ProviderRegistry")
        if type(stream) is not bool:
            raise ValueError("invalid stream setting")
        if (type(max_retries) is not int or isinstance(max_retries, bool)
                or not 0 <= max_retries <= 8):
            raise ValueError("invalid maxRetries")
        if not _is_number(backoff_seconds) or not 0 <= float(backoff_seconds) <= 30:
            raise ValueError("invalid backoffSeconds")
        if (not _is_number(max_backoff_seconds)
                or not 0.01 <= float(max_backoff_seconds) <= 60
                or float(max_backoff_seconds) < float(backoff_seconds)):
            raise ValueError("invalid maxBackoffSeconds")
        if type(include_usage) is not bool:
            raise ValueError("invalid include_usage")
        if type(retry_on_partial_stream) is not bool:
            raise ValueError("invalid retry_on_partial_stream")
        if connect_timeout is not None and (
                not _is_number(connect_timeout)
                or not 0.05 <= float(connect_timeout) <= 600):
            raise ValueError("invalid connect_timeout")
        if read_timeout is not None and (
                not _is_number(read_timeout)
                or not 0.05 <= float(read_timeout) <= 600):
            raise ValueError("invalid read_timeout")
        if not _is_number(default_cooldown) or float(default_cooldown) <= 0:
            raise ValueError("invalid default_cooldown")
        if sleep is not None and not callable(sleep):
            raise ValueError("sleep must be callable")
        if now_fn is not None and not callable(now_fn):
            raise ValueError("now_fn must be callable")
        if connection_policy is None:
            connection_policy = ModelConnectionPolicy136(
                allow_remote=allow_remote,
                allowed_remote_destinations=allowed_remote_destinations)
        if not isinstance(connection_policy, ModelConnectionPolicy136):
            raise ValueError("invalid connection policy")
        connection_policy.validate_configuration()
        connection_policy.validate_registry(registry)
        self.registry = registry
        self.connection_policy = connection_policy
        self.allow_remote = connection_policy.allow_remote
        self.default_cooldown = float(default_cooldown)
        self.stream = stream
        self.max_retries = max_retries
        self.backoff_seconds = float(backoff_seconds)
        self.max_backoff_seconds = float(max_backoff_seconds)
        self.include_usage = include_usage
        self.retry_on_partial_stream = retry_on_partial_stream
        self._connect_timeout_explicit = connect_timeout is not None
        self._read_timeout_explicit = read_timeout is not None
        self.connect_timeout = (DEFAULT_CONNECT_TIMEOUT_SECONDS
                                if connect_timeout is None
                                else float(connect_timeout))
        self.read_timeout = (DEFAULT_READ_TIMEOUT_SECONDS
                             if read_timeout is None
                             else float(read_timeout))
        self._sleep = sleep if sleep is not None else time.sleep
        self._now = now_fn if now_fn is not None else time.time
        self._lock = threading.Lock()
        self.history = deque(maxlen=max_history)

    def _delay_for(self, attempt_no, retry_after, ts):
        hint = _retry_after_seconds145(retry_after, ts)
        if hint is not None:
            delay = hint
        else:
            delay = self.backoff_seconds * (2 ** (attempt_no - 1))
        return max(0.0, min(self.max_backoff_seconds, delay))

    def _cooldown_for(self, retry_after, ts):
        hint = _retry_after_seconds145(retry_after, ts)
        if hint is None:
            return min(MAX_COOLDOWN_SECONDS, max(0.05, self.default_cooldown))
        return min(MAX_COOLDOWN_SECONDS, max(0.05, hint))

    def _validate_messages(self, messages):
        if type(messages) is not list or not messages:
            raise ValueError("messages must be a non-empty list")
        clean = []
        for item in messages:
            if type(item) is not dict:
                raise ValueError("invalid message entry")
            role = item.get("role")
            content = item.get("content")
            if role not in ("system", "user", "assistant"):
                raise ValueError("invalid message role")
            if type(content) is not str or not content.strip() or "\x00" in content:
                raise ValueError("invalid message content")
            clean.append({"role": role, "content": content})
        return clean

    def complete_messages(self, messages, timeout=None, now=None, on_delta=None):
        if on_delta is not None and not callable(on_delta):
            raise ValueError("invalid on_delta")
        clean = self._validate_messages(messages)
        legacy_timeout = None
        if timeout is not None:
            if (type(timeout) not in (int, float) or isinstance(timeout, bool)
                    or not isfinite(timeout) or not 0.01 <= timeout <= 600):
                raise ValueError("invalid model timeout")
            # Old callers/configs pass the single timeout default (15s). Let
            # that legacy default use the new split defaults (connect 15s,
            # read 120s); explicit custom timeouts keep working as before.
            if float(timeout) != DEFAULT_TIMEOUT_SECONDS:
                legacy_timeout = float(timeout)
        if self._read_timeout_explicit or legacy_timeout is None:
            call_read_timeout = self.read_timeout
        else:
            call_read_timeout = legacy_timeout
        if self._connect_timeout_explicit or legacy_timeout is None:
            call_connect_timeout = self.connect_timeout
        else:
            call_connect_timeout = min(legacy_timeout, self.connect_timeout)
        ts = self._now() if now is None else float(now)
        candidates = self.registry.candidates(now=ts)
        if not candidates:
            raise RuntimeError("沒有可用的模型轉接器（可能皆已停用、鎖定或冷卻中）")
        attempts = []
        all_secrets = []
        total_tries = 0
        abort_candidates = False
        for idx, profile in enumerate(candidates):
            for attempt_no in range(1, self.max_retries + 2):
                total_tries += 1
                try:
                    result = _call_chat_stream145(
                        profile, clean,
                        connect_timeout=call_connect_timeout,
                        read_timeout=call_read_timeout,
                        include_usage=self.include_usage,
                        policy=self.connection_policy, stream=self.stream,
                        on_delta=on_delta)
                except ModelEndpointDenied136 as exc:
                    reason = exc.code
                    cooldown = min(
                        MAX_COOLDOWN_SECONDS,
                        max(0.05, self.default_cooldown))
                    self.registry.mark_cooldown(
                        profile["id"], cooldown, reason=reason, now=ts)
                    attempts.append({
                        "id": profile["id"], "ok": False,
                        "attempt": attempt_no, "retry": False,
                        "status": None, "reason": reason,
                        "cooldown": cooldown,
                    })
                    break
                except ProviderCallError145 as exc:
                    all_secrets.extend(exc.secrets)
                    reason = redact_with_secrets145(exc.code, all_secrets)
                    partial_blocked = (
                        exc.content_received
                        and not self.retry_on_partial_stream)
                    if (exc.retryable and not partial_blocked
                            and attempt_no <= self.max_retries):
                        attempts.append({
                            "id": profile["id"], "ok": False,
                            "attempt": attempt_no, "retry": True,
                            "status": exc.status, "reason": reason,
                        })
                        delay = self._delay_for(attempt_no, exc.retry_after, ts)
                        if delay > 0:
                            self._sleep(delay)
                        continue
                    cooldown = self._cooldown_for(exc.retry_after, ts)
                    self.registry.mark_cooldown(
                        profile["id"], cooldown, reason=reason, now=ts,
                        extra_secrets=tuple(all_secrets))
                    attempts.append({
                        "id": profile["id"], "ok": False,
                        "attempt": attempt_no, "retry": False,
                        "status": exc.status, "reason": reason,
                        "cooldown": cooldown,
                    })
                    if partial_blocked:
                        abort_candidates = True
                    break
                except Exception as exc:
                    reason = redact_with_secrets145(
                        type(exc).__name__, all_secrets)
                    cooldown = min(
                        MAX_COOLDOWN_SECONDS,
                        max(0.05, self.default_cooldown))
                    self.registry.mark_cooldown(
                        profile["id"], cooldown, reason=reason, now=ts,
                        extra_secrets=tuple(all_secrets))
                    attempts.append({
                        "id": profile["id"], "ok": False,
                        "attempt": attempt_no, "retry": False,
                        "status": None, "reason": reason,
                        "cooldown": cooldown,
                    })
                    break
                else:
                    secrets = result.pop("secrets", [])
                    all_secrets.extend(secrets)
                    raw_reply = result.get("reply")
                    if type(raw_reply) is not str:
                        raw_reply = ""
                    reply = redact_with_secrets145(raw_reply, all_secrets)
                    reported = result.get("reported_model")
                    if (not isinstance(reported, str)
                            or not 1 <= len(reported) <= 256
                            or not reported.isprintable()
                            or reported != reported.strip()
                            or redact_with_secrets145(
                                reported, all_secrets) != reported):
                        reported = None
                    rec = {
                        "ok": True,
                        "provider_id": profile["id"],
                        "configured_model": profile["model"],
                        "reported_model": reported,
                        "model": reported or profile["model"],
                        "reply": reply,
                        "failovers": len(attempts),
                        "retries": sum(
                            1 for item in attempts if item.get("retry")),
                        "attempts": [dict(item) for item in attempts],
                        "requestAttempts": total_tries,
                        "streamed": bool(result.get("streamed")),
                        "overLimit": bool(result.get("over_limit")),
                    }
                    usage = result.get("usage")
                    if isinstance(usage, dict) and usage:
                        rec["usage"] = dict(usage)
                    with self._lock:
                        self.history.append(rec)
                    return rec
            if abort_candidates:
                break

        raise RuntimeError(
            "所有候選模型皆失敗："
            + redact_with_secrets145(
                json.dumps(attempts, ensure_ascii=False), all_secrets))

    def complete(self, prompt, timeout=None, now=None):
        return self.complete_messages(
            [{"role": "user", "content": str(prompt)}],
            timeout=timeout, now=now)


class OfflineFakeModel145:
    """Deterministic in-process model used when no provider is configured.

    It performs no socket, HTTP or credential access. It reports no token
    usage (the ledger records an unreported call rather than a fake zero).
    """

    def __init__(self, *, on_call=None):
        if on_call is not None and not callable(on_call):
            raise ValueError("on_call must be callable")
        self._on_call = on_call
        self.observer_errors = []
        self.last_receipt = None

    def complete(self, messages, call_context=None):
        clean_model_messages(messages)
        started = time.monotonic()
        receipt = {
            "ok": True,
            "provider_id": OFFLINE_PROFILE_ID,
            "configured_model": OFFLINE_MODEL_NAME,
            "reported_model": OFFLINE_MODEL_NAME,
            "model": OFFLINE_MODEL_NAME,
            "reply": OFFLINE_REPLY,
            "failovers": 0,
            "retries": 0,
            "attempts": [],
            "requestAttempts": 0,
            "streamed": False,
            "offline": True,
        }
        duration_ms = max(0, int(round((time.monotonic() - started) * 1000)))
        self.last_receipt = receipt
        if self._on_call is not None:
            try:
                self._on_call(receipt, duration_ms, call_context)
            except Exception:
                if len(self.observer_errors) < 100:
                    self.observer_errors.append("usage_observer_failed")
        return receipt

    def __call__(self, messages, call_context=None):
        return self.complete(messages, call_context=call_context)["reply"]


def offline_bindings145(bot_ids):
    bindings = {}
    for bot_id in bot_ids:
        bindings[bot_id] = {
            "profileId": None,
            "model": OFFLINE_MODEL_NAME,
            "default": True,
            "candidateIds": [OFFLINE_PROFILE_ID],
        }
    return bindings


def build_offline_model145(bot_ids, *, on_call=None):
    from model_settings140 import PerBotModel140
    ids = list(bot_ids or [])
    if not ids:
        raise ValueError("offline model requires at least one bot id")
    models = {bot_id: OfflineFakeModel145(on_call=on_call) for bot_id in ids}
    return PerBotModel140(models)
