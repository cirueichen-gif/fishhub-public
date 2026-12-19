"""Host model bridge (Step 134): providers29 router -> thread reply model_fn.

The trusted host builds a HostModel134 from the existing ProviderRegistry and
FailoverRouter/ModelSwitch, then injects it as ThreadReply133's model_fn.
Each call forwards the complete system/user/assistant conversation history to
the router's loopback-only chat-completions path and returns the redacted
reply text for the existing Step 77 parser (plain reply or JSON tool_call).
HTTP bodies never select a provider, model, tools or timeout.
"""
from math import isfinite
import inspect
import time

from model_switch import ModelSwitch
from providers29 import FailoverRouter

MAX_MODEL_MESSAGES = 1000
MAX_MODEL_MESSAGE_CHARS = 32000


def clean_model_messages(messages):
    """Validate and copy only role/content pairs for the chat endpoint."""
    if type(messages) is not list or not messages or len(messages) > MAX_MODEL_MESSAGES:
        raise ValueError("messages must be a non-empty bounded list")
    clean = []
    for item in messages:
        if type(item) is not dict:
            raise ValueError("invalid message entry")
        role = item.get("role")
        content = item.get("content")
        if role not in ("system", "user", "assistant"):
            raise ValueError("invalid message role")
        if (type(content) is not str or not content.strip()
                or "\x00" in content or len(content) > MAX_MODEL_MESSAGE_CHARS):
            raise ValueError("invalid message content")
        clean.append({"role": role, "content": content})
    if not any(item["role"] == "user" for item in clean):
        raise ValueError("messages must include a user turn")
    return clean


class HostModel134:
    """Callable model_fn over a providers29 router with full chat history."""

    def __init__(self, router, *, timeout=15.0, on_call=None):
        if (not callable(getattr(router, "complete_messages", None))
                and callable(getattr(router, "router", None))):
            router = router.router()
        if not callable(getattr(router, "complete_messages", None)):
            raise ValueError("router must provide complete_messages")
        if (type(timeout) not in (int, float) or isinstance(timeout, bool)
                or not isfinite(timeout) or not 0.01 <= timeout <= 600):
            raise ValueError("invalid model timeout")
        if on_call is not None and not callable(on_call):
            raise ValueError("on_call must be callable")
        self._router = router
        self._accepts_on_delta = False
        try:
            params = inspect.signature(router.complete_messages).parameters
            self._accepts_on_delta = (
                "on_delta" in params
                or any(p.kind == p.VAR_KEYWORD for p in params.values()))
        except (TypeError, ValueError):
            self._accepts_on_delta = False
        self.timeout = float(timeout)
        self._on_call = on_call
        self.last_receipt = None
        self.last_duration_ms = None
        self.observer_errors = []

    @classmethod
    def from_registry(cls, registry, *, order=None, quota=None, timeout=15.0,
                      allow_remote=False, default_cooldown=30.0,
                      allowed_remote_destinations=None, on_call=None):
        """Build from ProviderRegistry, optionally with a ModelSwitch order."""
        if order is None:
            router = FailoverRouter(
                registry, allow_remote=allow_remote,
                allowed_remote_destinations=allowed_remote_destinations,
                default_cooldown=default_cooldown)
        else:
            if quota is None:
                raise ValueError("quota is required with an explicit order")
            router = ModelSwitch(registry, order, quota).router(
                allow_remote=allow_remote, default_cooldown=default_cooldown,
                allowed_remote_destinations=allowed_remote_destinations)
        return cls(router, timeout=timeout, on_call=on_call)

    def complete(self, messages, call_context=None, on_delta=None):
        if on_delta is not None and not callable(on_delta):
            raise ValueError("on_delta must be callable")
        clean = clean_model_messages(messages)
        started = time.monotonic()
        kwargs = {}
        if on_delta is not None and self._accepts_on_delta:
            kwargs["on_delta"] = on_delta
        receipt = self._router.complete_messages(
            clean, timeout=self.timeout, **kwargs)
        duration_ms = max(0, int(round((time.monotonic() - started) * 1000)))
        if type(receipt) is not dict or type(receipt.get("reply")) is not str:
            raise ValueError("invalid model receipt")
        self.last_receipt = receipt
        self.last_duration_ms = duration_ms
        if self._on_call is not None:
            try:
                self._on_call(receipt, duration_ms, call_context)
            except Exception:
                if len(self.observer_errors) < 100:
                    self.observer_errors.append("usage_observer_failed")
        return receipt

    def __call__(self, messages, call_context=None, on_delta=None):
        return self.complete(
            messages, call_context=call_context, on_delta=on_delta)["reply"]
