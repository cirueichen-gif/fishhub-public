"""Trusted per-bot model bindings for the standalone FishHub host (Step 140).

Model choice comes only from trusted host configuration (``config.json`` /
init / set-bot-model CLI). HTTP callers cannot pick a model or profile.
Every bot uses the same connection policy: remote endpoints still require an
explicit allow-remote + exact HTTPS destination allowlist.
"""
import inspect

from providers29 import ProviderRegistry
from model_security136 import ModelConnectionPolicy136
from host_model134 import HostModel134
from identity125 import sender_id
from provider_host145 import (
    DEFAULT_BACKOFF_SECONDS,
    DEFAULT_MAX_BACKOFF_SECONDS,
    DEFAULT_MAX_RETRIES,
    ProviderRouter145,
)


class PerBotModel140:
    """Dispatch model calls by the host-supplied call_context botId."""

    def __init__(self, models):
        if type(models) is not dict or not models:
            raise ValueError("per-bot models required")
        clean = {}
        self._accepts_delta = set()
        for bot_id, model in models.items():
            try:
                bid = sender_id(bot_id)
            except Exception:
                raise ValueError("invalid bot model binding") from None
            if not callable(getattr(model, "__call__", None)):
                raise ValueError("invalid bot model")
            clean[bid] = model
            for attr_name in ("complete", "__call__"):
                attr = getattr(model, attr_name, None)
                if not callable(attr):
                    continue
                try:
                    params = inspect.signature(attr).parameters
                    if ("on_delta" in params or any(
                            p.kind == p.VAR_KEYWORD for p in params.values())):
                        self._accepts_delta.add(bid)
                        break
                except (TypeError, ValueError):
                    continue
        self._models = clean

    def selected_bot_ids(self):
        return sorted(self._models)

    def complete(self, messages, call_context=None, on_delta=None):
        if type(call_context) is not dict:
            raise ValueError("model call_context required")
        try:
            bot_id = sender_id(call_context.get("botId"))
        except Exception:
            raise ValueError("model botId required") from None
        model = self._models.get(bot_id)
        if model is None:
            raise PermissionError("model not configured for bot")
        kwargs = {"call_context": call_context}
        if on_delta is not None and bot_id in self._accepts_delta:
            kwargs["on_delta"] = on_delta
        return model.complete(messages, **kwargs)

    def __call__(self, messages, call_context=None, on_delta=None):
        if type(call_context) is not dict:
            raise ValueError("model call_context required")
        try:
            bot_id = sender_id(call_context.get("botId"))
        except Exception:
            raise ValueError("model botId required") from None
        model = self._models.get(bot_id)
        if model is None:
            raise PermissionError("model not configured for bot")
        kwargs = {"call_context": call_context}
        if on_delta is not None and bot_id in self._accepts_delta:
            kwargs["on_delta"] = on_delta
        return model(messages, **kwargs)


def build_bot_registries140(config):
    """Build one isolated ProviderRegistry per configured bot.

    Bots with ``modelProfile`` get only that profile. Bots without it keep
    the Step-139 compatible default (all configured profiles, normal failover).
    Returns (bot_registries, policy, bindings).
    """
    if type(config) is not dict:
        raise ValueError("invalid config")
    profiles = config.get("models")
    bots = config.get("bots")
    if type(profiles) is not list or not profiles:
        raise ValueError("at least one model profile is required")
    if type(bots) is not list or not bots:
        raise ValueError("configured bots required")
    security = config.get("security")
    if type(security) is not dict:
        raise ValueError("invalid security config")
    policy = ModelConnectionPolicy136(
        allow_remote=security.get("allowRemote"),
        allowed_remote_destinations=security.get("allowedRemoteDestinations"))
    policy.validate_configuration()
    profile_map = {}
    for profile in profiles:
        if type(profile) is not dict or type(profile.get("id")) is not str:
            raise ValueError("invalid model profile")
        profile_map[profile["id"]] = profile
    bindings = {}
    bot_registries = {}
    for bot in bots:
        if type(bot) is not dict or type(bot.get("id")) is not str:
            raise ValueError("invalid bot config")
        bid = sender_id(bot["id"])
        selected = bot.get("modelProfile")
        reg = ProviderRegistry()
        if selected is not None:
            if type(selected) is not str or selected not in profile_map:
                raise ValueError("unknown model profile for bot")
            p = profile_map[selected]
            try:
                reg.add(p["id"], base_url=p.get("baseUrl"),
                        model=p.get("model"), tier=p.get("tier", "standard"),
                        key_ref=p.get("keyRef", ""), priority=p.get("priority", 10))
            except Exception:
                raise ValueError("invalid model profile for bot") from None
            policy.validate_registry(reg)
            bindings[bid] = {
                "profileId": selected,
                "model": p.get("model"),
                "default": False,
                "candidateIds": [selected],
            }
        else:
            for p in profiles:
                try:
                    reg.add(p["id"], base_url=p.get("baseUrl"),
                            model=p.get("model"),
                            tier=p.get("tier", "standard"),
                            key_ref=p.get("keyRef", ""),
                            priority=p.get("priority", 10))
                except Exception:
                    raise ValueError("invalid model profile") from None
            policy.validate_registry(reg)
            bindings[bid] = {
                "profileId": None,
                "model": None,
                "default": True,
                "candidateIds": [p["id"] for p in sorted(
                    profiles, key=lambda item: (item.get("priority", 10),
                                                item.get("id", "")))],
            }
        bot_registries[bid] = reg
    return bot_registries, policy, bindings


def build_per_bot_model140(bot_registries, *, allow_remote=False,
                           allowed_remote_destinations=None,
                           timeout=15.0, default_cooldown=30.0, on_call=None,
                           policy=None, stream=True,
                           max_retries=DEFAULT_MAX_RETRIES,
                           backoff_seconds=DEFAULT_BACKOFF_SECONDS,
                           max_backoff_seconds=DEFAULT_MAX_BACKOFF_SECONDS,
                           sleep=None, now_fn=None):
    if type(bot_registries) is not dict or not bot_registries:
        raise ValueError("per-bot registries required")
    connection_policy = policy or ModelConnectionPolicy136(
        allow_remote=allow_remote,
        allowed_remote_destinations=allowed_remote_destinations)
    connection_policy.validate_configuration()
    allow_remote = connection_policy.allow_remote
    models = {}
    for bot_id, registry in bot_registries.items():
        if not isinstance(registry, ProviderRegistry):
            raise ValueError("per-bot ProviderRegistry required")
        connection_policy.validate_registry(registry)
        router = ProviderRouter145(
            registry, connection_policy=connection_policy,
            default_cooldown=default_cooldown, stream=stream,
            max_retries=max_retries, backoff_seconds=backoff_seconds,
            max_backoff_seconds=max_backoff_seconds, sleep=sleep,
            now_fn=now_fn)
        models[bot_id] = HostModel134(router, timeout=timeout, on_call=on_call)
    return PerBotModel140(models)
