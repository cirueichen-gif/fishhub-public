"""Optional host binding. Use one persistent steps DB per workspace, stable job IDs
and a trusted resolver returning order, prompt, destination, member, thread.
Only confirmed deliveries are counted. No prices are inferred from token counts.
"""
import time
from attempt90 import attempt_key
from live_model74 import bind_live_model_worker, _extract_usage_counts, _to_utc_datetime
from collab68 import contains_secret
from steps51 import Uncertain


def _identity(value):
    if (type(value) is not str or not value.strip() or len(value) > 256
            or "\0" in value or contains_secret(value)):
        raise ValueError("invalid host identity")
    value.encode("utf-8")
    return value


def reported_usage_counts(receipt):
    """Return (reported, (input, output, cached_or_None)).

    Missing, malformed or impossible cached counts stay unknown (None) and
    never become known zero. Known input/output counts are preserved.
    """
    if type(receipt) is not dict or type(receipt.get("usage")) is not dict:
        return False, None
    usage = receipt["usage"]
    def _nonneg(value):
        return value if type(value) is int and not isinstance(value, bool) and value >= 0 else None
    def _first(keys):
        for key in keys:
            value = _nonneg(usage.get(key))
            if value is not None:
                return value
        return None
    tokens_in = _first(("input_tokens", "prompt_tokens"))
    tokens_out = _first(("output_tokens", "completion_tokens"))
    if tokens_in is None or tokens_out is None:
        return False, None
    cached = _first(("cache_read_input_tokens", "prompt_cache_hit_tokens"))
    if cached is None:
        for key in ("input_tokens_details", "prompt_tokens_details"):
            details = usage.get(key)
            if type(details) is dict:
                value = _nonneg(details.get("cached_tokens"))
                if value is not None:
                    cached = value
                    break
    if cached is not None and cached > tokens_in:
        cached = None
    return True, (tokens_in, tokens_out, cached)


def bind_metered_worker(registry, steps, quota, bindings, resolve, deliver, *,
                        workspace, ledger, clock=time.time, ttl=300, request_timeout=120.0):
    _identity(workspace)
    if not all(map(callable, (resolve, deliver, clock, getattr(ledger, "record", None)))):
        raise ValueError("invalid host callback")

    def execute(job, version):
        _identity(job)
        order, prompt, destination, member, thread = resolve(job)
        _identity(member)
        _identity(thread)
        inputs = ["metered82", workspace, member, thread, destination]

        def confirm(j, v, receipt):
            reported, counts = reported_usage_counts(receipt)
            provider_id = receipt.get("provider_id") if type(receipt) is dict else None
            model = receipt.get("model") if type(receipt) is dict else None
            when = _to_utc_datetime(clock(), field="clock")
            if deliver(j, v, receipt) is not True:
                return False
            try:
                if reported:
                    ledger.record(
                        workspace=workspace, member=member, thread=thread,
                        event_id="model82:" + attempt_key(j, v), occurred_at=when,
                        input_tokens=counts[0], output_tokens=counts[1],
                        cached_input=counts[2],
                        cache_reported=counts[2] is not None,
                        provider_id=provider_id, model=model)
                else:
                    ledger.record(
                        workspace=workspace, member=member, thread=thread,
                        event_id="model82:" + attempt_key(j, v), occurred_at=when,
                        input_tokens=None, output_tokens=None, cached_input=None,
                        usage_reported=False, cache_reported=False,
                        provider_id=provider_id, model=model)
            except Exception:
                # The delivery already happened. steps51 must block automatic replay.
                raise Uncertain("confirmed delivery needs usage reconciliation") from None
            return True

        worker = bind_live_model_worker(
            registry, steps, quota, bindings, lambda _: (order, prompt, inputs),
            confirm, clock=clock, ttl=ttl, request_timeout=request_timeout)
        return worker(job, version)

    return execute
