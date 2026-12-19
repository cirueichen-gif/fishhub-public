"""Trusted host per-call usage recorder for thread model calls (Steps 135/135a).

Wires HostModel134's retained receipt into the existing usage modules:
- usage_host82 validates trusted identities and distinguishes reported usage
  from unreported usage (absence never becomes zero tokens); cache counts are
  independently known/unknown so missing cache is not stored as known zero;
- usage_receipt84.CallUsageJournal135 durably stages each call intent before
  writing the ledger, keeps write failures auditable and recovers them later
  without re-running the model;
- usage_ledger63.UsageLedger stores provider/model/duration/turn/call metadata
  and backs cumulative totals plus per-call reads;
- usage_context127 reads the latest thread context, returning unknown (None)
  fields for an unreported call instead of fake zeroes.

Only trusted host identifiers and receipt metadata are stored. Prompt/reply
content, request bodies and secrets are never copied into usage storage.
"""
from contextlib import closing

from usage_host82 import _identity, _to_utc_datetime, reported_usage_counts
from usage_ledger63 import _meta
from usage_receipt84 import CallUsageJournal135


class CallUsageRecorder135:
    """Callable observer for HostModel134 on_call(receipt, duration_ms, context)."""

    def __init__(self, *, workspace, ledger=None, journal=None, clock=None):
        self.workspace = _identity(workspace)
        self.ledger = ledger
        self.journal = None
        self._clock = clock
        self._stage_failures = []
        if ledger is None:
            return
        if not callable(getattr(ledger, "record", None)):
            raise ValueError("ledger must provide record")
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable")
        if journal is None:
            path = getattr(ledger, "_path", None)
            if path is None:
                raise ValueError("journal path required")
            journal = str(path) + ".calls135.sqlite"
        self.journal = CallUsageJournal135(journal, self.workspace, ledger)

    def _now(self):
        value = self._clock() if self._clock is not None else None
        if value is None:
            from datetime import datetime, timezone
            return datetime.now(timezone.utc)
        return _to_utc_datetime(value, field="clock")

    def _stage_failure(self, event_id, code, member=None, thread=None, turn=None,
                       call_index=None, provider_id=None, model=None,
                       usage_reported=False, room=None):
        if len(self._stage_failures) >= 100:
            return
        self._stage_failures.append({
            "eventId": event_id,
            "member": member,
            "thread": thread,
            "roomId": room,
            "turnId": turn,
            "callIndex": call_index,
            "providerId": provider_id,
            "model": model,
            "usageReported": bool(usage_reported),
            "state": "failed",
            "failure": code,
        })

    def record_call(self, receipt, duration_ms, call_context=None):
        if self.ledger is None:
            return {"recorded": False, "reason": "ledger_unmounted"}
        if type(call_context) is not dict:
            self._stage_failure(None, "missing_context")
            return {"recorded": False, "reason": "missing_context"}
        try:
            workspace = _identity(call_context.get("workspace"))
            if workspace != self.workspace:
                raise ValueError("workspace mismatch")
            member = _meta(call_context.get("botId"), "member", max_len=128)
            thread = _meta(call_context.get("threadId"), "thread", max_len=128)
            room_id = _meta(call_context.get("roomId"), "room", max_len=100)
            turn_id = _meta(call_context.get("turnId"), "turn_id", max_len=128)
            if room_id is not None and thread is not None:
                raise ValueError("ambiguous attribution")
            call_index = call_context.get("callIndex")
            if call_index is None:
                call_index = call_context.get("step")
            if (type(call_index) is not int or isinstance(call_index, bool)
                    or not 1 <= call_index <= 1_000_000):
                raise ValueError("invalid call index")
            if (member is None or turn_id is None
                    or (thread is None and room_id is None)):
                raise ValueError("missing identity")
            token = call_context.get("callToken")
            if (type(token) is not str or not token.strip() or len(token) > 64
                    or "\x00" in token or any(ord(ch) < 32 for ch in token)):
                token = "no-token"
            event_id = "model135:%s:%d:%s" % (turn_id, call_index, token)
            event_id = _meta(event_id, "event_id", max_len=256)
            if event_id is None:
                raise ValueError("missing event id")
        except ValueError:
            self._stage_failure(None, "invalid_context")
            return {"recorded": False, "reason": "invalid_context"}

        if type(receipt) is not dict:
            self._stage_failure(event_id, "invalid_receipt", member, thread,
                                turn_id, call_index)
            return {"recorded": False, "reason": "invalid_receipt"}
        provider_id = receipt.get("provider_id")
        model = receipt.get("model")
        if model is None:
            model = receipt.get("configured_model")
        try:
            provider_id = _meta(provider_id, "provider_id", max_len=128)
            model = _meta(model, "model", max_len=256)
            if provider_id is None or model is None:
                raise ValueError("missing provider metadata")
        except ValueError:
            self._stage_failure(event_id, "invalid_provider_metadata", member,
                                thread, turn_id, call_index)
            return {"recorded": False, "reason": "invalid_provider_metadata"}
        if (type(duration_ms) is not int or isinstance(duration_ms, bool)
                or not 0 <= duration_ms <= 10 ** 9):
            self._stage_failure(event_id, "invalid_duration", member, thread,
                                turn_id, call_index, provider_id, model)
            return {"recorded": False, "reason": "invalid_duration"}

        reported, counts = reported_usage_counts(receipt)
        if reported:
            tokens_in, tokens_out, cached = counts
            cache_reported = cached is not None
        else:
            tokens_in = tokens_out = cached = None
            cache_reported = False
        occurred = self._now()
        try:
            self.journal.stage(
                event_id=event_id, member=member, thread=thread, room=room_id,
                turn_id=turn_id,
                call_index=call_index, provider_id=provider_id, model=model,
                occurred_at=occurred, input_tokens=tokens_in,
                output_tokens=tokens_out, cached_input=cached,
                duration_ms=duration_ms, usage_reported=reported,
                cache_reported=cache_reported)
        except Exception:
            self._stage_failure(event_id, "journal_stage_failed", member, thread,
                                turn_id, call_index, provider_id, model, reported,
                                room=room_id)
            return {"recorded": False, "reason": "journal_stage_failed",
                    "eventId": event_id, "usageReported": reported,
                    "cacheReported": cache_reported}
        try:
            result = self.journal.reconcile(event_id)
        except Exception:
            return {"recorded": False, "reason": "ledger_write_failed",
                    "eventId": event_id, "usageReported": reported,
                    "cacheReported": cache_reported,
                    "providerId": provider_id, "model": model}
        return {
            "recorded": bool(result),
            "duplicate": not bool(result),
            "eventId": event_id,
            "usageReported": reported,
            "cacheReported": cache_reported,
            "providerId": provider_id,
            "model": model,
        }

    def __call__(self, receipt, duration_ms, call_context=None):
        return self.record_call(receipt, duration_ms, call_context)

    def recover(self):
        if self.ledger is None or self.journal is None:
            return {"recovered": 0, "failed": 0}
        return self.journal.recover()

    def list_failures(self):
        out = []
        if self.journal is not None:
            out.extend(self.journal.list_failures())
        out.extend(self._stage_failures)
        return out

    def list_events(self):
        if self.journal is None:
            return []
        return self.journal.list_events()

    def list_calls(self, *, member, thread=None, room=None, turn_id=None, limit=200):
        if self.ledger is None:
            return []
        return self.ledger.list_calls(
            workspace=self.workspace, member=member, thread=thread, room=room,
            turn_id=turn_id, limit=limit)
