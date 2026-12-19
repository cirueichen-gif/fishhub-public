"""Idle exponential backoff and cross-thread wake events (Step 156).

Pure standard library. Background loops use ``IdleBackoff156`` so an idle
service waits 0.05s -> 0.1s -> ... up to 1.0s instead of polling every 50ms.
Any write path calls ``notify_wake()`` so a waiting loop wakes immediately.
Each loop owns its own ``threading.Event`` from ``new_wake_event()`` and drops
it with ``drop_wake_event()`` when the loop exits.
"""
from __future__ import annotations

import math
import threading

DEFAULT_MAX_INTERVAL = 1.0

_lock = threading.RLock()
_events = set()


def new_wake_event():
    """Create and register a wake Event for one background loop."""
    event = threading.Event()
    with _lock:
        _events.add(event)
    return event


def drop_wake_event(event):
    """Unregister a loop's wake Event (call in the loop's finally block)."""
    if event is None:
        return
    with _lock:
        _events.discard(event)


def notify_wake(*_args, **_kwargs):
    """Wake every registered loop immediately after a write/event."""
    with _lock:
        events = tuple(_events)
    for event in events:
        event.set()


def registered_wake_events():
    """Diagnostic count of currently registered loop wake Events."""
    with _lock:
        return len(_events)


class IdleBackoff156:
    """Doubling delay that starts at the configured poll interval.

    ``next_delay(active=True)`` resets the delay to the base interval.
    ``next_delay(active=False)`` returns the current delay and doubles the
    stored delay up to the cap. Example with base 0.05, cap 1.0:
    0.05, 0.1, 0.2, 0.4, 0.8, 1.0, 1.0, ...
    """

    def __init__(self, base_interval, max_interval=None):
        if (type(base_interval) not in (int, float)
                or isinstance(base_interval, bool)
                or not math.isfinite(float(base_interval))
                or float(base_interval) <= 0.0):
            raise ValueError("invalid base interval")
        base = float(base_interval)
        if max_interval is None:
            maximum = max(DEFAULT_MAX_INTERVAL, base)
        else:
            if (type(max_interval) not in (int, float)
                    or isinstance(max_interval, bool)
                    or not math.isfinite(float(max_interval))
                    or float(max_interval) <= 0.0):
                raise ValueError("invalid max interval")
            maximum = max(float(max_interval), base)
        self._base = base
        self._maximum = maximum
        self._current = base
        self._lock = threading.Lock()

    @property
    def base_interval(self):
        return self._base

    @property
    def max_interval(self):
        return self._maximum

    @property
    def current_delay(self):
        with self._lock:
            return self._current

    def reset(self):
        with self._lock:
            self._current = self._base
        return self._base

    def next_delay(self, *, active=False):
        with self._lock:
            if active:
                self._current = self._base
                return self._base
            delay = self._current
            self._current = min(self._maximum, self._current * 2.0)
            return delay


__all__ = [
    "DEFAULT_MAX_INTERVAL",
    "IdleBackoff156",
    "drop_wake_event",
    "new_wake_event",
    "notify_wake",
    "registered_wake_events",
]
