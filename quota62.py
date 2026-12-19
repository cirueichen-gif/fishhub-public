"""Read-only subscription quota adapter. Trusted host supplies read(scope='subscription').
Bind profile IDs to exact (engine, account) tuples, never to model display names.
Unknown is an eligible last resort under ModelSwitch, never a permission grant.
"""
from datetime import datetime

import time


def _stamp(value):
    if type(value) is not str:
        return None
    try:
        dt = datetime.fromisoformat(value)
        return dt.timestamp() if dt.tzinfo is not None else None
    except (ValueError, OverflowError, OSError):
        return None


def _state(row, now, ttl):
    if row.get("status") != "ok":
        return None
    checked = _stamp(row.get("checkedAt"))
    windows = row.get("windows")
    if checked is None or not 0 <= now - checked <= ttl or type(windows) is not list or not windows:
        return None
    valid = True
    for window in windows:
        if type(window) is not dict:
            valid = False
            continue
        used = window.get("usedPercent")
        reset = _stamp(window.get("resetsAt"))
        if type(used) not in (float, int) or not 0 <= used <= 100 or reset is None or reset <= now:
            valid = False
        elif used == 100:
            return False
    return True if valid else None


def subscription_executor(registry, ledger, read, bindings, resolve, deliver, *, clock=time.time, ttl=300):
    from model_worker61 import executor
    if (not callable(read) or not callable(clock) or type(ttl) not in (int, float)
            or not 0 < ttl <= 86400 or type(bindings) is not dict):
        raise ValueError("invalid quota configuration")
    mapping = bindings.copy()
    for key, pair in mapping.items():
        if (type(key) is not str or not key.strip() or type(pair) is not tuple or len(pair) != 2
                or not all(type(s) is str and s.strip() for s in pair)):
            raise ValueError("invalid quota binding")

    def execute(job, version):
        snapshot = None

        def quota(profile):
            nonlocal snapshot
            if snapshot is None:
                snapshot = {}
                try:
                    data = read(scope="subscription")
                except OSError:
                    return None
                now = clock()
                if type(now) not in (int, float) or not -1e12 < now < 1e12:
                    return None
                rows = data.get("accounts") if type(data) is dict else None
                if type(rows) is not list:
                    return None
                for pair in set(mapping.values()):
                    matches = [r for r in rows if type(r) is dict and
                               (r.get("engine"), r.get("account")) == pair]
                    if len(matches) == 1:
                        snapshot[pair] = _state(matches[0], now, ttl)
            return snapshot.get(mapping.get(profile))

        return executor(registry, ledger, quota, resolve, deliver)(job, version)
    return execute
