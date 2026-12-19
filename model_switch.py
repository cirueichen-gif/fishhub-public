"""Optional task-local policy for providers29. Use trusted profile IDs, not display names."""
from providers29 import FailoverRouter


class ModelSwitch:
    """Pass to FailoverRouter as its registry. Quota returns True, False or None.
    Use a fresh snapshot per request. Keep registry and ledger local to the workspace.
    """
    def __init__(self, registry, order, quota):
        if (not isinstance(order, (list, tuple)) or not order
                or any(type(k) is not str or not k.strip() for k in order)
                or len(set(order)) != len(order) or not callable(quota)):
            raise ValueError("invalid model policy")
        self.registry = registry
        self.order = tuple(order)
        self.quota = quota

    def candidates(self, now=None):
        eligible = {p["id"]: p for p in self.registry.candidates(now=now)}
        ready, unknown = [], []
        for key in self.order:
            if key not in eligible:
                continue
            try:
                state = self.quota(key)
            except (TimeoutError, ConnectionError):
                state = None
            if state is True:
                ready.append(eligible[key])
            elif state is None:
                unknown.append(eligible[key])
            elif state is not False:
                raise ValueError("invalid quota state")
        return ready + unknown

    def mark_cooldown(self, *args, **kwargs):
        return self.registry.mark_cooldown(*args, **kwargs)

    def router(self, **kwargs):
        return FailoverRouter(self, **kwargs)
