"""Trusted, headless worker. Only an explicit True confirms completion."""
from admin52 import bind

def run_once(hub, worker, execute, *, stop=None, isolate=False):
    key = object()
    admin = bind(hub, key)
    for row in admin(key, "status"):
        if row["state"] != "ready" or row["waiting"]:
            continue
        job, version = row["id"], row["version"]
        if stop is not None and stop.is_set():
            return None
        if not admin(key, "claim", job=job, version=version, worker=worker):
            continue
        try:
            confirmed = execute(job, version + 1) is True
        except BaseException as exc:
            if not hub.step(job, worker, version + 1, "unknown", "execution error"):
                raise RuntimeError("lost claim") from exc
            if isolate is True and isinstance(exc, Exception):
                return job, "unknown"
            raise
        state = "done" if confirmed else "unknown"
        if not hub.step(job, worker, version + 1, state, "worker result"):
            raise RuntimeError("lost claim")
        return job, state
    return None
