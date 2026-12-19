"""serve + waits: poll due/satisfied waits every tick, then run one ready job.
Trusted local use. A condition that is not registered (e.g. after a restart) leaves its
wait pending and is logged once per run in audit; the loop keeps going."""
import time
from waits58 import Waits
from worker53 import run_once


def serve(hub, worker, execute, stop, waits, *, clock=time.time, interval=0.5, isolate=False, on_error=None):
    """Return (attempted_jobs, fired_waits). Poll errors in a tick never stop the loop
    unless a database error escapes poll and isolate is not True."""
    if type(interval) not in (int, float) or not 0 < interval <= 60:
        raise ValueError("invalid idle interval")
    if worker not in hub.adapters or not callable(execute) or not callable(clock):
        raise ValueError("invalid worker")
    if not isinstance(waits, Waits) or waits.hub is not hub:
        raise ValueError("waits must belong to this hub")
    attempted = fired_total = 0
    seen = set()
    while not stop.is_set():
        progressed = False
        try:
            fired = waits.poll(clock())
        except Exception:
            if isolate is not True:
                raise
            fired = []
        for wait_id, kind in waits.errors:
            if (wait_id, kind) not in seen:
                seen.add((wait_id, kind))
                hub.db.execute("INSERT INTO audit(job,actor,version,action) VALUES(?,?,0,?)",
                               (waits.gate_id(wait_id), "serve59", "poll-error:" + kind))
                if on_error is not None:
                    on_error(wait_id, kind)
        if fired:
            fired_total += len(fired)
            progressed = True
        result = run_once(hub, worker, execute, stop=stop, isolate=isolate)
        if result is not None:
            attempted += 1
            progressed = True
        if not progressed:
            stop.wait(interval)
    return attempted, fired_total
