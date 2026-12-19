"""Run on the thread owning the Hub. Stop drains the current claim."""
from worker53 import run_once


def serve(hub, worker, execute, stop, interval=0.5, *, isolate=False):
    """Count attempted jobs. With isolate=True continue after ordinary callback errors."""
    if type(interval) not in (int, float) or not 0 < interval <= 60:
        raise ValueError("invalid idle interval")
    if worker not in hub.adapters or not callable(execute):
        raise ValueError("invalid worker")
    count = 0
    while not stop.is_set():
        result = run_once(hub, worker, execute, stop=stop, isolate=isolate)
        if result is None:
            stop.wait(interval)
        else:
            count += 1
    return count
