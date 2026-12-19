#!/usr/bin/env python3
"""Measure FishHub 30s idle CPU, SQLite connects and Python file opens.

Standard library only. Runs an isolated throwaway data directory in-process,
patches sqlite3.connect / builtins.open counters only for the measurement
window, and stops the host cleanly. Never touches real data or network.
"""
import builtins
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
from collections import Counter

_HERE = Path(__file__).resolve().parent
ROOT = _HERE if (_HERE / "fishhub_standalone138.py").is_file() else _HERE / "fishhub"


def measure(seconds=30.0, out_path=None):
    sys.path.insert(0, str(ROOT))
    import fishhub_standalone138 as fs

    tmp = ROOT.parent / ("fishhub_idle156_" + os.urandom(8).hex())
    tmp.mkdir()
    data_dir = tmp / "data"
    stop_event = threading.Event()
    counters = {
        "sqlite_connect": Counter(),
        "open": Counter(),
        "cpu_start": None,
        "cpu_end": None,
        "t0": None,
        "threads": None,
        "started": threading.Event(),
        "measured": threading.Event(),
        "error": None,
    }
    real_connect = sqlite3.connect
    real_open = builtins.open
    counting = {"on": False}

    def counting_connect(database, *a, **kw):
        if counting["on"]:
            counters["sqlite_connect"][str(database)] += 1
        return real_connect(database, *a, **kw)

    def counting_open(file, *a, **kw):
        if counting["on"]:
            try:
                key = str(file)
            except Exception:
                key = "?"
            counters["open"][key] += 1
        return real_open(file, *a, **kw)

    sqlite3.connect = counting_connect
    builtins.open = counting_open
    try:
        fs.initialize_data_dir(
            data_dir=str(data_dir), workspace="home", owner_id="cmeow",
            owner_name="吸貓", bot_id="miki-local", bot_name="本地未晞",
            models_path=None, passphrase="idle-measure-passphrase-156",
            port=0)
    finally:
        sqlite3.connect = real_connect
        builtins.open = real_open

    def on_started(info):
        counters["info"] = info
        counters["started"].set()

    def runner():
        try:
            fs.serve_data_dir(str(data_dir), stop_event=stop_event,
                              on_started=on_started)
        except BaseException as exc:  # noqa: BLE001
            counters["error"] = repr(exc)
            counters["started"].set()

    th = threading.Thread(target=runner, name="idle-measure-host", daemon=True)
    th.start()
    if not counters["started"].wait(30.0):
        raise RuntimeError("host did not start")
    if counters["error"]:
        raise RuntimeError(counters["error"])
    # Let startup settle briefly, then count.
    time.sleep(0.5)
    sqlite3.connect = counting_connect
    builtins.open = counting_open
    counting["on"] = True
    counters["cpu_start"] = time.process_time()
    counters["t0"] = time.monotonic()
    counters["threads"] = threading.active_count()
    time.sleep(seconds)
    counters["cpu_end"] = time.process_time()
    elapsed = time.monotonic() - counters["t0"]
    counting["on"] = False
    sqlite3.connect = real_connect
    builtins.open = real_open
    stop_event.set()
    th.join(timeout=30.0)
    result = {
        "seconds": round(elapsed, 3),
        "cpu_seconds_process_time": round(
            counters["cpu_end"] - counters["cpu_start"], 4),
        "cpu_percent_of_one_core": round(
            100.0 * (counters["cpu_end"] - counters["cpu_start"]) / elapsed, 2),
        "sqlite_connect_total": sum(counters["sqlite_connect"].values()),
        "sqlite_connect_by_db": dict(counters["sqlite_connect"]),
        "python_open_total": sum(counters["open"].values()),
        "python_open_top": dict(counters["open"].most_common(15)),
        "threads": counters["threads"],
    }
    try:
        sqlite3.connect = real_connect
        builtins.open = real_open
        shutil.rmtree(tmp, ignore_errors=True)
    except Exception:
        pass
    text = json.dumps(result, ensure_ascii=False, indent=2)
    if out_path:
        Path(out_path).write_text(text + "\n", encoding="utf-8")
    return result


if __name__ == "__main__":
    secs = float(sys.argv[1]) if len(sys.argv) > 1 else 30.0
    out = sys.argv[2] if len(sys.argv) > 2 else None
    res = measure(secs, out)
    print(json.dumps(res, ensure_ascii=False, indent=2))
