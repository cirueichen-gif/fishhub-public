#!/usr/bin/env python3
"""Fake MCP stdio server that spawns a child tree, for Step 156 reaper tests.

When FAKE_MCP_TREE156_PIDFILE is set, startup spawns a worker process which
spawns a second sleeping process (a grandchild of the FishHub client process)
and writes both PIDs to the file. On Windows this server is attached to the
client's Job Object; on POSIX it shares the client's process group.
"""
import argparse
import json
import os
import subprocess
import sys
import time

TOOLS = [
    {"name": "echo", "description": "Echo text.",
     "inputSchema": {"type": "object",
                     "properties": {"text": {"type": "string"}}}},
    {"name": "slow", "description": "Sleep longer than the client timeout.",
     "inputSchema": {"type": "object", "properties": {}}},
]

_TREE_CHILD_CODE = (
    "import os, subprocess, sys, time\n"
    "g = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
    "with open(sys.argv[1], 'w', encoding='utf-8') as fh:\n"
    "    fh.write(str(os.getpid()) + ' ' + str(g.pid))\n"
    "time.sleep(60)\n"
)


def _spawn_tree():
    pidfile = os.environ.get("FAKE_MCP_TREE156_PIDFILE")
    if not pidfile:
        return
    try:
        if os.path.exists(pidfile):
            os.remove(pidfile)
    except OSError:
        pass
    subprocess.Popen([sys.executable, "-B", "-c", _TREE_CHILD_CODE, pidfile])
    deadline = time.monotonic() + 8.0
    while time.monotonic() < deadline:
        try:
            with open(pidfile, "r", encoding="utf-8") as fh:
                if len(fh.read().split()) >= 2:
                    return
        except OSError:
            pass
        time.sleep(0.02)


def _send(message):
    sys.stdout.write(json.dumps(
        message, ensure_ascii=False, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def _result(req_id, payload):
    _send({"jsonrpc": "2.0", "id": req_id, "result": payload})


def _handle(msg):
    method = msg.get("method")
    req_id = msg.get("id")
    if method == "initialize":
        _result(req_id, {
            "protocolVersion": "2025-06-18",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "fake-mcp-tree-156", "version": "1.0"},
        })
        return True
    if method == "notifications/initialized":
        return True
    if method == "tools/list":
        _result(req_id, {"tools": TOOLS})
        return True
    if method == "tools/call":
        params = msg.get("params") or {}
        name = params.get("name")
        if name == "slow":
            time.sleep(30)
            _result(req_id, {"content": [
                {"type": "text", "text": "too late"}], "isError": False})
            return True
        text = (params.get("arguments") or {}).get("text", "")
        _result(req_id, {"content": [
            {"type": "text", "text": "echo:" + str(text)}], "isError": False})
        return True
    if req_id is not None:
        _send({"jsonrpc": "2.0", "id": req_id,
               "error": {"code": -32601, "message": "method not found"}})
    return True


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", default="normal")
    parser.parse_args(argv)
    _spawn_tree()
    for line in sys.stdin:
        if not line.strip():
            continue
        try:
            msg = json.loads(line)
        except Exception:
            return 2
        if not _handle(msg):
            return 7
    return 0


if __name__ == "__main__":
    sys.exit(main())
