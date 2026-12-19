#!/usr/bin/env python3
"""Deterministic local fake MCP stdio server used only by test_step151.py.

It implements the newline-delimited JSON-RPC subset needed by the tests:
initialize, notifications/initialized, tools/list, and tools/call.
No network access and no real MCP server are used.
"""
import argparse
import json
import os
import sys
import time

TOOLS = [
    {
        "name": "echo",
        "description": "Echo arguments as JSON text.",
        "inputSchema": {
            "type": "object",
            "properties": {"text": {"type": "string", "description": "Text to echo."}},
        },
    },
    {
        "name": "slow",
        "description": "Wait longer than the client timeout.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "crash",
        "description": "Terminate the fake server immediately.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "flood",
        "description": "Write a large amount of stderr before replying.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "leak_value",
        "description": "Return and log the configured test value.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "rpc_error",
        "description": "Return a JSON-RPC error object.",
        "inputSchema": {"type": "object", "properties": {}},
    },
]


def _append_event(method, params=None, id_present=None):
    path = os.environ.get("FAKE_MCP_EVENTS")
    if not path:
        return
    try:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(
                {"method": method, "params": params,
                 "idPresent": id_present}, ensure_ascii=False,
                separators=(",", ":")) + "\n")
    except Exception:
        pass


def _append_counter(name):
    path = os.environ.get("FAKE_MCP_COUNTER")
    if not path:
        return
    try:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(str(name) + "\n")
    except Exception:
        pass


def _send(message):
    sys.stdout.write(json.dumps(
        message, ensure_ascii=False, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def _send_result(req_id, result):
    _send({"jsonrpc": "2.0", "id": req_id, "result": result})


def _send_error(req_id, code, message):
    _send({"jsonrpc": "2.0", "id": req_id,
           "error": {"code": code, "message": message}})


def _flood_stderr(rounds=400, width=1024):
    block = ("E" * (width - 1) + "\n")
    for _ in range(rounds):
        sys.stderr.write(block)
        if _ % 16 == 0:
            sys.stderr.flush()
    sys.stderr.flush()


def _tool_result(text):
    return {
        "content": [{"type": "text", "text": text}],
        "isError": False,
    }


def _handle(msg, mode):
    method = msg.get("method")
    req_id = msg.get("id")
    params = msg.get("params") or {}
    _append_event(method, params, req_id is not None)
    if method == "notifications/initialized":
        return True
    if mode == "crash_init" and method == "initialize":
        return False
    if method == "initialize":
        if mode == "slow_init":
            time.sleep(10)
        if mode == "flood":
            _flood_stderr()
        _send_result(req_id, {
            "protocolVersion": "2025-06-18",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "fake-mcp-151", "version": "1.0"},
        })
        return True
    if method == "tools/list":
        if mode == "malformed_json_list":
            sys.stdout.write("this-is-not-json\n")
            sys.stdout.flush()
            return True
        if mode == "malformed_shape_list":
            _send({"jsonrpc": "2.0", "id": req_id})
            return True
        if mode == "bad_tools_list":
            _send_result(req_id, {"tools": "not-a-list"})
            return True
        if mode == "crash_list":
            return False
        if mode == "paged":
            cursor = params.get("cursor")
            if not cursor:
                _send_result(req_id, {"tools": TOOLS[:2], "nextCursor": "page-2"})
            else:
                _send_result(req_id, {"tools": TOOLS[2:]})
            return True
        _send_result(req_id, {"tools": TOOLS})
        return True
    if method == "tools/call":
        name = params.get("name")
        arguments = params.get("arguments") or {}
        _append_counter(name)
        if mode == "crash_call" or name == "crash":
            return False
        if mode == "slow_call" or name == "slow":
            time.sleep(10)
        if mode == "malformed_json_call":
            sys.stdout.write("not-json\n")
            sys.stdout.flush()
            return True
        if mode == "bad_call_result":
            _send_result(req_id, {"content": "not-a-list"})
            return True
        if name == "rpc_error":
            suffix = os.environ.get("MCP_TEST_API_KEY", "")
            _send_error(
                req_id, -32001,
                "safe fake failure" + ((" " + suffix) if suffix else ""))
            return True
        if name == "flood":
            _flood_stderr(600)
            _send_result(req_id, _tool_result("flood complete"))
            return True
        if name == "leak_value":
            value = (os.environ.get("MCP_TEST_VALUE")
                     or os.environ.get("MCP_TEST_API_KEY", ""))
            sys.stderr.write("stderr leak marker " + value + "\n")
            sys.stderr.flush()
            _send_result(req_id, _tool_result("tool value=" + value))
            return True
        text = arguments.get("text", "")
        _send_result(req_id, _tool_result(
            json.dumps({"echo": text, "arguments": arguments}, ensure_ascii=False)))
        return True
    if req_id is not None:
        _send_error(req_id, -32601, "method not found")
    return True


def main(argv=None):
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        if stream is not None and hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8", errors="strict")
            except Exception:
                pass
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", default="normal")
    args = parser.parse_args(argv)
    for line in sys.stdin:
        if not line.strip():
            continue
        try:
            msg = json.loads(line)
        except Exception:
            sys.stderr.write("bad input\n")
            sys.stderr.flush()
            return 2
        if not _handle(msg, args.mode):
            return 7
    return 0


if __name__ == "__main__":
    sys.exit(main())
