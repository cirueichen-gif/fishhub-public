"""Read-only structured operational state for #41 Home (Step 94).

Aggregates jobs/dependencies, durable waits (wait58 + wait60), pending approval
cards and member profiles from their existing SQLite stores without writing or
creating anything. All returned strings are redacted; optional stores report
available=false instead of failing the whole snapshot.
"""
from contextlib import closing
from math import isfinite
import json
import sqlite3
import time

from identity125 import message_columns, sender_fields
from live_model74 import _safe_redact, _to_utc_datetime
from messagewrite102 import _message_text
from usage_host82 import _identity
from usage_ledger63 import _db_path, _timestamp

MAX_ITEMS = 500


def _store_path(value):
    return _db_path(getattr(value, "_path", value))


def _read_only(path):
    return sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)


def _tables(db):
    return {row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}


def _text(value, limit=200):
    if type(value) is not str:
        return ""
    text = _safe_redact(value)
    if any(ord(ch) < 32 for ch in text):
        text = "".join(ch if ord(ch) >= 32 else " " for ch in text)
    return text[:limit]


def _sanitize(value, depth=0):
    if depth > 4:
        return "[TRUNCATED]"
    if value is None or type(value) in (bool, int):
        return value
    if type(value) is float:
        return value if isfinite(value) else None
    if type(value) is str:
        return _text(value, 500)
    if type(value) is list:
        return [_sanitize(item, depth + 1) for item in value[:50]]
    if type(value) is dict:
        out = {}
        for key, item in list(value.items())[:50]:
            if type(key) is str:
                out[_text(key, 80)] = _sanitize(item, depth + 1)
        return out
    return "[UNSUPPORTED]"


def _number(value):
    if type(value) in (int, float) and isfinite(value):
        return value
    return None


def _hub_state(hub_path, ws):
    path = _db_path(hub_path)
    if not path.is_file():
        raise ValueError("hub store missing")
    try:
        with closing(_read_only(path)) as db:
            tables = _tables(db)
            if not {"jobs", "audit"}.issubset(tables):
                raise ValueError("hub schema incomplete")
            if "workflow71_workspace" in tables:
                marker = db.execute(
                    "SELECT name FROM workflow71_workspace WHERE id=1").fetchone()
                if marker != (ws,):
                    raise ValueError("wrong workspace")
            select = ["j.id", "j.owner", "j.state", "j.progress", "j.version"]
            if "labels" in tables:
                select.append("l.title")
            else:
                select.append("NULL")
            if "needs" in tables:
                select.append("""(SELECT group_concat(n.parent, ',') FROM needs n
                    JOIN jobs p ON p.id=n.parent WHERE n.job=j.id
                    AND p.state!='done')""")
            else:
                select.append("NULL")
            sql = ("SELECT " + ",".join(select) + " FROM jobs j")
            if "labels" in tables:
                sql += " LEFT JOIN labels l ON l.job=j.id"
            sql += " ORDER BY j.rowid"
            rows = db.execute(sql).fetchall()
            waits = _waits_from_db(db, tables)
    except sqlite3.Error:
        raise ValueError("hub store unreadable") from None
    counts = {}
    jobs = []
    for index, row in enumerate(rows):
        state = _text(row[2], 32)
        counts[state] = counts.get(state, 0) + 1
        if index >= MAX_ITEMS:
            continue
        jobs.append({
            "id": _text(row[0], 80),
            "owner": _text(row[1], 80),
            "state": state,
            "progress": _text(row[3], 200),
            "version": row[4] if type(row[4]) is int else None,
            "title": _text(row[5], 120),
            "waiting": _text(row[6], 200) or None,
        })
    return {
        "total": len(rows),
        "truncated": len(rows) > MAX_ITEMS,
        "counts": counts,
        "items": jobs,
    }, waits


def _waits_from_db(db, tables):
    out = {"available": False, "items58": [], "items60": [],
           "pending58Count": 0, "pending60Count": 0}
    if "waits58" in tables:
        out["available"] = True
        out["pending58Count"] = db.execute(
            "SELECT COUNT(*) FROM waits58 WHERE state='pending'").fetchone()[0]
        rows = db.execute("""SELECT id,due,cond,note,state FROM waits58
            WHERE state='pending' ORDER BY id LIMIT ?""", (MAX_ITEMS,)).fetchall()
        out["items58"] = [{
            "id": _text(row[0], 80),
            "due": _number(row[1]),
            "condition": _text(row[2], 80) or None,
            "note": _text(row[3], 200),
            "state": _text(row[4], 32),
        } for row in rows]
    if "wait60" in tables:
        out["available"] = True
        out["pending60Count"] = db.execute(
            "SELECT COUNT(*) FROM wait60 WHERE ended IS NULL").fetchone()[0]
        rows = db.execute("""SELECT id,owner,conv,type,label,note,cond_if,
            follow_up,created,expires,notified FROM wait60 WHERE ended IS NULL
            ORDER BY created,id LIMIT ?""", (MAX_ITEMS,)).fetchall()
        out["items60"] = [{
            "id": _text(row[0], 80),
            "owner": _text(row[1], 100),
            "conversation": _text(row[2], 100),
            "type": _text(row[3], 40),
            "label": _text(row[4], 200),
            "note": _text(row[5], 200) or None,
            "condition": _text(row[6], 200) or None,
            "followUp": _text(row[7], 500) or None,
            "created": _number(row[8]),
            "expires": _number(row[9]),
            "notified": bool(row[10]) if row[10] in (0, 1) else None,
        } for row in rows]
    if not out["available"]:
        out["error"] = "tables absent"
    return out


def _approvals_state(path_value, ws):
    if path_value is None:
        return {"available": False, "error": "not configured", "pending": []}
    try:
        path = _store_path(path_value)
    except ValueError:
        return {"available": False, "error": "invalid path", "pending": []}
    if not path.is_file():
        return {"available": False, "error": "missing", "pending": []}
    try:
        with closing(_read_only(path)) as db:
            if "fish_approvals77" not in _tables(db):
                return {"available": False, "error": "schema incomplete", "pending": []}
            total = db.execute("""SELECT COUNT(*) FROM fish_approvals77
                WHERE workspace=? AND status='pending'""", (ws,)).fetchone()[0]
            rows = db.execute("""SELECT id,turn_id,bot_id,kind,tool_name,title,
                detail,options_json,status,created_at FROM fish_approvals77
                WHERE workspace=? AND status='pending'
                ORDER BY created_at,id LIMIT ?""", (ws, MAX_ITEMS)).fetchall()
    except sqlite3.Error:
        return {"available": False, "error": "unreadable", "pending": []}
    items = []
    for row in rows:
        try:
            options = json.loads(row[7] or "[]")
        except ValueError:
            options = []
        if type(options) is not list:
            options = []
        items.append({
            "id": _text(row[0], 80),
            "turnId": _text(row[1], 80),
            "botId": _text(row[2], 100),
            "kind": _text(row[3], 40),
            "tool": _text(row[4], 80) or None,
            "title": _text(row[5], 200),
            "detail": _text(row[6], 1000),
            "options": _sanitize(options),
            "status": _text(row[8], 32),
            "createdAt": _text(row[9], 64),
        })
    return {"available": True, "pendingCount": total,
            "truncated": total > MAX_ITEMS, "pending": items}


def _members_state(path_value):
    if path_value is None:
        return {"available": False, "error": "not configured", "items": []}
    try:
        path = _store_path(path_value)
    except ValueError:
        return {"available": False, "error": "invalid path", "items": []}
    if not path.is_file():
        return {"available": False, "error": "missing", "items": []}
    try:
        with closing(_read_only(path)) as db:
            if "member09" not in _tables(db):
                return {"available": False, "error": "schema incomplete", "items": []}
            total = db.execute("SELECT COUNT(*) FROM member09").fetchone()[0]
            rows = db.execute("""SELECT id,name,role,model,enabled,rev
                FROM member09 ORDER BY rowid LIMIT ?""", (MAX_ITEMS,)).fetchall()
    except sqlite3.Error:
        return {"available": False, "error": "unreadable", "items": []}
    items = [{
        "id": _text(row[0], 80),
        "name": _text(row[1], 100),
        "role": _text(row[2], 300),
        "model": _text(row[3], 120),
        "enabled": bool(row[4]) if row[4] in (0, 1) else None,
        "revision": row[5] if type(row[5]) is int else None,
    } for row in rows]
    return {"available": True, "total": total,
            "truncated": total > MAX_ITEMS, "items": items}


def _rooms_state(path_value, ws):
    if path_value is None:
        return {"available": False, "error": "not configured", "items": []}
    try:
        path = _store_path(path_value)
    except ValueError:
        return {"available": False, "error": "invalid path", "items": []}
    if not path.is_file():
        return {"available": False, "error": "missing", "items": []}
    try:
        with closing(_read_only(path)) as db:
            tables = _tables(db)
            needed = {"fish_rooms65", "fish_room_members65", "fish_room_messages65"}
            if not needed.issubset(tables):
                return {"available": False, "error": "schema incomplete", "items": []}
            names = {}
            if "fish_members65" in tables:
                for bot_id, name in db.execute(
                        "SELECT bot_id,name FROM fish_members65 WHERE workspace=?",
                        (ws,)).fetchall():
                    names[bot_id] = _text(name, 120)
            total = db.execute(
                "SELECT COUNT(*) FROM fish_rooms65 WHERE workspace=?",
                (ws,)).fetchone()[0]
            room_rows = db.execute("""SELECT room_id,name,bulletin,current_thread_id,
                created_by,created_at,updated_at,seq FROM fish_rooms65
                WHERE workspace=? ORDER BY updated_at DESC,seq DESC,room_id ASC
                LIMIT ?""", (ws, MAX_ITEMS)).fetchall()
            items = []
            for room in room_rows:
                rid = room[0]
                members = []
                for bot_id, position in db.execute("""SELECT bot_id,position
                    FROM fish_room_members65 WHERE workspace=? AND room_id=?
                    ORDER BY position ASC,bot_id ASC LIMIT 200""",
                    (ws, rid)).fetchall():
                    members.append({
                        "botId": _text(bot_id, 100),
                        "name": names.get(bot_id),
                        "position": position if type(position) is int else None,
                    })
                count = db.execute("""SELECT COUNT(*) FROM fish_room_messages65
                    WHERE workspace=? AND room_id=?""", (ws, rid)).fetchone()[0]
                kind_col, id_col = message_columns(db, "fish_room_messages65")
                msg_rows = db.execute("""SELECT message_id,""" + id_col + """,message,
                    created_at,seq,""" + kind_col + """ FROM fish_room_messages65
                    WHERE workspace=? AND room_id=? ORDER BY seq DESC LIMIT 20""",
                    (ws, rid)).fetchall()
                messages = [{
                    "messageId": _text(row[0], 100),
                    **sender_fields(row[5], row[1], names=names, text=_text),
                    "message": _message_text(row[2]),
                    "createdAt": _text(row[3], 64),
                    "seq": row[4] if type(row[4]) is int else None,
                } for row in reversed(msg_rows)]
                items.append({
                    "roomId": _text(rid, 100),
                    "name": _text(room[1], 120),
                    "bulletin": _text(room[2], 500),
                    "currentThreadId": _text(room[3], 100),
                    "createdBy": _text(room[4], 100),
                    "createdAt": _text(room[5], 64),
                    "updatedAt": _text(room[6], 64),
                    "seq": room[7] if type(room[7]) is int else None,
                    "memberCount": len(members),
                    "members": members,
                    "messageCount": count,
                    "messages": messages,
                })
    except sqlite3.Error:
        return {"available": False, "error": "unreadable", "items": []}
    return {"available": True, "total": total,
            "truncated": total > MAX_ITEMS, "items": items}


def _threads_state(path_value, ws):
    if path_value is None:
        return {"available": False, "error": "not configured", "items": []}
    try:
        path = _store_path(path_value)
    except ValueError:
        return {"available": False, "error": "invalid path", "items": []}
    if not path.is_file():
        return {"available": False, "error": "missing", "items": []}
    try:
        with closing(_read_only(path)) as db:
            tables = _tables(db)
            needed = {"fish_threads65", "fish_thread_messages65"}
            if not needed.issubset(tables):
                return {"available": False, "error": "schema incomplete", "items": []}
            names = {}
            if "fish_members65" in tables:
                for bot_id, name in db.execute(
                        "SELECT bot_id,name FROM fish_members65 WHERE workspace=?",
                        (ws,)).fetchall():
                    names[bot_id] = _text(name, 120)
            total = db.execute(
                "SELECT COUNT(*) FROM fish_threads65 WHERE workspace=?",
                (ws,)).fetchone()[0]
            rows = db.execute("""SELECT thread_id,bot_id,opened_by,owner_kind,
                title,status,archived,is_main,folder,helper,report_back,
                parent_thread,created_at,updated_at,seq FROM fish_threads65
                WHERE workspace=? ORDER BY updated_at DESC,seq DESC,thread_id ASC
                LIMIT ?""", (ws, MAX_ITEMS)).fetchall()
            items = []
            kind_col, id_col = message_columns(db, "fish_thread_messages65")
            for row in rows:
                tid = row[0]
                count = db.execute("""SELECT COUNT(*) FROM fish_thread_messages65
                    WHERE workspace=? AND thread_id=?""", (ws, tid)).fetchone()[0]
                msg_rows = db.execute("""SELECT message_id,""" + id_col + """,message,
                    wake,created_at,seq,""" + kind_col + """ FROM fish_thread_messages65
                    WHERE workspace=? AND thread_id=? ORDER BY seq DESC LIMIT 20""",
                    (ws, tid)).fetchall()
                items.append({
                    "threadId": _text(tid, 100),
                    "botId": _text(row[1], 100),
                    "botName": names.get(row[1]),
                    "openedBy": _text(row[2], 100),
                    "ownerKind": _text(row[3], 32),
                    "title": _text(row[4], 120),
                    "status": _text(row[5], 32),
                    "archived": bool(row[6]) if row[6] in (0, 1) else None,
                    "isMain": bool(row[7]) if row[7] in (0, 1) else None,
                    "folder": _text(row[8], 60) or None,
                    "helper": bool(row[9]) if row[9] in (0, 1) else None,
                    "reportBack": bool(row[10]) if row[10] in (0, 1) else None,
                    "parentThread": _text(row[11], 100) or None,
                    "createdAt": _text(row[12], 64),
                    "updatedAt": _text(row[13], 64),
                    "seq": row[14] if type(row[14]) is int else None,
                    "messageCount": count,
                    "messages": [{
                        "messageId": _text(m[0], 100),
                        **sender_fields(m[6], m[1], names=names, text=_text),
                        "message": _message_text(m[2]),
                        "wake": bool(m[3]) if m[3] in (0, 1) else None,
                        "createdAt": _text(m[4], 64),
                        "seq": m[5] if type(m[5]) is int else None,
                    } for m in reversed(msg_rows)],
                })
    except sqlite3.Error:
        return {"available": False, "error": "unreadable", "items": []}
    return {"available": True, "total": total,
            "truncated": total > MAX_ITEMS, "items": items}


def home_state(*, workspace, hub_path, members_path=None, approvals_path=None,
               rooms_path=None, clock=time.time):
    ws = _identity(workspace)
    if not callable(clock):
        raise ValueError("clock must be callable")
    now = _to_utc_datetime(clock(), field="clock")
    jobs, waits = _hub_state(hub_path, ws)
    return {
        "apiVersion": 1,
        "workspace": ws,
        "generatedAt": _timestamp(now),
        "jobs": jobs,
        "waits": waits,
        "approvals": _approvals_state(approvals_path, ws),
        "members": _members_state(members_path),
        "rooms": _rooms_state(rooms_path, ws),
        "threads": _threads_state(rooms_path, ws),
    }
