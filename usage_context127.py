"""Cumulative vs current context, kept apart (Step 127; cache-known Step 135a).

usage_ledger63 sums every turn (cumulative spend). That total cannot show a
thread whose prompt keeps growing, which is how a few bots burn a whole day's
budget. This module reads the same fish_usage63 rows and reports, separately,
each thread's *latest* turn: how big its prompt was, how much of it was cached
and how much it wrote back. The next call in that thread carries at least
promptTokens + outputTokens.

Read-only, standard library only; no new tables, so old ledgers work as is.
"""
from contextlib import closing
import sqlite3

MAX_CONTEXT_ITEMS = 20


def _entry(occurred, prompt, output, cached, cache_reported=True):
    if type(occurred) is not str or not occurred:
        raise ValueError("invalid usage row")
    if any(type(value) is not int or value < 0 for value in (prompt, output)):
        raise ValueError("invalid usage row")
    if not cache_reported:
        return {
            "occurredAt": occurred,
            "promptTokens": prompt,
            "cachedPromptTokens": None,
            "outputTokens": output,
            "usageReported": True,
            "cacheReported": False,
        }
    if type(cached) is not int or cached < 0 or cached > prompt:
        raise ValueError("invalid usage row")
    return {
        "occurredAt": occurred,
        "promptTokens": prompt,
        "cachedPromptTokens": cached,
        "outputTokens": output,
    }


def _latest_for(db, workspace, member, *, clause, param):
    """Latest row matching one trusted attribution clause, or None."""
    cols = {row[1] for row in db.execute("PRAGMA table_info(fish_usage63)").fetchall()}
    if "thread" not in cols:
        return None
    if "room_id" in clause and "room_id" not in cols:
        return None
    reported_col = "usage_reported" if "usage_reported" in cols else "1"
    cache_col = "cache_reported" if "cache_reported" in cols else "1"
    row = db.execute("""SELECT occurred, input, output, cached_input, """ +
        reported_col + ", " + cache_col + """
        FROM fish_usage63
        WHERE workspace=? AND member=? AND """ + clause + """
        ORDER BY occurred DESC, rowid DESC LIMIT 1""",
        (workspace, member, param)).fetchone()
    if row is None:
        return None
    occurred, prompt, output, cached, reported, cache_rep = row
    if not reported:
        return {
            "occurredAt": occurred,
            "promptTokens": None,
            "cachedPromptTokens": None,
            "outputTokens": None,
            "usageReported": False,
            "cacheReported": False,
        }
    return _entry(occurred, prompt, output, cached, bool(cache_rep))


def latest_turn(db, workspace, member, thread):
    """Latest recorded call of one thread, or None. `db` is an open connection."""
    cols = {row[1] for row in db.execute("PRAGMA table_info(fish_usage63)").fetchall()}
    clause = "thread=?" + (" AND room_id IS NULL" if "room_id" in cols else "")
    return _latest_for(db, workspace, member, clause=clause, param=thread)


def latest_room_turn(db, workspace, member, room):
    """Latest recorded call attributed to one room, or None.

    Reads only rows with this exact workspace, bot and room_id. Thread or
    other-room rows never match. Unreported usage stays unknown (None), while
    reported zero counts remain known zeroes.
    """
    return _latest_for(db, workspace, member, clause="room_id=?", param=room)


def largest_contexts(db, workspace, *, limit=MAX_CONTEXT_ITEMS):
    """Each (member, thread)'s latest turn, largest prompt first.

    Returns (items, total) where total counts every (member, thread) pair.
    """
    if type(limit) is not int or not 1 <= limit <= 500:
        raise ValueError("invalid limit")
    cols = {row[1] for row in db.execute("PRAGMA table_info(fish_usage63)").fetchall()}
    where = ("WHERE usage_reported=1 AND workspace=?"
             if "usage_reported" in cols else "WHERE workspace=?")
    cache_col = "cache_reported" if "cache_reported" in cols else "1"
    rows = db.execute("""SELECT member, thread, occurred, input, output,
        cached_input, """ + cache_col + """
        FROM (SELECT member, thread, occurred, input, output, cached_input,
                     """ + cache_col + """,
                     ROW_NUMBER() OVER (PARTITION BY member, thread
                                        ORDER BY occurred DESC, rowid DESC) AS rn
              FROM fish_usage63 """ + where + """)
        WHERE rn=1 ORDER BY input DESC, occurred DESC, member, thread""",
        (workspace,)).fetchall()
    items = []
    for (member, thread, occurred, prompt, output, cached,
         cache_rep) in rows[:limit]:
        items.append({"member": member, "thread": thread,
                      **_entry(occurred, prompt, output, cached,
                               bool(cache_rep))})
    return items, len(rows)


def current_context(path, workspace, member, thread):
    with closing(sqlite3.connect(path)) as db:
        return latest_turn(db, workspace, member, thread)


def current_room_context(path, workspace, member, room):
    with closing(sqlite3.connect(path)) as db:
        return latest_room_turn(db, workspace, member, room)
