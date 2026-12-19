"""Offline migration of legacy split FishHub databases (Step 73).

Sources are opened read-only and never changed. A new workspace-bound database
is produced atomically at target; login sessions are intentionally not copied.
"""

from contextlib import closing
import os
from pathlib import Path
import secrets
import sqlite3

from workflow69 import _database_path, _text

_TEAM_BOT_COLUMNS = frozenset({
    "id", "name", "name_norm", "deleted",
    "chief_of_staff", "seq", "created_at", "updated_at",
})
_WORKFLOW_TABLES = ("workflow69_versions", "workflow69_pauses")
_WORKFLOW_KEYS = {
    "workflow69_versions": ("owner", "name", "version"),
    "workflow69_pauses": ("digest",),
}
_WORKFLOW_COLUMNS = {
    "workflow69_versions": [
        "owner", "name", "version", "steps", "defaults", "undo_digest",
    ],
    "workflow69_pauses": [
        "digest", "owner", "name", "version",
        "params", "outputs", "waiting", "remaining",
    ],
}
_SCHEMA = {
    "workflow69_versions": """CREATE TABLE IF NOT EXISTS workflow69_versions (
        owner TEXT NOT NULL, name TEXT NOT NULL, version INTEGER NOT NULL,
        steps TEXT NOT NULL, defaults TEXT NOT NULL, undo_digest TEXT,
        PRIMARY KEY (owner, name, version))""",
    "workflow69_pauses": """CREATE TABLE IF NOT EXISTS workflow69_pauses (
        digest TEXT PRIMARY KEY, owner TEXT NOT NULL, name TEXT NOT NULL,
        version INTEGER NOT NULL, params TEXT NOT NULL, outputs TEXT NOT NULL,
        waiting TEXT NOT NULL, remaining TEXT NOT NULL)""",
}


def _same(first, second):
    return os.path.normcase(str(first)) == os.path.normcase(str(second))


def _source_path(raw, message):
    try:
        path = _database_path(raw)
        resolved = path.resolve(strict=True)
    except (OSError, ValueError):
        raise ValueError(message) from None
    if not resolved.is_file():
        raise ValueError(message)
    return resolved


def _names(db):
    return {row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}


def _columns(db, table):
    return [row[1] for row in db.execute(f'PRAGMA table_info("{table}")')]


def _check(db):
    return db.execute("PRAGMA integrity_check").fetchone() == ("ok",)


def _require_workflow_columns(out_names, db, table):
    if _columns(db, table) != _WORKFLOW_COLUMNS[table]:
        raise ValueError(
            "workflow database conflict" if table in out_names else "workflow database required"
        )


def _copy_workflow(out, source):
    out_names = _names(out)
    for table in _WORKFLOW_TABLES:
        _require_workflow_columns(out_names, source, table)
        if table in out_names:
            _require_workflow_columns(out_names, out, table)
        else:
            out.execute(_SCHEMA[table])
        columns = _WORKFLOW_COLUMNS[table]
        keys = _WORKFLOW_KEYS[table]
        quoted = ", ".join(f'"{column}"' for column in columns)
        placeholders = ", ".join("?" for _ in columns)
        where = " AND ".join(f'"{key}"=?' for key in keys)
        key_indexes = [columns.index(key) for key in keys]
        for row in source.execute(f'SELECT {quoted} FROM "{table}"').fetchall():
            key = tuple(row[index] for index in key_indexes)
            existing = out.execute(
                f'SELECT {quoted} FROM "{table}" WHERE {where}', key
            ).fetchone()
            if existing is None:
                out.execute(f'INSERT INTO "{table}" ({quoted}) VALUES ({placeholders})', row)
            elif tuple(existing) != tuple(row):
                raise ValueError("migration conflict")


def _ensure_workflow_tables(out):
    names = _names(out)
    present = [table for table in _WORKFLOW_TABLES if table in names]
    if present and len(present) != len(_WORKFLOW_TABLES):
        raise ValueError("workflow database required")
    for table in _WORKFLOW_TABLES:
        if table not in names:
            out.execute(_SCHEMA[table])
        else:
            _require_workflow_columns(names, out, table)


def migrate_workspace(workspace, team_source, target, *, workflow_source=None):
    """Copy legacy team and workflow data into a fresh bound workspace database."""
    try:
        name = _text(workspace, 128)
    except ValueError:
        raise ValueError("invalid workspace name") from None
    team = _source_path(team_source, "legacy team database required")
    try:
        target_path = _database_path(target)
    except ValueError:
        raise ValueError("invalid migration target") from None
    if target_path.exists() or target_path.is_symlink():
        raise ValueError("migration target exists")
    if not target_path.parent.is_dir():
        raise ValueError("migration target directory required")
    flow = None
    if workflow_source is not None:
        flow = _source_path(workflow_source, "workflow database required")
        if _same(flow, team) or _same(flow, target_path):
            raise ValueError("migration sources must be distinct")
    if _same(team, target_path):
        raise ValueError("migration sources must be distinct")

    staging = None
    try:
        with closing(sqlite3.connect(
                team.as_uri() + "?mode=ro", uri=True, isolation_level=None)) as team_db:
            if (not _check(team_db)
                    or "fish_bots67" not in _names(team_db)
                    or not _TEAM_BOT_COLUMNS <= set(_columns(team_db, "fish_bots67"))):
                raise ValueError("team database required")
            flow_db = None
            if flow is not None:
                flow_db = sqlite3.connect(
                    flow.as_uri() + "?mode=ro", uri=True, isolation_level=None)
                try:
                    flow_names = _names(flow_db)
                    if not _check(flow_db) or not set(_WORKFLOW_TABLES) <= flow_names:
                        raise ValueError("workflow database required")
                    if "workflow71_workspace" in flow_names:
                        flow_rows = flow_db.execute(
                            "SELECT id, name FROM workflow71_workspace").fetchall()
                        if flow_rows and flow_rows != [(1, name)]:
                            raise ValueError("workspace mismatch")
                except BaseException:
                    flow_db.close()
                    raise
            try:
                with closing(sqlite3.connect(":memory:", isolation_level=None)) as out:
                    team_db.backup(out)
                    tables = _names(out)
                    if "workflow71_workspace" in tables:
                        rows = out.execute(
                            "SELECT id, name FROM workflow71_workspace").fetchall()
                        if rows and rows != [(1, name)]:
                            raise ValueError("workspace mismatch")
                        if not rows:
                            out.execute(
                                "INSERT INTO workflow71_workspace VALUES (1, ?)", (name,))
                    else:
                        out.execute(
                            """CREATE TABLE workflow71_workspace (
                                id INTEGER PRIMARY KEY CHECK(id=1), name TEXT NOT NULL)""")
                        out.execute(
                            "INSERT INTO workflow71_workspace VALUES (1, ?)", (name,))
                    dropped = 0
                    if "login72_sessions" in tables:
                        dropped = out.execute(
                            "SELECT COUNT(*) FROM login72_sessions").fetchone()[0]
                        out.execute("DELETE FROM login72_sessions")
                    if flow_db is not None:
                        if "login72_sessions" in _names(flow_db):
                            dropped += flow_db.execute(
                                "SELECT COUNT(*) FROM login72_sessions").fetchone()[0]
                        _copy_workflow(out, flow_db)
                    else:
                        _ensure_workflow_tables(out)
                    if not _check(out):
                        raise ValueError("migration integrity failed")
                    summary = {
                        "workspace": name,
                        "team_bots": out.execute(
                            "SELECT COUNT(*) FROM fish_bots67").fetchone()[0],
                        "workflow_versions": out.execute(
                            "SELECT COUNT(*) FROM workflow69_versions").fetchone()[0],
                        "workflow_pauses": out.execute(
                            "SELECT COUNT(*) FROM workflow69_pauses").fetchone()[0],
                        "login_sessions_dropped": dropped,
                    }
                    staging = target_path.with_name(
                        f".{target_path.name}.migrating-{os.getpid()}-{secrets.token_hex(4)}")
                    out.execute("VACUUM INTO ?", (str(staging),))
            finally:
                if flow_db is not None:
                    flow_db.close()
    except ValueError:
        if staging is not None:
            try:
                if staging.exists():
                    staging.unlink()
            except OSError:
                pass
        raise
    except sqlite3.Error:
        if staging is not None:
            try:
                if staging.exists():
                    staging.unlink()
            except OSError:
                pass
        raise ValueError("invalid migration source") from None

    try:
        with closing(sqlite3.connect(staging, isolation_level=None)) as db:
            mode = db.execute("PRAGMA journal_mode=PERSIST").fetchone()
            if not mode or str(mode[0]).lower() != "persist" or not _check(db):
                raise ValueError("migration target incomplete")
        if target_path.exists() or target_path.is_symlink():
            raise ValueError("migration target exists")
        os.rename(staging, target_path)
    except ValueError:
        try:
            if staging.exists():
                staging.unlink()
        except OSError:
            pass
        raise
    except (OSError, sqlite3.Error):
        try:
            if staging.exists():
                staging.unlink()
        except OSError:
            pass
        raise ValueError("migration target unavailable") from None
    if not target_path.is_file():
        raise ValueError("migration target unavailable")
    return summary
