"""Host-issued login sessions for offline FishHub workspaces (Step 72).

Only the trusted host issues sessions after its own authentication. Tokens are
random opaque values; workspace databases store SHA-256 digests only.

Step 125: a session has a kind. Bot sessions (the default, and every session
written before Step 125) still need a live fish_bots67 row. Person sessions
need a live fish_people125 row that the trusted host registered. The legacy
``authenticate`` answers bot sessions only, so code that treats the caller as
a bot never meets a person; ``authenticate_principal`` answers both kinds.
"""

from contextlib import closing, contextmanager
import hashlib
import math
from pathlib import Path
import re
import secrets
import sqlite3
import time

from collab68 import contains_secret
from identity125 import BOT, PERSON, Principal125
from workflow69 import _database_path

_TOKEN = re.compile(r"[0-9a-f]{64}")
_MAX_TTL = 604800
_MAX_ACTIVE = 64
_DENIED = "login unavailable"
_ISSUE_ATTEMPTS = 3


def _identifier(value, limit=128):
    if type(value) is not str or not value.strip() or len(value) > limit or "\x00" in value:
        raise ValueError("invalid login field")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("invalid login field") from None
    if contains_secret(value):
        raise ValueError("login credential rejected")
    return value


def _digest(token):
    if type(token) is not str or not _TOKEN.fullmatch(token):
        raise ValueError("invalid login token")
    return hashlib.sha256(token.encode("ascii")).hexdigest()


def _seconds(clock):
    if clock is not None and not callable(clock):
        raise ValueError("clock must be callable")
    value = clock() if clock is not None else time.time()
    if type(value) is bool or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError("invalid login clock")
    return math.floor(value)


class HostLogins:
    """Per-workspace session directory bound to an existing step-71 host map."""

    def __init__(self, databases, *, clock=None):
        if type(databases) is not dict or not databases:
            raise ValueError("invalid login database map")
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable")
        self._clock = clock
        entries = {}
        seen = []
        for workspace, raw in databases.items():
            name = _identifier(workspace)
            try:
                candidate = Path(_database_path(raw))
                path = candidate.resolve(strict=True)
            except (OSError, ValueError):
                raise ValueError("login database required") from None
            if not path.is_file():
                raise ValueError("login database required")
            if any(path.samefile(other) for other in seen):
                raise ValueError("nonexclusive login database")
            seen.append(path)
            entries[name] = path
        for workspace, path in entries.items():
            try:
                with closing(self._connect(path)) as db:
                    if not db.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fish_bots67'"
                    ).fetchone():
                        raise ValueError("team database required")
                    marker = db.execute(
                        "SELECT name FROM workflow71_workspace WHERE id=1"
                    ).fetchone()
                    if marker != (workspace,):
                        raise ValueError("workspace mismatch")
            except sqlite3.Error:
                raise ValueError("workspace binding required") from None
        self._entries = dict(sorted(entries.items()))

    @staticmethod
    def _connect(path):
        db = sqlite3.connect(path, timeout=30.0, isolation_level=None)
        try:
            db.execute("PRAGMA busy_timeout=30000")
            row = db.execute("PRAGMA journal_mode=PERSIST").fetchone()
            if not row or str(row[0]).lower() != "persist":
                raise ValueError("login database requires PERSIST")
            return db
        except Exception:
            db.close()
            raise

    @contextmanager
    def _transaction(self, path):
        with closing(self._connect(path)) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                raise
            else:
                db.execute("COMMIT")

    def _path(self, workspace):
        name = _identifier(workspace)
        path = self._entries.get(name)
        if path is None:
            raise ValueError("login workspace unavailable")
        return name, path

    @staticmethod
    def _check_marker(db, workspace):
        if db.execute("SELECT name FROM workflow71_workspace WHERE id=1").fetchone() != (workspace,):
            raise ValueError("workspace mismatch")

    @staticmethod
    def _lifetime(ttl_seconds):
        if type(ttl_seconds) is not int or isinstance(ttl_seconds, bool) or not 1 <= ttl_seconds <= _MAX_TTL:
            raise ValueError("invalid login lifetime")
        return ttl_seconds

    @staticmethod
    def _ensure_sessions(db):
        db.execute(
            """CREATE TABLE IF NOT EXISTS login72_sessions (
                digest TEXT PRIMARY KEY,
                bot TEXT NOT NULL,
                issued_at INTEGER NOT NULL,
                expires_at INTEGER NOT NULL,
                revoked INTEGER NOT NULL DEFAULT 0 CHECK(revoked IN (0, 1))
            )"""
        )
        db.execute("CREATE INDEX IF NOT EXISTS login72_sessions_bot ON login72_sessions(bot)")
        cols = {row[1] for row in db.execute("PRAGMA table_info(login72_sessions)").fetchall()}
        if "kind" not in cols:
            # Older rows were all bot sessions.
            db.execute("ALTER TABLE login72_sessions ADD COLUMN kind TEXT NOT NULL DEFAULT 'bot'")

    @staticmethod
    def _ensure_people(db):
        db.execute(
            """CREATE TABLE IF NOT EXISTS fish_people125 (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                is_owner INTEGER NOT NULL DEFAULT 0 CHECK(is_owner IN (0, 1)),
                deleted INTEGER NOT NULL DEFAULT 0 CHECK(deleted IN (0, 1)),
                created_at INTEGER NOT NULL,
                login_generation INTEGER NOT NULL DEFAULT 0
            )"""
        )
        cols = {row[1] for row in db.execute("PRAGMA table_info(fish_people125)")}
        if "login_generation" not in cols:
            db.execute("ALTER TABLE fish_people125 ADD COLUMN login_generation INTEGER NOT NULL DEFAULT 0")

    @staticmethod
    def _live_person(db, person):
        if not db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='fish_people125'"
        ).fetchone():
            return None
        row = db.execute(
            "SELECT is_owner FROM fish_people125 WHERE id=? AND deleted=0", (person,)
        ).fetchone()
        return None if row is None else row[0] == 1

    @staticmethod
    def _login_generation(db, person):
        row = db.execute(
            "SELECT login_generation FROM fish_people125 WHERE id=? AND deleted=0",
            (person,),
        ).fetchone()
        return None if row is None else row[0]

    def person_login_generation(self, workspace, person_id):
        """Return the current enrollment generation, or None for an inactive ID."""
        workspace, path = self._path(workspace)
        person = _identifier(person_id)
        with self._transaction(path) as db:
            self._check_marker(db, workspace)
            if self._live_person(db, person) is None:
                return None
            self._ensure_people(db)
            return self._login_generation(db, person)

    def _issue(self, workspace, kind, ident, ttl_seconds, *, generation=None, owner_guard=None):
        workspace, path = self._path(workspace)
        ident = _identifier(ident)
        self._lifetime(ttl_seconds)
        now = _seconds(self._clock)
        expires = now + ttl_seconds
        with self._transaction(path) as db:
            self._check_marker(db, workspace)
            if kind == BOT:
                if not db.execute(
                    "SELECT 1 FROM fish_bots67 WHERE id=? AND deleted=0", (ident,)
                ).fetchone():
                    raise ValueError("login bot unavailable")
            elif self._live_person(db, ident) is None:
                raise ValueError("login person unavailable")
            elif generation is not None and self._login_generation(db, ident) != generation:
                raise ValueError("login person unavailable")
            if owner_guard is not None:
                if kind != PERSON or self._live_person(db, ident) is not True:
                    raise ValueError("owner unavailable")
                owner_guard(db)
            self._ensure_sessions(db)
            db.execute(
                "DELETE FROM login72_sessions WHERE bot=? AND kind=? AND expires_at<=?",
                (ident, kind, now),
            )
            if db.execute(
                """SELECT COUNT(*) FROM login72_sessions
                   WHERE bot=? AND kind=? AND revoked=0 AND expires_at>?""",
                (ident, kind, now),
            ).fetchone()[0] >= _MAX_ACTIVE:
                raise ValueError("login limit reached")
            for _ in range(_ISSUE_ATTEMPTS):
                token = secrets.token_hex(32)
                try:
                    db.execute(
                        """INSERT INTO login72_sessions(digest, bot, issued_at, expires_at, kind)
                           VALUES (?, ?, ?, ?, ?)""",
                        (hashlib.sha256(token.encode("ascii")).hexdigest(), ident, now, expires, kind),
                    )
                    return token
                except sqlite3.IntegrityError:
                    continue
            raise ValueError("login token unavailable")

    def issue(self, workspace, bot_id, *, ttl_seconds=3600):
        return self._issue(workspace, BOT, bot_id, ttl_seconds)

    def issue_person(self, workspace, person_id, *, ttl_seconds=3600):
        """Trusted host only, after it verified the person itself."""
        return self._issue(workspace, PERSON, person_id, ttl_seconds)

    def issue_person_for_generation(self, workspace, person_id, generation, *, ttl_seconds=3600):
        """Issue a session only if the verified enrollment is still current."""
        if type(generation) is not int or generation < 0:
            raise ValueError("login person unavailable")
        return self._issue(workspace, PERSON, person_id, ttl_seconds, generation=generation)

    def register_person(self, workspace, person_id, name, *, is_owner=False):
        """Trusted host only. One owner per workspace; ids never reuse a live bot's."""
        workspace, path = self._path(workspace)
        person = _identifier(person_id)
        label = _identifier(name, 120)
        if type(is_owner) is not bool:
            raise ValueError("invalid person owner flag")
        with self._transaction(path) as db:
            self._check_marker(db, workspace)
            self._ensure_people(db)
            if db.execute(
                "SELECT 1 FROM fish_bots67 WHERE id=? AND deleted=0", (person,)
            ).fetchone():
                raise ValueError("person id used by a bot")
            row = db.execute(
                "SELECT deleted FROM fish_people125 WHERE id=?", (person,)
            ).fetchone()
            if row is not None and row[0] == 0:
                raise ValueError("person exists")
            if is_owner and db.execute(
                "SELECT 1 FROM fish_people125 WHERE is_owner=1 AND deleted=0 AND id<>?",
                (person,),
            ).fetchone():
                raise ValueError("owner exists")
            now = _seconds(self._clock)
            if row is None:
                db.execute(
                    """INSERT INTO fish_people125(id, name, is_owner, deleted, created_at)
                       VALUES (?, ?, ?, 0, ?)""",
                    (person, label, int(is_owner), now),
                )
            else:
                db.execute(
                    "UPDATE fish_people125 SET name=?, is_owner=?, deleted=0 WHERE id=?",
                    (label, int(is_owner), person),
                )
        return {"workspace": workspace, "personId": person, "name": label,
                "isOwner": is_owner}

    def remove_person(self, workspace, person_id):
        """Soft-delete a person and revoke their sessions. Returns sessions revoked."""
        workspace, path = self._path(workspace)
        person = _identifier(person_id)
        with self._transaction(path) as db:
            self._check_marker(db, workspace)
            self._ensure_people(db)
            db.execute(
                """UPDATE fish_people125 SET deleted=1, login_generation=login_generation+1
                   WHERE id=? AND deleted=0""", (person,),
            )
            self._ensure_sessions(db)
            return db.execute(
                "UPDATE login72_sessions SET revoked=1 WHERE bot=? AND kind=? AND revoked=0",
                (person, PERSON),
            ).rowcount

    def _lookup(self, path, workspace, digest, now):
        """Return (workspace, Principal125), None for no row, or False for an invalid row."""
        with closing(self._connect(path)) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                if not db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='login72_sessions'"
                ).fetchone():
                    return None
                cols = {row[1] for row in db.execute("PRAGMA table_info(login72_sessions)").fetchall()}
                kind_col = "kind" if "kind" in cols else "'bot'"
                row = db.execute(
                    f"SELECT bot, revoked, expires_at, {kind_col} FROM login72_sessions WHERE digest=?",
                    (digest,),
                ).fetchone()
                if row is None:
                    return None
                ident, revoked, expires_at, kind = row
                if revoked != 0 or not expires_at > now:
                    return False
                if db.execute("SELECT name FROM workflow71_workspace WHERE id=1").fetchone() != (workspace,):
                    return False
                if kind == BOT:
                    if not db.execute(
                        "SELECT 1 FROM fish_bots67 WHERE id=? AND deleted=0", (ident,)
                    ).fetchone():
                        return False
                    return (workspace, Principal125(BOT, ident))
                if kind == PERSON:
                    owner = self._live_person(db, ident)
                    if owner is None:
                        return False
                    return (workspace, Principal125(PERSON, ident, owner))
                return False
            finally:
                if db.in_transaction:
                    db.execute("ROLLBACK")

    def authenticate_principal(self, token):
        """Return (workspace, Principal125) for a live bot or person session."""
        try:
            digest = _digest(token)
            now = _seconds(self._clock)
            for workspace, path in self._entries.items():
                found = self._lookup(path, workspace, digest, now)
                if found is False:
                    break
                if found is not None:
                    return found
        except Exception:
            raise PermissionError(_DENIED) from None
        raise PermissionError(_DENIED)

    def authenticate(self, token):
        """Bot sessions only: (workspace, bot). A person session is refused here."""
        workspace, principal = self.authenticate_principal(token)
        if principal.kind != BOT:
            raise PermissionError(_DENIED)
        return (workspace, principal.id)

    def revoke(self, token):
        try:
            digest = _digest(token)
        except ValueError:
            raise ValueError("invalid login token") from None
        for workspace, path in self._entries.items():
            with self._transaction(path) as db:
                self._check_marker(db, workspace)
                if not db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='login72_sessions'"
                ).fetchone():
                    continue
                if not db.execute(
                    "SELECT 1 FROM login72_sessions WHERE digest=?", (digest,)
                ).fetchone():
                    continue
                changed = db.execute(
                    "UPDATE login72_sessions SET revoked=1 WHERE digest=? AND revoked=0",
                    (digest,),
                ).rowcount
                return bool(changed)
        return False

    def revoke_bot(self, workspace, bot_id):
        workspace, path = self._path(workspace)
        bot = _identifier(bot_id)
        with self._transaction(path) as db:
            self._check_marker(db, workspace)
            if not db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='login72_sessions'"
            ).fetchone():
                return 0
            self._ensure_sessions(db)
            return db.execute(
                "UPDATE login72_sessions SET revoked=1 WHERE bot=? AND kind=? AND revoked=0",
                (bot, BOT),
            ).rowcount
