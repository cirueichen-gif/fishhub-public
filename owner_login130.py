"""Owner passphrase login for Home (Step 130, gap G1).

Step 125 can issue a person session, but only a trusted host process could ask
for one (HomeSessions111.prepare_person), so a Home server running beside
FishHub had no way to sign the owner in. This step adds a separate owner
login: the trusted host sets a passphrase for the registered owner once, and
POST /api/v1/owner/login exchanges {personId, passphrase} for a person token.

* Only the owner (fish_people125.is_owner=1, not deleted) can have one.
* Workspace databases keep a scrypt hash and salt, never the passphrase.
* Five wrong tries in a row lock that owner's login for 15 minutes; a right
  passphrase resets the count. Unknown ids cost the same scrypt work.
* Bot code login (/api/v1/login) is untouched and never issues a person token.
Pure standard library.
"""
from contextlib import closing
import hashlib
import hmac
import math
import secrets
import time

from host_auth72 import HostLogins, _identifier, PERSON

MIN_PASSPHRASE = 12
MAX_PASSPHRASE = 256
MAX_FAILS = 5
LOCK_SECONDS = 900
TOKEN_TTL = 3600
_N, _R, _P = 2 ** 14, 8, 1
_DUMMY_SALT = b"\x00" * 16


class OwnerLocked(Exception):
    """Too many wrong passphrases; try again later."""

    def __init__(self, retry_after):
        super().__init__("owner login locked")
        self.retry_after = retry_after


def _hash(passphrase, salt):
    return hashlib.scrypt(passphrase.encode("utf-8"), salt=salt, n=_N, r=_R, p=_P,
                          maxmem=64 * 1024 * 1024, dklen=32)


def _passphrase(value):
    if type(value) is not str or not MIN_PASSPHRASE <= len(value) <= MAX_PASSPHRASE:
        raise ValueError("invalid passphrase")
    if "\x00" in value:
        raise ValueError("invalid passphrase")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("invalid passphrase") from None
    return value


def _ensure(db):
    db.execute(
        """CREATE TABLE IF NOT EXISTS fish_owner_pass130 (
            person TEXT PRIMARY KEY,
            salt BLOB NOT NULL,
            hash BLOB NOT NULL,
            set_at INTEGER NOT NULL,
            fails INTEGER NOT NULL DEFAULT 0,
            locked_until INTEGER NOT NULL DEFAULT 0
        )"""
    )


    # Older draft hashes lack enrollment provenance. Require a fresh setup.
    if not _bound(db):
        db.execute("ALTER TABLE fish_owner_pass130 ADD COLUMN generation INTEGER")


def _bound(db):
    return any(row[1] == "generation" for row in db.execute("PRAGMA table_info(fish_owner_pass130)"))


class OwnerLogins130:
    def __init__(self, logins, *, clock=None):
        if not isinstance(logins, HostLogins):
            raise ValueError("HostLogins required")
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable")
        self._logins = logins
        self._clock = clock

    def _now(self):
        value = self._clock() if self._clock is not None else time.time()
        if type(value) is bool or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ValueError("invalid clock")
        return math.floor(value)

    def set_passphrase(self, workspace, person_id, passphrase):
        """Trusted host only, after it verified the owner itself."""
        workspace, path = self._logins._path(workspace)
        person = _identifier(person_id)
        secret = _passphrase(passphrase)
        salt = secrets.token_bytes(16)
        digest = _hash(secret, salt)
        with self._logins._transaction(path) as db:
            self._logins._check_marker(db, workspace)
            if self._logins._live_person(db, person) is not True:
                raise ValueError("owner unavailable")
            _ensure(db)
            db.execute(
                """INSERT INTO fish_owner_pass130(person, salt, hash, set_at, fails, locked_until, generation)
                   VALUES (?, ?, ?, ?, 0, 0, ?)
                   ON CONFLICT(person) DO UPDATE SET salt=excluded.salt, hash=excluded.hash,
                   generation=excluded.generation, set_at=excluded.set_at, fails=0, locked_until=0""",
                (person, salt, digest, self._now(), self._logins._login_generation(db, person)),
            )
        return True

    def clear_passphrase(self, workspace, person_id):
        workspace, path = self._logins._path(workspace)
        person = _identifier(person_id)
        with self._logins._transaction(path) as db:
            self._logins._check_marker(db, workspace)
            _ensure(db)
            return db.execute("DELETE FROM fish_owner_pass130 WHERE person=?",
                              (person,)).rowcount > 0

    def login(self, workspace, person_id, passphrase, *, ttl_seconds=TOKEN_TTL):
        """Return a person token, None for a wrong id or passphrase; may raise OwnerLocked."""
        workspace, path = self._logins._path(workspace)
        try:
            person = _identifier(person_id)
            secret = _passphrase(passphrase)
        except ValueError:
            return None
        now = self._now()
        with closing(self._logins._connect(path)) as db:
            row = None
            if _bound(db):
                row = db.execute(
                    "SELECT p.salt, p.hash, p.locked_until, p.generation "
                    "FROM fish_owner_pass130 p JOIN fish_people125 u ON u.id=p.person "
                    "WHERE p.person=? AND u.deleted=0 AND u.is_owner=1 "
                    "AND u.login_generation=p.generation", (person,)).fetchone()
        if row is None:
            _hash(secret, _DUMMY_SALT)
            return None
        salt, stored, locked_until, generation = row
        if locked_until > now:
            raise OwnerLocked(locked_until - now)
        ok = hmac.compare_digest(_hash(secret, salt), stored)
        with self._logins._transaction(path) as db:
            self._logins._check_marker(db, workspace)
            current = db.execute("SELECT hash, fails, locked_until FROM fish_owner_pass130 "
                                 "WHERE person=?", (person,)).fetchone()
            if current is None or current[0] != stored:
                return None  # passphrase changed or cleared meanwhile
            if current[2] > now:
                raise OwnerLocked(current[2] - now)
            if not ok:
                fails = current[1] + 1
                locked = now + LOCK_SECONDS if fails >= MAX_FAILS else 0
                db.execute("UPDATE fish_owner_pass130 SET fails=?, locked_until=? WHERE person=?",
                           (0 if locked else fails, locked, person))
                return None
            if self._logins._live_person(db, person) is not True:
                return None
            db.execute("UPDATE fish_owner_pass130 SET fails=0, locked_until=0 WHERE person=?",
                       (person,))
        def check_current(db):
            current = db.execute(
                "SELECT hash, locked_until FROM fish_owner_pass130 WHERE person=? AND generation=?",
                (person, generation)).fetchone()
            if not current or current[0] != stored or current[1] > self._now():
                raise ValueError("owner unavailable")

        try:
            return self._logins._issue(workspace, PERSON, person, ttl_seconds,
                                       generation=generation, owner_guard=check_current)
        except ValueError:
            return None
