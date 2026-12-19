"""Adapter connecting EventApi93 authenticate hook to real HostLogins (Step 100)."""
from typing import NamedTuple

from host_auth72 import HostLogins
from identity125 import BOT, PERSON, Principal125
from usage_host82 import _identity


class EventSessionAuth:
    """Workspace-bound callable for EventApi93(authenticate=...)."""

    def __init__(self, logins, *, workspace):
        if not isinstance(logins, HostLogins):
            raise ValueError("HostLogins required")
        self._logins = logins
        self._workspace = _identity(workspace)

    @property
    def workspace(self):
        return self._workspace

    def __call__(self, token):
        if (type(token) is not str or not token
                or any(ch.isspace() for ch in token)):
            return None
        try:
            identity = self._logins.authenticate(token)
        except Exception:
            return None
        if type(identity) is not tuple or len(identity) != 2:
            return None
        ws, bot = identity
        try:
            if _identity(ws) != self._workspace:
                return None
            _identity(bot)
        except Exception:
            return None
        return ws, bot

    def principal(self, token):
        """(workspace, Principal125) for a bot or person session, else None (Step 125)."""
        if (type(token) is not str or not token
                or any(ch.isspace() for ch in token)):
            return None
        try:
            identity = self._logins.authenticate_principal(token)
        except Exception:
            return None
        if type(identity) is not tuple or len(identity) != 2:
            return None
        ws, who = identity
        if not isinstance(who, Principal125):
            return None
        try:
            if _identity(ws) != self._workspace:
                return None
            _identity(who.id)
        except Exception:
            return None
        return ws, who


def from_host_logins(logins, *, workspace):
    return EventSessionAuth(logins, workspace=workspace)


class _PendingLogin(NamedTuple):
    kind: str
    ident: str
    expires_at: float
    generation: int | None


class HomeSessions111(EventSessionAuth):
    """Only a trusted local host may prepare a single-use login code."""

    def __init__(self, logins, *, workspace):
        super().__init__(logins, workspace=workspace)
        from threading import Lock
        self._lock = Lock()
        self._pending = {}

    @staticmethod
    def _digest(code):
        import hashlib
        return hashlib.sha256(code.encode("ascii")).digest()

    def prepare(self, bot_id):
        return self._prepare(BOT, bot_id)

    def prepare_person(self, person_id):
        """Trusted host only, after it verified the person (Step 125)."""
        return self._prepare(PERSON, person_id)

    def _prepare(self, kind, ident):
        import secrets
        import time
        who = _identity(ident)
        with self._lock:
            now = time.monotonic()
            self._pending = {k: v for k, v in self._pending.items() if v.expires_at > now}
            if len(self._pending) >= 128:
                raise RuntimeError("too many pending logins")
            generation = (self._logins.person_login_generation(self.workspace, who)
                          if kind == PERSON else None)
            code = secrets.token_urlsafe(32)
            self._pending[self._digest(code)] = _PendingLogin(kind, who, now + 60, generation)
            return code

    def exchange(self, code):
        import time
        if type(code) is not str or len(code) != 43 or not code.isascii():
            return None
        with self._lock:
            entry = self._pending.pop(self._digest(code), None)
            if entry is None or time.monotonic() >= entry.expires_at:
                return None
        try:
            if entry.kind == PERSON:
                return self._logins.issue_person_for_generation(
                    self.workspace, entry.ident, entry.generation)
            return self._logins.issue(self.workspace, entry.ident)
        except ValueError:
            return None

    def logout(self, token):
        return bool(self.principal(token) and self._logins.revoke(token))

    def _owner_logins(self):
        from owner_login130 import OwnerLogins130
        owners = getattr(self, "_owners", None)
        if owners is None:
            owners = self._owners = OwnerLogins130(self._logins, clock=self._logins._clock)
        return owners

    def set_owner_passphrase(self, person_id, passphrase):
        """Trusted host only, after it verified the owner (Step 130)."""
        return self._owner_logins().set_passphrase(self.workspace, person_id, passphrase)

    def owner_login(self, person_id, passphrase):
        """Person token for the owner, or None; raises OwnerLocked (Step 130)."""
        return self._owner_logins().login(self.workspace, person_id, passphrase)
