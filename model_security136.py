"""Host-owned model connection security policy (Step 136).

Default is loopback-only. Remote model endpoints require the trusted host to
explicitly allow exact HTTPS destinations (origin and optional path prefix);
remote cleartext HTTP, credentials in URLs, redirects and unlisted destinations
are refused before any socket or credential lookup. Error codes are fixed so
URLs, query values, locations and credentials never enter attempt/cooldown text.
"""
from dataclasses import dataclass
import re
import urllib.parse

from collab68 import contains_secret

LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
SECRET_QUERY_KEYS = {
    "api_key", "apikey", "key", "token", "access_token", "secret",
    "password", "auth", "authorization",
}
_HOST_RE = re.compile(r"^[a-z0-9._:-]+$")


class ModelEndpointDenied136(PermissionError):
    """Fail-closed endpoint policy denial with a fixed, secret-free code."""

    def __init__(self, code):
        self.code = str(code)
        super().__init__(self.code)


@dataclass(frozen=True)
class ModelEndpoint136:
    scheme: str
    host: str
    port: int
    path: str = ""

    def canonical(self):
        host = "[%s]" % self.host if ":" in self.host else self.host
        port = "" if self.port == 443 and self.scheme == "https" else ":%d" % self.port
        return "%s://%s%s%s" % (self.scheme, host, port, self.path)

    def origin(self):
        host = "[%s]" % self.host if ":" in self.host else self.host
        port = "" if self.port == 443 and self.scheme == "https" else ":%d" % self.port
        return "%s://%s%s" % (self.scheme, host, port)


def _parse_endpoint(raw):
    if type(raw) is not str or not raw or len(raw) > 2048 or raw != raw.strip():
        raise ModelEndpointDenied136("INVALID_MODEL_ENDPOINT")
    if any(ord(ch) < 33 or ord(ch) == 127 for ch in raw):
        raise ModelEndpointDenied136("INVALID_MODEL_ENDPOINT")
    if "\\" in raw or contains_secret(raw):
        raise ModelEndpointDenied136("INVALID_MODEL_ENDPOINT")
    try:
        parsed = urllib.parse.urlsplit(raw)
    except ValueError:
        raise ModelEndpointDenied136("INVALID_MODEL_ENDPOINT") from None
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        raise ModelEndpointDenied136("INVALID_MODEL_ENDPOINT")
    if (parsed.username is not None or parsed.password is not None
            or "@" in parsed.netloc or not parsed.hostname):
        raise ModelEndpointDenied136("INVALID_MODEL_ENDPOINT")
    if parsed.query or parsed.fragment:
        raise ModelEndpointDenied136("INVALID_MODEL_ENDPOINT")
    for key, _value in urllib.parse.parse_qsl(parsed.query, keep_blank_values=True):
        if key.strip().lower() in SECRET_QUERY_KEYS:
            raise ModelEndpointDenied136("INVALID_MODEL_ENDPOINT")
    host = parsed.hostname.lower()
    if (not host or host.endswith(".") or "%" in host or "*" in host
            or not _HOST_RE.fullmatch(host)):
        raise ModelEndpointDenied136("INVALID_MODEL_ENDPOINT")
    try:
        port = parsed.port
    except ValueError:
        raise ModelEndpointDenied136("INVALID_MODEL_ENDPOINT") from None
    if port is None:
        port = 443 if scheme == "https" else 80
    if not 1 <= port <= 65535:
        raise ModelEndpointDenied136("INVALID_MODEL_ENDPOINT")
    path = parsed.path or ""
    if path and not path.startswith("/"):
        raise ModelEndpointDenied136("INVALID_MODEL_ENDPOINT")
    if any(segment == ".." for segment in path.split("/")) or "//" in path:
        raise ModelEndpointDenied136("INVALID_MODEL_ENDPOINT")
    if path == "/":
        path = ""
    elif path:
        path = path.rstrip("/")
    return ModelEndpoint136(scheme, host, port, path)


class ModelConnectionPolicy136:
    """Trusted host model endpoint policy: loopback default, exact HTTPS allowlist."""

    MAX_ALLOWED = 64

    def __init__(self, *, allow_remote=False, allowed_remote_destinations=None):
        if type(allow_remote) is not bool:
            raise ValueError("allow_remote must be boolean")
        self.allow_remote = allow_remote
        if allowed_remote_destinations is None:
            raw = ()
        elif type(allowed_remote_destinations) is str:
            raw = (allowed_remote_destinations,)
        else:
            if isinstance(allowed_remote_destinations, (bytes, bytearray, dict)):
                raise ValueError("invalid allowed destinations")
            try:
                raw = tuple(allowed_remote_destinations)
            except TypeError:
                raise ValueError("invalid allowed destinations") from None
        if len(raw) > self.MAX_ALLOWED:
            raise ValueError("too many allowed destinations")
        allowed = []
        for item in raw:
            try:
                endpoint = _parse_endpoint(item)
            except ModelEndpointDenied136:
                raise ValueError("INVALID_ALLOWED_DESTINATION") from None
            if endpoint.scheme != "https":
                raise ValueError("INVALID_ALLOWED_DESTINATION")
            if endpoint not in allowed:
                allowed.append(endpoint)
        self._allowed = tuple(allowed)

    @property
    def allowed_destinations(self):
        return tuple(endpoint.canonical() for endpoint in self._allowed)

    def validate_configuration(self):
        """Fail closed on an incomplete remote configuration before host start."""
        if self.allow_remote and not self._allowed:
            raise ValueError("REMOTE_HTTPS_DESTINATIONS_REQUIRED")
        return True

    def _matches_allowed(self, endpoint):
        for allowed in self._allowed:
            if endpoint.host != allowed.host or endpoint.port != allowed.port:
                continue
            if not allowed.path:
                return True
            if endpoint.path == allowed.path or endpoint.path.startswith(allowed.path + "/"):
                return True
        return False

    def authorize_url(self, raw_url):
        """Return a validated endpoint or raise ModelEndpointDenied136."""
        endpoint = _parse_endpoint(raw_url)
        if endpoint.host in LOOPBACK_HOSTS:
            return endpoint
        if endpoint.scheme != "https":
            raise ModelEndpointDenied136("INSECURE_REMOTE_ENDPOINT")
        if not self.allow_remote or not self._matches_allowed(endpoint):
            raise ModelEndpointDenied136("REMOTE_DESTINATION_NOT_ALLOWED")
        return endpoint

    def authorize_profile(self, profile):
        if type(profile) is not dict:
            raise ModelEndpointDenied136("INVALID_MODEL_ENDPOINT")
        return self.authorize_url(profile.get("base_url"))

    def is_allowed(self, raw_url):
        try:
            self.authorize_url(raw_url)
            return True
        except ModelEndpointDenied136:
            return False

    def validate_registry(self, registry):
        """Refuse startup if any enabled configured profile violates this policy."""
        if registry is None:
            return True
        target = registry
        while hasattr(target, "registry") and not callable(getattr(target, "list_profiles", None)):
            target = target.registry
        if callable(getattr(target, "list_profiles", None)):
            profiles = target.list_profiles()
        elif callable(getattr(target, "candidates", None)):
            profiles = target.candidates()
        else:
            return True
        if type(profiles) not in (list, tuple):
            raise ValueError("invalid provider registry")
        for profile in profiles:
            if type(profile) is not dict:
                raise ValueError("invalid provider profile")
            if not profile.get("enabled", True):
                continue
            try:
                self.authorize_url(profile.get("base_url"))
            except ModelEndpointDenied136 as exc:
                raise ModelEndpointDenied136(exc.code) from None
        return True

    def summary(self):
        return {
            "allowRemote": self.allow_remote,
            "loopbackOnly": not self.allow_remote,
            "allowedHttpsDestinations": list(self.allowed_destinations),
            "externalPlaintext": "blocked",
            "redirects": "blocked",
            "credentialsInUrl": "blocked",
        }


def _intersect_destinations(left, right):
    out = []
    for a in left._allowed:
        for b in right._allowed:
            if a.host != b.host or a.port != b.port:
                continue
            if not a.path:
                path = b.path
            elif not b.path:
                path = a.path
            elif a.path == b.path or a.path.startswith(b.path + "/"):
                path = a.path
            elif b.path == a.path or b.path.startswith(a.path + "/"):
                path = b.path
            else:
                continue
            endpoint = ModelEndpoint136("https", a.host, a.port, path)
            if endpoint not in out:
                out.append(endpoint)
    return out


def intersect_policies136(host_policy, router_policy):
    """Return the effective host ∩ router policy; reject an empty remote overlap."""
    if not isinstance(host_policy, ModelConnectionPolicy136) or not isinstance(
            router_policy, ModelConnectionPolicy136):
        raise ValueError("invalid model connection policy")
    if not host_policy.allow_remote or not router_policy.allow_remote:
        return ModelConnectionPolicy136(allow_remote=False)
    destinations = _intersect_destinations(host_policy, router_policy)
    if not destinations:
        raise ModelEndpointDenied136("MODEL_DESTINATION_CONFLICT")
    return ModelConnectionPolicy136(
        allow_remote=True,
        allowed_remote_destinations=[item.canonical() for item in destinations])


def reconcile_router_policy136(router, host_policy):
    """Tighten an existing router to host ∩ router policy before host use."""
    if not isinstance(host_policy, ModelConnectionPolicy136):
        raise ValueError("invalid model connection policy")
    host_policy.validate_configuration()
    router_policy = getattr(router, "connection_policy", None)
    if not isinstance(router_policy, ModelConnectionPolicy136):
        raise ModelEndpointDenied136("INSECURE_MODEL_ROUTER")
    router_policy.validate_configuration()
    effective = intersect_policies136(host_policy, router_policy)
    if (router_policy.allow_remote != effective.allow_remote
            or router_policy.allowed_destinations != effective.allowed_destinations):
        try:
            router.connection_policy = effective
            if hasattr(router, "allow_remote"):
                router.allow_remote = effective.allow_remote
        except Exception:
            raise ModelEndpointDenied136("INSECURE_MODEL_ROUTER") from None
        if (router.connection_policy is not effective
                or getattr(router, "allow_remote", effective.allow_remote)
                != effective.allow_remote):
            raise ModelEndpointDenied136("INSECURE_MODEL_ROUTER")
    return effective
