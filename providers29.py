"""Optional Hot-Swappable Model Provider Registry, Secret-Leak Guard & HTTP 429 Auto-Failover Router."""
from collections import deque
from email.utils import parsedate_to_datetime
import http.client
import json
import os
import pathlib
import re
import threading
import time
import urllib.parse

from model_security136 import (
    LOOPBACK_HOSTS,
    ModelConnectionPolicy136,
    ModelEndpointDenied136,
)

ENV_REF_RE = re.compile(r'^env:[A-Z][A-Z0-9_]{1,63}$')
SECRET_PATTERNS = (
    re.compile(r'sk-[A-Za-z0-9_-]{12,}'),
    re.compile(r'AIza[0-9A-Za-z_-]{16,}'),
    re.compile(r'gh[pousr]_[A-Za-z0-9]{16,}'),
    re.compile(r'xox[baprs]-[A-Za-z0-9-]{12,}'),
    re.compile(r'hf_[A-Za-z0-9]{12,}'),
    re.compile(r'AKIA[0-9A-Z]{16}'),
    re.compile(r'gsk_[A-Za-z0-9]{16,}'),
    re.compile(r'Bearer\s+[A-Za-z0-9._-]{12,}', re.IGNORECASE),
    re.compile(r'(?:api[_-]?key|access[_-]?token|token|secret|password)\s*[=:]\s*[^\s&;,\'"]{6,}', re.IGNORECASE),
)
SECRET_QUERY_KEYS = {'api_key', 'apikey', 'key', 'token', 'access_token', 'secret', 'password', 'auth', 'authorization'}
FLAGSHIP_HINTS = ('astra', 'ultra-pro', 'o1-pro', 'o3-pro', 'opus', 'gemini-2.5-pro', 'gemini-3-pro', 'flagship')
MAX_COOLDOWN_SECONDS = 3600.0


def looks_like_secret(value):
    text = str(value or '').strip()
    if not text:
        return False
    return any(p.search(text) for p in SECRET_PATTERNS)


def redact_secrets(text, extra_secrets=()):
    out = str(text or '')
    for sec in extra_secrets:
        s = str(sec or '')
        if len(s) >= 4:
            out = out.replace(s, '[REDACTED]')
    for pat in SECRET_PATTERNS:
        out = pat.sub('[REDACTED]', out)
    return out


def validate_key_ref(key_ref):
    ref = str(key_ref or '').strip()
    if not ref:
        return ''
    if looks_like_secret(ref) or not ENV_REF_RE.match(ref):
        raise ValueError('憑證欄位只允許留空或使用 env:環境變數名稱，禁止填入明文金鑰。')
    return ref


def _validate_base_url(base_url):
    raw = str(base_url or '').strip()
    parsed = urllib.parse.urlparse(raw)
    if parsed.scheme not in ('http', 'https') or not parsed.hostname:
        raise ValueError('無效的端點網址')
    if parsed.username is not None or parsed.password is not None:
        raise ValueError('端點網址不可內嵌帳號密碼憑證')
    for k, v in urllib.parse.parse_qsl(parsed.query, keep_blank_values=True):
        if k.strip().lower() in SECRET_QUERY_KEYS or looks_like_secret(v):
            raise ValueError('端點網址查詢參數不可包含金鑰或憑證')
    if looks_like_secret(raw):
        raise ValueError('網址不可包含明文憑證')
    return raw.rstrip('/')


def _parse_retry_after(header_value, default_cooldown, now_ts):
    if not header_value:
        return min(MAX_COOLDOWN_SECONDS, max(0.05, float(default_cooldown)))
    val = str(header_value).strip()
    try:
        return min(MAX_COOLDOWN_SECONDS, max(0.05, float(val)))
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(val)
        delta = dt.timestamp() - float(now_ts)
        return min(MAX_COOLDOWN_SECONDS, max(0.05, delta))
    except Exception:
        return min(MAX_COOLDOWN_SECONDS, max(0.05, float(default_cooldown)))


class TierPolicy:
    """Blocks flagship/top-tier models by default unless explicitly unlocked."""
    def __init__(self, allow_flagship=False):
        self.allow_flagship = bool(allow_flagship)

    def is_flagship(self, profile):
        if str(profile.get('tier') or 'standard').strip().lower() == 'flagship':
            return True
        model = str(profile.get('model') or '').strip().lower()
        return any(h in model for h in FLAGSHIP_HINTS)

    def check(self, profile):
        if self.is_flagship(profile) and not self.allow_flagship:
            return False, 'TIER_BLOCKED: 未經明確授權不得使用最高檔模型'
        return True, 'OK'


class ProviderRegistry:
    """Thread-safe in-memory / optional JSON registry for hot-swappable model provider profiles."""
    def __init__(self, storage_path=None, policy=None):
        self.storage_path = pathlib.Path(storage_path) if storage_path else None
        self.policy = policy or TierPolicy(allow_flagship=False)
        self._lock = threading.RLock()
        self._profiles = []
        self._cooldowns = {}
        if self.storage_path and self.storage_path.is_file():
            self.load()

    def _build_entry(self, profile_id, *, kind='openai-compat', base_url, model, tier='standard', key_ref='', priority=10, enabled=True):
        pid = str(profile_id or '').strip()
        if not re.match(r'^[a-z0-9_-]{1,32}$', pid):
            raise ValueError('無效的轉接器代號')
        safe_ref = validate_key_ref(key_ref)
        clean_url = _validate_base_url(base_url)
        clean_model = str(model or '').strip()
        if not clean_model or looks_like_secret(clean_model):
            raise ValueError('模型名稱無效或包含明文憑證')
        clean_tier = str(tier or 'standard').strip().lower() or 'standard'
        return {
            'id': pid,
            'kind': str(kind or 'openai-compat').strip() or 'openai-compat',
            'base_url': clean_url,
            'model': clean_model,
            'tier': clean_tier,
            'key_ref': safe_ref,
            'priority': int(priority),
            'enabled': bool(enabled),
        }

    def add(self, profile_id, *, kind='openai-compat', base_url, model, tier='standard', key_ref='', priority=10, enabled=True):
        entry = self._build_entry(
            profile_id, kind=kind, base_url=base_url, model=model,
            tier=tier, key_ref=key_ref, priority=priority, enabled=enabled,
        )
        with self._lock:
            self._profiles = [p for p in self._profiles if p['id'] != entry['id']]
            self._profiles.append(entry)
            self._profiles.sort(key=lambda p: (p['priority'], p['id']))
            self.save()
        return dict(entry)

    def remove(self, profile_id):
        with self._lock:
            before = len(self._profiles)
            self._profiles = [p for p in self._profiles if p['id'] != profile_id]
            self._cooldowns.pop(profile_id, None)
            if len(self._profiles) != before:
                self.save()
                return True
            return False

    def set_enabled(self, profile_id, enabled):
        with self._lock:
            for p in self._profiles:
                if p['id'] == profile_id:
                    p['enabled'] = bool(enabled)
                    self.save()
                    return True
            return False

    def mark_cooldown(self, profile_id, seconds, reason='HTTP 429', now=None, extra_secrets=()):
        ts = time.time() if now is None else float(now)
        clamped = min(MAX_COOLDOWN_SECONDS, max(0.05, float(seconds)))
        until = ts + clamped
        with self._lock:
            self._cooldowns[profile_id] = {'until': until, 'reason': redact_secrets(reason, extra_secrets)}
        return until

    def clear_cooldowns(self):
        with self._lock:
            self._cooldowns.clear()

    def status_of(self, profile, now=None):
        ts = time.time() if now is None else float(now)
        if not profile.get('enabled', True):
            return 'disabled', '已停用'
        ok_tier, _ = self.policy.check(profile)
        if not ok_tier:
            return 'policy_blocked', '層級鎖定'
        with self._lock:
            cd = self._cooldowns.get(profile['id'])
            if cd:
                if ts < cd['until']:
                    rem = max(0.0, cd['until'] - ts)
                    return 'cooldown', f'冷卻中 ({rem:.1f}s)'
                del self._cooldowns[profile['id']]
        return 'ready', '就緒'

    def list_profiles(self, now=None):
        with self._lock:
            rows = []
            for p in self._profiles:
                st, lbl = self.status_of(p, now=now)
                rows.append({**p, 'status': st, 'status_label': lbl})
            return rows

    def candidates(self, now=None):
        with self._lock:
            out = []
            for p in self._profiles:
                st, _ = self.status_of(p, now=now)
                if st == 'ready':
                    out.append(dict(p))
            return out

    def save(self):
        if not self.storage_path:
            return
        with self._lock:
            self.storage_path.write_text(json.dumps(self._profiles, ensure_ascii=False, indent=2), encoding='utf8')

    def load(self):
        """Atomic load: validates all entries first; never truncates or overwrites file on partial error."""
        if not self.storage_path or not self.storage_path.is_file():
            return
        raw = json.loads(self.storage_path.read_text(encoding='utf8'))
        if not isinstance(raw, list):
            raise ValueError('設定檔格式必須為 JSON 陣列')
        staged = []
        seen = set()
        for item in raw:
            if not isinstance(item, dict):
                raise ValueError('設定項目必須為 JSON 物件')
            entry = self._build_entry(
                item['id'],
                kind=item.get('kind', 'openai-compat'),
                base_url=item['base_url'],
                model=item['model'],
                tier=item.get('tier', 'standard'),
                key_ref=item.get('key_ref', ''),
                priority=item.get('priority', 10),
                enabled=item.get('enabled', True),
            )
            if entry['id'] in seen:
                raise ValueError(f"重複的轉接器代號：{entry['id']}")
            seen.add(entry['id'])
            staged.append(entry)
        staged.sort(key=lambda p: (p['priority'], p['id']))
        with self._lock:
            self._profiles = staged


def _call_chat_endpoint(profile, messages, timeout=5.0, allow_remote=False,
                        resolved_secrets=None, policy=None):
    if policy is None:
        policy = ModelConnectionPolicy136(allow_remote=allow_remote)
    endpoint = policy.authorize_profile(profile)
    host = endpoint.host
    port = endpoint.port
    path = (endpoint.path.rstrip('/') + '/chat/completions') if endpoint.path else '/v1/chat/completions'
    headers = {'Content-Type': 'application/json', 'Accept': 'application/json'}
    if resolved_secrets is None:
        resolved_secrets = []
    if profile.get('key_ref'):
        env_name = profile['key_ref'].split(':', 1)[1]
        token = os.environ.get(env_name, '').strip()
        if not token:
            raise RuntimeError(f'MISSING_ENV_KEY: 找不到環境變數 {env_name}')
        resolved_secrets.append(token)
        headers['Authorization'] = f'Bearer {token}'
    body = json.dumps({'model': profile['model'], 'messages': messages, 'stream': False}).encode('utf8')
    cls = http.client.HTTPSConnection if endpoint.scheme == 'https' else http.client.HTTPConnection
    con = cls(host, port, timeout=timeout)
    try:
        con.request('POST', path, body, headers)
        resp = con.getresponse()
        if 300 <= resp.status < 400:
            raise ModelEndpointDenied136('REDIRECT_BLOCKED')
        raw = resp.read(1_000_000)
        retry_after = resp.getheader('Retry-After')
        return resp.status, retry_after, raw.decode('utf8', 'ignore'), resolved_secrets
    finally:
        con.close()


class FailoverRouter:
    """Thread-safe router with automatic HTTP 429 / 5xx / malformed-JSON / auth failover."""
    def __init__(self, registry, bus=None, default_cooldown=30.0, allow_remote=False,
                 bus_getter=None, max_history=200, allowed_remote_destinations=None):
        self.registry = registry
        self._bus = bus
        self._bus_getter = bus_getter
        self.default_cooldown = float(default_cooldown)
        self.connection_policy = ModelConnectionPolicy136(
            allow_remote=allow_remote,
            allowed_remote_destinations=allowed_remote_destinations)
        self.allow_remote = self.connection_policy.allow_remote
        self._lock = threading.Lock()
        self.history = deque(maxlen=max_history)

    @property
    def bus(self):
        if self._bus is not None:
            return self._bus
        if self._bus_getter is not None:
            return self._bus_getter()
        return None

    @bus.setter
    def bus(self, value):
        self._bus = value

    def _emit(self, topic, payload):
        b = self.bus
        if b is not None:
            b.emit(topic, payload, source='providers29')

    def complete_once(self, prompt, *, ledger, task, step, inputs, apply, timeout=5.0):
        """Opt-in replay guard. Bind destination and operation to inputs.
        apply receives the successful completion and must raise on failure.
        Model requests may repeat, but uncertain actions block replay.
        """
        from steps51 import run_once
        if not isinstance(prompt, str) or not callable(apply):
            raise ValueError("invalid prompt or callback")
        def prepare():
            result = self.complete(prompt, timeout=timeout)
            if not result["reply"].strip():
                raise ValueError("empty completion")
            return result
        return run_once(ledger, task, step, ["completion-v1", prompt, inputs],
                        apply, prepare=prepare)

    def complete(self, prompt, timeout=5.0, now=None):
        return self.complete_messages([{'role': 'user', 'content': str(prompt)}],
                                      timeout=timeout, now=now)

    def complete_messages(self, messages, timeout=5.0, now=None):
        """Send a full system/user/assistant chat history through the router.

        The same loopback-only, cooldown, failover, redaction and receipt
        contracts as ``complete`` apply; content is forwarded verbatim.
        """
        if type(messages) is not list or not messages:
            raise ValueError('messages must be a non-empty list')
        clean = []
        for item in messages:
            if type(item) is not dict:
                raise ValueError('invalid message entry')
            role = item.get('role')
            content = item.get('content')
            if role not in ('system', 'user', 'assistant'):
                raise ValueError('invalid message role')
            if type(content) is not str or not content.strip() or '\x00' in content:
                raise ValueError('invalid message content')
            clean.append({'role': role, 'content': content})
        messages = clean
        ts = time.time() if now is None else float(now)
        cands = self.registry.candidates(now=ts)
        if not cands:
            raise RuntimeError('沒有可用的模型轉接器（可能皆已停用、鎖定或冷卻中）')
        attempts = []
        all_secrets = []
        for idx, prof in enumerate(cands):
            secrets = []
            try:
                status, retry_after, text, secrets = _call_chat_endpoint(
                    prof, messages, timeout=timeout, allow_remote=self.allow_remote,
                    resolved_secrets=secrets, policy=self.connection_policy,
                )
                all_secrets.extend(secrets)
            except Exception as exc:
                all_secrets.extend(secrets)
                if isinstance(exc, ModelEndpointDenied136):
                    reason = exc.code
                else:
                    reason = redact_secrets(f'{type(exc).__name__}: {exc}', secrets)
                self.registry.mark_cooldown(prof['id'], self.default_cooldown, reason=reason, now=ts, extra_secrets=secrets)
                attempts.append({'id': prof['id'], 'ok': False, 'reason': reason})
                if idx + 1 < len(cands):
                    self._emit('providers.failover', {'from': prof['id'], 'to': cands[idx + 1]['id'], 'reason': reason})
                continue

            if 300 <= status < 400:
                cd_sec = min(self.default_cooldown, 60.0)
                reason = 'REDIRECT_BLOCKED'
                self.registry.mark_cooldown(prof['id'], cd_sec, reason=reason, now=ts, extra_secrets=secrets)
                attempts.append({'id': prof['id'], 'ok': False, 'status': status,
                                 'reason': reason, 'cooldown': cd_sec})
                if idx + 1 < len(cands):
                    self._emit('providers.failover', {'from': prof['id'], 'to': cands[idx + 1]['id'],
                                                      'reason': reason, 'cooldown': cd_sec})
                continue

            if status == 429 or status >= 500:
                cd_sec = _parse_retry_after(retry_after, self.default_cooldown, ts)
                reason = redact_secrets(f'HTTP {status}: {text[:120]}', secrets)
                self.registry.mark_cooldown(prof['id'], cd_sec, reason=reason, now=ts, extra_secrets=secrets)
                attempts.append({'id': prof['id'], 'ok': False, 'status': status, 'reason': reason, 'cooldown': cd_sec})
                if idx + 1 < len(cands):
                    self._emit('providers.failover', {'from': prof['id'], 'to': cands[idx + 1]['id'], 'reason': reason, 'cooldown': cd_sec})
                continue

            if status != 200:
                cd_sec = min(self.default_cooldown, 60.0)
                reason = redact_secrets(f'HTTP {status}: {text[:120]}', secrets)
                self.registry.mark_cooldown(prof['id'], cd_sec, reason=reason, now=ts, extra_secrets=secrets)
                attempts.append({'id': prof['id'], 'ok': False, 'status': status, 'reason': reason, 'cooldown': cd_sec})
                if idx + 1 < len(cands):
                    self._emit('providers.failover', {'from': prof['id'], 'to': cands[idx + 1]['id'], 'reason': reason, 'cooldown': cd_sec})
                continue

            try:
                data = json.loads(text)
                if not isinstance(data, dict):
                    raise ValueError('response JSON is not an object')
                reply = str((((data.get('choices') or [{}])[0]).get('message') or {}).get('content') or '')
            except Exception as exc:
                reason = redact_secrets(f'INVALID_JSON_RESPONSE ({type(exc).__name__}): {text[:100]}', secrets)
                self.registry.mark_cooldown(prof['id'], self.default_cooldown, reason=reason, now=ts, extra_secrets=secrets)
                attempts.append({'id': prof['id'], 'ok': False, 'status': 200, 'reason': reason})
                if idx + 1 < len(cands):
                    self._emit('providers.failover', {'from': prof['id'], 'to': cands[idx + 1]['id'], 'reason': reason})
                continue

            # Response metadata is untrusted and must never drive routing.
            reported = data.get('model')
            if (not isinstance(reported, str) or not 1 <= len(reported) <= 256
                    or not reported.isprintable() or reported != reported.strip()
                    or redact_secrets(reported, all_secrets) != reported):
                reported = None
            rec = {
                'ok': True,
                'provider_id': prof['id'],
                'configured_model': prof['model'],
                'reported_model': reported,
                'model': reported or prof['model'],
                'reply': redact_secrets(reply, all_secrets),
                'failovers': len(attempts),
                'attempts': attempts,
            }
            # 僅帶回用量欄位，不保留供應商額外資料。
            raw_usage = data.get('usage')
            if isinstance(raw_usage, dict):
                counts = {}
                for key in ('prompt_tokens', 'completion_tokens', 'input_tokens', 'output_tokens',
                            'prompt_cache_hit_tokens', 'cache_read_input_tokens', 'cache_creation_input_tokens'):
                    value = raw_usage.get(key)
                    if type(value) is int and 0 <= value < 2**63:
                        counts[key] = value
                for key in ('prompt_tokens_details', 'input_tokens_details'):
                    details = raw_usage.get(key)
                    value = details.get('cached_tokens') if isinstance(details, dict) else None
                    if type(value) is int and 0 <= value < 2**63:
                        counts[key] = {'cached_tokens': value}
                if counts:
                    rec['usage'] = counts
            with self._lock:
                self.history.append(rec)
            return rec

        raise RuntimeError('所有候選模型皆失敗：' + redact_secrets(json.dumps(attempts, ensure_ascii=False), all_secrets))
