"""Trusted-host dispatch & schema validation for Step 66 memory & session_search."""

from datetime import date
import re

_MEM_ACTIONS = frozenset({"append", "replace", "remove", "supersede", "forget", "prefer"})
_MEM_SCOPES = frozenset({"thread", "everywhere"})
_TEAM_KINDS = frozenset({"person", "place", "decision", "term"})
_TEAM_ACTIONS = frozenset({"save", "forget"})
_SEARCH_SCOPES = frozenset({"all", "conversations", "memory", "team", "threads"})

_MEM_KEYS = frozenset({"action", "text", "old_text", "scope", "until"})
_LOG_KEYS = frozenset({"text"})
_TEAM_KEYS = frozenset({"action", "kind", "name", "detail", "aliases", "key"})
_SEARCH_KEYS = frozenset({"query", "scope", "since", "until", "thread_id", "message_id", "limit"})
_UNTIL_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")


def _req_str(value, field, *, max_len=None):
    if type(value) is not str or not value.strip():
        raise ValueError(field)
    if max_len is not None and len(value) > max_len:
        raise ValueError(field)
    return value


def _opt_str(value, field, *, max_len=None):
    if value is None:
        return None
    if type(value) is not str or not value.strip():
        raise ValueError(field)
    if max_len is not None and len(value) > max_len:
        raise ValueError(field)
    return value


def _check_dict(args, allowed, label):
    if type(args) is not dict:
        raise ValueError(label)
    if any(type(k) is not str for k in args) or args.keys() - allowed:
        raise ValueError(label + " keys")


def _parse_until(value):
    if value is None:
        return None
    if type(value) is not str:
        raise ValueError("until")
    m = _UNTIL_RE.fullmatch(value)
    if not m:
        raise ValueError("until")
    try:
        date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except ValueError as exc:
        raise ValueError("until") from exc
    return value


def memory_update(args, *, store, caller_workspace, caller_bot):
    _check_dict(args, _MEM_KEYS, "memory_update")
    ws = _req_str(caller_workspace, "caller_workspace")
    bot = _req_str(caller_bot, "caller_bot")
    action = args.get("action")
    if type(action) is not str or action not in _MEM_ACTIONS:
        raise ValueError("action")
    scope = args.get("scope")
    if scope is not None and (type(scope) is not str or scope not in _MEM_SCOPES):
        raise ValueError("scope")
    until = _parse_until(args.get("until"))
    text = _opt_str(args.get("text"), "text")
    old_text = _opt_str(args.get("old_text"), "old_text")
    if action in ("append", "prefer") and text is None:
        raise ValueError("text")
    if action in ("replace", "supersede") and (text is None or old_text is None):
        raise ValueError("text and old_text required")
    if action in ("remove", "forget") and text is None and old_text is None:
        raise ValueError("target text required")
    return store.memory_update(
        workspace=ws,
        bot_id=bot,
        action=action,
        text=text,
        old_text=old_text,
        scope=scope,
        until=until,
    )


def memory_log(args, *, store, caller_workspace, caller_bot):
    _check_dict(args, _LOG_KEYS, "memory_log")
    ws = _req_str(caller_workspace, "caller_workspace")
    bot = _req_str(caller_bot, "caller_bot")
    text = _req_str(args.get("text"), "text")
    if "\n" in text or "\r" in text:
        raise ValueError("memory_log requires single line")
    return store.memory_log(workspace=ws, bot_id=bot, text=text)


def propose_team_memory(args, *, store, caller_workspace, caller_bot):
    _check_dict(args, _TEAM_KEYS, "propose_team_memory")
    ws = _req_str(caller_workspace, "caller_workspace")
    bot = _req_str(caller_bot, "caller_bot")
    action = args.get("action", "save")
    if type(action) is not str or action not in _TEAM_ACTIONS:
        raise ValueError("action")
    kind = args.get("kind")
    if type(kind) is not str or kind not in _TEAM_KINDS:
        raise ValueError("kind")
    name = _req_str(args.get("name"), "name", max_len=120)
    detail = _req_str(args.get("detail"), "detail")
    key = _opt_str(args.get("key"), "key", max_len=120)
    aliases = args.get("aliases")
    if aliases is not None:
        if type(aliases) is not list or len(aliases) > 8:
            raise ValueError("aliases")
        aliases = [_req_str(a, "aliases", max_len=120) for a in aliases]
    return store.propose_team_memory(
        workspace=ws,
        bot_id=bot,
        action=action,
        kind=kind,
        name=name,
        detail=detail,
        aliases=aliases,
        key=key,
    )


def session_search(args, *, store, caller_workspace, caller_bot):
    _check_dict(args, _SEARCH_KEYS, "session_search")
    ws = _req_str(caller_workspace, "caller_workspace")
    bot = _req_str(caller_bot, "caller_bot")
    scope = args.get("scope", "all")
    if type(scope) is not str or scope not in _SEARCH_SCOPES:
        raise ValueError("scope")
    limit = args.get("limit", 20)
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("limit")
    return store.session_search(
        workspace=ws,
        bot_id=bot,
        query=_opt_str(args.get("query"), "query"),
        scope=scope,
        since=_opt_str(args.get("since"), "since"),
        until=_opt_str(args.get("until"), "until"),
        thread_id=_opt_str(args.get("thread_id"), "thread_id"),
        message_id=_opt_str(args.get("message_id"), "message_id"),
        limit=limit,
    )
