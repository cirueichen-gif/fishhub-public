"""Trusted-host dispatch & schema validation for Step 68 cross-member coordination and burst."""

_COORDINATE_KEYS = frozenset(
    {
        "bot_ids",
        "message",
        "reason",
        "thread",
        "title",
        "reply",
        "consult",
        "rework",
        "done_when",
        "files",
        "group_id",
        "in_my_folder",
        "answers",
        "dedup_key",
    }
)
_BURST_KEYS = frozenset({"task", "instructions", "items"})
_BURST_ID_KEYS = frozenset({"burst_id"})
_LIST_KEYS = frozenset({"status"})
_GET_KEYS = frozenset({"assignment_id"})
_COMPLETE_KEYS = frozenset({"assignment_id", "status", "summary"})
_ASSIGNMENT_STATUSES = frozenset({"queued", "completed", "failed"})
_COMPLETE_STATUSES = frozenset({"completed", "failed"})
_REPLY_VALUES = frozenset({"resume", "none"})


def _req_host_bool(value, field):
    if type(value) is not bool:
        raise ValueError(field)
    return value


def _req_str(value, field, *, max_len=None):
    if type(value) is not str or not value.strip():
        raise ValueError(field)
    if "\x00" in value:
        raise ValueError(field)
    if max_len is not None and len(value) > max_len:
        raise ValueError(field)
    return value


def _opt_str(value, field, *, max_len=None):
    if value is None:
        return None
    return _req_str(value, field, max_len=max_len)


def _check_dict(args, allowed, label):
    if type(args) is not dict:
        raise ValueError(label)
    if any(type(k) is not str for k in args) or args.keys() - allowed:
        raise ValueError(label + " keys")


def _req_path_list(value, field="files"):
    if value is None:
        return None
    if type(value) is not list or len(value) > 5:
        raise ValueError(field)
    out = []
    for item in value:
        s = _req_str(item, field, max_len=260)
        if "\\" in s or ":" in s or s.startswith("/"):
            raise ValueError(field)
        parts = s.split("/")
        if any(part in ("", ".", "..") for part in parts):
            raise ValueError(field)
        out.append(s)
    return out


def coordinate_bots(args, *, store, caller_bot, is_chief=False, is_person=False):
    _check_dict(args, _COORDINATE_KEYS, "coordinate_bots")
    caller = _req_str(caller_bot, "caller_bot")
    chief = _req_host_bool(is_chief, "is_chief")
    person = _req_host_bool(is_person, "is_person")
    bot_ids = args.get("bot_ids")
    if type(bot_ids) is not list or not (1 <= len(bot_ids) <= 4):
        raise ValueError("bot_ids")
    cleaned = []
    for b in bot_ids:
        bid = _req_str(b, "bot_ids", max_len=100)
        if bid in cleaned:
            raise ValueError("bot_ids duplicate")
        if bid == caller:
            raise ValueError("cannot coordinate self")
        cleaned.append(bid)
    message = _req_str(args.get("message"), "message", max_len=12000)
    reason = _opt_str(args.get("reason"), "reason", max_len=200)
    thread = _opt_str(args.get("thread"), "thread", max_len=120)
    if thread is None:
        thread = "standing"
    title = _opt_str(args.get("title"), "title", max_len=80)
    if thread == "new" and title is None:
        raise ValueError("title is required for a new thread")
    reply = _opt_str(args.get("reply"), "reply")
    if reply is None:
        reply = "resume"
    if reply not in _REPLY_VALUES:
        raise ValueError("reply")
    consult = _req_host_bool(args.get("consult", False), "consult")
    rework = _req_host_bool(args.get("rework", False), "rework")
    if consult and rework:
        raise ValueError("consult and rework are mutually exclusive")
    done_when = _opt_str(args.get("done_when"), "done_when", max_len=1000)
    files = _req_path_list(args.get("files"), "files")
    group_id = _opt_str(args.get("group_id"), "group_id", max_len=100)
    in_my_folder = _req_host_bool(args.get("in_my_folder", True), "in_my_folder")
    answers = _opt_str(args.get("answers"), "answers", max_len=12000)
    dedup_key = _opt_str(args.get("dedup_key"), "dedup_key", max_len=100)
    return store.coordinate_bots(
        caller_bot=caller,
        bot_ids=cleaned,
        message=message,
        reason=reason,
        thread=thread,
        title=title,
        reply=reply,
        consult=consult,
        rework=rework,
        done_when=done_when,
        files=files,
        group_id=group_id,
        in_my_folder=in_my_folder,
        answers=answers,
        dedup_key=dedup_key,
        is_chief=chief,
        is_person=person,
    )


def burst(args, *, store, caller_bot, is_chief=False, is_person=False):
    _check_dict(args, _BURST_KEYS, "burst")
    caller = _req_str(caller_bot, "caller_bot")
    chief = _req_host_bool(is_chief, "is_chief")
    person = _req_host_bool(is_person, "is_person")
    task = _req_str(args.get("task"), "task", max_len=4000)
    instructions = _req_str(args.get("instructions"), "instructions", max_len=4000)
    items = args.get("items")
    if type(items) is not list or not (2 <= len(items) <= 32):
        raise ValueError("items")
    clean_items = [_req_str(it, "items", max_len=2000) for it in items]
    return store.burst(
        caller_bot=caller,
        task=task,
        instructions=instructions,
        items=clean_items,
        is_chief=chief,
        is_person=person,
    )


def approve_burst(args, *, store, caller_bot, is_person=False):
    _check_dict(args, _BURST_ID_KEYS, "approve_burst")
    caller = _req_str(caller_bot, "caller_bot")
    person = _req_host_bool(is_person, "is_person")
    if not person:
        raise PermissionError("only the person can approve a burst")
    burst_id = _req_str(args.get("burst_id"), "burst_id")
    return store.approve_burst(burst_id=burst_id, caller_bot=caller)


def decline_burst(args, *, store, caller_bot, is_person=False):
    _check_dict(args, _BURST_ID_KEYS, "decline_burst")
    caller = _req_str(caller_bot, "caller_bot")
    person = _req_host_bool(is_person, "is_person")
    if not person:
        raise PermissionError("only the person can decline a burst")
    burst_id = _req_str(args.get("burst_id"), "burst_id")
    return store.decline_burst(burst_id=burst_id, caller_bot=caller)


def list_assignments(args, *, store, viewer_bot):
    _check_dict(args, _LIST_KEYS, "list_assignments")
    viewer = _req_str(viewer_bot, "viewer_bot")
    status = _opt_str(args.get("status"), "status")
    if status is not None and status not in _ASSIGNMENT_STATUSES:
        raise ValueError("status")
    return store.list_assignments(viewer_bot=viewer, status=status)


def get_assignment(args, *, store, viewer_bot):
    _check_dict(args, _GET_KEYS, "get_assignment")
    viewer = _req_str(viewer_bot, "viewer_bot")
    assignment_id = _req_str(args.get("assignment_id"), "assignment_id")
    return store.get_assignment(assignment_id=assignment_id, viewer_bot=viewer)


def complete_assignment(args, *, store, caller_bot):
    _check_dict(args, _COMPLETE_KEYS, "complete_assignment")
    caller = _req_str(caller_bot, "caller_bot")
    assignment_id = _req_str(args.get("assignment_id"), "assignment_id")
    status = _req_str(args.get("status"), "status")
    if status not in _COMPLETE_STATUSES:
        raise ValueError("status")
    summary = _req_str(args.get("summary"), "summary", max_len=2000)
    return store.complete_assignment(
        assignment_id=assignment_id,
        caller_bot=caller,
        status=status,
        summary=summary,
    )
