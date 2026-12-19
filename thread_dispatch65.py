"""Trusted-host dispatch & schema validation for Step 65 threads, folders, and rooms.

Step 132: start_thread, post_to_thread and post_to_room take an optional
``events`` log (EventLog92). When given, each message they write also appends
a reference-only "message" event for the #41 Home stream, like the HTTP API.
"""

_FOLDER_ACTIONS = frozenset({"list", "create", "move"})
_ROOM_ACTIONS = frozenset(
    {"create", "add_members", "remove_members", "set_members", "rename", "set_bulletin", "new_thread"}
)
_START_KEYS = frozenset({"title", "message", "folder", "helper", "model_selection", "report_back"})
_MODEL_SEL_KEYS = frozenset({"instanceId", "model", "effort"})
_LIST_THREADS_KEYS = frozenset({"page"})
_CLOSE_KEYS = frozenset({"thread_id", "archive"})
_RENAME_KEYS = frozenset({"title"})
_MAIN_KEYS = frozenset({"thread_id", "clear"})
_POST_THREAD_KEYS = frozenset({"thread_id", "message", "delivery_id", "wake"})
_FOLDER_KEYS = frozenset({"action", "name", "emoji", "folder", "thread_id"})
_POST_ROOM_KEYS = frozenset({"group_id", "message", "mention_ids", "attach_voice_note"})
_MANAGE_ROOM_KEYS = frozenset({"action", "room_id", "name", "member_bot_ids", "bulletin"})


def _announce(events, ws, scope, out):
    if events is not None:
        from turn_events132 import announce
        announce(events, workspace=ws, scope=scope, result=out)
    return out


def _req_str(value, field, *, max_len=None):
    if type(value) is not str or not value.strip():
        raise ValueError(field)
    if max_len is not None and len(value) > max_len:
        raise ValueError(field)
    return value


def _opt_str(value, field, *, max_len=None, allow_empty=False):
    if value is None:
        return None
    if type(value) is not str:
        raise ValueError(field)
    if not allow_empty and not value.strip():
        raise ValueError(field)
    if max_len is not None and len(value) > max_len:
        raise ValueError(field)
    return value


def _check_dict(args, allowed, label):
    if type(args) is not dict:
        raise ValueError(label)
    if any(type(k) is not str for k in args) or args.keys() - allowed:
        raise ValueError(label + " keys")


def _opt_bool(args, key, default=False):
    if key not in args:
        return default
    if type(args[key]) is not bool:
        raise ValueError(key)
    return args[key]


def _opt_id_list(value, field):
    if value is None:
        return None
    if type(value) is not list:
        raise ValueError(field)
    out = []
    for item in value:
        out.append(_req_str(item, field))
    return out


def _req_host_bool(value, field):
    if type(value) is not bool:
        raise ValueError(field)
    return value


def start_thread(args, *, store, caller_workspace, caller_bot, current_thread=None, is_person=False,
                 events=None):
    _check_dict(args, _START_KEYS, "start_thread")
    ws = _req_str(caller_workspace, "caller_workspace")
    bot = _req_str(caller_bot, "caller_bot")
    person = _req_host_bool(is_person, "is_person")
    title = _req_str(args.get("title"), "title", max_len=120)
    message = _req_str(args.get("message"), "message")
    folder = _opt_str(args.get("folder"), "folder", max_len=60)
    helper = _opt_bool(args, "helper", False)
    report_back = _opt_bool(args, "report_back", False)
    model_sel = None
    if "model_selection" in args:
        ms = args["model_selection"]
        _check_dict(ms, _MODEL_SEL_KEYS, "model_selection")
        model_sel = {
            "instanceId": _req_str(ms.get("instanceId"), "model_selection.instanceId"),
            "model": _req_str(ms.get("model"), "model_selection.model"),
        }
        if "effort" in ms:
            model_sel["effort"] = _req_str(ms["effort"], "model_selection.effort")
    return _announce(events, ws, "thread", store.start_thread(
        workspace=ws,
        bot_id=bot,
        title=title,
        message=message,
        folder=folder,
        helper=helper,
        model_selection=model_sel,
        report_back=report_back,
        parent_thread=current_thread,
        owner_kind="person" if person is True else "bot",
    ))


def list_threads(args, *, store, caller_workspace, caller_bot):
    _check_dict(args, _LIST_THREADS_KEYS, "list_threads")
    ws = _req_str(caller_workspace, "caller_workspace")
    bot = _req_str(caller_bot, "caller_bot")
    page = args.get("page", 1)
    if type(page) is not int or page < 1:
        raise ValueError("page")
    return store.list_threads(workspace=ws, bot_id=bot, page=page)


def close_thread(args, *, store, caller_workspace, caller_bot, current_thread=None, is_person=False):
    _check_dict(args, _CLOSE_KEYS, "close_thread")
    ws = _req_str(caller_workspace, "caller_workspace")
    bot = _req_str(caller_bot, "caller_bot")
    person = _req_host_bool(is_person, "is_person")
    tid = _opt_str(args.get("thread_id"), "thread_id") or _req_str(current_thread, "thread_id")
    archive = _opt_bool(args, "archive", False)
    return store.close_thread(
        workspace=ws, bot_id=bot, thread_id=tid, archive=archive, is_person=(person is True)
    )


def rename_thread(args, *, store, caller_workspace, caller_bot, current_thread):
    _check_dict(args, _RENAME_KEYS, "rename_thread")
    ws = _req_str(caller_workspace, "caller_workspace")
    bot = _req_str(caller_bot, "caller_bot")
    tid = _req_str(current_thread, "current_thread")
    title = _req_str(args.get("title"), "title", max_len=120)
    return store.rename_thread(workspace=ws, bot_id=bot, thread_id=tid, title=title)


def set_main_thread(args, *, store, caller_workspace, caller_bot):
    _check_dict(args, _MAIN_KEYS, "set_main_thread")
    ws = _req_str(caller_workspace, "caller_workspace")
    bot = _req_str(caller_bot, "caller_bot")
    clear = _opt_bool(args, "clear", False)
    tid = _opt_str(args.get("thread_id"), "thread_id")
    if clear:
        if tid is not None:
            raise ValueError("cannot specify both clear and thread_id")
        return store.set_main_thread(workspace=ws, bot_id=bot, thread_id=None)
    if tid is None:
        raise ValueError("thread_id required")
    return store.set_main_thread(workspace=ws, bot_id=bot, thread_id=tid)


def post_to_thread(args, *, store, caller_workspace, caller_bot, events=None):
    _check_dict(args, _POST_THREAD_KEYS, "post_to_thread")
    ws = _req_str(caller_workspace, "caller_workspace")
    bot = _req_str(caller_bot, "caller_bot")
    tid = _req_str(args.get("thread_id"), "thread_id")
    message = _req_str(args.get("message"), "message")
    delivery_id = _opt_str(args.get("delivery_id"), "delivery_id", max_len=100)
    wake = _opt_bool(args, "wake", False)
    return _announce(events, ws, "thread", store.post_to_thread(
        workspace=ws, bot_id=bot, thread_id=tid, message=message, delivery_id=delivery_id, wake=wake
    ))


def chat_folders(args, *, store, caller_workspace, caller_bot):
    _check_dict(args, _FOLDER_KEYS, "chat_folders")
    ws = _req_str(caller_workspace, "caller_workspace")
    bot = _req_str(caller_bot, "caller_bot")
    action = args.get("action")
    if type(action) is not str or action not in _FOLDER_ACTIONS:
        raise ValueError("action")
    if action == "list":
        if args.keys() - {"action"}:
            raise ValueError("list keys")
        return store.list_folders(workspace=ws, bot_id=bot)
    if action == "create":
        if args.keys() - {"action", "name", "emoji"}:
            raise ValueError("create keys")
        name = _req_str(args.get("name"), "name", max_len=60)
        emoji = _opt_str(args.get("emoji"), "emoji", max_len=16)
        return store.create_folder(workspace=ws, bot_id=bot, name=name, emoji=emoji)
    if args.keys() - {"action", "folder", "thread_id"}:
        raise ValueError("move keys")
    tid = _req_str(args.get("thread_id"), "thread_id")
    folder = _opt_str(args.get("folder"), "folder", max_len=60, allow_empty=True)
    return store.move_thread_folder(
        workspace=ws, bot_id=bot, thread_id=tid, folder=(folder.strip() or None) if folder is not None else None
    )


def list_rooms(args, *, store, caller_workspace, caller_bot, is_chief=False):
    _check_dict(args, frozenset(), "list_rooms")
    chief = _req_host_bool(is_chief, "is_chief")
    return store.list_rooms(
        workspace=_req_str(caller_workspace, "caller_workspace"),
        bot_id=_req_str(caller_bot, "caller_bot"),
        is_chief=(chief is True),
    )


def list_room_targets(args, *, store, caller_workspace, caller_bot):
    _check_dict(args, frozenset(), "list_room_targets")
    return store.list_room_targets(
        workspace=_req_str(caller_workspace, "caller_workspace"),
        bot_id=_req_str(caller_bot, "caller_bot"),
    )


def post_to_room(args, *, store, caller_workspace, caller_bot, events=None):
    _check_dict(args, _POST_ROOM_KEYS, "post_to_room")
    ws = _req_str(caller_workspace, "caller_workspace")
    bot = _req_str(caller_bot, "caller_bot")
    gid = _req_str(args.get("group_id"), "group_id")
    message = _req_str(args.get("message"), "message")
    mentions = _opt_id_list(args.get("mention_ids"), "mention_ids")
    attach_voice = _opt_bool(args, "attach_voice_note", False)
    return _announce(events, ws, "room", store.post_to_room(
        workspace=ws, bot_id=bot, room_id=gid, message=message,
        mention_ids=mentions, attach_voice_note=attach_voice,
    ))


def manage_room(args, *, store, caller_workspace, caller_bot, is_chief=False):
    _check_dict(args, _MANAGE_ROOM_KEYS, "manage_room")
    ws = _req_str(caller_workspace, "caller_workspace")
    bot = _req_str(caller_bot, "caller_bot")
    chief = _req_host_bool(is_chief, "is_chief")
    if chief is not True:
        raise PermissionError("manage_room requires chief permission")
    action = args.get("action")
    if type(action) is not str or action not in _ROOM_ACTIONS:
        raise ValueError("action")
    if action == "create":
        name = _req_str(args.get("name"), "name", max_len=100)
        members = _opt_id_list(args.get("member_bot_ids"), "member_bot_ids")
        bulletin = _opt_str(args.get("bulletin"), "bulletin", allow_empty=True)
        return store.manage_room(
            workspace=ws, bot_id=bot, action=action, name=name,
            member_bot_ids=members, bulletin=bulletin,
        )
    rid = _req_str(args.get("room_id"), "room_id")
    name = _opt_str(args.get("name"), "name", max_len=100)
    members = _opt_id_list(args.get("member_bot_ids"), "member_bot_ids")
    bulletin = _opt_str(args.get("bulletin"), "bulletin", allow_empty=True)
    return store.manage_room(
        workspace=ws, bot_id=bot, action=action, room_id=rid,
        name=name, member_bot_ids=members, bulletin=bulletin,
    )
