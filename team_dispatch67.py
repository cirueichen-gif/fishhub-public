"""Trusted-host dispatch & schema validation for Step 67 team/bot/model/settings governance."""

_LIST_MODELS_KEYS = frozenset({"search"})
_PROPOSE_MODEL_KEYS = frozenset({"for_bot_id", "model_selection", "reason"})
_PROPOSE_PROFILE_KEYS = frozenset(
    {
        "browserProfile",
        "cwd",
        "description",
        "for_bot_id",
        "name",
        "notifications",
        "picture",
        "reason",
        "soul",
        "speakReplies",
        "title",
    }
)
_PROFILE_MUTABLE_KEYS = frozenset(
    {
        "browserProfile",
        "cwd",
        "description",
        "name",
        "notifications",
        "picture",
        "soul",
        "speakReplies",
        "title",
    }
)
_CREATE_BOT_KEYS = frozenset({"copy_from_bot_id", "cwd", "instructions", "modelSelection", "name", "role"})
_PROPOSE_TEAM_KEYS = frozenset({"newTeams", "operations", "reason"})
_PROPOSE_DELETE_KEYS = frozenset({"bot_id", "reason"})
_APP_SETTINGS_KEYS = frozenset({"action", "card", "id", "index", "path", "query", "reason", "steps", "theme", "value"})
_MODEL_SELECTION_KEYS = frozenset({"instanceId", "model", "effort"})

_APP_ACTIONS = frozenset(
    {
        "find",
        "get",
        "set",
        "show_card",
        "places",
        "about",
        "doctor",
        "theme",
        "set_theme",
        "add_theme_asset",
        "theme_history",
        "undo_theme",
    }
)
_CARDS = frozenset({"other-computers", "ai-sign-in"})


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


def _opt_bool(value, field):
    if value is None:
        return None
    if type(value) is not bool:
        raise ValueError(field)
    return value


def _opt_pos_int(value, field):
    if value is None:
        return None
    if type(value) is not int or value <= 0:
        raise ValueError(field)
    return value


def _check_dict(args, allowed, label):
    if type(args) is not dict:
        raise ValueError(label)
    if any(type(k) is not str for k in args) or args.keys() - allowed:
        raise ValueError(label + " keys")


def _validate_model_selection(sel):
    _check_dict(sel, _MODEL_SELECTION_KEYS, "model_selection")
    inst = _req_str(sel.get("instanceId"), "instanceId")
    model = _req_str(sel.get("model"), "model")
    effort = _opt_str(sel.get("effort"), "effort")
    out = {"instanceId": inst, "model": model}
    if effort is not None:
        out["effort"] = effort
    return out


def list_models(args, *, store, caller_bot=None):
    _check_dict(args, _LIST_MODELS_KEYS, "list_models")
    caller = _opt_str(caller_bot, "caller_bot")
    search = _opt_str(args.get("search"), "search")
    return store.list_models(caller_bot=caller, search=search)


def propose_model(args, *, store, caller_bot, is_chief=False, is_person=False, require_approval=False):
    _check_dict(args, _PROPOSE_MODEL_KEYS, "propose_model")
    caller = _req_str(caller_bot, "caller_bot")
    chief = _req_host_bool(is_chief, "is_chief")
    person = _req_host_bool(is_person, "is_person")
    req_app = _req_host_bool(require_approval, "require_approval")
    for_bot = _opt_str(args.get("for_bot_id"), "for_bot_id")
    if for_bot is not None and for_bot != caller and not (chief or person):
        raise PermissionError("only chief or person can propose model for another bot")
    sel = _validate_model_selection(args.get("model_selection"))
    reason = _req_str(args.get("reason"), "reason")
    return store.propose_model(is_chief=chief, is_person=person,
        caller_bot=caller,
        for_bot_id=for_bot or caller,
        model_selection=sel,
        reason=reason,
        require_approval=req_app,
    )


def list_bots(args, *, store, caller_bot=None):
    _check_dict(args, frozenset(), "list_bots")
    caller = _opt_str(caller_bot, "caller_bot")
    return store.list_bots(caller_bot=caller)


def create_bot(args, *, store, caller_bot, is_chief=False, is_person=False):
    _check_dict(args, _CREATE_BOT_KEYS, "create_bot")
    caller = _req_str(caller_bot, "caller_bot")
    chief = _req_host_bool(is_chief, "is_chief")
    person = _req_host_bool(is_person, "is_person")
    if not (chief or person):
        raise PermissionError("chief of staff or person required")
    name = _req_str(args.get("name"), "name", max_len=100)
    role = _opt_str(args.get("role"), "role")
    instructions = _opt_str(args.get("instructions"), "instructions")
    cwd = _opt_str(args.get("cwd"), "cwd")
    copy_from = _opt_str(args.get("copy_from_bot_id"), "copy_from_bot_id")
    ms_raw = args.get("modelSelection")
    ms = _validate_model_selection(ms_raw) if ms_raw is not None else None
    return store.create_bot(is_chief=chief, is_person=person,
        caller_bot=caller,
        name=name,
        role=role,
        instructions=instructions,
        cwd=cwd,
        model_selection=ms,
        copy_from_bot_id=copy_from,
    )


def propose_profile(args, *, store, caller_bot, is_chief=False, is_person=False, require_approval=False):
    _check_dict(args, _PROPOSE_PROFILE_KEYS, "propose_profile")
    caller = _req_str(caller_bot, "caller_bot")
    chief = _req_host_bool(is_chief, "is_chief")
    person = _req_host_bool(is_person, "is_person")
    req_app = _req_host_bool(require_approval, "require_approval")
    for_bot = _opt_str(args.get("for_bot_id"), "for_bot_id")
    if for_bot is not None and for_bot != caller and not (chief or person):
        raise PermissionError("only chief or person can update another bot profile")
    reason = _req_str(args.get("reason"), "reason")
    updates = {}
    if "name" in args:
        updates["name"] = _req_str(args["name"], "name", max_len=100)
    if "title" in args:
        updates["title"] = _req_str(args["title"], "title")
    if "description" in args:
        updates["description"] = _req_str(args["description"], "description")
    if "soul" in args:
        updates["soul"] = _req_str(args["soul"], "soul")
    if "cwd" in args:
        updates["cwd"] = _req_str(args["cwd"], "cwd")
    if "picture" in args:
        updates["picture"] = _req_str(args["picture"], "picture")
    if "browserProfile" in args:
        updates["browserProfile"] = _req_str(args["browserProfile"], "browserProfile", max_len=100)
    if "notifications" in args:
        updates["notifications"] = _req_host_bool(args["notifications"], "notifications")
    if "speakReplies" in args:
        updates["speakReplies"] = _req_host_bool(args["speakReplies"], "speakReplies")
    if not (updates.keys() & _PROFILE_MUTABLE_KEYS):
        raise ValueError("at least one profile field is required")
    return store.propose_profile(is_chief=chief, is_person=person,
        caller_bot=caller,
        for_bot_id=for_bot or caller,
        updates=updates,
        reason=reason,
        require_approval=req_app,
    )


def propose_bot_deletion(args, *, store, caller_bot, is_chief=False, is_person=False, require_approval=False):
    _check_dict(args, _PROPOSE_DELETE_KEYS, "propose_bot_deletion")
    caller = _req_str(caller_bot, "caller_bot")
    chief = _req_host_bool(is_chief, "is_chief")
    person = _req_host_bool(is_person, "is_person")
    req_app = _req_host_bool(require_approval, "require_approval")
    if not (chief or person):
        raise PermissionError("chief of staff or person required")
    bot_id = _req_str(args.get("bot_id"), "bot_id")
    reason = _req_str(args.get("reason"), "reason")
    if bot_id == caller:
        raise ValueError("cannot delete self")
    return store.propose_bot_deletion(is_chief=chief, is_person=person,
        caller_bot=caller,
        bot_id=bot_id,
        reason=reason,
        require_approval=req_app,
    )


def list_team_setup(args, *, store, caller_bot, is_chief=False, is_person=False):
    _check_dict(args, frozenset(), "list_team_setup")
    _req_str(caller_bot, "caller_bot")
    chief = _req_host_bool(is_chief, "is_chief")
    person = _req_host_bool(is_person, "is_person")
    if not (chief or person):
        raise PermissionError("chief of staff or person required")
    return store.list_team_setup(is_chief=chief, is_person=person,)


def list_team_library(args, *, store, caller_bot, is_chief=False, is_person=False):
    _check_dict(args, frozenset(), "list_team_library")
    _req_str(caller_bot, "caller_bot")
    chief = _req_host_bool(is_chief, "is_chief")
    person = _req_host_bool(is_person, "is_person")
    if not (chief or person):
        raise PermissionError("chief of staff or person required")
    return store.list_team_library(is_chief=chief, is_person=person,)


def propose_team_setup(args, *, store, caller_bot, is_chief=False, is_person=False, require_approval=False):
    _check_dict(args, _PROPOSE_TEAM_KEYS, "propose_team_setup")
    caller = _req_str(caller_bot, "caller_bot")
    chief = _req_host_bool(is_chief, "is_chief")
    person = _req_host_bool(is_person, "is_person")
    req_app = _req_host_bool(require_approval, "require_approval")
    if not (chief or person):
        raise PermissionError("chief of staff or person required")
    reason = _req_str(args.get("reason"), "reason")
    ops = args.get("operations")
    if type(ops) is not list or not ops or any(type(op) is not dict for op in ops):
        raise ValueError("operations")
    new_teams = args.get("newTeams")
    if new_teams is not None:
        if type(new_teams) is not list or any(type(t) is not str or not t.strip() or len(t) > 60 or "\x00" in t for t in new_teams):
            raise ValueError("newTeams")
    return store.propose_team_setup(is_chief=chief, is_person=person,
        caller_bot=caller,
        operations=ops,
        new_teams=new_teams or [],
        reason=reason,
        require_approval=req_app,
    )


def app_settings(args, *, store, caller_bot=None, is_chief=False, is_person=False):
    _check_dict(args, _APP_SETTINGS_KEYS, "app_settings")
    caller = _opt_str(caller_bot, "caller_bot")
    chief = _req_host_bool(is_chief, "is_chief")
    person = _req_host_bool(is_person, "is_person")
    action = args.get("action")
    if type(action) is not str or action not in _APP_ACTIONS:
        raise ValueError("action")
    setting_id = _opt_str(args.get("id"), "id", max_len=80)
    query = _opt_str(args.get("query"), "query")
    value = _opt_str(args.get("value"), "value") if "value" in args and args["value"] is not None else None
    reason = _opt_str(args.get("reason"), "reason")
    theme = _opt_str(args.get("theme"), "theme")
    path = _opt_str(args.get("path"), "path")
    card = args.get("card")
    if card is not None and (type(card) is not str or card not in _CARDS):
        raise ValueError("card")
    index = args.get("index")
    if index is not None and (type(index) is not int or index < 0):
        raise ValueError("index")
    steps = _opt_pos_int(args.get("steps"), "steps")
    if action in ("set", "set_theme", "add_theme_asset", "undo_theme") and not (chief or person):
        raise PermissionError("chief of staff or person required")
    if action == "get" and setting_id is None:
        raise ValueError("id")
    if action == "set" and (setting_id is None or value is None):
        raise ValueError("id and value")
    if action == "show_card" and card is None:
        raise ValueError("card")
    if action == "set_theme" and theme is None:
        raise ValueError("theme")
    if action == "add_theme_asset" and path is None:
        raise ValueError("path")
    return store.app_settings(is_chief=chief, is_person=person,
        action=action,
        caller_bot=caller,
        setting_id=setting_id,
        query=query,
        value=value,
        reason=reason,
        theme=theme,
        path=path,
        card=card,
        index=index,
        steps=steps,
    )
