"""Trusted-host dispatch & strict schema validation for trigger, trigger_info, delete_trigger."""

_TRIGGER_ACTIONS = frozenset({"create", "update", "pause", "resume", "run_now"})
_INFO_ACTIONS = frozenset({"list", "events", "script"})
_WHEN_KINDS = frozenset({"schedule", "app_event", "webhook", "limit_reset"})
_SCHEDULE_TYPES = frozenset({"once", "interval", "daily", "weekly", "cron"})
_WEEKDAYS = frozenset(
    {"monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"}
)
_FILTER_KEYS = frozenset({"from", "contains", "subject_contains", "label"})
_SCHEDULE_KEYS = frozenset({
    "type", "at", "every_minutes", "time", "weekdays", "expression",
    "timeZone", "starts_at", "ends_at", "never_ends", "every_day",
    "all_day", "window_start", "window_end",
})
_TRIGGER_KEYS = frozenset({
    "action", "trigger_id", "for_bot_id", "name", "instructions", "when",
    "schedule", "app", "event", "event_config", "filter",
    "webhook_event_types", "webhook_payload_filter",
    "engine", "account", "repeat",
    "overlap", "continuity", "same_conversation", "run_on", "run_on_startup",
    "timeout_minutes", "clear_timeout", "script", "script_args", "clear_script",
})
_INFO_KEYS = frozenset({"action", "trigger_id", "search", "app", "for_bot_id", "include_address"})
_DELETE_KEYS = frozenset({"trigger_id", "for_bot_id"})


def _req_str(value, field):
    if type(value) is not str or not value.strip():
        raise ValueError(field)
    return value


def _opt_str(value, field):
    if value is not None and (type(value) is not str or not value.strip()):
        raise ValueError(field)
    return value


def _resolve_target(args, caller_bot, is_supervisor):
    caller = _req_str(caller_bot, "caller_bot")
    target = _opt_str(args.get("for_bot_id"), "for_bot_id")
    if target is None or target == caller:
        return caller
    if is_supervisor is not True:
        raise PermissionError("for_bot_id requires supervisor permission")
    return target


def _check_dict(args, allowed, label):
    if type(args) is not dict:
        raise ValueError(label)
    if any(type(k) is not str for k in args) or args.keys() - allowed:
        raise ValueError(label + " keys")


def _validate_schedule(sched):
    _check_dict(sched, _SCHEDULE_KEYS, "schedule")
    stype = sched.get("type")
    if type(stype) is not str or stype not in _SCHEDULE_TYPES:
        raise ValueError("schedule.type")
    if "weekdays" in sched:
        wds = sched["weekdays"]
        if type(wds) is not list or not wds or any(type(w) is not str or w not in _WEEKDAYS for w in wds):
            raise ValueError("schedule.weekdays")
    if "every_minutes" in sched:
        em = sched["every_minutes"]
        if type(em) is not int or not 1 <= em <= 525600:
            raise ValueError("schedule.every_minutes")


def _validate_create_or_update(args, is_create):
    if "name" in args:
        name = _req_str(args["name"], "name")
        if len(name) > 80:
            raise ValueError("name")
    elif is_create:
        raise ValueError("name")
    if "instructions" in args:
        _req_str(args["instructions"], "instructions")
    elif is_create:
        raise ValueError("instructions")
    if "overlap" in args and args["overlap"] not in ("skip", "queue"):
        raise ValueError("overlap")
    if "run_on" in args and args["run_on"] not in ("maus", "box"):
        raise ValueError("run_on")
    if "repeat" in args and args["repeat"] not in ("once", "every_reset"):
        raise ValueError("repeat")
    if "timeout_minutes" in args:
        tm = args["timeout_minutes"]
        if type(tm) is not int or not 1 <= tm <= 1440:
            raise ValueError("timeout_minutes")
    for bfield in ("continuity", "same_conversation", "run_on_startup", "clear_timeout", "clear_script"):
        if bfield in args and type(args[bfield]) is not bool:
            raise ValueError(bfield)
    if "filter" in args:
        _check_dict(args["filter"], _FILTER_KEYS, "filter")
        for k, v in args["filter"].items():
            _req_str(v, "filter." + k)
    if "webhook_event_types" in args:
        wet = args["webhook_event_types"]
        if type(wet) is not list or len(wet) > 20 or any(type(x) is not str or not x.strip() for x in wet):
            raise ValueError("webhook_event_types")
    if "webhook_payload_filter" in args:
        wpf = args["webhook_payload_filter"]
        if type(wpf) is not dict or len(wpf) > 10 or any(type(k) is not str or type(v) is not str for k, v in wpf.items()):
            raise ValueError("webhook_payload_filter")
    if "schedule" in args:
        _validate_schedule(args["schedule"])


def trigger(args, *, store, caller_workspace, caller_bot, is_supervisor=False):
    _check_dict(args, _TRIGGER_KEYS, "trigger")
    ws = _req_str(caller_workspace, "caller_workspace")
    target = _resolve_target(args, caller_bot, is_supervisor)
    action = args.get("action")
    if type(action) is not str or action not in _TRIGGER_ACTIONS:
        raise ValueError("action")
    if action == "create":
        when = args.get("when")
        if type(when) is not str or when not in _WHEN_KINDS:
            raise ValueError("when")
        _validate_create_or_update(args, is_create=True)
        return store.create(workspace=ws, bot_id=target, spec=dict(args))
    tid = _req_str(args.get("trigger_id"), "trigger_id")
    if action in ("pause", "resume", "run_now"):
        if args.keys() - {"action", "trigger_id", "for_bot_id"}:
            raise ValueError("unexpected action fields")
        return getattr(store, action)(workspace=ws, bot_id=target, trigger_id=tid)
    _validate_create_or_update(args, is_create=False)
    return store.update(workspace=ws, bot_id=target, trigger_id=tid, patch=dict(args))


def trigger_info(args, *, store, caller_workspace, caller_bot, is_supervisor=False, events_catalog=None):
    _check_dict(args, _INFO_KEYS, "trigger_info")
    ws = _req_str(caller_workspace, "caller_workspace")
    target = _resolve_target(args, caller_bot, is_supervisor)
    action = args.get("action")
    if type(action) is not str or action not in _INFO_ACTIONS:
        raise ValueError("action")
    if action == "script":
        return {
            "contract": "precheck_script",
            "returns_none_to_skip": True,
            "cost_when_none": 0,
            "wake_shape": {"send": {"prompt": "<non-empty str>"}},
        }
    if action == "events":
        app = _opt_str(args.get("app"), "app")
        if events_catalog is None:
            return {"configured": False, "events": []}
        rows = [e for e in events_catalog if app is None or e.get("app") == app]
        return {"configured": True, "events": rows}
    include_address = args.get("include_address", False)
    if type(include_address) is not bool:
        raise ValueError("include_address")
    return store.list_triggers(
        workspace=ws,
        bot_id=target,
        trigger_id=_opt_str(args.get("trigger_id"), "trigger_id"),
        search=_opt_str(args.get("search"), "search"),
        include_address=include_address,
    )


def delete_trigger(args, *, store, caller_workspace, caller_bot, is_supervisor=False):
    _check_dict(args, _DELETE_KEYS, "delete_trigger")
    ws = _req_str(caller_workspace, "caller_workspace")
    target = _resolve_target(args, caller_bot, is_supervisor)
    tid = _req_str(args.get("trigger_id"), "trigger_id")
    return store.delete(workspace=ws, bot_id=target, trigger_id=tid)
