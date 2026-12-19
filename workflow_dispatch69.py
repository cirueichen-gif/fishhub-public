"""Host-facing workflow calls. The authenticated caller is supplied separately."""


def _text(value):
    if type(value) is not str or not value.strip() or chr(0) in value:
        raise ValueError("invalid workflow text")
    return value


def _schema(data, required, optional=()):
    if type(data) is not dict or not set(required) <= data.keys() <= set(required).union(optional):
        raise ValueError("invalid workflow fields")


def run_workflow(args, *, store, caller_bot):
    caller = _text(caller_bot)
    if type(args) is dict and "resume" in args:
        _schema(args, ("resume", "response"))
        return store.resume_workflow(caller_bot=caller, resume=_text(args["resume"]),
                                     response=_text(args["response"]))
    _schema(args, ("name",), ("args",))
    values = args.get("args", {})
    if type(values) is not dict:
        raise ValueError("invalid arguments")
    return store.run_workflow(caller_bot=caller, name=_text(args["name"]), args=values)


def workflow_edit(args, *, store, caller_bot):
    caller = _text(caller_bot)
    if type(args) is not dict:
        raise ValueError("invalid edit")
    action = _text(args.get("action"))
    fields = {"add_case": ("case", "steps"), "remove_case": ("case",),
              "set_when": ("step", "when"), "undo": ("undo",)}
    if action not in fields:
        raise ValueError("unknown edit")
    _schema(args, ("name", "action", *fields[action]),
            ("decide",) if action in ("add_case", "remove_case") else ())
    for key in ("name", "case", "step", "undo"):
        if key in args:
            _text(args[key])
    if action == "add_case" and (type(args["steps"]) is not list or not args["steps"]
                                or any(type(s) is not dict for s in args["steps"])):
        raise ValueError("invalid steps")
    return store.workflow_edit(caller_bot=caller, **args)
