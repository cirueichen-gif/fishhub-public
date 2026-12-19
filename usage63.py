"""Host binds both readers to the authenticated workspace and bot before dispatch."""
def usage_limits(args, *, subscription, bot):
    if type(args) is not dict:
        raise ValueError("arguments")
    scope = args.get("scope", "subscription")
    if type(scope) is not str:
        raise ValueError("scope")
    if scope == "subscription":
        if args.keys() - {"scope"}:
            raise ValueError("subscription arguments")
        return subscription(scope=scope)
    if scope != "bot" or args.keys() - {"scope", "period", "thread"}:
        raise ValueError("bot arguments")
    period = args.get("period", "today")
    if type(period) is not str or period not in ("today", "month"):
        raise ValueError("period")
    if "thread" in args and (type(args["thread"]) is not str or args["thread"] != "this"):
        raise ValueError("thread")
    return bot(scope=scope, period=period, **({"thread": "this"} if "thread" in args else {}))
