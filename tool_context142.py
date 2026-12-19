"""Trusted per-turn tool context (Step 142).

The host binds this context around a conversation turn or approval resume.
Tool arguments from a model are never allowed to supply or override it.
"""
from contextlib import contextmanager
from contextvars import ContextVar

_CTX = ContextVar("fishhub_tool_context142", default=None)


@contextmanager
def bind_tool_context(**context):
    token = _CTX.set(dict(context))
    try:
        yield
    finally:
        _CTX.reset(token)


def current_tool_context():
    value = _CTX.get()
    return dict(value) if type(value) is dict else None
