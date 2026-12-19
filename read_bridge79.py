"""Optional bridge from a browser snapshot to a work-queue task result.

Only an explicitly successful, complete (non-truncated) read whose downstream
consumer explicitly confirms with ``True`` counts as completion.  Any other
result leaves the job ``unknown`` so dependent jobs are not released and a
restart never replays it.
"""


def complete_read(session, consume):
    """Read one snapshot and pass it to ``consume`` only when it is complete.

    ``session.browser_read()`` must return a plain ``dict`` with ``ok`` set to
    the boolean ``True``, ``truncated`` set to the boolean ``False``, and
    ``text`` a plain ``str``.  ``consume(text)`` receives the complete snapshot
    and must return the singleton ``True`` to confirm downstream acceptance.
    Exceptions raised by ``browser_read`` or ``consume`` propagate unchanged so
    a caller such as ``worker53.run_once`` records ``unknown`` instead of
    treating the work as done.
    """
    result = session.browser_read()
    if (type(result) is not dict or result.get('ok') is not True
            or result.get('truncated') is not False or type(result.get('text')) is not str):
        return False
    return consume(result['text']) is True
