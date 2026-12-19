"""Optional single-workspace host. Construct afresh on every process start.
Trusted routing policy and model resolver must agree. Keep the recipient
roster (including retired recipients pending recovery), stable job IDs,
one dedicated steps DB per workspace, and durable inbox/journal/ledger.
Reconciliation repairs accounting only, never replays uncertain work.
"""
from daemon_host75 import HeadlessDaemon75
from inbox85 import Inbox
from usage_host82 import _identity


def bind_inbox_worker(registry, steps, quota, bindings, resolve, *,
                      workspace, recipients, route, inbox, journal, ledger, **options):
    _identity(workspace)
    if not callable(route) or not callable(resolve):
        raise ValueError("trusted routing and resolver required")
    if isinstance(recipients, (str, bytes)):
        raise ValueError("expected recipient list")
    names = tuple(_identity(name) for name in recipients)
    if not names or len(set(names)) != len(names):
        raise ValueError("empty or duplicate recipient list")

    # Binding performs recovery even if the queue is empty on restart.
    workers = {}
    for name in names:
        box = Inbox(inbox, workspace, name)
        workers[name] = box.bind(registry, steps, quota, bindings, resolve,
                                 journal=journal, ledger=ledger, **options)

    def execute(job, version):
        recipient = _identity(route(_identity(job)))
        if recipient not in workers:
            raise ValueError("unregistered recipient")
        return workers[recipient](job, version)

    return execute


def inbox_daemon(*, workspace, hub_path, worker, authenticate=None, notification_store,
                 session_log=None, state_readers=None, rooms_path=None,
                 allow_writes=False, max_streams=8,
                 state_members_path=None, state_approvals_path=None,
                 poll_interval=0.05, **worker_config):
    """Return an unstarted headless daemon after all receipt checks succeed."""
    if session_log is not None:
        from session_daemon112 import SessionDaemon112
        from daemon_host75 import HostLogins75
        from eventstream92 import EventLog92
        if authenticate is not None or not isinstance(session_log, EventLog92):
            raise ValueError("session mode requires EventLog92 and no external authentication")
        state_provider = None
        if state_readers is not None:
            from home_state94 import home_state
            from functools import partial
            if type(state_readers) not in (tuple, list):
                raise ValueError("expected state reader list")
            state_readers = tuple(_identity(bot) for bot in state_readers)
            if not state_readers or len(set(state_readers)) != len(state_readers):
                raise ValueError("empty or duplicate state readers")
            state_provider = partial(home_state, workspace=workspace, hub_path=hub_path,
                                     members_path=state_members_path,
                                     approvals_path=state_approvals_path,
                                     rooms_path=rooms_path)
        logins = HostLogins75({workspace: hub_path})
    else:
        if (rooms_path is not None or state_members_path is not None
                or state_approvals_path is not None or allow_writes or max_streams != 8):
            raise ValueError("session mode required for rooms and state paths")
        if state_readers is not None:
            raise ValueError("state readers require session mode")
        if not callable(authenticate):
            raise ValueError("authentication required")
    execute = bind_inbox_worker(workspace=workspace, **worker_config)
    if session_log is not None:
        return SessionDaemon112(workspace=workspace, hub_path=hub_path,
                                state_provider=state_provider, state_readers=state_readers,
                                rooms_path=rooms_path, allow_writes=allow_writes,
                                max_streams=max_streams,
                                logins=logins, log=session_log, worker=_identity(worker),
                                execute=execute, notification_store=notification_store,
                                poll_interval=poll_interval)
    return HeadlessDaemon75(workspace=workspace, hub_path=hub_path,
                            worker=_identity(worker), execute=execute,
                            authenticate=authenticate, notification_store=notification_store,
                            poll_interval=poll_interval)
