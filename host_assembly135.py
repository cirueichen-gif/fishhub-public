"""Headless reusable assembly for FishHub #40 Step 135 (no frontend).

Trusted host only: wires the existing session daemon, event log, thread store,
agent runner/approval gate, providers29 model bridge, thread reply worker,
usage ledger/receipt journal and usage context reader into one object. HTTP
callers never choose providers, models, identities, timeouts or tool policy.
If ``usage_path``/``ledger`` is omitted the host still works exactly as before
with usage accounting unmounted.
"""
from pathlib import Path

from agent_loop77 import AgentToolCatalog77, AgentTurnRunner77, ApprovalGateStore77
from daemon_host75 import NotificationStore75
from eventstream92 import EventLog92
from host_auth72 import HostLogins
from host_model134 import HostModel134
from memory_host142 import MemoryMount142
from memory_write146 import MemoryWriteMount146
from nemo_memory163 import NemoMemoryMount163
from room_reply143 import CompositeReplyWorker143, RoomReplyWorker143
from attachment_host144 import AttachmentMount144
from calendar_host147 import CalendarHostMount147
from model_security136 import (
    ModelConnectionPolicy136,
    reconcile_router_policy136,
)
from provider_host145 import (
    DEFAULT_BACKOFF_SECONDS,
    DEFAULT_MAX_BACKOFF_SECONDS,
    DEFAULT_MAX_RETRIES,
    build_offline_model145,
)
from owner_approval137 import OwnerApproval137
from session_daemon112 import SessionDaemon112
from team_gov67 import TeamGovStore
from thread_reply133 import ThreadReply133
from thread_usage135 import CallUsageRecorder135
from threads65 import ThreadRoomStore
from usage_context127 import current_context
from usage_host82 import _identity
from usage_ledger63 import UsageLedger
from workflow_host71 import WorkflowHost


class ThreadHost135:
    """Handle returned by assemble_thread_host135; start()/stop() manage lifecycle."""

    def __init__(self, *, workspace, host, worker, model, runner, store, log,
                 logins, ledger, usage, usage_path, journal_path,
                 owner_approval=None, dispatch_service=None,
                 memory_mount=None, room_worker=None, reply_worker=None,
                 memory_write=None, calendar_mount=None, mounts=None,
                 context_condenser=None, nemo_memory=None):
        self.workspace = workspace
        self.host = host
        self.worker = worker
        self.model = model
        self.runner = runner
        self.catalog = getattr(runner, "catalog", None)
        self.store = store
        self.log = log
        self.logins = logins
        self.ledger = ledger
        self.usage = usage
        self.usage_path = usage_path
        self.journal_path = journal_path
        self.connection_policy = None
        self.security_summary = None
        self.owner_approval = owner_approval
        self.dispatch_service = dispatch_service
        self.memory_mount = memory_mount
        self.memory_write = memory_write
        self.room_worker = room_worker
        self.reply_worker = reply_worker if reply_worker is not None else worker
        self.calendar_mount = calendar_mount
        self.mounts = tuple(mounts or ())
        self.context_condenser = context_condenser
        self.nemo_memory = nemo_memory
        self._resources_closed = False

    def set_owner_passphrase(self, person_id, passphrase):
        return self.host.set_owner_passphrase(person_id, passphrase)

    def start(self):
        if self.usage is not None:
            self.usage.recover()
        return self.host.start()

    def stop(self):
        result = None
        first_error = None
        try:
            result = self.host.stop()
        except BaseException as exc:
            first_error = exc
        try:
            self._close_resources()
        except BaseException as exc:
            if first_error is None:
                first_error = exc
        if first_error is not None:
            raise first_error
        return result

    def close(self):
        """Close the host and every mounted resource, in reverse mount order."""
        return self.stop()

    def _close_resources(self):
        if self._resources_closed:
            return
        self._resources_closed = True
        first_error = None
        for mount in reversed(self.mounts):
            try:
                closer = getattr(mount, "close", None)
                if callable(closer):
                    closer()
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
        if self.context_condenser is not None:
            try:
                closer = getattr(self.context_condenser, "close", None)
                if callable(closer):
                    closer()
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
        if self.nemo_memory is not None:
            try:
                closer = getattr(self.nemo_memory, "close", None)
                if callable(closer):
                    closer()
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
        if first_error is not None:
            raise first_error

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.stop()
        return False

    def recover_usage(self):
        if self.usage is None:
            return {"recovered": 0, "failed": 0}
        return self.usage.recover()

    def usage_calls(self, *, member, thread=None, room=None, turn_id=None,
                    limit=200):
        if self.ledger is None:
            return []
        return self.ledger.list_calls(
            workspace=self.workspace, member=member, thread=thread, room=room,
            turn_id=turn_id, limit=limit)

    def usage_context(self, *, member, thread):
        if self.ledger is None:
            return None
        return current_context(self.ledger._path, self.workspace, member, thread)

    def usage_failures(self):
        if self.usage is None:
            return []
        return self.usage.list_failures()

    def usage_events(self):
        if self.usage is None:
            return []
        return self.usage.list_events()

    def attach_dispatch(self, service):
        self.host._events.attach_dispatch(service)

    def attach_schedule(self, service):
        self.host._events.attach_schedule(service)
        self.dispatch_service = service
        return service


def assemble_thread_host135(
        *, workspace, owner_id, rooms_path=None, agent_path=None, events_path=None,
        logins=None, team_db=None, owner_name=None, bot_id=None, system_prompt="",
        bot_ids=None, bot_prompts=None,
        registry=None, router=None, bot_registries=None, order=None, quota=None, model_timeout=15.0,
        allow_remote=False, default_cooldown=30.0,
        allowed_remote_destinations=None, usage_path=None, ledger=None,
        journal_path=None, usage_clock=None, notifications_path=None,
        notification_store=None, catalog=None, store=None, gate=None, runner=None,
        log=None, allow_writes=True, owner_reads=True, owner_manages=True, max_streams=8,
        state_provider=None, state_readers=None, host_options=None,
         mount_owner_approval=False, owner_approval=None,
         owner_approval_clock=None, dispatch_service=None,
           memory_mount=None, memory_source=None, memory_dispatch_path=None,
           memory_clock=None, room_reply=True, room_poll_interval=0.05,
           nemo_memory=None,
           attachment_mount=None, offline_model=False,
           memory_write=False, memory_write_path=None,
           memory_write_proposals_path=None, memory_write_mount=None,
           calendar_mount=None,
           provider_stream=True,
           provider_max_retries=DEFAULT_MAX_RETRIES,
           provider_backoff_seconds=DEFAULT_BACKOFF_SECONDS,
           provider_max_backoff_seconds=DEFAULT_MAX_BACKOFF_SECONDS,
           provider_sleep=None, provider_now=None,
           mounts=None, context_condenser=None):
    """Build one headless thread reply host; returns a ThreadHost135 (not started)."""
    ws = _identity(workspace)
    if logins is None:
        if team_db is None:
            raise ValueError("logins or team_db required")
        WorkflowHost({ws: team_db}, lambda ctx: ctx)
        logins = HostLogins({ws: team_db})
    if log is None:
        if events_path is None:
            raise ValueError("events_path or log required")
        log = EventLog92(events_path)
    if store is None:
        if rooms_path is None:
            raise ValueError("rooms_path or store required")
        store = ThreadRoomStore(rooms_path)
    if catalog is None:
        catalog = AgentToolCatalog77()
    if type(memory_write) is not bool:
        raise ValueError("memory_write must be boolean")
    mount_rooms = rooms_path or getattr(store, "_path", None)
    mount_dispatch = memory_dispatch_path
    if mount_dispatch is None and mount_rooms is not None:
        mount_dispatch = Path(str(mount_rooms)).resolve().parent / "dispatch.db"
    mount_bots = bot_ids or ([bot_id] if bot_id else [])
    write_mount = memory_write_mount
    if write_mount is not None:
        if not isinstance(write_mount, MemoryWriteMount146):
            raise ValueError("memory_write_mount must be a MemoryWriteMount146")
        if write_mount.workspace != ws:
            raise ValueError("memory write mount workspace mismatch")
    elif memory_write:
        if memory_write_path is None:
            raise ValueError("memory_write_path required")
        if memory_write_proposals_path is None:
            memory_write_proposals_path = (
                Path(str(memory_write_path)).resolve().parent
                / "memory_proposals.db")
        if (mount_rooms is None or mount_dispatch is None or not mount_bots):
            raise ValueError("memory write mount requires host paths and bots")
        write_mount = MemoryWriteMount146(
            path=memory_write_path,
            proposals_path=memory_write_proposals_path,
            workspace=ws, owner_id=owner_id, bot_ids=mount_bots,
            rooms_path=mount_rooms, dispatch_path=mount_dispatch,
            clock=memory_clock)
    mount = memory_mount
    if mount is not None:
        if not isinstance(mount, MemoryMount142):
            raise ValueError("memory_mount must be a MemoryMount142")
        if mount.workspace != ws:
            raise ValueError("memory mount workspace mismatch")
    elif memory_source is not None:
        if mount_rooms is None or mount_dispatch is None or not mount_bots:
            raise ValueError("memory mount requires host paths and bots")
        mount = MemoryMount142(
            path=memory_source, workspace=ws, bot_ids=mount_bots,
            rooms_path=mount_rooms, dispatch_path=mount_dispatch,
            clock=memory_clock)
    elif write_mount is not None:
        # Step 146: approvals become searchable through the Step 142 read
        # mount over the same isolated writable store.
        if mount_rooms is None or mount_dispatch is None or not mount_bots:
            raise ValueError("memory mount requires host paths and bots")
        mount = MemoryMount142(
            path=write_mount.path, workspace=ws, bot_ids=mount_bots,
            rooms_path=mount_rooms, dispatch_path=mount_dispatch,
            clock=memory_clock)
    if mount is not None and write_mount is not None:
        if Path(str(mount.path)).resolve() != Path(write_mount.path).resolve():
            raise ValueError("memory mounts must share store")
    if mount is not None and not mount.registered:
        mount.register_tools(catalog)
    if write_mount is not None and not write_mount.registered:
        write_mount.register_tools(catalog)
    if nemo_memory is not None:
        if not isinstance(nemo_memory, NemoMemoryMount163):
            raise ValueError("nemo_memory must be a NemoMemoryMount163")
        if nemo_memory.workspace != ws:
            raise ValueError("nemo memory workspace mismatch")
        if not nemo_memory.registered:
            nemo_memory.register_tools(catalog)
    if attachment_mount is not None:
        if not isinstance(attachment_mount, AttachmentMount144):
            raise ValueError("attachment_mount must be an AttachmentMount144")
        if attachment_mount.workspace != ws:
            raise ValueError("attachment mount workspace mismatch")
        if not attachment_mount.registered:
            attachment_mount.register_tools(catalog)
    if calendar_mount is not None:
        if not isinstance(calendar_mount, CalendarHostMount147):
            raise ValueError("calendar_mount must be a CalendarHostMount147")
        if calendar_mount.workspace != ws:
            raise ValueError("calendar mount workspace mismatch")
        if not calendar_mount.registered:
            calendar_mount.register_tools(catalog)
    if mounts is None:
        mount_list = []
    elif type(mounts) in (list, tuple):
        mount_list = list(mounts)
    else:
        raise ValueError("mounts must be a list or tuple")
    for mount in mount_list:
        if getattr(mount, "workspace", None) != ws:
            raise ValueError("mount workspace mismatch")
        if not callable(getattr(mount, "register_tools", None)):
            raise ValueError("mount must provide register_tools")
    try:
        for mount in mount_list:
            mount.register_tools(catalog)
    except BaseException:
        for mount in reversed(mount_list):
            try:
                closer = getattr(mount, "close", None)
                if callable(closer):
                    closer()
            except Exception:
                pass
        raise
    if gate is None:
        if agent_path is None:
            raise ValueError("agent_path or gate required")
        gate = ApprovalGateStore77(agent_path)
    if runner is None:
        runner = AgentTurnRunner77(
            gate, catalog, events=log, context_condenser=context_condenser)
    elif context_condenser is not None:
        existing = getattr(runner, "context_condenser", None)
        if existing is None:
            try:
                runner.context_condenser = context_condenser
            except Exception:
                raise ValueError(
                    "runner does not accept context_condenser") from None
        elif existing is not context_condenser:
            raise ValueError("runner context_condenser mismatch")
    if ledger is None and usage_path is not None:
        ledger = UsageLedger(usage_path)
    usage = None
    if ledger is not None:
        if not callable(getattr(ledger, "record", None)):
            raise ValueError("ledger must provide record")
        if usage_path is None:
            usage_path = getattr(ledger, "_path", None)
        if journal_path is None:
            if usage_path is None:
                raise ValueError("journal_path required when ledger has no path")
            journal_path = Path(str(usage_path) + ".calls135.sqlite")
        usage = CallUsageRecorder135(
            workspace=ws, ledger=ledger, journal=journal_path, clock=usage_clock)
    host_policy = ModelConnectionPolicy136(
        allow_remote=allow_remote,
        allowed_remote_destinations=allowed_remote_destinations)
    host_policy.validate_configuration()
    if router is not None and bot_registries is not None:
        raise ValueError("router and bot_registries are mutually exclusive")
    if type(offline_model) is not bool:
        raise ValueError("offline_model must be boolean")
    if offline_model and (router is not None or registry is not None
                          or bot_registries is not None):
        raise ValueError("offline_model cannot be combined with providers")
    if offline_model:
        targets = list(bot_ids) if bot_ids else ([bot_id] if bot_id else [])
        if not targets:
            raise ValueError("offline model requires bot id configuration")
        policy = host_policy
        model = build_offline_model145(targets, on_call=usage)
    elif router is not None:
        policy = reconcile_router_policy136(router, host_policy)
        model = HostModel134(router, timeout=model_timeout, on_call=usage)
    elif bot_registries is not None:
        from model_settings140 import build_per_bot_model140
        policy = host_policy
        model = build_per_bot_model140(
            bot_registries, timeout=model_timeout,
            allow_remote=allow_remote,
            allowed_remote_destinations=list(policy.allowed_destinations),
            default_cooldown=default_cooldown, on_call=usage, policy=policy,
            stream=provider_stream, max_retries=provider_max_retries,
            backoff_seconds=provider_backoff_seconds,
            max_backoff_seconds=provider_max_backoff_seconds,
            sleep=provider_sleep, now_fn=provider_now)
    elif registry is not None:
        policy = host_policy
        model = HostModel134.from_registry(
            registry, order=order, quota=quota, timeout=model_timeout,
            allow_remote=allow_remote, default_cooldown=default_cooldown,
            allowed_remote_destinations=list(policy.allowed_destinations),
            on_call=usage)
    else:
        raise ValueError("registry or router required")
    worker_extra = {"max_items": 1000} if context_condenser is not None else {}
    system_context_fn = (
        nemo_memory.system_context if nemo_memory is not None else None)
    worker = ThreadReply133(
        workspace=ws, store=store, runner=runner, model_fn=model,
        owner_id=owner_id, events=log, bot_id=bot_id, bot_ids=bot_ids,
        bot_prompts=bot_prompts,
        system_prompt=system_prompt, owner_name=owner_name,
        system_context_fn=system_context_fn, **worker_extra)
    if notification_store is None:
        if notifications_path is None:
            base = None
            for candidate in (events_path, rooms_path, agent_path,
                              getattr(store, "_path", None)):
                if candidate is not None:
                    base = Path(str(candidate)).resolve().parent
                    break
            if base is None:
                raise ValueError("notifications_path required")
            notifications_path = base / "notifications135.db"
        notification_store = NotificationStore75(notifications_path)
    room_worker = None
    if room_reply and (bot_id is not None or bot_ids):
        room_worker = RoomReplyWorker143(
            workspace=ws, store=store, runner=runner, model_fn=model,
            owner_id=owner_id, bot_id=bot_id, bot_ids=bot_ids,
            bot_prompts=bot_prompts, system_prompt=system_prompt,
            owner_name=owner_name, events=log,
            notification_store=notification_store,
            poll_interval=room_poll_interval,
            system_context_fn=system_context_fn, **worker_extra)
    reply_worker = worker
    if room_worker is not None:
        reply_worker = CompositeReplyWorker143(worker, room_worker)
    approval_module = owner_approval
    if approval_module is None and mount_owner_approval:
        clock = (owner_approval_clock if owner_approval_clock is not None
                 else usage_clock)
        approval_module = OwnerApproval137(
            workspace=ws, gate=gate, worker=reply_worker, store=store,
            owner_id=owner_id, ledger=ledger, clock=clock)
    host = SessionDaemon112(
        workspace=ws, logins=logins, log=log, notification_store=notification_store,
        state_provider=state_provider, state_readers=state_readers,
        rooms_path=rooms_path if rooms_path is not None else store._path,
        allow_writes=allow_writes, max_streams=max_streams,
        owner_reads=owner_reads, owner_manages=owner_manages, thread_reply=worker,
        room_reply=room_worker,
        owner_approval=approval_module,
        memory_write=write_mount,
        dispatch_service=dispatch_service,
        **(host_options or {}))
    result = ThreadHost135(
        workspace=ws, host=host, worker=worker, model=model, runner=runner,
        store=store, log=log, logins=logins, ledger=ledger, usage=usage,
        usage_path=usage_path, journal_path=journal_path,
        owner_approval=approval_module, dispatch_service=dispatch_service,
        memory_mount=mount, room_worker=room_worker, reply_worker=reply_worker,
        memory_write=write_mount, calendar_mount=calendar_mount,
        mounts=mount_list, context_condenser=context_condenser,
        nemo_memory=nemo_memory)
    result.attachment_mount = attachment_mount
    result.offline_model = offline_model
    result.connection_policy = policy
    result.security_summary = policy.summary()
    return result
