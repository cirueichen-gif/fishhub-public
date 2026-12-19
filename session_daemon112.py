"""Optional single-listener host for native local clients.

Step 133: ``thread_reply`` is an optional, default-off, swappable pipeline
injected by the trusted host (an object with offer(workspace, result),
start() and stop()). It receives stored thread messages from EventApi93 and
may answer the owner through the existing conversation-turn runner. HTTP
requests can never choose the model, tools, permissions, owner or runner.
"""
from daemon_host75 import HeadlessDaemon75
from eventapi93 import EventApi93, _EventHandler
from session_auth100 import HomeSessions111


class SessionDaemon112(HeadlessDaemon75):
    def __init__(self, *, workspace, logins, log, notification_store,
                 state_provider=None, state_readers=None, rooms_path=None, allow_writes=False,
                 max_streams=8, owner_reads=True, owner_manages=True, thread_reply=None,
                 owner_approval=None, dispatch_service=None,
                 room_reply=None, memory_write=None, **options):
        if thread_reply is not None:
            if not all(callable(getattr(thread_reply, name, None))
                       for name in ("offer", "start", "stop")):
                raise ValueError("thread_reply must provide offer, start and stop")
            if getattr(thread_reply, "workspace", workspace) != workspace:
                raise ValueError("thread_reply workspace mismatch")
        self._thread_reply = thread_reply
        self._room_reply = room_reply
        if room_reply is not None:
            if not all(callable(getattr(room_reply, name, None))
                       for name in ("offer_room", "start", "stop")):
                raise ValueError("room_reply must provide offer_room, start and stop")
            if getattr(room_reply, "workspace", workspace) != workspace:
                raise ValueError("room_reply workspace mismatch")
        self._sessions = HomeSessions111(logins, workspace=workspace)
        durable_owner = (getattr(thread_reply, "durable_owner_id", None)
                         if thread_reply is not None else None)
        durable_bot = (getattr(thread_reply, "durable_bot_id", None)
                       if thread_reply is not None else None)
        self._events = EventApi93(
            workspace=workspace, log=log, authenticate=self._sessions,
            state_provider=state_provider, state_readers=state_readers, rooms_path=rooms_path,
            allow_writes=allow_writes, max_streams=max_streams, owner_reads=owner_reads,
            owner_manages=owner_manages,
            on_thread_message=(thread_reply.offer if thread_reply is not None else None),
            on_room_message=(room_reply.offer_room if room_reply is not None else None),
            durable_reply_owner=durable_owner, durable_reply_bot=durable_bot,
            owner_approval=owner_approval, dispatch_service=dispatch_service,
            memory_write=memory_write)
        super().__init__(workspace=workspace, authenticate=self._sessions,
                         notification_store=notification_store, **options)
        self._events._stop = self._stop_event

    def prepare_login(self, bot_id):
        """Trusted host only, after independent verification of bot identity."""
        if self._server is None or self._stop_event.is_set():
            raise RuntimeError("host not running")
        return self._sessions.prepare(bot_id)

    def prepare_person_login(self, person_id):
        """Trusted host only, after independent verification of the person (Step 125)."""
        if self._server is None or self._stop_event.is_set():
            raise RuntimeError("host not running")
        return self._sessions.prepare_person(person_id)

    def set_owner_passphrase(self, person_id, passphrase):
        """Trusted host only: lets the owner sign in at /api/v1/owner/login (Step 130)."""
        return self._sessions.set_owner_passphrase(person_id, passphrase)

    def _make_handler_class(self):
        legacy = super()._make_handler_class()
        events = self._events

        class Handler(legacy, _EventHandler):
            timeout = 10

            @property
            def owner(self):
                return events

            def _host_ok(self):
                values = self.headers.get_all("Host") or []
                port = self.server.server_address[1]
                return len(values) == 1 and values[0].strip().lower() in {
                    "127.0.0.1", "localhost", f"127.0.0.1:{port}", f"localhost:{port}"}

            def _read_json_dict(self, **kwargs):
                if "error_msg" in kwargs:
                    return legacy._read_json_dict(self, **kwargs)
                return _EventHandler._read_json_dict(self)

            def _dispatch(self):
                if not self._host_ok():
                    return self._send(400, {"ok": False, "error": "invalid host"})
                if self.path.startswith("/api/v1/"):
                    target = _EventHandler
                else:
                    if len(self.headers.get_all("Authorization") or []) > 1:
                        return self._send(401, {"ok": False, "error": "unauthorized"})
                    target = legacy
                return getattr(target, "do_" + self.command)(self)

            do_GET = do_POST = do_HEAD = do_OPTIONS = _dispatch
            do_PUT = do_DELETE = do_PATCH = _dispatch

        return Handler

    def start(self):
        starting_reply = self._server is None and self._thread_reply is not None
        starting_room = self._server is None and self._room_reply is not None
        if starting_room:
            self._room_reply.start()
        try:
            if starting_reply:
                self._thread_reply.start()
        except BaseException:
            if starting_room:
                self._room_reply.stop()
            raise
        if self._server is None:
            # Rotate pending codes even on a restart of the same instance.
            with self._sessions._lock:
                self._sessions._pending.clear()
        try:
            return super().start()
        except BaseException:
            if starting_reply:
                self._thread_reply.stop()
            if starting_room:
                self._room_reply.stop()
            raise

    def stop(self):
        try:
            return super().stop()
        finally:
            if self._thread_reply is not None:
                self._thread_reply.stop()
            if self._room_reply is not None:
                self._room_reply.stop()
