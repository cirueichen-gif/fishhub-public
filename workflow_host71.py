"""Offline host adapter. Only the host supplies identity and the database map."""
from contextlib import closing, contextmanager, ExitStack
from pathlib import Path
import sqlite3

from team_gov67 import TeamGovStore
from workflow69 import WorkflowStore, _database_path, _text
from workflow_dispatch69 import run_workflow, workflow_edit


class _MemberFlow(WorkflowStore):
    def __init__(self, path, team, workspace, bot):
        self.workspace = workspace
        self.bot = bot
        super().__init__(path, team_store=team)

    @contextmanager
    def _transaction(self):
        if type(self._team_store) is not TeamGovStore or Path(self._team_store._path) != Path(self._path):
            raise PermissionError("workflow access denied")
        with super()._transaction() as db:
            if db.execute("SELECT name FROM workflow71_workspace WHERE id=1").fetchone() != (self.workspace,):
                raise PermissionError("workflow access denied")
            if not db.execute("SELECT 1 FROM fish_bots67 WHERE id=? AND deleted=0", (self.bot,)).fetchone():
                raise PermissionError("workflow access denied")
            yield db


class WorkflowHost:
    def __init__(self, databases, authenticate):
        if type(databases) is not dict or not databases or not callable(authenticate):
            raise ValueError("invalid host configuration")
        self._authenticate = authenticate
        self._stores = {}
        paths = {}
        for workspace, raw in databases.items():
            _text(workspace, 128)
            path = Path(_database_path(raw)).resolve(strict=True)
            if not path.is_file() or any(path.samefile(other) for other in paths.values()):
                raise ValueError("nonexclusive workspace database")
            paths[workspace] = path
        for workspace, path in paths.items():
            with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)) as db:
                if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='fish_bots67'").fetchone():
                    raise ValueError("team database required")
                if db.execute("SELECT 1 FROM sqlite_master WHERE name='workflow71_workspace'").fetchone():
                    marker = db.execute("SELECT name FROM workflow71_workspace WHERE id=1").fetchone()
                    if marker is not None and marker != (workspace,):
                        raise ValueError("workspace mismatch")
        stores = {w: (TeamGovStore(path), path) for w, path in paths.items()}
        # Hold all write locks until every binding has been checked.
        with ExitStack() as stack:
            for workspace, path in sorted(paths.items(), key=lambda item: item[1]):
                db = stack.enter_context(closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)))
                db.execute("PRAGMA journal_mode=PERSIST")
                stack.enter_context(db)
                db.execute("BEGIN IMMEDIATE")
                db.execute("CREATE TABLE IF NOT EXISTS workflow71_workspace (id INTEGER PRIMARY KEY CHECK(id=1), name TEXT NOT NULL)")
                db.execute("INSERT OR IGNORE INTO workflow71_workspace VALUES(1,?)", (workspace,))
                if db.execute("SELECT name FROM workflow71_workspace WHERE id=1").fetchone() != (workspace,):
                    raise ValueError("workspace mismatch")
        self._stores = stores

    def _resolve(self, context):
        try:
            identity = self._authenticate(context)
            if type(identity) is not tuple or len(identity) != 2:
                raise ValueError
            workspace, bot = identity
            team, path = self._stores[_text(workspace, 128)]
            return _MemberFlow(path, team, workspace, _text(bot, 128)), bot
        except Exception:
            raise PermissionError("workflow access denied") from None

    def save(self, context, *, name, steps, defaults):
        flow, bot = self._resolve(context)
        return flow.save_workflow(bot, name, steps, defaults)

    def call(self, context, action, args):
        flow, bot = self._resolve(context)
        if type(action) is not str or action not in ("run_workflow", "workflow_edit"):
            raise ValueError("unsupported workflow action")
        dispatch = run_workflow if action == "run_workflow" else workflow_edit
        return dispatch(args, store=flow, caller_bot=bot)
