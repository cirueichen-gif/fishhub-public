"""Persistent, declarative workflows for an authenticated offline host."""

from collections import deque
from contextlib import closing, contextmanager
import hashlib
import json
import math
import os
from pathlib import PureWindowsPath
import re
import secrets
import sqlite3
from string import Formatter
import unicodedata

from collab68 import contains_secret, validate_db_path

_MAX_JSON = 256 * 1024
_MAX_TEXT = 16384
_MAX_DEPTH = 40
_MAX_STEPS = 256
_FIELD = re.compile(r"[A-Za-z_][A-Za-z0-9_-]{0,127}")
_HANDLE = re.compile(r"[0-9a-f]{64}")
_SECRET_KEY = re.compile(
    r"password|passwd|pwd|apikey|secret|clientsecret|token|accesstoken|"
    r"refreshtoken|accesskey|privatekey|authorization|credential|credentials|密碼|金鑰|權杖|通行碼"
)
_FORMATTER = Formatter()


def _text(value, limit=_MAX_TEXT):
    if type(value) is not str or not value.strip() or len(value) > limit or "\x00" in value:
        raise ValueError("invalid workflow text")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("invalid workflow text") from None
    if contains_secret(value):
        raise ValueError("workflow credential rejected")
    return value


def _json(value):
    budget = _MAX_JSON

    def charge(amount):
        nonlocal budget
        budget -= amount
        if budget < 0:
            raise ValueError("workflow data too large")

    def visit(item, depth):
        if depth > _MAX_DEPTH:
            raise ValueError("workflow data too deep")
        charge(1)
        if type(item) is dict:
            for key, child in item.items():
                _text(key, 256)
                charge(len(key.encode("utf-8")))
                normalized = unicodedata.normalize("NFKC", key).casefold()
                normalized = "".join(char for char in normalized if char.isalnum())
                if _SECRET_KEY.fullmatch(normalized):
                    raise ValueError("workflow credential field rejected")
                visit(child, depth + 1)
        elif type(item) is list:
            for child in item:
                visit(child, depth + 1)
        elif type(item) is str:
            charge(len(item))
            if item:
                # JSON data may include whitespace strings, unlike identifiers and questions.
                if item.isspace():
                    if len(item) > _MAX_TEXT:
                        raise ValueError("invalid workflow data")
                else:
                    _text(item)
                charge(len(item.encode("utf-8")) - len(item))
        elif type(item) is int:
            if item.bit_length() > 1024:
                raise ValueError("workflow integer too large")
        elif type(item) is float:
            if not math.isfinite(item):
                raise ValueError("nonfinite workflow number")
        elif item is not None and type(item) is not bool:
            raise ValueError("invalid workflow data")

    visit(value, 0)
    encoded = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    if len(encoded.encode("utf-8")) > _MAX_JSON:
        raise ValueError("workflow data too large")
    return encoded


def _object(value):
    if type(value) is not dict:
        raise ValueError("workflow object required")
    return value


def _fields(value, required, optional=()):
    if not set(required) <= _object(value).keys() <= set(required).union(optional):
        raise ValueError("invalid workflow fields")


def _field(name):
    if not _FIELD.fullmatch(_text(name, 128)):
        raise ValueError("invalid workflow field name")
    return name


def _template_parts(template):
    _text(template)
    try:
        parts = list(_FORMATTER.parse(template))
    except ValueError:
        raise ValueError("invalid workflow template") from None
    for _, field, spec, conversion in parts:
        if field is not None:
            _field(field)
            if spec or conversion is not None:
                raise ValueError("invalid workflow template")
    return parts


def _condition(value):
    if type(value) is not bool:
        _fields(value, ("field", "equals"))
        _field(value["field"])


def _all_steps(steps):
    for step in steps:
        yield step
        if step["type"] == "decide":
            for branch in step["cases"].values():
                yield from _all_steps(branch)


def _validate_steps(steps, inputs=()):
    reserved = set(inputs)
    _json(steps)
    seen = set()

    def visit(sequence, *, branch=False):
        if type(sequence) is not list or not sequence and not branch:
            raise ValueError("workflow steps required")
        for step in sequence:
            kind = _object(step).get("type")
            if kind not in ("prompt", "decide", "emit", "tool"):
                raise ValueError("invalid workflow step type")
            required = ("id", "type", "text", "cases") if kind == "decide" else ("id", "type", "text")
            if kind == "tool":
                _fields(step, ("id", "type", "tool", "save_as"), ("args", "when"))
                if step["tool"] not in ("list_bots", "list_models"):
                    raise ValueError("unsupported workflow tool")
                args = step.get("args", {})
                _fields(args, (), ("search",) if step["tool"] == "list_models" else ())
                if "search" in args:
                    _template_parts(args["search"])
            else:
                _fields(step, required, ("when", "save_as") if kind != "emit" else ("when",))
                _template_parts(step["text"])
            if "save_as" in step:
                key = _field(step["save_as"])
                _json({key: None})
                if key in reserved:
                    raise ValueError("workflow binding conflict")
                reserved.add(key)
            step_id = _text(step["id"], 128)
            if step_id in seen or len(seen) >= _MAX_STEPS:
                raise ValueError("duplicate or excessive workflow steps")
            seen.add(step_id)
            if "when" in step:
                _condition(step["when"])
            if kind == "decide":
                cases = _object(step["cases"])
                if not cases:
                    raise ValueError("workflow decision requires a case")
                for name, children in cases.items():
                    _text(name, 256)
                    visit(children, branch=True)

    visit(steps)


def _matches(condition, params):
    if type(condition) is bool:
        return condition
    field = condition["field"]
    return field in params and json.dumps(params[field], sort_keys=True) == json.dumps(
        condition["equals"], sort_keys=True
    )


def _render(template, params):
    words = []
    length = 0
    for literal, field, _, _ in _template_parts(template):
        substitution = ""
        if field is not None:
            if field not in params:
                raise ValueError("workflow parameter missing")
            value = params[field]
            substitution = value if type(value) is str else json.dumps(value, ensure_ascii=False)
        length += len(literal) + len(substitution)
        if length > _MAX_TEXT:
            raise ValueError("rendered workflow text too large")
        words.extend((literal, substitution))
    return _text("".join(words))


def _digest(handle):
    if type(handle) is not str or not _HANDLE.fullmatch(handle):
        raise ValueError("invalid workflow handle")
    return hashlib.sha256(handle.encode("ascii")).hexdigest()


def _database_path(path):
    # Check Windows path components explicitly, even when running on POSIX.
    if isinstance(path, (str, os.PathLike)):
        raw = os.fspath(path)
        if type(raw) is str:
            windows = PureWindowsPath(raw)
            parts = windows.parts[1:] if windows.anchor else windows.parts
            if (windows.drive and not windows.root or raw.startswith(("\\\\", "//"))
                    or any(":" in part or part.rstrip(" ") == ".." or part.endswith((".", " "))
                           or PureWindowsPath(part).is_reserved() for part in parts)):
                raise ValueError("invalid workflow database path")
    return validate_db_path(path)


class WorkflowStore:
    """SQLite stores workflow revisions and hashed, single-use handles."""

    def __init__(self, path, *, team_store=None):
        self._team_store = team_store
        self._path = _database_path(path)
        with self._transaction() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS workflow69_versions (
                owner TEXT NOT NULL, name TEXT NOT NULL, version INTEGER NOT NULL,
                steps TEXT NOT NULL, defaults TEXT NOT NULL, undo_digest TEXT,
                PRIMARY KEY (owner, name, version))""")
            db.execute("""CREATE TABLE IF NOT EXISTS workflow69_pauses (
                digest TEXT PRIMARY KEY, owner TEXT NOT NULL, name TEXT NOT NULL,
                version INTEGER NOT NULL, params TEXT NOT NULL, outputs TEXT NOT NULL,
                waiting TEXT NOT NULL, remaining TEXT NOT NULL)""")

    @contextmanager
    def _transaction(self):
        with closing(sqlite3.connect(self._path, isolation_level=None, timeout=15)) as db:
            if db.execute("PRAGMA journal_mode=PERSIST").fetchone()[0].lower() != "persist":
                raise RuntimeError("workflow database requires PERSIST")
            db.execute("BEGIN IMMEDIATE")
            with db:
                yield db

    @staticmethod
    def _latest(db, owner, name):
        return db.execute("""SELECT version, steps, defaults, undo_digest FROM workflow69_versions
            WHERE owner=? AND name=? ORDER BY version DESC LIMIT 1""", (owner, name)).fetchone()

    @staticmethod
    def _insert(db, owner, name, version, steps, defaults, undo_digest=None):
        db.execute("INSERT INTO workflow69_versions VALUES (?, ?, ?, ?, ?, ?)",
                   (owner, name, version, steps, defaults, undo_digest))

    def save_workflow(self, caller_bot, name, steps, defaults):
        owner, name = _text(caller_bot, 128), _text(name, 128)
        _validate_steps(steps, _object(defaults))
        steps_json = _json(steps)
        defaults_json = _json(_object(defaults))
        with self._transaction() as db:
            current = self._latest(db, owner, name)
            version = current[0] + 1 if current else 1
            self._insert(db, owner, name, version, steps_json, defaults_json)
        return {"version": version}

    def _read_tool(self, owner, step, params):
        if self._team_store is None:
            raise ValueError("workflow team tools unavailable")
        from team_dispatch67 import list_bots, list_models
        auth = dict(store=self._team_store, caller_bot=owner)
        try:
            if step["tool"] == "list_bots":
                result = [row["name"] for row in list_bots({}, **auth)["bots"]]
            elif step["tool"] == "list_models":
                args = {k: _render(v, params) for k, v in step.get("args", {}).items()}
                result = [model for row in list_models(args, **auth)["engines"]
                          for model in row["models"]]
            else:
                raise ValueError("unsupported workflow tool")
            for item in result:
                _text(item)
            return result
        except Exception:
            raise ValueError("workflow lookup failed") from None

    def _advance(self, db, owner, name, version, steps, params, outputs, remaining):
        indexed = {step["id"]: step for step in _all_steps(steps)}
        remaining = deque(remaining)
        while remaining:
            step = indexed[remaining.popleft()]
            if not _matches(step.get("when", True), params):
                continue
            if step["type"] == "tool":
                params[step["save_as"]] = self._read_tool(owner, step, params)
                _json(params)
                continue
            rendered = _render(step["text"], params)
            if step["type"] == "emit":
                outputs.append(rendered)
                continue
            handle = secrets.token_hex(32)
            db.execute("INSERT INTO workflow69_pauses VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                       (_digest(handle), owner, name, version, _json(params), _json(outputs),
                        step["id"], _json(list(remaining))))
            result = {"status": "paused", "version": version, "step": step["id"],
                      "question": rendered, "resume": handle}
            if step["type"] == "decide":
                result["options"] = list(step["cases"])
            return result
        _json(outputs)
        return {"status": "completed", "version": version, "outputs": outputs}

    def run_workflow(self, caller_bot, name, args):
        owner, name = _text(caller_bot, 128), _text(name, 128)
        args = json.loads(_json(_object(args)))
        with self._transaction() as db:
            current = self._latest(db, owner, name)
            if current is None:
                raise ValueError("workflow unavailable")
            version, steps_json, defaults_json, _ = current
            params = json.loads(defaults_json)
            params.update(args)
            _json(params)
            steps = json.loads(steps_json)
            _validate_steps(steps, params)
            return self._advance(db, owner, name, version, steps, params, [],
                                 [step["id"] for step in steps])

    def resume_workflow(self, caller_bot, resume, response):
        owner, digest = _text(caller_bot, 128), _digest(resume)
        response = _text(response)
        with self._transaction() as db:
            paused = db.execute("""SELECT p.name, p.version, p.params, p.outputs, p.waiting,
                p.remaining, v.steps FROM workflow69_pauses AS p
                JOIN workflow69_versions AS v
                  ON v.owner=p.owner AND v.name=p.name AND v.version=p.version
                WHERE p.owner=? AND p.digest=?""", (owner, digest)).fetchone()
            if paused is None:
                raise ValueError("workflow continuation unavailable")
            name, version, params, outputs, waiting, remaining, steps = paused
            steps, remaining = json.loads(steps), json.loads(remaining)
            step = next(item for item in _all_steps(steps) if item["id"] == waiting)
            if step["type"] == "decide":
                if response not in step["cases"]:
                    raise ValueError("invalid workflow choice")
                remaining = [child["id"] for child in step["cases"][response]] + remaining
            values = json.loads(params)
            if "save_as" in step:
                values[step["save_as"]] = response
                _json(values)
            db.execute("DELETE FROM workflow69_pauses WHERE owner=? AND digest=?", (owner, digest))
            return self._advance(db, owner, name, version, steps, values,
                                 json.loads(outputs), remaining)

    def workflow_edit(self, caller_bot, name, action, **change):
        owner, name = _text(caller_bot, 128), _text(name, 128)
        _json(change)
        action = _text(action, 32)
        required = {"set_when": ("step", "when"), "add_case": ("case", "steps"),
                    "remove_case": ("case",), "undo": ("undo",)}
        if action not in required:
            raise ValueError("unknown workflow edit")
        case_edit = action in ("add_case", "remove_case")
        _fields(change, required[action], ("decide",) if case_edit else ())
        with self._transaction() as db:
            current = self._latest(db, owner, name)
            if current is None:
                raise ValueError("workflow unavailable")
            version, steps_json, defaults_json, undo_digest = current
            if action == "undo":
                if _digest(change["undo"]) != undo_digest:
                    raise ValueError("workflow undo unavailable")
                previous = db.execute("""SELECT steps, defaults FROM workflow69_versions
                    WHERE owner=? AND name=? AND version=?""", (owner, name, version - 1)).fetchone()
                self._insert(db, owner, name, version + 1, *previous)
                return {"version": version + 1}

            steps = json.loads(steps_json)
            if case_edit:
                decision_id = _text(change["decide"], 128) if "decide" in change else None
                decisions = [step for step in _all_steps(steps) if step["type"] == "decide"
                             and (decision_id is None or step["id"] == decision_id)]
                if len(decisions) != 1:
                    raise ValueError("workflow decision unavailable or ambiguous")
                cases = decisions[0]["cases"]
                name_of_case = _text(change["case"], 256)
                if action == "add_case":
                    if name_of_case in cases:
                        raise ValueError("workflow case already exists")
                    _validate_steps(change["steps"])
                    cases[name_of_case] = change["steps"]
                else:
                    if name_of_case not in cases:
                        raise ValueError("workflow case unavailable")
                    del cases[name_of_case]
            else:
                step_id = _text(change["step"], 128)
                step = next((step for step in _all_steps(steps) if step["id"] == step_id), None)
                if step is None:
                    raise ValueError("workflow step unavailable")
                step["when"] = change["when"]
            _validate_steps(steps, json.loads(defaults_json))
            handle = secrets.token_hex(32)
            self._insert(db, owner, name, version + 1, _json(steps), defaults_json, _digest(handle))
            return {"version": version + 1, "undo": handle}

