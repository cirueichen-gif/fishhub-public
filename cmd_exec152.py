"""Stateless, workspace-scoped command execution mount (FishHub Step 152).

Python standard library only (plus local stdlib-only FishHub modules). Each
call starts a fresh subprocess tree through
``proc_tree152.spawn_process_tree`` (Windows Job Object with
KILL_ON_JOB_CLOSE / POSIX process group), with a timeout, an environment
allowlist, a bounded output buffer, credential redaction and a three-tier
command policy:

    Tier 0  auto_allow   read-only commands run without a human prompt
    Tier 1  ask_approval write/network/unknown commands use the existing
                         agent_loop77 approval gate (requires_approval=True)
    Tier 2  hard_deny    destructive/system/secret-exfiltration commands are
                         rejected before any process is spawned

The tool is ``shell_run`` and is registered through
``ShellMount152.register_tools`` using only the standard ``catalog.register``
parameters. ``precheck`` returns ``{"requires_approval": false}`` for Tier 0,
``true`` for Tier 1 and ``{"ok": false, "code": "hard_denied"}`` for Tier 2,
so AgentTurnRunner77 keeps using its one existing approval gate.
"""
from __future__ import annotations

import codecs
from dataclasses import dataclass
import os
from pathlib import Path
import re
import subprocess
import threading
import time

from proc_tree152 import spawn_process_tree
from providers29 import redact_secrets

MAX_COMMAND_CHARS = 8000
MAX_ARGV_ITEMS = 128
MAX_ARG_CHARS = 2000
MAX_CWD_CHARS = 512
DEFAULT_TIMEOUT_SECONDS = 10.0
MIN_TIMEOUT_SECONDS = 0.05
MAX_TIMEOUT_SECONDS = 60.0
DEFAULT_MAX_OUTPUT_CHARS = 4000
MIN_OUTPUT_CHARS = 16
MAX_OUTPUT_CHARS = 200000
_REDACT_SLACK_CHARS = 4096
TRUNCATION_MARKER = "\n...[truncated]"

# Only these environment variables are copied from the host environment.
# Credentials/keys/tokens are never on this list.
ENV_ALLOWLIST = frozenset({
    "PATH", "PATHEXT", "SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "COMSPEC",
    "OS", "HOME", "USERPROFILE", "HOMEDRIVE", "HOMEPATH", "TEMP", "TMP",
    "LANG", "LC_ALL", "LC_CTYPE", "TERM", "PYTHONIOENCODING", "PYTHONUTF8",
    "NUMBER_OF_PROCESSORS", "PROCESSOR_ARCHITECTURE",
})

TIER_NAMES = {0: "auto_allow", 1: "ask_approval", 2: "hard_deny"}

_DANGER_ENV_RE = re.compile(
    r"(?:%[a-z0-9_]*(?:key|token|secret|password|passwd|credential)[a-z0-9_]*%"
    r"|\$env:[a-z0-9_]*(?:key|token|secret|password|passwd|credential)[a-z0-9_]*"
    r"|\$\{?[a-z_][a-z0-9_]*(?:key|token|secret|password|passwd|credential)[a-z0-9_]*\}?"
    r"|os\.environ(?:\.get)?\s*[\[(]\s*['\"][a-z0-9_]*(?:key|token|secret|password|passwd|credential))",
    re.IGNORECASE,
)

_READONLY_COMMANDS = frozenset({
    "dir", "ls", "echo", "type", "cat", "pwd", "whoami", "where", "which",
    "findstr", "rg", "grep", "head", "tail", "wc", "stat", "file", "du", "df",
    "uname", "hostname", "date", "cmp", "diff", "sort", "uniq", "cut", "tr",
    "md5sum", "sha1sum", "sha256sum",
})

_DELETE_COMMANDS = frozenset({
    "rm", "rm.exe", "del", "del.exe", "erase", "erase.exe", "rmdir", "rd",
    "remove-item", "ri", "clear-content",
})

_WRITE_COMMANDS = frozenset({
    "cp", "copy", "mv", "move", "mkdir", "md", "touch", "tee", "ln",
    "chmod", "chown", "attrib", "set-content", "add-content", "out-file",
    "new-item", "copy-item", "move-item", "rename-item", "set-item",
    "clear-item", "expand-archive", "compress-archive", "tar", "zip",
    "pip", "pip3", "npm", "npx", "yarn", "pnpm", "winget", "choco", "apt",
    "apt-get", "dnf", "yum", "pacman", "brew", "cargo", "go", "gem", "nuget",
})

_NETWORK_COMMANDS = frozenset({
    "curl", "curl.exe", "wget", "wget.exe", "http", "https",
    "invoke-webrequest", "iwr", "invoke-restmethod", "irm",
    "start-bitstransfer", "ssh", "scp", "sftp", "ftp", "nc", "ncat",
    "telnet", "rsync",
})

_SYSTEM_DANGER_COMMANDS = frozenset({
    "bcdedit", "shutdown", "reboot", "poweroff", "halt", "takeown",
    "diskpart", "regedit", "regedit.exe", "wipefs", "clear-disk",
    "format-volume", "initialize-disk", "remove-partition", "sfdisk",
    "fdisk", "parted", "taskkill", "taskkill.exe",
})

_FORMAT_COMMANDS = frozenset({"format", "format.com", "format.exe"})
_POWERSHELL_SHELLS = frozenset({
    "powershell", "powershell.exe", "pwsh", "pwsh.exe",
})
_POSIX_SHELLS = frozenset({"sh", "bash", "zsh", "dash", "ksh"})
_PYTHON_COMMANDS = frozenset({
    "python", "python3", "python.exe", "python3.exe", "py", "py.exe",
})
_GIT_READ_SUBCOMMANDS = frozenset({
    "status", "diff", "log", "show", "rev-parse", "ls-files", "describe",
    "blame", "grep", "shortlog", "rev-list", "ls-tree", "cat-file",
    "show-ref", "for-each-ref", "check-ignore", "whatchanged",
})
_PROTECTED_PATHS = (
    "/", "//", "\\", "c:", "c:/", "c:\\",
)
_PROTECTED_PREFIXES = (
    "c:/windows", "/etc", "/usr", "/bin", "/sbin", "/boot", "/system",
    "/dev", "/proc", "/sys", "c:/program files", "c:/program files (x86)",
    "c:/programdata",
)


class CommandPolicyError(ValueError):
    """Invalid command tool arguments or workspace path."""


class CwdEscape152(CommandPolicyError):
    """Requested cwd is outside the configured workspace."""


class CommandBlocked152(PermissionError):
    """Tier 2 hard-deny policy rejection (raised before any spawn)."""

    def __init__(self, reason):
        super().__init__(f"hard_deny: {reason}")
        self.reason = reason


@dataclass(frozen=True)
class CommandDecision:
    tier: int
    tier_name: str
    reason: str

    def as_dict(self):
        return {
            "tier": self.tier,
            "tierName": self.tier_name,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class PreparedCommand152:
    command: object
    cwd: Path
    cwd_rel: str
    timeout: float
    decision: CommandDecision


def _base_cmd(token):
    s = str(token or "").strip().strip("\"'").replace("\\", "/")
    return s.rsplit("/", 1)[-1].lower()


def _strip_quotes(token):
    s = str(token or "").strip()
    if len(s) >= 2 and s[0] == s[-1] and s[0] in ("'", '"'):
        return s[1:-1]
    return s


def _split_shell(text):
    """Split a shell command string into [(tokens, has_write_redirection)]."""
    segments = []
    tokens = []
    buf = []
    quote = None
    has_redir = False
    i = 0
    n = len(text)

    def flush_token():
        nonlocal buf
        if buf:
            tokens.append("".join(buf))
            buf = []

    def flush_segment():
        nonlocal tokens, has_redir
        flush_token()
        if tokens or has_redir:
            segments.append((tokens, has_redir))
        tokens = []
        has_redir = False

    while i < n:
        ch = text[i]
        if quote is not None:
            if ch == quote:
                quote = None
                i += 1
            elif (quote == '"' and ch == "\\" and i + 1 < n
                  and text[i + 1] in ('"', "\\")):
                buf.append(text[i + 1])
                i += 2
            else:
                buf.append(ch)
                i += 1
            continue
        if ch in ("'", '"'):
            quote = ch
            i += 1
            continue
        if ch in ("\r", "\n"):
            flush_segment()
            i += 1
            continue
        if ch in (";", "&", "|"):
            flush_token()
            if i + 1 < n and text[i + 1] == ch and ch in ("&", "|"):
                i += 2
            else:
                i += 1
            flush_segment()
            continue
        if ch in ("<", ">"):
            flush_token()
            if i + 1 < n and text[i + 1] == ch:
                op = ch + ch
                i += 2
            else:
                op = ch
                i += 1
            if tokens and (tokens[-1].isdigit() or tokens[-1] in ("&", "*")):
                tokens.pop()
            if ">" in op:
                has_redir = True
            continue
        if ch in ("(", ")"):
            flush_segment()
            i += 1
            continue
        if ch.isspace():
            flush_token()
            i += 1
            continue
        buf.append(ch)
        i += 1
    flush_segment()
    return segments


def _command_text(command):
    if isinstance(command, (list, tuple)):
        return " ".join(str(x) for x in command)
    return str(command)


def _is_protected_path(token):
    raw = _strip_quotes(token).lower().replace("\\", "/")
    if not raw:
        return False
    if raw in _PROTECTED_PATHS or raw.rstrip("/") in _PROTECTED_PATHS:
        return True
    if raw.startswith("/") and not raw.strip("/"):
        return True
    raw = raw.rstrip("/")
    if "%systemroot%" in raw or "$env:systemroot" in raw:
        return True
    for prefix in _PROTECTED_PREFIXES:
        if raw == prefix or raw.startswith(prefix + "/"):
            return True
    return False


def _git_is_read_only(args):
    if not args:
        return True
    i = 0
    skip_value = {"-c", "-C", "--git-dir", "--work-tree", "--namespace"}
    while i < len(args) and args[i].startswith("-"):
        if args[i] in skip_value:
            i += 2
        else:
            i += 1
    if i >= len(args):
        return True
    sub = _strip_quotes(args[i]).lower()
    rest = [_strip_quotes(x).lower() for x in args[i + 1:]]
    if sub in _GIT_READ_SUBCOMMANDS:
        return True
    if sub == "branch":
        allowed = {"-a", "--all", "-r", "--remotes", "-v", "-vv",
                   "--verbose", "-l", "--list", "--show-current",
                   "--contains", "--merged", "--no-merged", "--points-at"}
        return all(flag in allowed for flag in rest)
    if sub == "tag":
        if not rest:
            return True
        return all(flag in ("-l", "--list", "--contains", "--points-at")
                   for flag in rest)
    if sub == "remote":
        return not rest or all(flag in ("-v", "--verbose", "show", "get-url")
                               for flag in rest)
    if sub == "config":
        return any(flag in ("--get", "--get-all", "--list", "-l",
                            "--show-origin", "--get-regexp", "--name-only")
                   for flag in rest)
    if sub == "stash":
        return bool(rest) and rest[0] in ("list", "show")
    return False


def _inner_from_wrapper(tokens):
    """Return ('shell', [segments]) for a shell wrapper, else None."""
    if not tokens:
        return None
    cmd = _base_cmd(tokens[0])
    low = [ _strip_quotes(t).lower() for t in tokens ]
    if cmd in ("cmd", "cmd.exe"):
        if not tokens:
            return None
        # cmd /c or cmd /k
        for i, tok in enumerate(low[1:], 1):
            if tok in ("/c", "/k"):
                inner = tokens[i + 1:]
                if not inner:
                    return ("shell", [([], False)])
                if len(inner) == 1 and any(c in inner[0] for c in " \t;&|<>"):
                    return ("shell", _split_shell(inner[0]))
                return ("shell", [(inner, False)])
        return ("interactive", [])
    if cmd in _POWERSHELL_SHELLS:
        for i, tok in enumerate(low[1:], 1):
            if tok in ("-command", "-c", "/c"):
                inner = tokens[i + 1:]
                if not inner:
                    return ("shell", [([], False)])
                if len(inner) == 1:
                    return ("shell", _split_shell(inner[0]))
                return ("shell", _split_shell(" ".join(inner)))
            if tok in ("-encodedcommand", "-enc", "-e"):
                return ("encoded", [])
            if tok in ("-file", "-f"):
                return ("normal", None)
        return ("interactive", [])
    if cmd in _POSIX_SHELLS:
        for i, tok in enumerate(low[1:], 1):
            if tok == "-c":
                inner = tokens[i + 1:]
                if not inner:
                    return ("shell", [([], False)])
                if len(inner) == 1:
                    return ("shell", _split_shell(inner[0]))
                return ("shell", _split_shell(" ".join(inner)))
        return ("interactive", [])
    if cmd in ("iex", "invoke-expression", "eval"):
        inner = tokens[1:]
        if not inner:
            return ("normal", None)
        return ("shell", _split_shell(" ".join(_strip_quotes(x) for x in inner)))
    return None


def _classify_tokens(tokens, has_redir, depth=0):
    tokens = [str(t) for t in tokens if str(t) != ""]
    if not tokens:
        return CommandDecision(0, TIER_NAMES[0], "empty_segment")
    if depth > 4:
        return CommandDecision(1, TIER_NAMES[1], "nesting_limit")

    wrapped = _inner_from_wrapper(tokens)
    if wrapped is not None:
        kind, inner_segments = wrapped
        if kind == "interactive":
            return CommandDecision(2, TIER_NAMES[2], "interactive_shell_blocked")
        if kind == "encoded":
            return CommandDecision(2, TIER_NAMES[2], "encoded_shell_blocked")
        if kind == "normal":
            inner_segments = None
        if inner_segments is not None:
            best = CommandDecision(0, TIER_NAMES[0], "read_only_allowlisted")
            for inner_tokens, inner_redir in inner_segments:
                seg = _classify_tokens(
                    inner_tokens,
                    bool(inner_redir or has_redir),
                    depth + 1,
                )
                if seg.tier > best.tier:
                    best = seg
                if best.tier == 2:
                    return best
            return best

    cmd = _base_cmd(tokens[0])
    lows = [_strip_quotes(t).lower() for t in tokens]
    joined = " ".join(lows)

    # --- Tier 2 hard-deny rules -----------------------------------------
    if cmd in ("cd", "chdir", "pushd", "popd", "set-location", "sl"):
        return CommandDecision(2, TIER_NAMES[2], "cwd_change_blocked")

    if _DANGER_ENV_RE.search(joined):
        return CommandDecision(2, TIER_NAMES[2], "secret_env_access_blocked")
    if cmd == "printenv":
        return CommandDecision(2, TIER_NAMES[2], "environment_dump_blocked")
    if cmd in ("env", "set") and len(tokens) == 1:
        return CommandDecision(2, TIER_NAMES[2], "environment_dump_blocked")
    if cmd in ("get-childitem", "gci", "dir", "ls") and "env:" in joined:
        return CommandDecision(2, TIER_NAMES[2], "environment_dump_blocked")

    # Recursive deletion / destructive filesystem commands.
    if cmd in ("rm", "rm.exe"):
        for arg in lows[1:]:
            if arg == "--recursive":
                return CommandDecision(2, TIER_NAMES[2], "recursive_delete_blocked")
            if (arg.startswith("-") and not arg.startswith("--")
                    and "r" in arg[1:]):
                return CommandDecision(2, TIER_NAMES[2], "recursive_delete_blocked")
    if cmd in ("rmdir", "rd", "erase", "del", "remove-item", "ri"):
        for arg in lows[1:]:
            if arg in ("/s", "-recurse", "--recurse", "-r"):
                return CommandDecision(2, TIER_NAMES[2], "recursive_delete_blocked")
    if "-recurse" in lows and cmd in _DELETE_COMMANDS:
        return CommandDecision(2, TIER_NAMES[2], "recursive_delete_blocked")
    if cmd in ("robocopy", "robocopy.exe") and any(
            a in ("/mir", "/purge") for a in lows[1:]):
        return CommandDecision(2, TIER_NAMES[2], "recursive_delete_blocked")
    if cmd == "find" and "-delete" in lows:
        return CommandDecision(2, TIER_NAMES[2], "recursive_delete_blocked")
    if cmd in ("dd", "dd.exe") and any(
            ("of=/dev/" in a or "of=c:/" in a) for a in lows[1:]):
        return CommandDecision(2, TIER_NAMES[2], "disk_overwrite_blocked")

    if (cmd in _FORMAT_COMMANDS or cmd.startswith("mkfs.")
            or cmd in _SYSTEM_DANGER_COMMANDS):
        return CommandDecision(2, TIER_NAMES[2], "system_command_blocked")

    if cmd in ("reg", "reg.exe"):
        sub = lows[1] if len(lows) > 1 else ""
        if sub in ("delete", "add", "import", "restore", "load", "unload",
                   "copy"):
            return CommandDecision(2, TIER_NAMES[2], "registry_modification_blocked")
    if cmd in ("sc", "sc.exe"):
        sub = lows[1] if len(lows) > 1 else ""
        if sub in ("delete", "create", "config", "start", "stop", "pause",
                   "continue", "failure"):
            return CommandDecision(2, TIER_NAMES[2], "system_service_blocked")
    if cmd in ("net", "net.exe"):
        if any(x in lows for x in ("/add", "/delete", "/active:yes")) or (
                len(lows) > 1 and lows[1] in ("user", "localgroup")):
            return CommandDecision(2, TIER_NAMES[2], "system_account_blocked")
    if cmd in ("vssadmin", "vssadmin.exe") and any(
            x in ("delete", "resize") for x in lows[1:]):
        return CommandDecision(2, TIER_NAMES[2], "system_shadow_blocked")
    if cmd in ("wevtutil", "wevtutil.exe") and any(
            x in ("cl", "clear-log", "sl") for x in lows[1:]):
        return CommandDecision(2, TIER_NAMES[2], "event_log_blocked")
    if cmd in ("schtasks", "schtasks.exe") and any(
            x in ("/create", "/delete", "/change", "/run", "/end")
            for x in lows[1:]):
        return CommandDecision(2, TIER_NAMES[2], "system_schedule_blocked")
    if cmd in ("icacls", "icacls.exe") and any(
            x in ("/grant", "/grant:r", "/deny", "/remove", "/setowner",
                  "/reset", "/inheritance:r")
            for x in lows[1:]):
        return CommandDecision(2, TIER_NAMES[2], "permission_change_blocked")

    destructive = (
        cmd in _DELETE_COMMANDS or cmd in _WRITE_COMMANDS
        or cmd in ("chmod", "chown", "icacls", "takeown", "attrib", "mv",
                   "move", "cp", "copy", "mkdir", "md")
    )
    if destructive and any(_is_protected_path(t) for t in tokens[1:]):
        return CommandDecision(2, TIER_NAMES[2], "protected_path_blocked")

    # --- Tier 0 read-only allowlist -------------------------------------
    if not has_redir:
        if cmd in _READONLY_COMMANDS and not (
                cmd in ("dir", "ls") and "env:" in joined):
            return CommandDecision(0, TIER_NAMES[0], "read_only_allowlisted")
        if cmd in _PYTHON_COMMANDS:
            if any(x in ("--version", "-V") for x in lows[1:]):
                return CommandDecision(0, TIER_NAMES[0], "read_only_allowlisted")
            for i, tok in enumerate(lows[1:], 1):
                if tok == "-m" and i + 1 < len(lows) and lows[i + 1] == "unittest":
                    return CommandDecision(
                        0, TIER_NAMES[0], "read_only_allowlisted")
        if cmd == "git" and _git_is_read_only(tokens[1:]):
            return CommandDecision(0, TIER_NAMES[0], "read_only_allowlisted")
        if cmd in ("reg", "reg.exe") and len(lows) > 1 and lows[1] == "query":
            return CommandDecision(0, TIER_NAMES[0], "read_only_allowlisted")

    # --- Tier 1 ask-approval --------------------------------------------
    if has_redir:
        return CommandDecision(1, TIER_NAMES[1], "shell_redirection_write")
    if cmd in _NETWORK_COMMANDS:
        return CommandDecision(1, TIER_NAMES[1], "network_command_requires_approval")
    if cmd in _DELETE_COMMANDS or cmd in _WRITE_COMMANDS:
        return CommandDecision(1, TIER_NAMES[1], "write_command_requires_approval")
    if cmd in _PYTHON_COMMANDS:
        return CommandDecision(1, TIER_NAMES[1], "python_execution_requires_approval")
    if cmd == "git":
        return CommandDecision(1, TIER_NAMES[1], "git_write_requires_approval")
    if "`" in joined or "$(" in joined:
        return CommandDecision(1, TIER_NAMES[1], "shell_substitution_requires_approval")
    return CommandDecision(1, TIER_NAMES[1], "command_requires_approval")


def classify_command(command):
    """Classify a command string or argv list into tier 0/1/2."""
    if isinstance(command, (list, tuple)):
        tokens = [str(x) for x in command]
        # argv is executed without a shell; shell operators inside an argv
        # element are literal arguments unless wrapped by a shell command
        # (the wrapper branch reparses its inner string).
        return _classify_tokens(tokens, False)
    segments = _split_shell(str(command))
    if not segments:
        return CommandDecision(0, TIER_NAMES[0], "empty_segment")
    best = CommandDecision(0, TIER_NAMES[0], "read_only_allowlisted")
    for tokens, has_redir in segments:
        decision = _classify_tokens(tokens, has_redir)
        if decision.tier > best.tier:
            best = decision
        if best.tier == 2:
            return best
    return best


def build_child_env(source=None):
    """Return a child environment containing only allowlisted variable names."""
    src = os.environ if source is None else source
    env = {}
    for key, value in dict(src).items():
        if type(key) is str and type(value) is str and key.upper() in ENV_ALLOWLIST:
            env[key] = value
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONUTF8"] = "1"
    return env


def _truncate_text(text, cap):
    if len(text) <= cap:
        return text
    if cap <= 0:
        return ""
    marker = TRUNCATION_MARKER
    if cap <= len(marker):
        return text[:cap]
    return text[:cap - len(marker)] + marker


class _BoundedReader(threading.Thread):
    def __init__(self, stream, keep_chars):
        super().__init__(daemon=True)
        self.stream = stream
        self.keep_chars = keep_chars
        self.parts = []
        self.kept_chars = 0
        self.total_chars = 0
        self.error = None

    def run(self):
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        try:
            while True:
                read1 = getattr(self.stream, "read1", None)
                chunk = read1(4096) if read1 is not None else self.stream.read(4096)
                if not chunk:
                    break
                text = decoder.decode(chunk)
                self._consume(text)
            tail = decoder.decode(b"", final=True)
            if tail:
                self._consume(tail)
        except Exception as exc:  # pragma: no cover - defensive
            self.error = type(exc).__name__

    def _consume(self, text):
        if not text:
            return
        self.total_chars += len(text)
        room = self.keep_chars - self.kept_chars
        if room > 0:
            piece = text[:room]
            self.parts.append(piece)
            self.kept_chars += len(piece)

    def text(self):
        return "".join(self.parts)


_TOOL_ARG_KEYS = frozenset({"command", "cwd", "timeout"})


def _shell_tool_schema():
    return {
        "type": "object",
        "properties": {
            "command": {
                "type": "string",
                "minLength": 1,
                "maxLength": MAX_COMMAND_CHARS,
                "description": "Shell command to execute once in the workspace.",
            },
            "cwd": {
                "type": "string",
                "minLength": 1,
                "maxLength": MAX_CWD_CHARS,
                "description": "Optional workspace-relative directory (default '.').",
            },
            "timeout": {
                "type": "number",
                "minimum": MIN_TIMEOUT_SECONDS,
                "maximum": MAX_TIMEOUT_SECONDS,
                "description": "Optional timeout in seconds.",
            },
        },
        "required": ["command"],
        "additionalProperties": False,
    }


def _failure(code, error=None, **extra):
    text = redact_secrets(str(error if error is not None else code))
    result = {
        "ok": False,
        "code": code,
        "error": _truncate_text(text, 300),
    }
    for key, value in extra.items():
        if type(value) is str:
            result[key] = _truncate_text(redact_secrets(value), 300)
        else:
            result[key] = value
    return result


class CommandExecutor152:
    """Stateless command executor rooted at one workspace directory."""

    def __init__(self, root_dir, *, max_output_chars=DEFAULT_MAX_OUTPUT_CHARS,
                 default_timeout=DEFAULT_TIMEOUT_SECONDS,
                 max_timeout=MAX_TIMEOUT_SECONDS):
        if not isinstance(root_dir, (str, os.PathLike)):
            raise CommandPolicyError("workspace path required")
        root = Path(root_dir)
        if not root.exists() or not root.is_dir():
            raise CommandPolicyError("workspace must be an existing directory")
        self.root_dir = root.resolve()
        if (type(max_output_chars) is not int
                or not MIN_OUTPUT_CHARS <= max_output_chars <= MAX_OUTPUT_CHARS):
            raise CommandPolicyError("invalid max_output_chars")
        self.max_output_chars = max_output_chars
        self.default_timeout = self._validate_timeout(default_timeout)
        self.max_timeout = self._validate_timeout(max_timeout)
        if self.default_timeout > self.max_timeout:
            raise CommandPolicyError("default_timeout exceeds max_timeout")
        self._lock = threading.RLock()
        self._closed = False
        self._active = {}

    @staticmethod
    def _validate_timeout(value):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise CommandPolicyError("timeout must be a number")
        value = float(value)
        if not (MIN_TIMEOUT_SECONDS <= value <= MAX_TIMEOUT_SECONDS):
            raise CommandPolicyError("timeout out of range")
        return value

    def _validate_command(self, command, *, allow_argv=False):
        if isinstance(command, (list, tuple)):
            if not allow_argv:
                raise CommandPolicyError("command must be a string")
            if not 1 <= len(command) <= MAX_ARGV_ITEMS:
                raise CommandPolicyError("argv must contain 1-128 items")
            out = []
            for item in command:
                if (type(item) is not str or not item or "\x00" in item
                        or len(item) > MAX_ARG_CHARS):
                    raise CommandPolicyError("invalid argv item")
                out.append(item)
            return out
        if type(command) is not str:
            raise CommandPolicyError("command must be a string")
        cleaned = command.strip()
        if (not cleaned or "\x00" in cleaned
                or len(cleaned) > MAX_COMMAND_CHARS):
            raise CommandPolicyError("invalid command")
        return cleaned

    def resolve_cwd(self, cwd="."):
        if cwd is None:
            cwd = "."
        if (type(cwd) is not str or not cwd.strip() or "\x00" in cwd
                or len(cwd) > MAX_CWD_CHARS):
            raise CommandPolicyError("invalid cwd")
        raw = cwd.strip()
        candidate = Path(raw)
        if not candidate.is_absolute():
            candidate = self.root_dir / candidate
        try:
            resolved = candidate.resolve(strict=True)
        except OSError:
            raise CommandPolicyError("cwd does not exist") from None
        try:
            inside = resolved.is_relative_to(self.root_dir)
        except (OSError, ValueError):
            inside = False
        if not inside:
            raise CwdEscape152("cwd escapes workspace")
        if not resolved.is_dir():
            raise CommandPolicyError("cwd is not a directory")
        rel = resolved.relative_to(self.root_dir).as_posix()
        return resolved, ("." if rel == "." else rel)

    def _prepare_values(self, command, cwd, timeout, *, allow_argv=False):
        cleaned = self._validate_command(command, allow_argv=allow_argv)
        timeout = (self.default_timeout if timeout is None
                   else self._validate_timeout(timeout))
        if timeout > self.max_timeout:
            raise CommandPolicyError("timeout exceeds maximum")
        cwd_path, cwd_rel = self.resolve_cwd(cwd)
        decision = classify_command(cleaned)
        return PreparedCommand152(
            command=cleaned, cwd=cwd_path, cwd_rel=cwd_rel,
            timeout=timeout, decision=decision)

    def prepare(self, args):
        if type(args) is not dict or not set(args) <= _TOOL_ARG_KEYS:
            raise CommandPolicyError("args must be an object")
        if "command" not in args:
            raise CommandPolicyError("command is required")
        if type(args.get("command")) is not str:
            raise CommandPolicyError("command must be a string")
        return self._prepare_values(
            args.get("command"), args.get("cwd", "."), args.get("timeout"))

    def classify_args(self, args):
        return self.prepare(args).decision

    def precheck(self, args):
        """Return a precheck decision dict; never raise to the agent loop."""
        with self._lock:
            if self._closed:
                return _failure("mount_closed")
        try:
            prepared = self.prepare(args)
        except CwdEscape152:
            return _failure("cwd_outside_workspace")
        except CommandPolicyError:
            return _failure("invalid_args")
        except Exception:
            return _failure("internal_error")
        decision = prepared.decision
        if decision.tier == 2:
            return _failure(
                "hard_denied",
                "command blocked by policy: " + decision.reason,
                reason=decision.reason,
                tier=2,
            )
        return {
            "ok": True,
            "requires_approval": decision.tier == 1,
            "tier": decision.tier,
            "tierName": decision.tier_name,
            "reason": decision.reason,
        }

    def handle(self, args):
        """Execute one stateless command; always returns a contract dict."""
        with self._lock:
            if self._closed:
                return _failure("mount_closed")
        try:
            prepared = self.prepare(args)
        except CwdEscape152:
            return _failure("cwd_outside_workspace")
        except CommandPolicyError:
            return _failure("invalid_args")
        except Exception:
            return _failure("internal_error")
        if prepared.decision.tier == 2:
            return _failure(
                "hard_denied",
                "command blocked by policy: " + prepared.decision.reason,
                reason=prepared.decision.reason,
                tier=2,
            )
        try:
            return self._execute_prepared(prepared)
        except Exception:
            return _failure("internal_error")

    def execute_args(self, args):
        return self.handle(args)

    def execute(self, command, *, cwd=".", timeout=None):
        with self._lock:
            if self._closed:
                return _failure("mount_closed")
        try:
            prepared = self._prepare_values(
                command, cwd, timeout, allow_argv=True)
        except CwdEscape152:
            return _failure("cwd_outside_workspace")
        except CommandPolicyError:
            return _failure("invalid_args")
        except Exception:
            return _failure("internal_error")
        if prepared.decision.tier == 2:
            return _failure(
                "hard_denied",
                "command blocked by policy: " + prepared.decision.reason,
                reason=prepared.decision.reason,
                tier=2,
            )
        try:
            return self._execute_prepared(prepared)
        except Exception:
            return _failure("internal_error")

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            active = list(self._active.values())
        for guard, proc in active:
            try:
                guard.kill(proc)
            except Exception:
                pass

    @property
    def closed(self):
        with self._lock:
            return self._closed

    def _execute_prepared(self, prepared):
        decision = prepared.decision
        started = time.monotonic()
        env = build_child_env()
        is_shell = isinstance(prepared.command, str)
        popen_kwargs = {
            "stdin": subprocess.DEVNULL,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "cwd": str(prepared.cwd),
            "env": env,
            "shell": is_shell,
        }
        proc = None
        guard = None
        guard_key = object()
        out_reader = None
        err_reader = None
        timed_out = False
        exit_code = None
        try:
            proc, guard = spawn_process_tree(prepared.command, **popen_kwargs)
            with self._lock:
                if self._closed:
                    guard.close()
                    return _failure("mount_closed")
                self._active[guard_key] = (guard, proc)
            keep = self.max_output_chars + _REDACT_SLACK_CHARS
            out_reader = _BoundedReader(proc.stdout, keep)
            err_reader = _BoundedReader(proc.stderr, keep)
            out_reader.start()
            err_reader.start()
            try:
                exit_code = proc.wait(timeout=prepared.timeout)
            except subprocess.TimeoutExpired:
                timed_out = True
                guard.kill(proc)
                try:
                    proc.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    try:
                        proc.kill()
                    except Exception:
                        pass
                    try:
                        proc.wait(timeout=2.0)
                    except Exception:
                        pass
                exit_code = None
        finally:
            with self._lock:
                self._active.pop(guard_key, None)
            if guard is not None:
                try:
                    guard.close()
                except Exception:
                    pass
            if out_reader is not None:
                out_reader.join(timeout=3.0)
            if err_reader is not None:
                err_reader.join(timeout=3.0)
            if proc is not None:
                for stream in (proc.stdout, proc.stderr):
                    try:
                        if stream is not None:
                            stream.close()
                    except Exception:
                        pass

        raw_out = out_reader.text() if out_reader is not None else ""
        raw_err = err_reader.text() if err_reader is not None else ""
        total_out_chars = out_reader.total_chars if out_reader is not None else 0
        total_err_chars = err_reader.total_chars if err_reader is not None else 0
        safe_out = redact_secrets(raw_out)
        safe_err = redact_secrets(raw_err)
        cap = self.max_output_chars
        stdout_text = _truncate_text(safe_out, cap)
        stderr_text = _truncate_text(safe_err, cap)
        combined_full = safe_out + safe_err
        output_text = _truncate_text(combined_full, cap)
        truncated = (
            total_out_chars > cap
            or total_err_chars > cap
            or len(combined_full) > cap
            or stdout_text != safe_out
            or stderr_text != safe_err
        )
        duration_ms = int((time.monotonic() - started) * 1000)
        fields = {
            "tier": decision.tier,
            "tierName": decision.tier_name,
            "reason": decision.reason,
            "cwd": _truncate_text(redact_secrets(prepared.cwd_rel), 300),
            "exitCode": None if timed_out else exit_code,
            "pid": proc.pid if proc is not None else None,
            "timedOut": bool(timed_out),
            "timeoutSeconds": prepared.timeout,
            "stdout": stdout_text,
            "stderr": stderr_text,
            "output": output_text,
            "truncated": bool(truncated),
            "redacted": bool(safe_out != raw_out or safe_err != raw_err),
            "durationMs": duration_ms,
            "maxOutputChars": cap,
        }
        if timed_out:
            result = {
                "ok": False,
                "code": "timed_out",
                "error": "command timed out",
            }
            result.update(fields)
            return result
        if exit_code != 0:
            result = {
                "ok": False,
                "code": "nonzero_exit",
                "error": "command exited with code %s" % exit_code,
            }
            result.update(fields)
            return result
        result = {"ok": True}
        result.update(fields)
        return result


def make_command_executor152(root_dir, **kwargs):
    return CommandExecutor152(root_dir, **kwargs)


class ShellMount152:
    """Mount Contract V1.1 shell execution mount (tool: ``shell_run``)."""

    TOOL_NAME = "shell_run"

    def __init__(self, *, workspace, root_dir,
                 max_output_chars=DEFAULT_MAX_OUTPUT_CHARS,
                 default_timeout=DEFAULT_TIMEOUT_SECONDS,
                 max_timeout=MAX_TIMEOUT_SECONDS):
        if (type(workspace) is not str or not workspace.strip()
                or len(workspace) > 128
                or any(ord(ch) < 32 for ch in workspace)):
            raise ValueError("invalid shell mount")
        self._workspace = workspace.strip()
        self._registered = False
        self._executor = CommandExecutor152(
            root_dir,
            max_output_chars=max_output_chars,
            default_timeout=default_timeout,
            max_timeout=max_timeout,
        )
        self._closed = False

    @property
    def workspace(self):
        return self._workspace

    @property
    def registered(self):
        return self._registered

    @property
    def closed(self):
        return self._closed

    @property
    def executor(self):
        return self._executor

    def register_tools(self, catalog):
        if not callable(getattr(catalog, "register", None)):
            raise ValueError("tool catalog required")
        if self._closed:
            raise ValueError("shell mount closed")
        if self._registered:
            return self
        conflict = False
        getter = getattr(catalog, "get", None)
        if callable(getter):
            try:
                conflict = getter(self.TOOL_NAME) is not None
            except Exception:
                conflict = True
        if not conflict:
            lister = getattr(catalog, "list_tools", None)
            if callable(lister):
                try:
                    names = {t.get("name") for t in lister()
                             if isinstance(t, dict)}
                    conflict = self.TOOL_NAME in names
                except Exception:
                    conflict = True
        if conflict:
            raise ValueError("tool name conflict: " + self.TOOL_NAME)
        catalog.register(
            self.TOOL_NAME,
            description=(
                "Run one stateless command inside the configured workspace "
                "directory. Read-only commands are auto-allowed, write/network "
                "commands require human approval, destructive commands are "
                "hard-denied; timeout and process-tree cleanup are built in."
            ),
            parameters=_shell_tool_schema(),
            handler=self.handler,
            requires_approval=True,
            precheck=self.precheck,
        )
        self._registered = True
        return self

    def precheck(self, args):
        if self._closed:
            return _failure("mount_closed")
        try:
            return self._executor.precheck(args)
        except Exception:
            return _failure("internal_error")

    def handler(self, args):
        if self._closed:
            return _failure("mount_closed")
        try:
            return self._executor.handle(args)
        except Exception:
            return _failure("internal_error")

    def close(self):
        if self._closed:
            return
        self._closed = True
        try:
            self._executor.close()
        except Exception:
            pass


def register_command_tool152(catalog, *, workspace, root_dir, **kwargs):
    mount = ShellMount152(workspace=workspace, root_dir=root_dir, **kwargs)
    return mount.register_tools(catalog)


__all__ = [
    "CommandBlocked152",
    "CommandDecision",
    "CommandExecutor152",
    "CommandPolicyError",
    "CwdEscape152",
    "DEFAULT_MAX_OUTPUT_CHARS",
    "ENV_ALLOWLIST",
    "ShellMount152",
    "TIER_NAMES",
    "build_child_env",
    "classify_command",
    "make_command_executor152",
    "register_command_tool152",
]
