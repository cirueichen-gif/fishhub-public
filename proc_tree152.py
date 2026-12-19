"""Reusable process-tree lifecycle helper (FishHub V1.1 proc_tree152).

This module is intentionally small and dependency-free (Python standard
library only) so later callers such as the Step 151 stdio MCP client can
reuse it directly:

    from proc_tree152 import (
        ProcessTreeGuard,
        spawn_process_tree,
        create_tree_guard,
        is_process_alive,
    )

Windows: a private (unnamed) Job Object is created with
``JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`` and the child process is assigned
immediately after spawn. Closing the job handle, or explicit termination,
reaps the whole process tree (parent, children, grandchildren). All Win32
API calls declare explicit ``argtypes``/``restype`` so 64-bit handles are
never truncated. ``JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK`` is never set.

POSIX: children are started in a new session/process group and the whole
group is terminated with ``os.killpg``.
"""
from __future__ import annotations

import ctypes
import os
import signal
import subprocess
import time

JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000
JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK = 0x00001000  # forbidden in this module

JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION = 1
JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9

PROCESS_TERMINATE = 0x0001
PROCESS_SET_QUOTA = 0x0100
PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
SYNCHRONIZE = 0x00100000
STILL_ACTIVE = 259
WAIT_TIMEOUT = 0x00000102


if os.name == "nt":
    from ctypes import wintypes

    class JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
        _fields_ = [
            ("PerProcessUserTimeLimit", ctypes.c_longlong),
            ("PerJobUserTimeLimit", ctypes.c_longlong),
            ("LimitFlags", wintypes.DWORD),
            ("MinimumWorkingSetSize", ctypes.c_size_t),
            ("MaximumWorkingSetSize", ctypes.c_size_t),
            ("ActiveProcessLimit", wintypes.DWORD),
            ("Affinity", ctypes.c_size_t),
            ("PriorityClass", wintypes.DWORD),
            ("SchedulingClass", wintypes.DWORD),
        ]

    class IO_COUNTERS(ctypes.Structure):
        _fields_ = [
            ("ReadOperationCount", ctypes.c_ulonglong),
            ("WriteOperationCount", ctypes.c_ulonglong),
            ("OtherOperationCount", ctypes.c_ulonglong),
            ("ReadTransferCount", ctypes.c_ulonglong),
            ("WriteTransferCount", ctypes.c_ulonglong),
            ("OtherTransferCount", ctypes.c_ulonglong),
        ]

    class JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
        _fields_ = [
            ("BasicLimitInformation", JOBOBJECT_BASIC_LIMIT_INFORMATION),
            ("IoInfo", IO_COUNTERS),
            ("ProcessMemoryLimit", ctypes.c_size_t),
            ("JobMemoryLimit", ctypes.c_size_t),
            ("PeakProcessMemoryUsed", ctypes.c_size_t),
            ("PeakJobMemoryUsed", ctypes.c_size_t),
        ]

    class JOBOBJECT_BASIC_ACCOUNTING_INFORMATION(ctypes.Structure):
        _fields_ = [
            ("TotalUserTime", ctypes.c_longlong),
            ("TotalKernelTime", ctypes.c_longlong),
            ("ThisPeriodTotalUserTime", ctypes.c_longlong),
            ("ThisPeriodTotalKernelTime", ctypes.c_longlong),
            ("TotalPageFaultCount", wintypes.DWORD),
            ("TotalProcesses", wintypes.DWORD),
            ("ActiveProcesses", wintypes.DWORD),
            ("TotalTerminatedProcesses", wintypes.DWORD),
        ]

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)

    _kernel32.CreateJobObjectW.argtypes = [wintypes.LPCWSTR, wintypes.LPCWSTR]
    _kernel32.CreateJobObjectW.restype = wintypes.HANDLE
    _kernel32.SetInformationJobObject.argtypes = [
        wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD,
    ]
    _kernel32.SetInformationJobObject.restype = wintypes.BOOL
    _kernel32.AssignProcessToJobObject.argtypes = [
        wintypes.HANDLE, wintypes.HANDLE,
    ]
    _kernel32.AssignProcessToJobObject.restype = wintypes.BOOL
    _kernel32.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
    _kernel32.TerminateJobObject.restype = wintypes.BOOL
    _kernel32.QueryInformationJobObject.argtypes = [
        wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD),
    ]
    _kernel32.QueryInformationJobObject.restype = wintypes.BOOL
    _kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    _kernel32.CloseHandle.restype = wintypes.BOOL
    _kernel32.OpenProcess.argtypes = [
        wintypes.DWORD, wintypes.BOOL, wintypes.DWORD,
    ]
    _kernel32.OpenProcess.restype = wintypes.HANDLE
    _kernel32.GetExitCodeProcess.argtypes = [
        wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD),
    ]
    _kernel32.GetExitCodeProcess.restype = wintypes.BOOL
    _kernel32.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    _kernel32.WaitForSingleObject.restype = wintypes.DWORD


class ProcessTreeError(OSError):
    """Raised when the OS process-tree containment primitive cannot be set up."""


class ProcessTreeGuard:
    """Own a Job Object (Windows) or process group (POSIX) for one child tree."""

    def __init__(self):
        self._closed = False
        self._handle = None
        self._pgid = None
        self.limit_flags = None
        if os.name == "nt":
            handle = _kernel32.CreateJobObjectW(None, None)
            if not handle:
                raise ProcessTreeError(
                    ctypes.get_last_error(), "CreateJobObjectW failed")
            info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
            info.BasicLimitInformation.LimitFlags = (
                JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE)
            ok = _kernel32.SetInformationJobObject(
                handle,
                JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                ctypes.byref(info),
                ctypes.sizeof(info),
            )
            if not ok:
                err = ctypes.get_last_error()
                _kernel32.CloseHandle(handle)
                raise ProcessTreeError(err, "SetInformationJobObject failed")
            self._handle = handle
            self.limit_flags = int(info.BasicLimitInformation.LimitFlags)

    @property
    def closed(self):
        return self._closed

    @property
    def handle(self):
        return self._handle

    @property
    def pgid(self):
        return self._pgid

    def attach(self, proc):
        """Assign an already-started process to this tree guard."""
        if self._closed:
            raise RuntimeError("process tree guard is closed")
        if proc is None or getattr(proc, "pid", None) is None:
            raise ValueError("process required")
        if os.name == "nt":
            if self._handle is None:
                raise RuntimeError("job object not initialized")
            owned_handle = None
            proc_handle = getattr(proc, "_handle", None)
            try:
                if not proc_handle:
                    owned_handle = _kernel32.OpenProcess(
                        PROCESS_SET_QUOTA | PROCESS_TERMINATE
                        | PROCESS_QUERY_LIMITED_INFORMATION,
                        False,
                        int(proc.pid),
                    )
                    if not owned_handle:
                        raise ProcessTreeError(
                            ctypes.get_last_error(), "OpenProcess failed")
                    proc_handle = owned_handle
                ok = _kernel32.AssignProcessToJobObject(
                    self._handle, proc_handle)
                if not ok:
                    raise ProcessTreeError(
                        ctypes.get_last_error(),
                        "AssignProcessToJobObject failed")
            except BaseException:
                try:
                    if proc.poll() is None:
                        proc.kill()
                except Exception:
                    pass
                raise
            finally:
                if owned_handle:
                    _kernel32.CloseHandle(owned_handle)
        else:
            try:
                self._pgid = os.getpgid(int(proc.pid))
            except (ProcessLookupError, OSError):
                self._pgid = int(proc.pid)
        return self

    def _active_processes(self):
        if os.name != "nt" or not self._handle:
            return 0
        info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION()
        returned = ctypes.c_ulong(0)
        ok = _kernel32.QueryInformationJobObject(
            self._handle,
            JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION,
            ctypes.byref(info),
            ctypes.sizeof(info),
            ctypes.byref(returned),
        )
        if not ok:
            return 0
        return int(info.ActiveProcesses)

    def kill(self, proc=None, *, wait_seconds=2.0):
        """Terminate every process currently in the tree and wait briefly."""
        if self._closed:
            return
        if os.name == "nt":
            if not self._handle:
                return
            _kernel32.TerminateJobObject(self._handle, 1)
            if proc is not None and proc.poll() is None:
                try:
                    proc.kill()
                except Exception:
                    pass
            deadline = time.monotonic() + wait_seconds
            while time.monotonic() < deadline:
                if self._active_processes() == 0:
                    break
                time.sleep(0.01)
        else:
            pgid = self._pgid
            if pgid is None:
                if proc is not None:
                    pgid = int(proc.pid)
                else:
                    return
            try:
                os.killpg(pgid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            except OSError:
                if proc is not None:
                    try:
                        proc.kill()
                    except Exception:
                        pass
            deadline = time.monotonic() + min(wait_seconds, 2.0)
            while time.monotonic() < deadline:
                try:
                    os.killpg(pgid, 0)
                except ProcessLookupError:
                    break
                except OSError:
                    break
                time.sleep(0.01)

    def close(self):
        """Kill any remaining tree processes, then release the OS handle."""
        if self._closed:
            return
        try:
            if os.name == "nt":
                if self._handle:
                    try:
                        self.kill()
                    finally:
                        _kernel32.CloseHandle(self._handle)
            else:
                if self._pgid is not None:
                    self.kill()
        finally:
            self._handle = None
            self._pgid = None
            self._closed = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False


def create_tree_guard():
    """Create a standalone guard; caller owns ``close()``."""
    return ProcessTreeGuard()


def spawn_process_tree(argv, **popen_kwargs):
    """Start ``argv`` under a fresh guard and return ``(Popen, guard)``.

    Callers must keep the guard for the lifetime of the process and call
    ``guard.kill(proc)`` / ``guard.close()`` in a finally block. On POSIX,
    ``start_new_session=True`` is forced unless already supplied.
    """
    guard = ProcessTreeGuard()
    kwargs = dict(popen_kwargs)
    if os.name != "nt":
        kwargs.setdefault("start_new_session", True)
    try:
        proc = subprocess.Popen(argv, **kwargs)
    except BaseException:
        guard.close()
        raise
    try:
        guard.attach(proc)
    except BaseException:
        try:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=2)
        except Exception:
            pass
        guard.close()
        raise
    return proc, guard


def is_process_alive(pid):
    """Best-effort liveness check used by cleanup verification/tests."""
    try:
        pid = int(pid)
    except (TypeError, ValueError):
        return False
    if pid <= 0:
        return False
    if os.name == "nt":
        handle = _kernel32.OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, False, pid)
        if not handle:
            return False
        try:
            code = wintypes.DWORD(0)
            if not _kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return False
            if code.value != STILL_ACTIVE:
                return False
            return _kernel32.WaitForSingleObject(handle, 0) == WAIT_TIMEOUT
        finally:
            _kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


__all__ = [
    "JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE",
    "JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK",
    "ProcessTreeError",
    "ProcessTreeGuard",
    "create_tree_guard",
    "spawn_process_tree",
    "is_process_alive",
]
