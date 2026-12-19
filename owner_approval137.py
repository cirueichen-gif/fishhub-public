"""Headless owner approval workflow for #40 FishHub (Step 137).

Trusted host constructs this module around the existing ApprovalGateStore77,
ThreadReply133 worker, ThreadRoomStore and optional UsageLedger. EventApi93
exposes it only when explicitly mounted and only to the workspace owner's
person credential. Every method re-checks identity, workspace and ownership;
HTTP requests never choose a bot, turn, tool, decision actor or permission.
"""
from contextlib import closing
from datetime import datetime, timezone
import sqlite3
import threading

from agent_loop77 import CancelledError
from identity125 import PERSON, sender_id
from usage_context127 import current_context, current_room_context
from usage_host82 import _identity, _to_utc_datetime

MAX_APPROVAL_ITEMS = 500
MAX_USAGE_CALLS = 1000


class ApprovalNotFound137(ValueError):
    pass


class ApprovalConflict137(ValueError):
    pass


class ApprovalNotReady137(ValueError):
    """The approval exists but its paused job transition has not completed."""


class OwnerApproval137:
    """Owner-only list/detail/decide/result/usage service over existing stores."""

    def __init__(self, *, workspace, gate, worker, store, owner_id,
                 ledger=None, clock=None):
        self.workspace = _identity(workspace)
        for name in ("list_approvals", "get_approval", "decide", "get_turn"):
            if not callable(getattr(gate, name, None)):
                raise ValueError("approval gate required")
        for name in ("resume_turn", "list_jobs", "fail_paused_turn"):
            if not callable(getattr(worker, name, None)):
                raise ValueError("thread reply worker required")
        if getattr(worker, "workspace", None) != self.workspace:
            raise ValueError("worker workspace mismatch")
        if not callable(getattr(store, "_connect", None)):
            raise ValueError("thread store required")
        if ledger is not None:
            for name in ("list_calls", "bind_reader"):
                if not callable(getattr(ledger, name, None)):
                    raise ValueError("usage ledger required")
        self.owner_id = sender_id(owner_id)
        if clock is not None and not callable(clock):
            raise ValueError("clock must be callable")
        self._gate = gate
        self._worker = worker
        self._store = store
        self._ledger = ledger
        self._clock = clock
        self._lock = threading.RLock()

    def _now(self):
        if self._clock is None:
            return datetime.now(timezone.utc)
        return _to_utc_datetime(self._clock(), field="clock")

    def _authorize(self, workspace, principal_kind, person_id, is_owner):
        if workspace != self.workspace:
            raise PermissionError("forbidden")
        if principal_kind != PERSON or is_owner is not True:
            raise PermissionError("forbidden")
        try:
            who = sender_id(person_id)
        except Exception:
            raise PermissionError("forbidden") from None
        if who != self.owner_id:
            raise PermissionError("forbidden")

    @staticmethod
    def _approval_id(value):
        if (type(value) is not str or not value.strip() or len(value) > 100
                or any(ord(ch) < 32 for ch in value)):
            raise ValueError("invalid approval id")
        return value

    @staticmethod
    def _thread_id(value):
        if (type(value) is not str or not value.strip() or len(value) > 100
                or any(ord(ch) < 32 for ch in value)):
            raise ValueError("invalid thread id")
        return value

    def _thread_meta(self, thread_id):
        tid = self._thread_id(thread_id)
        try:
            with closing(self._store._connect()) as db:
                row = db.execute(
                    "SELECT bot_id, status, opened_by FROM fish_threads65 "
                    "WHERE workspace=? AND thread_id=?",
                    (self.workspace, tid)).fetchone()
        except sqlite3.Error:
            raise ValueError("threads unavailable") from None
        if row is None:
            return None
        return {"threadId": tid, "botId": row[0], "status": row[1],
                "openedBy": row[2]}

    def _job_for_turn(self, turn_id):
        if type(turn_id) is not str or not turn_id:
            return None
        try:
            jobs = self._worker.list_jobs()
        except Exception:
            return None
        for job in jobs:
            if (type(job) is dict and job.get("workspace") == self.workspace
                    and job.get("turnId") == turn_id):
                return dict(job)
        return None

    def _context(self, approval):
        turn_id = approval.get("turnId") if type(approval) is dict else None
        turn = None
        if type(turn_id) is str and turn_id:
            try:
                turn = self._gate.get_turn(self.workspace, turn_id)
            except PermissionError:
                raise
            except Exception:
                turn = None
        job = self._job_for_turn(turn_id)
        thread_id = None
        if type(turn) is dict and type(turn.get("threadId")) is str:
            thread_id = turn["threadId"]
        elif job is not None and type(job.get("threadId")) is str:
            thread_id = job["threadId"]
        bot_id = None
        if type(approval) is dict:
            bot_id = approval.get("botId")
        if not bot_id and type(turn) is dict:
            bot_id = turn.get("botId")
        if not bot_id and job is not None:
            bot_id = job.get("botId")
        return turn, job, thread_id, bot_id

    def _enrich(self, approval):
        turn, job, thread_id, _bot = self._context(approval)
        item = dict(approval)
        item["threadId"] = thread_id
        if job is not None and type(job.get("roomId")) is str and job.get("roomId"):
            item["roomId"] = job["roomId"]
            item["channelKind"] = "room"
        item["turnStatus"] = turn.get("status") if type(turn) is dict else None
        item["jobStatus"] = job.get("status") if job is not None else None
        item["operable"] = bool(
            item.get("status") != "pending"
            or (item["jobStatus"] == "paused"
                and item["turnStatus"] == "awaiting_approval"))
        return item

    def _work_result(self, approval, turn, job):
        turn_status = turn.get("status") if type(turn) is dict else None
        job_status = job.get("status") if job is not None else None
        if job is not None and job_status in ("failed", "cancelled", "interrupted"):
            status = job_status
        elif turn_status is not None:
            status = turn_status
        elif job_status is not None:
            status = job_status
        else:
            status = approval.get("status")
        return {
            "status": status,
            "approvalStatus": approval.get("status"),
            "turnStatus": turn_status,
            "jobStatus": job_status,
            "reply": turn.get("finalReply") if type(turn) is dict else None,
            "toolExecuted": bool(turn.get("toolExecuted")) if type(turn) is dict else False,
            "tool": (turn.get("pendingTool") if type(turn) is dict else None) or approval.get("tool"),
            "toolOutput": turn.get("toolOutput") if type(turn) is dict else None,
            "toolTrace": list(turn.get("toolTrace") or []) if type(turn) is dict else [],
            "steps": turn.get("stepCount") if type(turn) is dict else None,
            "failureReason": job.get("failureReason") if job is not None else None,
            "modelStatus": job.get("modelStatus") if job is not None else None,
            "deliveryStatus": job.get("deliveryStatus") if job is not None else None,
            "eventStatus": job.get("eventStatus") if job is not None else None,
            "replyMessageId": job.get("replyMessageId") if job is not None else None,
            "eventSeq": job.get("eventSeq") if job is not None else None,
        }

    def _usage_view(self, thread_id, bot_id, room_id=None):
        if self._ledger is None or not bot_id or (not thread_id and not room_id):
            return None
        if room_id:
            try:
                calls = self._ledger.list_calls(
                    workspace=self.workspace, member=bot_id, room=room_id,
                    limit=MAX_USAGE_CALLS)
                context = current_room_context(
                    self._ledger._path, self.workspace, bot_id, room_id)
                now = self._now()
                read = self._ledger.bind_room_reader(
                    workspace=self.workspace, member=bot_id, room=room_id,
                    clock=lambda: now)
                snapshot = read(scope="bot", period="today", thread="this")
            except Exception:
                return {
                    "roomId": room_id, "threadId": None,
                    "channelKind": "room", "member": bot_id, "calls": [],
                    "currentContext": None, "totals": None,
                    "period": "today", "timeZone": "UTC",
                    "unavailable": True,
                }
            return {
                "roomId": room_id,
                "threadId": None,
                "channelKind": "room",
                "member": bot_id,
                "calls": calls,
                "currentContext": context,
                "totals": snapshot["totals"],
                "period": "today",
                "timeZone": snapshot["timeZone"],
            }
        if not thread_id:
            return None
        try:
            calls = self._ledger.list_calls(
                workspace=self.workspace, member=bot_id, thread=thread_id,
                limit=MAX_USAGE_CALLS)
            context = current_context(
                self._ledger._path, self.workspace, bot_id, thread_id)
            now = self._now()
            read = self._ledger.bind_reader(
                workspace=self.workspace, member=bot_id,
                current_thread=thread_id,
                visible_threads=lambda: [thread_id], clock=lambda: now)
            snapshot = read(scope="bot", period="today", thread="this")
        except Exception:
            return {
                "threadId": thread_id, "member": bot_id, "calls": [],
                "currentContext": None, "totals": None, "period": "today",
                "timeZone": "UTC", "unavailable": True,
            }
        return {
            "threadId": thread_id,
            "member": bot_id,
            "calls": calls,
            "currentContext": context,
            "totals": snapshot["totals"],
            "period": "today",
            "timeZone": snapshot["timeZone"],
        }

    # -- public operations ------------------------------------------------

    def list_approvals(self, *, workspace, principal_kind, person_id, is_owner,
                       status="pending"):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        if type(status) is not str or status not in (
                "pending", "approved", "denied", "all"):
            raise ValueError("invalid query")
        query_status = None if status == "all" else status
        rows = self._gate.list_approvals(self.workspace, status=query_status)
        items = [self._enrich(item) for item in rows[:MAX_APPROVAL_ITEMS]]
        if status == "pending":
            # Do not expose an approval as pending-and-operable during the
            # short runner-created -> queue-paused transition. The decision
            # endpoint still waits deterministically for that transition.
            items = [item for item in items if item.get("operable") is True]
        return {
            "ok": True,
            "workspace": self.workspace,
            "ownerId": self.owner_id,
            "status": status,
            "approvals": items,
            "count": len(items),
        }

    def get_approval(self, *, workspace, approval_id, principal_kind,
                     person_id, is_owner):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        aid = self._approval_id(approval_id)
        approval = self._gate.get_approval(self.workspace, aid)
        if approval is None:
            raise ApprovalNotFound137("approval not found")
        return {"ok": True, "workspace": self.workspace,
                "approval": self._enrich(approval)}

    def result(self, *, workspace, approval_id, principal_kind, person_id,
               is_owner):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        aid = self._approval_id(approval_id)
        approval = self._gate.get_approval(self.workspace, aid)
        if approval is None:
            raise ApprovalNotFound137("approval not found")
        turn, job, thread_id, bot_id = self._context(approval)
        work = self._work_result(approval, turn, job)
        return {
            "ok": True,
            "workspace": self.workspace,
            "approvalId": aid,
            "status": approval.get("status"),
            "approval": self._enrich(approval),
            "threadId": thread_id,
            "roomId": job.get("roomId") if job is not None else None,
            "channelKind": ("room" if job is not None and job.get("roomId") else "thread"),
            "turnId": approval.get("turnId"),
            "botId": bot_id,
            "job": job,
            "result": work,
            "workResult": work,
            "usage": self._usage_view(
                thread_id, bot_id,
                job.get("roomId") if job is not None else None),
        }

    def thread_usage(self, *, workspace, thread_id, principal_kind, person_id,
                     is_owner):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        tid = self._thread_id(thread_id)
        meta = self._thread_meta(tid)
        if meta is None:
            raise ValueError("thread not found")
        bot_id = meta["botId"]
        return {
            "ok": True,
            "workspace": self.workspace,
            "threadId": tid,
            "member": bot_id,
            "thread": meta,
            "usage": self._usage_view(tid, bot_id),
        }

    def decide(self, *, workspace, approval_id, decision, selected_option=None,
               note=None, principal_kind, person_id, is_owner):
        self._authorize(workspace, principal_kind, person_id, is_owner)
        aid = self._approval_id(approval_id)
        if type(decision) is not str or decision not in ("approved", "denied"):
            raise ValueError("invalid decision")
        if selected_option is not None and (
                type(selected_option) is not str or not selected_option.strip()
                or len(selected_option) > 100
                or any(ord(ch) < 32 for ch in selected_option)):
            raise ValueError("invalid decision")
        if note is not None and (
                type(note) is not str or len(note) > 1000
                or any(ord(ch) < 32 and ch not in "\n\t" for ch in note)):
            raise ValueError("invalid decision")
        with self._lock:
            approval = self._gate.get_approval(self.workspace, aid)
            if approval is None:
                raise ApprovalNotFound137("approval not found")
            pending_turn_id = approval.get("turnId")
            if (approval.get("status") == "pending"
                    and type(pending_turn_id) is str and pending_turn_id):
                waiter = getattr(self._worker, "wait_turn_ready", None)
                if callable(waiter):
                    state = waiter(pending_turn_id, timeout=10.0)
                    if state is None:
                        raise ApprovalNotReady137("approval not ready")
            try:
                decided = self._gate.decide(
                    self.workspace, aid, caller_bot=self.owner_id,
                    is_person=True, decision=decision,
                    selected_option=selected_option, note=note)
            except PermissionError:
                raise
            except ValueError as exc:
                msg = str(exc)
                if "already decided" in msg:
                    raise ApprovalConflict137("approval already decided") from None
                if "approval not found" in msg:
                    raise ApprovalNotFound137("approval not found") from None
                raise ValueError("invalid decision") from None
            turn_id = decided.get("turnId") or approval.get("turnId")
            turn, job, _thread_id, _bot_id = self._context(decided)
            resumed = False
            resume_result = None
            resume_error = None
            if type(turn_id) is str and turn_id:
                already_done = job is not None and job.get("status") == "done"
                turn_terminal_failed = (
                    type(turn) is dict
                    and turn.get("status") in ("failed", "max_steps_exceeded", "cancelled"))
                if already_done:
                    pass
                elif turn_terminal_failed:
                    if job is None or job.get("status") in ("paused", "running", "pending"):
                        try:
                            self._worker.fail_paused_turn(
                                turn_id, failure_reason="model_failed")
                        except Exception:
                            pass
                else:
                    try:
                        resume_result = self._worker.resume_turn(turn_id)
                        resumed = True
                    except CancelledError:
                        raise
                    except Exception:
                        latest = self._gate.get_turn(self.workspace, turn_id)
                        reason = ("model_failed"
                                  if type(latest) is dict
                                  and latest.get("status") == "failed"
                                  else "resume_failed")
                        try:
                            self._worker.fail_paused_turn(
                                turn_id, failure_reason=reason)
                        except Exception:
                            pass
                        resume_error = reason
            decided_after = self._gate.get_approval(self.workspace, aid) or decided
            turn, job, thread_id, bot_id = self._context(decided_after)
            work = self._work_result(decided_after, turn, job)
            resume_idempotent = (
                type(resume_result) is dict and resume_result.get("idempotent") is True)
            payload = {
                "ok": True,
                "workspace": self.workspace,
                "approvalId": aid,
                "decision": decision,
                "decisionIdempotent": bool(decided.get("idempotent")),
                "idempotent": bool(decided.get("idempotent")) or resume_idempotent,
                "resumed": resumed,
                "resumeError": resume_error,
                "threadId": thread_id,
                "roomId": job.get("roomId") if job is not None else None,
                "channelKind": (
                    "room" if job is not None and job.get("roomId") else "thread"),
                "turnId": turn_id,
                "botId": bot_id,
                "approval": self._enrich(decided_after),
                "job": job,
                "result": work,
                "workResult": work,
                "usage": self._usage_view(
                    thread_id, bot_id,
                    job.get("roomId") if job is not None else None),
            }
            return payload
