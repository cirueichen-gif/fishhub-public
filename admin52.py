"""Single local fallback. review must verify the exact attempt is no longer live.
Return confirmed, never_started or uncertain for a stopped attempt.
Return None for a live or unverified worker. Bind one verifier per workspace.
"""
from tasks import Tasks


def bind(hub, capability, *, review=None):
    if type(capability) is not object:
        raise TypeError("use a fresh object per workspace")

    def admin(proof, operation, *, job=None, version=None, worker=None):
        if proof is not capability:
            raise PermissionError("unauthorized")
        if operation == "status":
            return Tasks(hub).listing()
        if operation not in ("claim", "review") or type(version) is not int or version < 0:
            raise ValueError("unsupported request")
        db = hub.db
        if operation == "review":
            if review is None:
                raise PermissionError("review disabled")
            if type(worker) is not str or not worker or type(job) is not str:
                raise ValueError("missing attempt")
            row = db.execute("SELECT state FROM jobs WHERE id=? AND owner=? AND version=?",
                             (job, worker, version)).fetchone()
            if row not in (("busy",), ("unknown",)):
                return False
            # No write lock while the trusted host checks independent evidence.
            outcome = review(job, worker, version)
            if type(outcome) is not str or outcome not in ("confirmed", "never_started", "uncertain"):
                return False
        db.execute("BEGIN IMMEDIATE")
        try:
            if operation == "claim":
                row = db.execute("SELECT version FROM jobs WHERE id=?", (job,)).fetchone()
                changed = row == (version,) and hub.claim(job, worker)
            else:
                changed = False
                if row == ("busy",):
                    changed = hub.change("""UPDATE jobs SET state='unknown',progress='review pending'
                        WHERE id=? AND owner=? AND version=? AND state='busy'""", job, worker, version)
                    if not changed:
                        db.rollback()
                        return False
                if outcome != "uncertain":
                    changed = hub.change("""UPDATE jobs SET state=?,progress=?
                        WHERE id=? AND owner=? AND version=? AND state='unknown'""",
                        "done" if outcome == "confirmed" else "ready", outcome, job, worker, version)
                    if not changed:
                        db.rollback()
                        return False
            db.commit()
            return changed
        except BaseException:
            db.rollback()
            raise

    return admin
