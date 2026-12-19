"""Optional local result store. A result is itself the committed effect.
Only for trusted jobs whose entire output is this local text, never remote writes.
"""
class Results:
    def __init__(self, hub):
        self.db = hub.db
        self.db.execute("""CREATE TABLE IF NOT EXISTS results57(
            job TEXT NOT NULL, worker TEXT NOT NULL, attempt INTEGER NOT NULL,
            output TEXT NOT NULL, PRIMARY KEY(job, attempt))""")

    def publish(self, job, worker, attempt, output):
        if type(attempt) is not int or attempt < 1 or not all(
                type(s) is str and s for s in (job, worker, output)):
            raise ValueError("invalid result")
        return self.db.execute("""INSERT INTO results57
            SELECT id,owner,version,? FROM jobs
            WHERE id=? AND owner=? AND version=? AND state='busy'
            ON CONFLICT(job,attempt) DO NOTHING""",
            (output,job,worker,attempt)).rowcount == 1

    def read(self, job, worker, attempt):
        if type(attempt) is not int or type(job) is not str or type(worker) is not str:
            raise ValueError("invalid attempt")
        row = self.db.execute("""SELECT output FROM results57
            WHERE job=? AND worker=? AND attempt=?""", (job,worker,attempt)).fetchone()
        return row[0] if row else None

    def verifier(self, stopped):
        def review(job, worker, attempt):
            if stopped(job, worker, attempt) is not True:
                return None
            return "confirmed" if self.read(job,worker,attempt) is not None else "uncertain"
        return review
