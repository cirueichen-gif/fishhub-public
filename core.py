import sqlite3

class Hub:
    def __init__(self, path, adapters):
        self.db = sqlite3.connect(path, isolation_level=None)
        self.adapters = adapters
        self.db.execute("""CREATE TABLE IF NOT EXISTS jobs(
            id TEXT PRIMARY KEY, owner TEXT, state TEXT DEFAULT 'ready',
            progress TEXT, version INTEGER DEFAULT 0)""")

        import schema
        schema.install(self.db)
        schema.install_tasks(self.db)

    def change(self, sql, *args):
        return self.db.execute(sql,args).rowcount == 1

    def claim(self, job, who):
        if who not in self.adapters or not self.adapters[who](job):
            return False
        return self.change("""UPDATE jobs SET owner=?,state='busy',version=version+1
            WHERE id=? AND state='ready' AND NOT EXISTS(
              SELECT 1 FROM needs n JOIN jobs p ON p.id=n.parent
              WHERE n.job=jobs.id AND p.state!='done')""", who, job)

    def step(self, job, who, version, state, progress):
        if who not in self.adapters or not self.adapters[who](job):
            return False
        if state not in ('ready','done','unknown'):
            return False
        return self.change("""UPDATE jobs SET state=?,progress=?
            WHERE id=? AND owner=? AND version=? AND state='busy'""",
            state,progress,job,who,version)

    def quarantine(self, job, owner, version):
        if owner in self.adapters:
            return False
        return self.change("""UPDATE jobs SET state='unknown'
            WHERE id=? AND owner=? AND version=? AND state='busy'""",job,owner,version)

    def reconcile(self, job, version, receipt):
        # Only the trusted test harness supplies simulated receipt evidence.
        status={'confirmed': 'done', 'never_started': 'ready'}.get(receipt)
        if not status:
            return False
        return self.change("""UPDATE jobs SET state=?
            WHERE id=? AND version=? AND state='unknown'""",status,job,version)

