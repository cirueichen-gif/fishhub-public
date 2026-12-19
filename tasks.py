import re, difflib

class Tasks:
    def __init__(self,hub):
        self.h=hub
        self.db=hub.db

    def add(self,job,title,parents=()):
        if not re.fullmatch('[a-zA-Z0-9_-]{1,80}',job) or not title.strip():
            raise ValueError('請提供有效編號及標題')
        self.db.execute('SAVEPOINT add_task')
        try:
            for parent in parents:
                if not self.db.execute('SELECT 1 FROM jobs WHERE id=?',(parent,)).fetchone():
                    raise ValueError('前置任務不存在')
            self.db.execute('INSERT INTO jobs(id) VALUES(?)',(job,))
            self.db.execute('INSERT INTO labels VALUES(?,?)',(job,title))
            self.db.executemany('INSERT INTO needs VALUES(?,?)',[(job,p) for p in parents])
            self.db.execute("INSERT INTO audit(job,version,action) VALUES(?,0,'created')",(job,))
            self.db.execute('RELEASE add_task')
        except BaseException:
            self.db.execute('ROLLBACK TO add_task')
            self.db.execute('RELEASE add_task')
            raise

    def rows(self,sql,*args):
        c=self.db.execute(sql,args)
        return [dict(zip([d[0] for d in c.description],row)) for row in c]

    def listing(self):
        return self.rows("""SELECT j.*,l.title,(SELECT group_concat(n.parent) FROM needs n
          JOIN jobs p ON p.id=n.parent WHERE n.job=j.id AND p.state!='done') AS waiting
          FROM jobs j LEFT JOIN labels l ON j.id=l.job ORDER BY j.rowid""")

    def history(self,job):
        return {t:self.rows('SELECT * FROM '+t+' WHERE job=? ORDER BY rowid',job)
                for t in ('needs','inputs','outputs','audit')}

    def redo(self,job):
        return self.h.change("""UPDATE jobs SET state='ready',owner=NULL,progress=NULL
          WHERE id=? AND state='done' AND EXISTS(SELECT 1 FROM outputs o
          WHERE o.job=jobs.id AND o.version=jobs.version)""",job)

    def diff(self,job,a,b):
        def lines(v):
            row=self.db.execute('SELECT body FROM outputs WHERE job=? AND version=?',(job,v)).fetchone()
            if not row: raise ValueError('找不到指定版本')
            return row[0].splitlines()
        return '\n'.join(difflib.unified_diff(lines(a),lines(b),str(a),str(b),lineterm=''))
