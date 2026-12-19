"""Optional member profiles. The chat extension is not required to edit profiles."""
import sqlite3,uuid

class Profiles:
    def __init__(self,db):
        self.db=db
        db.execute("""CREATE TABLE IF NOT EXISTS member09(
            id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, role TEXT NOT NULL,
            model TEXT NOT NULL, enabled INTEGER NOT NULL, rev INTEGER NOT NULL)""")

    def get(self,uid):
        return self.db.execute('SELECT * FROM member09 WHERE id=?',(uid,)).fetchone()

    def save(self,old,name,role,model,enabled):
        name,role=name.strip(),role.strip()
        if not 0<len(name)<=48 or not 0<len(role)<=300 or not model:
            raise ValueError('請填名稱（最多 48 字）、角色（最多 300 字）並選擇模型。')
        data=(name,role,model,int(enabled))
        if old is None:
            uid=uuid.uuid4().hex
            self.db.execute('INSERT INTO member09 VALUES (?,?,?,?,?,1)',(uid,*data))
        else:
            uid=old[0]
            if not self.db.execute("""UPDATE member09 SET name=?,role=?,model=?,
                enabled=?,rev=rev+1 WHERE id=? AND rev=?""",(*data,uid,old[-1])).rowcount:
                raise ValueError('其他視窗已修改，請重新選取成員。')
        return uid

