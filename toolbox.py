"""Only pure, bounded text operations. A skill is an ordered list of tool IDs."""
import sqlite3,json,re

TOOLS={'整理空白':lambda s:' '.join(s.split()),
       '去除重複行':lambda s:'\n'.join(dict.fromkeys(s.splitlines())),
       '計算字元':lambda s:str(len(s))}

class Registry:
    def __init__(self,db):
        self.db=db
        db.executescript("""
        CREATE TABLE IF NOT EXISTS catalog13(name TEXT PRIMARY KEY,steps TEXT,enabled INTEGER DEFAULT 0);
        CREATE TABLE IF NOT EXISTS access13(uid TEXT,name TEXT,allowed INTEGER,PRIMARY KEY(uid,name));
        CREATE TABLE IF NOT EXISTS log13(seq INTEGER PRIMARY KEY,at TEXT DEFAULT CURRENT_TIMESTAMP,
            uid TEXT,name TEXT,job TEXT,version INTEGER,status TEXT);
        """)

    def register(self,name,steps=()):
        if not re.fullmatch(r'[\w-]{1,32}',name): raise ValueError('名稱限 1 至 32 個文字、數字、底線或連字號。')
        if steps:
            if name in TOOLS or len(steps)>6 or any(s not in TOOLS for s in steps):
                raise ValueError('技能只能組合 1 至 6 個內建工具。')
        elif name not in TOOLS: raise ValueError('未知工具。')
        self.db.execute('INSERT INTO catalog13(name,steps) VALUES(?,?)',(name,json.dumps(list(steps),ensure_ascii=False)))

    def enable(self,name,on):
        if not self.db.execute('UPDATE catalog13 SET enabled=? WHERE name=?',(int(bool(on)),name)).rowcount:
            raise ValueError('請先註冊。')

    def grant(self,uid,name,on):
        if not self.db.execute("""INSERT OR REPLACE INTO access13
            SELECT m.id,c.name,? FROM member09 m,catalog13 c
            WHERE m.id=? AND m.enabled=1 AND c.name=?""",(int(bool(on)),uid,name)).rowcount:
            raise ValueError('請重新選擇成員與已註冊項目。')

    def allowed(self,uid,name):
        return self.db.execute("""SELECT c.steps FROM catalog13 c JOIN access13 a ON c.name=a.name
            JOIN member09 m ON a.uid=m.id WHERE m.enabled=1 AND a.allowed=1 AND c.enabled=1
            AND m.id=? AND c.name=?""",(uid,name)).fetchone()

    def run(self,uid,name,data,key):
        db=self.db
        job,v=key
        db.execute('BEGIN IMMEDIATE')
        try:
            if not db.execute('SELECT 1 FROM jobs WHERE id=? AND version=?',(job,v)).fetchone():
                raise ValueError('任務版本已變更。')
            if not db.execute('SELECT 1 FROM catalog13 WHERE name=?',(name,)).fetchone(): raise ValueError('請先註冊。')
            status,out='拒絕',None
            row=self.allowed(uid,name)
            if row and name in TOOLS and row[0]!='[]': row=None
            if row:
                if type(data)!=dict or set(data)!={'text'} or type(data['text'])!=str or not 1<=len(data['text'])<=4096:
                    status='輸入錯誤'
                else:
                    try:
                        steps=json.loads(row[0]) or [name]
                        if 1<=len(steps)<=6 and all(s in TOOLS and self.allowed(uid,s) for s in steps):
                            value=data['text']
                            for step in steps: value=TOOLS[step](value)
                            status,out='成功',value
                    except Exception:
                        status='工具失敗'
            seq=db.execute('INSERT INTO log13(uid,name,job,version,status) VALUES(?,?,?,?,?)',
                           (uid,name,job,v,status)).lastrowid
            db.execute('INSERT INTO audit(job,actor,version,action) VALUES(?,?,?,?)',
                       (job,uid,v,f'工具回執 #{seq} {name} {status}'))
            db.commit()
            return seq,status,out
        except BaseException:
            db.rollback()
            raise

