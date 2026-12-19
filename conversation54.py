"""Trusted local callers. Like chat07, transcripts are plaintext."""
import json


class Conflict(RuntimeError):
    pass


class Conversation:
    def __init__(self, hub, engine, branch=1):
        if not isinstance(engine, str) or not engine.strip() or type(branch) is not int or branch < 1:
            raise ValueError("invalid conversation")
        self.db = hub.db
        self.key = (engine, branch)
        self.db.execute("""CREATE TABLE IF NOT EXISTS chat07(
            engine TEXT, branch INTEGER, body TEXT NOT NULL,
            PRIMARY KEY(engine,branch))""")
        if branch == 1:
            self.db.execute("INSERT OR IGNORE INTO chat07 VALUES (?,1,'[]')", (engine,))
        self.history()

    def _snapshot(self):
        row = self.db.execute("SELECT body FROM chat07 WHERE engine=? AND branch=?", self.key).fetchone()
        if row is None:
            raise KeyError(self.key)
        pairs = json.loads(row[0])
        if not isinstance(pairs, list) or not all(
                isinstance(p, list) and len(p) == 2 and all(isinstance(v, str) for v in p)
                for p in pairs):
            raise ValueError("invalid transcript")
        return row[0], tuple(map(tuple, pairs))

    def history(self):
        return self._snapshot()[1]

    def fork(self):
        engine, branch = self.key
        cur = self.db.execute("""INSERT INTO chat07
            SELECT engine, (SELECT MAX(branch)+1 FROM chat07 WHERE engine=?), body
            FROM chat07 WHERE engine=? AND branch=?""", (engine, engine, branch))
        if cur.rowcount != 1:
            raise Conflict("branch missing")
        return self.db.execute("SELECT branch FROM chat07 WHERE rowid=?", (cur.lastrowid,)).fetchone()[0]

    def ask(self, prompt, reply):
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("empty prompt")
        raw, past = self._snapshot()
        answer = reply(prompt, past)
        if not isinstance(answer, str) or not answer.strip():
            raise ValueError("invalid reply")
        updated = json.dumps([*past, (prompt, answer)], ensure_ascii=False)
        cur = self.db.execute("UPDATE chat07 SET body=? WHERE engine=? AND branch=? AND body=?",
                              (updated, *self.key, raw))
        if cur.rowcount != 1:
            raise Conflict("conversation changed")
        return answer
