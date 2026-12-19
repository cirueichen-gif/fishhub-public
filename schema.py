"""Stable storage contract. No application or provider imports."""
def install(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS audit(
      seq INTEGER PRIMARY KEY, at TEXT DEFAULT CURRENT_TIMESTAMP,
      job TEXT, actor TEXT, version INTEGER, action TEXT);
    CREATE TRIGGER IF NOT EXISTS state_log AFTER UPDATE OF state ON jobs
    BEGIN
      INSERT INTO audit(job,actor,version,action)
      VALUES(NEW.id,NEW.owner,NEW.version,OLD.state||'>'||NEW.state);
    END;
    CREATE TABLE IF NOT EXISTS receipts(
      ref TEXT PRIMARY KEY, event INTEGER UNIQUE, outcome TEXT);
    """)

def install_gate(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS started(event INTEGER PRIMARY KEY);
    CREATE TRIGGER IF NOT EXISTS start_log AFTER INSERT ON started BEGIN
      INSERT INTO audit(job,actor,version,action)
      SELECT job,actor,granted,'dispatch' FROM requests WHERE event=NEW.event;
    END;
    """)

def install_tasks(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS labels(job TEXT PRIMARY KEY,title TEXT);
    CREATE TABLE IF NOT EXISTS needs(job TEXT,parent TEXT,PRIMARY KEY(job,parent));
    CREATE TABLE IF NOT EXISTS outputs(job TEXT,version INTEGER,actor TEXT,body TEXT,
      at TEXT DEFAULT CURRENT_TIMESTAMP,PRIMARY KEY(job,version));
    CREATE TABLE IF NOT EXISTS inputs(job TEXT,version INTEGER,parent TEXT,revision INTEGER,
      PRIMARY KEY(job,version,parent));
    CREATE TRIGGER IF NOT EXISTS capture_inputs AFTER UPDATE OF state ON jobs
    WHEN NEW.state='busy' AND OLD.state='ready' BEGIN
      INSERT INTO inputs SELECT NEW.id,NEW.version,p.id,p.version FROM needs n
      JOIN jobs p ON n.parent=p.id WHERE n.job=NEW.id;
    END;
    CREATE TRIGGER IF NOT EXISTS capture_output AFTER UPDATE OF state ON jobs
    WHEN NEW.state='done' AND OLD.state='busy' BEGIN
      INSERT INTO outputs(job,version,actor,body) VALUES(NEW.id,NEW.version,NEW.owner,NEW.progress);
    END;
    """)

