from contextlib import closing
import json
import os
import sqlite3
import time
import uuid
import threading
import random
from contextlib import contextmanager

PATH = os.environ.get("LEDGER_DB", "events.db")


# A worker thread reuses its connection so the last close does not checkpoint
# the WAL between dispatches. API transactions retain their scoped lifetime.
_worker = threading.local()
MAX_TENANT_CLAIMS = 7


@contextmanager
def worker_connection():
    with closing(sqlite3.connect(PATH, timeout=30, isolation_level=None)) as db:
        db.row_factory = sqlite3.Row
        # A machine power failure may replay recent dispatch progress. Stable IDs
        # and receiver deduplication cover it. API acceptance uses FULL sync.
        db.execute("PRAGMA synchronous=NORMAL")
        _worker.db = db
        try:
            yield
        finally:
            del _worker.db


@contextmanager
def transaction(write=False):
    cached = getattr(_worker, "db", None)
    db = cached or sqlite3.connect(PATH, timeout=30, isolation_level=None)
    db.row_factory = sqlite3.Row
    try:
        if write:
            # SQLite's default busy handler eventually polls at 100 ms. A hot
            # worker can reacquire the lock many times between those polls.
            db.execute("PRAGMA busy_timeout=5")
            deadline = time.monotonic() + 30
            while True:
                try:
                    db.execute("BEGIN IMMEDIATE")
                    break
                except sqlite3.OperationalError as exc:
                    if "locked" not in str(exc).lower() or time.monotonic() >= deadline:
                        raise
                    time.sleep(random.uniform(.001, .004))
        else:
            db.execute("BEGIN")
        yield db
        db.commit()
    finally:
        if db.in_transaction:
            db.rollback()
        if cached is None:
            db.close()


def init():
    with closing(sqlite3.connect(PATH, timeout=30)) as db, db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript("""
        CREATE TABLE IF NOT EXISTS tenants(id TEXT PRIMARY KEY, weight INTEGER NOT NULL, pass REAL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS scheduler(id INTEGER PRIMARY KEY CHECK(id=1), floor REAL NOT NULL);
        INSERT OR IGNORE INTO scheduler VALUES(1,0);
        CREATE TABLE IF NOT EXISTS endpoints(
          id TEXT PRIMARY KEY, tenant TEXT NOT NULL, url TEXT NOT NULL, rate REAL NOT NULL,
          tokens REAL NOT NULL, refill REAL DEFAULT 0, pause REAL DEFAULT 0,
          failures INTEGER DEFAULT 0, opened REAL DEFAULT 0, probe TEXT DEFAULT '');
        CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY, tenant TEXT, producer TEXT,
          part TEXT, payload TEXT, accepted REAL, UNIQUE(tenant,producer));
        CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, seq INTEGER, tenant TEXT, ep TEXT,
          part TEXT, head INTEGER, state TEXT, attempts INTEGER DEFAULT 0, due REAL DEFAULT 0,
          owner TEXT DEFAULT '', status INTEGER, finished REAL);
        CREATE UNIQUE INDEX IF NOT EXISTS stream_head ON jobs(ep,part) WHERE head=1;
        CREATE INDEX IF NOT EXISTS successors ON jobs(ep,part,seq);
        CREATE INDEX IF NOT EXISTS ready_heads ON jobs(tenant, state, due, seq) WHERE head=1;
        CREATE INDEX IF NOT EXISTS state_counts ON jobs(tenant,state);
        CREATE INDEX IF NOT EXISTS recent_done ON jobs(tenant,finished DESC) WHERE state='done';
        CREATE INDEX IF NOT EXISTS active_claims ON jobs(tenant,due) WHERE owner!='';
        CREATE INDEX IF NOT EXISTS leased_heads ON jobs(due) WHERE head=1 AND state='pending' AND owner!='';
        CREATE INDEX IF NOT EXISTS event_jobs ON jobs(seq);
        CREATE TABLE IF NOT EXISTS faults(ep TEXT, at REAL);
        CREATE INDEX IF NOT EXISTS fault_window ON faults(ep,at);
        """)


def ingest(tenant, producer, part, payload):
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    with transaction(True) as db:
        event = db.execute("SELECT * FROM events WHERE tenant=? AND producer=?", (tenant,producer)).fetchone()
        if event:
            if (part,encoded) != (event["part"],event["payload"]):
                raise ValueError("event ID already used with different content")
            seq = event["seq"]
        else:
            seq = insert_event(db,tenant,producer,part,encoded)
        return {"sequence":seq,"deliveries":[r[0] for r in db.execute("SELECT id FROM jobs WHERE seq=? ORDER BY ep",(seq,))]}


def insert_event(db,tenant,producer,part,encoded):
    if not db.execute("SELECT 1 FROM tenants WHERE id=?", (tenant,)).fetchone():
        raise KeyError(tenant)
    seq = db.execute("INSERT INTO events(tenant,producer,part,payload,accepted) VALUES(?,?,?,?,?)",
                     (tenant,producer,part,encoded,time.time())).lastrowid
    for ep, in db.execute("SELECT id FROM endpoints WHERE tenant=?", (tenant,)):
        head = db.execute("SELECT state FROM jobs WHERE ep=? AND part=? AND head=1",(ep,part)).fetchone()
        state = "dead" if head and head[0]=="dead" else "pending"
        db.execute("INSERT INTO jobs(id,seq,tenant,ep,part,head,state) VALUES(?,?,?,?,?,?,?)",
                   (uuid.uuid4().hex,seq,tenant,ep,part,int(head is None),state))
    return seq
