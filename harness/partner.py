from contextlib import asynccontextmanager, closing
import asyncio
import hashlib
import hmac
import json
import os
import sqlite3
import time
from pathlib import Path
from fastapi import FastAPI, Request, HTTPException, Response

PATH = os.environ.get("RECEIPT_DB","/data/receipts.db")


def initialize(db):
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("""CREATE TABLE IF NOT EXISTS receipts(n INTEGER PRIMARY KEY,id TEXT UNIQUE,
               endpoint TEXT,tenant TEXT,part TEXT,seq INTEGER, at REAL)""")
    db.execute("CREATE TABLE IF NOT EXISTS calls(n INTEGER PRIMARY KEY,ep TEXT,id TEXT,status INTEGER,at REAL)")
    db.execute("CREATE INDEX IF NOT EXISTS call_id ON calls(id)")
    db.execute("CREATE TABLE IF NOT EXISTS signatures(id TEXT, versions TEXT)")
    db.execute("CREATE INDEX IF NOT EXISTS tenant_receipts ON receipts(tenant,n)")


@asynccontextmanager
async def lifespan(app):
    with closing(sqlite3.connect(PATH, timeout=30)) as db:
        initialize(db)
        app.state.writer = db
        yield


app = FastAPI(lifespan=lifespan)


@app.get("/receipts")
def receipts(after:int=0, tenant:str=""):
    with closing(sqlite3.connect(PATH, timeout=30)) as db:
        db.row_factory=sqlite3.Row
        return [dict(r) for r in db.execute("SELECT * FROM receipts WHERE n>? AND (?='' OR tenant=?) ORDER BY n LIMIT 5000",(after,tenant,tenant))]


def flapping_status(attempt):
    # Fault phase: ten failures in the first 25 requests, including an opening burst.
    return 500 if attempt in {0, 1, 2, 3, 4, 8, 12, 16, 20, 24} else 200


@app.post("/hooks/{mode}")
async def receive(mode:str, request:Request):
    body=await request.body()
    keys=json.loads(Path(os.environ.get("VERIFY_KEYS_FILE") or os.environ["SIGNING_KEYS_FILE"]).read_text())
    supplied=dict(item.split("=",1) for item in request.headers.get("x-signature","").split(",") if "=" in item)
    verified = {k for k, v in keys.items() if hmac.compare_digest(
        supplied.get(k, ""), hmac.new(v.encode(), body, hashlib.sha256).hexdigest())}
    trusted = verified
    if mode == "rotate" and {"v1", "v2"} <= supplied.keys():
        # Alternate independent one-key trust policies during overlap.
        with closing(sqlite3.connect(PATH)) as reader:
            count = reader.execute("SELECT count(*) FROM signatures WHERE versions='v1,v2'").fetchone()[0]
        trusted = verified & {"v1" if count % 2 == 0 else "v2"}
    if not trusted:
        raise HTTPException(401,"invalid signature")
    event=json.loads(body)
    if mode=="slow" or mode.startswith("slow-"):
        await asyncio.sleep(10)
    # Async handlers share the event-loop thread. No await occurs in this transaction.
    with request.app.state.writer as db:
        first=not db.execute("SELECT 1 FROM calls WHERE id=? LIMIT 1",(event["delivery_id"],)).fetchone()
        status=200
        if mode=="limited" and first:
            status=429
        elif mode=="pause" and first and event["payload"].get("event")=="paid":
            status=429
        elif mode=="breaker" and first and db.execute("SELECT count(*) FROM calls WHERE ep='breaker' AND status=503").fetchone()[0] < 5:
            status=503
        elif mode=="poison" and event["payload"].get("event")=="first" and db.execute(
            "SELECT count(*) FROM calls WHERE id=?", (event["delivery_id"],)).fetchone()[0] < 2:
            status=503
        elif mode=="flap":
            attempt = db.execute("SELECT count(*) FROM calls WHERE ep='flap'").fetchone()[0]
            status = flapping_status(attempt)
        db.execute("INSERT INTO calls(ep,id,status,at) VALUES(?,?,?,?)",(mode,event["delivery_id"],status,time.time()))
        if mode=="rotate":
            db.execute("INSERT INTO signatures VALUES(?,?)", (event["delivery_id"], ",".join(sorted(verified))))
        if status==200:
            db.execute("INSERT OR IGNORE INTO receipts(id,endpoint,tenant,part,seq,at) VALUES(?,?,?,?,?,?)",
                (event["delivery_id"],mode,event["tenant"],event["partition_key"],event["sequence"],time.time()))
    if mode=="healthy" and first and event.get("payload", {}).get("_rollout_hold") is True:
        await asyncio.sleep(8)
    if mode=="crash" and first:
        await asyncio.sleep(10)
    return Response(status_code=status,headers={"Retry-After":"30"} if status==429 else {})
