import math
from pathlib import Path
from fastapi.responses import FileResponse

import json
import os
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from app.db import MAX_TENANT_CLAIMS, init, ingest, transaction


@asynccontextmanager
async def lifespan(_):
    init()
    with transaction(True) as db:
        for tenant, settings in json.loads(os.environ.get("SUBSCRIPTIONS","{}")).items():
            weight = settings["weight"]
            assert weight > 0
            db.execute("INSERT OR IGNORE INTO tenants(id,weight) VALUES(?,?)",(tenant,weight))
            for name, url, rate in settings["endpoints"]:
                assert rate > 0
                db.execute("INSERT OR IGNORE INTO endpoints(id,tenant,url,rate,tokens) VALUES(?,?,?,?,?)",
                           (tenant+"/"+name,tenant,url,rate,max(1,rate)))
    yield


app = FastAPI(title="Ordered event delivery",lifespan=lifespan)


class Event(BaseModel):
    tenant: str = Field(min_length=1)
    event_id: str = Field(min_length=1)
    partition_key: str = Field(min_length=1)
    payload: dict


@app.post("/events",status_code=202)
def accept(event: Event):
    try:
        return ingest(event.tenant,event.event_id,event.partition_key,event.payload)
    except KeyError:
        raise HTTPException(404,"unknown tenant")
    except ValueError as exc:
        raise HTTPException(409,str(exc))


@app.get("/health")
def health():
    with transaction() as db:
        db.execute("SELECT 1 FROM tenants LIMIT 1")
    return {"ready":True}


@app.get("/deliveries/{delivery_id}/explain")
def explain(delivery_id: str):
    with transaction() as db:
        now = time.time()
        job = db.execute("SELECT * FROM jobs WHERE id=?",(delivery_id,)).fetchone()
        if not job:
            raise HTTPException(404,"unknown delivery")
        result = {"delivery_id":delivery_id,"state":job["state"],"observed_at":now}
        if job["state"]=="done":
            return dict(result,reason="acknowledged",finished=job["finished"])
        head = db.execute("SELECT * FROM jobs WHERE ep=? AND part=? AND head=1",(job["ep"],job["part"])).fetchone()
        ep = db.execute("SELECT * FROM endpoints WHERE id=?",(job["ep"],)).fetchone()
        controls = {}
        for name, until in [("endpoint_retry_after",ep["pause"]),("circuit_open",ep["opened"]),
                            ("claim_expiry" if head["owner"] else "retry_backoff",head["due"]),
                            ("next_token",ep["refill"]+(1-ep["tokens"])/ep["rate"])]:
            if until>now:
                controls[name]=until
        if head["state"]=="dead":
            reason="requires_dlq_replay"
        elif head["owner"] and head["due"]>now:
            reason="attempt_in_progress"
        elif ep["probe"] and ep["probe"]!=head["id"] and db.execute(
            "SELECT 1 FROM jobs WHERE id=? AND owner!='' AND due>?",(ep["probe"],now)).fetchone():
            reason="half_open_probe_in_progress"
        elif not controls and db.execute(
            "SELECT count(*) FROM jobs WHERE tenant=? AND owner!='' AND due>?",
            (job["tenant"], now)).fetchone()[0] >= MAX_TENANT_CLAIMS:
            reason="tenant_concurrency_limit"
        else:
            reason=max(controls,key=controls.get) if controls else "eligible_for_worker"
        return dict(result,reason=reason if head["id"]==delivery_id else "earlier_delivery_pending",
                    head={"id":head["id"],"sequence":head["seq"],"reason":reason,"last_status":head["status"]},
                    controls=controls)


@app.post("/deliveries/{delivery_id}/replay")
def replay(delivery_id: str):
    with transaction(True) as db:
        row = db.execute("SELECT * FROM jobs WHERE id=?",(delivery_id,)).fetchone()
        if not row:
            raise HTTPException(404,"unknown delivery")
        if row["state"]!="dead":
            raise HTTPException(409,"stream is not quarantined")
        count = db.execute("""UPDATE jobs SET state='pending',attempts=0,due=0
                              WHERE ep=? AND part=? AND state='dead'""",(row["ep"],row["part"])).rowcount
        return {"restored":count}


@app.get("/metrics")
def metrics():
    with transaction() as db:
        queues = db.execute("""SELECT j.tenant,j.state,count(*) AS deliveries,min(e.accepted) AS oldest_accepted,
                               sum(max(0,j.attempts-1)) AS retries FROM jobs j JOIN events e USING(seq)
                               GROUP BY j.tenant,j.state""")
        return {"queues":[dict(r) for r in queues],"endpoints":[dict(r) for r in db.execute(
            "SELECT id,pause,opened,probe FROM endpoints")]}

@app.get("/", include_in_schema=False)
@app.get("/monitor", include_in_schema=False)
@app.get("/dashboard", include_in_schema=False)
def dashboard():
    return FileResponse(Path(__file__).with_name("dashboard.html"), media_type="text/html")


@app.get("/metrics/latency")
def latency():
    rows = []
    with transaction() as db:
        observed = time.time()
        for tenant, in db.execute("SELECT id FROM tenants ORDER BY id"):
            counts = dict(db.execute(
                "SELECT state,count(*) FROM jobs WHERE tenant=? AND state IN ('dead','pending') GROUP BY state",
                (tenant,)))
            values = sorted(r[0] for r in db.execute("""
                SELECT j.finished-e.accepted FROM jobs j JOIN events e USING(seq)
                WHERE j.tenant=? AND j.state='done' ORDER BY j.finished DESC LIMIT 500
            """, (tenant,)))
            n = len(values)
            rows.append(dict(tenant=tenant, samples=n, pending=counts.get("pending", 0),
                             dead=counts.get("dead", 0), p50_s=values[(n-1)//2] if n else None,
                             p95_s=values[math.ceil(.95*n)-1] if n else None))
    return {"observed_at": observed, "tenants": rows}

@app.get("/monitor/data")
def monitor_data(tenant: str = ""):
    with transaction() as db:
        now = time.time()
        tenants = [dict(r) for r in db.execute("SELECT id,weight FROM tenants ORDER BY id")]
        deliveries = [dict(r) for r in db.execute("""
            SELECT j.id,j.tenant,j.ep,j.part,j.seq,j.state,j.attempts,j.status,j.finished,e.accepted
            FROM jobs j JOIN events e USING(seq)
            WHERE (?='' OR j.tenant=?) ORDER BY j.seq DESC,j.ep LIMIT 60
        """, (tenant,tenant))]
        counts = dict(db.execute("SELECT state,count(*) FROM jobs WHERE (?='' OR tenant=?) GROUP BY state",(tenant,tenant)))
        endpoints = [dict(r) for r in db.execute(
            "SELECT id,tenant,rate,pause,opened,probe FROM endpoints WHERE (?='' OR tenant=?) ORDER BY id",(tenant,tenant))]
        start = int(now // 10)*10-290
        accepted = dict(db.execute("""
            SELECT cast(accepted/10 AS INTEGER)*10,count(*) FROM events
            WHERE accepted>=? AND (?='' OR tenant=?) GROUP BY 1
        """,(start,tenant,tenant)))
        completed = dict(db.execute("""
            SELECT cast(finished/10 AS INTEGER)*10,count(*) FROM jobs
            WHERE state='done' AND finished>=? AND (?='' OR tenant=?) GROUP BY 1
        """,(start,tenant,tenant)))
        series = [dict(at=t,accepted=accepted.get(t,0),completed=completed.get(t,0))
                  for t in range(start,start+300,10)]
    return dict(observed_at=now,tenants=tenants,counts=counts,endpoints=endpoints,
                deliveries=deliveries,series=series,
                profile={"name":os.environ.get("AUTHOR_NAME","Gokul Raj"),
                         "email":os.environ.get("AUTHOR_EMAIL","mailsforgokulraj@gmail.com")})

@app.get("/dashboard.js", include_in_schema=False)
def dashboard_script():
    return FileResponse(Path(__file__).with_name("dashboard.js"), media_type="text/javascript")
