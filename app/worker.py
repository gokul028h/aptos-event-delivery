import hashlib
import hmac
import json
import os
import random
import signal
import threading
import time
import uuid
from email.utils import parsedate_to_datetime

import httpx

from app.db import MAX_TENANT_CLAIMS, init, transaction, worker_connection

LEASE = 45
LIMIT = int(os.environ.get("MAX_ATTEMPTS", 8))
STOP = threading.Event()
WORKER_ID = uuid.uuid4().hex
SLOW_ENDPOINTS = json.loads(os.getenv("SLOW_ENDPOINTS", "[]"))


def signatures(body):
    from pathlib import Path
    path = os.environ.get("SIGNING_KEYS_FILE")
    keys = json.loads(Path(path).read_text() if path else os.environ["SIGNING_KEYS"])
    return ",".join(k+"="+hmac.new(v.encode(), body, hashlib.sha256).hexdigest() for k,v in keys.items())


def retry_seconds(value, now):
    try:
        return max(0, int(value))
    except (ValueError, TypeError):
        try:
            return max(0, parsedate_to_datetime(value).timestamp()-now)
        except (ValueError, TypeError, OverflowError):
            return 1


def quarantine(db, job):
    db.execute("""UPDATE jobs SET state='dead',owner=''
                  WHERE ep=? AND part=? AND seq>=? AND state='pending'""",
               (job["ep"], job["part"], job["seq"]))


def claim(now=None, worker_id=None, excluded_endpoints=()):
    with transaction(True) as db:
        if now is None:
            now = time.time()
        if STOP.is_set():
            return None
        # A claim consumes an attempt even if the remote outcome is unknown.
        expired = db.execute("""SELECT ep,part,seq FROM jobs
            WHERE head=1 AND state='pending' AND owner!='' AND due<=? AND attempts>=?
        """, (now, LIMIT)).fetchall()
        for head in expired:
            quarantine(db, head)
        # Stride scheduling: one dispatch advances virtual time inversely to weight.
        tenants = db.execute("""
            SELECT t.*, max(t.pass, s.floor) AS position FROM tenants t CROSS JOIN scheduler s WHERE (
                SELECT count(*) FROM jobs j
                WHERE j.tenant=t.id AND j.owner!='' AND j.due>?
            ) < ? AND (? IS NULL OR (
                SELECT count(*) FROM jobs j WHERE j.tenant=t.id AND j.owner!=''
                    AND j.due>? AND instr(j.owner, ?) = 1
            ) < 3) ORDER BY position,t.id
        """, (now, MAX_TENANT_CLAIMS, worker_id, now, worker_id and worker_id + ":")).fetchall()
        for tenant in tenants:
            job = db.execute("""
              SELECT j.*, e.url,e.rate,e.tokens,e.refill,e.opened,e.probe,v.payload
              FROM jobs j JOIN endpoints e ON e.id=j.ep JOIN events v ON v.seq=j.seq
              WHERE j.tenant=? AND j.head=1 AND j.state='pending' AND j.due<=?
                AND e.id NOT IN (SELECT value FROM json_each(?))
                AND e.pause<=? AND e.opened<=?
                AND (e.probe='' OR NOT EXISTS
                  (SELECT 1 FROM jobs p WHERE p.id=e.probe AND p.due>? AND p.owner!=''))
                AND min(max(1,e.rate),e.tokens+max(0,?-e.refill)*e.rate)>=1
              ORDER BY j.due,j.seq LIMIT 1
            """,(tenant["id"],now,json.dumps(excluded_endpoints),now,now,now,now)).fetchone()
            if not job:
                continue
            token = (worker_id + ":" if worker_id else "") + uuid.uuid4().hex
            tokens = min(max(1,job["rate"]),job["tokens"]+(now-job["refill"])*job["rate"])
            db.execute("UPDATE endpoints SET tokens=?, refill=?, probe=? WHERE id=?",
                       (tokens-1,now,job["id"] if job["opened"] else "",job["ep"]))
            db.execute("UPDATE jobs SET owner=?,due=?,attempts=attempts+1 WHERE id=?",
                       (token,now+LEASE,job["id"]))
            # A tenant returning from an idle period starts at the shared clock.
            db.execute("UPDATE scheduler SET floor=? WHERE id=1", (tenant["position"],))
            db.execute("UPDATE tenants SET pass=?+1.0/weight WHERE id=?", (tenant["position"], tenant["id"]))
            return dict(job,owner=token,attempts=job["attempts"]+1)
    return None


def finish(job, status, retry_after, now=None):
    with transaction(True) as db:
        if now is None:
            now = time.time()
        current = db.execute("SELECT owner FROM jobs WHERE id=?", (job["id"],)).fetchone()
        if current[0]!=job["owner"]:
            return
        ep = job["ep"]
        endpoint = db.execute("SELECT * FROM endpoints WHERE id=?", (ep,)).fetchone()
        probe = endpoint["probe"]==job["id"]
        if 200<=status<300:
            if probe:
                db.execute("UPDATE endpoints SET opened=0,probe='' WHERE id=?", (ep,))
                db.execute("DELETE FROM faults WHERE ep=?", (ep,))
            db.execute("UPDATE jobs SET head=0,state='done',owner='',finished=?,status=? WHERE id=?",
                       (now,status,job["id"]))
            db.execute("""UPDATE jobs SET head=1 WHERE id=(SELECT id FROM jobs WHERE ep=? AND part=?
                          AND seq>? ORDER BY seq LIMIT 1)""",(ep,job["part"],job["seq"]))
            return
        if status==429:
            db.execute("UPDATE endpoints SET pause=max(pause,?) WHERE id=?", (now+retry_seconds(retry_after,now),ep))
        db.execute("DELETE FROM faults WHERE ep=? AND at<?",(ep,now-10))
        db.execute("INSERT INTO faults VALUES(?,?)",(ep,now))
        count = db.execute("SELECT count(*) FROM faults WHERE ep=?", (ep,)).fetchone()[0]
        if probe or (count>=5 and not endpoint["opened"]):
            db.execute("UPDATE endpoints SET opened=?,probe='' WHERE id=?", (now+30,ep))
        delay = random.uniform(0.5,1)*min(60,2**min(6, job["attempts"]-1))
        db.execute("UPDATE jobs SET owner='',due=?,status=? WHERE id=?", (now+delay,status,job["id"]))
        if job["attempts"]>=LIMIT:
            quarantine(db, job)


def run(protected=False):
    with worker_connection(), httpx.Client(timeout=15, trust_env=False) as client:
        while not STOP.is_set():
            job = claim(worker_id=WORKER_ID, excluded_endpoints=SLOW_ENDPOINTS if protected else ())
            if job is None:
                STOP.wait(0.05)
                continue
            body = json.dumps({"delivery_id":job["id"],"tenant":job["tenant"],"partition_key":job["part"],
                               "sequence":job["seq"],"payload":json.loads(job["payload"])},separators=(",",":")).encode()
            if os.getenv("TRACE_WORKER_CLAIMS") == "1":
                print("claimed", job["id"], flush=True)
            try:
                response = client.post(job["url"],content=body,headers={"Content-Type":"application/json",
                    "X-Delivery-ID":job["id"],"X-Signature":signatures(body)})
                status, retry = response.status_code,response.headers.get("retry-after")
            except httpx.RequestError:
                status, retry = 0,None
            finish(job,status,retry)


if __name__=="__main__":
    init()
    signatures(b"")
    def drain(*_):
        STOP.set()
        print("draining", flush=True)

    signal.signal(signal.SIGTERM, drain)
    threads = [threading.Thread(target=run, args=(slot == 0,)) for slot in range(4)]
    for thread in threads:
        thread.start()
    while not STOP.wait(1):
        if any(not thread.is_alive() for thread in threads):
            os._exit(1)
    for thread in threads:
        thread.join()

