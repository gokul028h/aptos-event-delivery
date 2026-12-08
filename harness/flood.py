"""Seed one tenant backlog, then time ten HTTP submissions to the independent receiver."""
import argparse
import math
import sqlite3
import time
import uuid
import httpx
from app.db import transaction,insert_event


def measure(count,api,receiver):
    prefix=uuid.uuid4().hex
    for start in range(0,count,500):
        with transaction(True) as db:
            for i in range(start,min(start+500,count)):
                insert_event(db,"A",prefix+str(i),prefix+str(i%200),'{}')
    expected={}
    with httpx.Client(trust_env=False,timeout=30) as client:
        for i in range(10):
            sent=time.time()
            r=client.post(api+"/events",json={"tenant":"B","partition_key":prefix,"event_id":prefix+str(i),"payload":{}})
            r.raise_for_status()
            expected[r.json()["deliveries"][0]]=sent
        samples=[]
        cursor=0
        deadline=time.monotonic()+60
        while expected and time.monotonic()<deadline:
            response=client.get(receiver+"/receipts",params={"after":cursor,"tenant":"B"})
            response.raise_for_status()
            for row in response.json():
                cursor=row["n"]
                if row["id"] in expected:
                    samples.append(row["at"]-expected.pop(row["id"]))
            time.sleep(0.02)
        assert not expected,"missing B receipts"
        p95=sorted(samples)[math.ceil(.95*len(samples))-1]
        print(f"A backlog generated={count}, B receipts={len(samples)}, B p95={p95:.3f}s")
        assert p95<2,p95


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--count",type=int,default=100000)
    p.add_argument("--api",default="http://api:8000")
    p.add_argument("--receiver",default="http://partner:8001")
    args=p.parse_args()
    measure(args.count,args.api,args.receiver)
