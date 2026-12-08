"""Run actual HTTP ingress, receiver and two worker processes on an isolated database."""
from contextlib import closing
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

import httpx


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        return s.getsockname()[1]


def until(read, predicate, timeout=65):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        try:
            value=read()
            if predicate(value):
                return value
        except httpx.TransportError:
            pass
        time.sleep(.05)
    raise AssertionError("timed out waiting for "+str(read))


def main():
    from app import db
    from harness.flood import measure
    with tempfile.TemporaryDirectory() as directory, httpx.Client(trust_env=False) as client:
        api_port, partner_port=port(),port()
        api=f"http://127.0.0.1:{api_port}"
        receiver=f"http://127.0.0.1:{partner_port}"
        config={t:{"weight":w,"endpoints":[["healthy",receiver+"/hooks/healthy",500]]} for t,w in [("A",3),("B",1)]}
        config["chaos"]={"weight":1,"endpoints":[["crash",receiver+"/hooks/crash",100]]}
        config["mixed"]={"weight":1,"endpoints":[[m,receiver+"/hooks/"+m,100] for m in ["healthy","flap","limited","slow"]]}
        db.PATH=directory+"/events.db"
        env=dict(os.environ,LEDGER_DB=db.PATH,RECEIPT_DB=directory+"/partner.db",SUBSCRIPTIONS=json.dumps(config),
                 SIGNING_KEYS_FILE=str(Path("config/signing.json").resolve()))
        procs=[]
        def launch(*args):
            p=subprocess.Popen([sys.executable,"-m",*args],env=env,stdout=subprocess.DEVNULL)
            procs.append(p)
            return p
        def send(tenant,i):
            r=client.post(api+"/events",json={"tenant":tenant,"event_id":str(i),"partition_key":"order","payload":{"i":i}})
            r.raise_for_status()
            return r.json()["deliveries"]
        def receipts(tenant):
            return client.get(receiver+"/receipts",params={"tenant":tenant}).json()
        try:
            launch("uvicorn","app.api:app","--port",str(api_port))
            launch("uvicorn","harness.partner:app","--port",str(partner_port))
            until(lambda:client.get(api+"/health").status_code,lambda code:code==200)
            until(lambda:receipts("chaos"),lambda rows:rows==[])
            first=launch("app.worker")
            expected=send("chaos",1)+send("chaos",2)
            until(lambda:receipts("chaos"),lambda rows:len(rows)==1)
            first.kill()
            first.wait()
            launch("app.worker")
            launch("app.worker")
            mixed=send("mixed",1)+send("mixed",2)
            rows=until(lambda:receipts("chaos"),lambda rows:len(rows)==2)
            assert [r["id"] for r in rows]==expected
            import sqlite3
            with closing(sqlite3.connect(env["RECEIPT_DB"])) as con:
                duplicates=con.execute("SELECT count(*) FROM calls WHERE id=?",(expected[0],)).fetchone()[0]
            assert duplicates>=2
            rows=until(lambda:receipts("mixed"),lambda rows:len(rows)==len(mixed),100)
            assert {r["id"] for r in rows}==set(mixed)
            for ep in {r["endpoint"] for r in rows}:
                seq=[r["seq"] for r in rows if r["endpoint"]==ep]
                assert seq==sorted(seq)
            print("Crash after receipt: same ID retried; 2 ordered distinct effects. Mixed endpoints: 8 ordered receipts.",flush=True)
            measure(100000,api,receiver)
        finally:
            for proc in reversed(procs):
                if proc.poll() is None:
                    proc.terminate()
                proc.wait()


if __name__=="__main__":
    main()
