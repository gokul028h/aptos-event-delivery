"""Measure contention and healthy progress with 30 tenants and 200 endpoints."""
import argparse
import json
import math
import sqlite3
import time
from contextlib import closing

from harness.stack import stack, until


def profile(replicas, slow_tenants):
    config = {
        f"T{i:02}": (1, [
            (f"{'slow' if i < slow_tenants else 'healthy'}-{n}", 500)
            for n in range(7 if i < 20 else 6)
        ]) for i in range(30)
    }
    healthy = "T29"
    with stack(config) as run:
        for tenant in config:
            if tenant != healthy:
                for i in range(3):
                    run.send(tenant, i, str(i))
        run.env["SLOW_ENDPOINTS"] = json.dumps([f"{tenant}/{name}" for tenant, (_, endpoints) in config.items()
                                                for name, _ in endpoints if name.startswith("slow-")])
        for _ in range(replicas):
            run.launch("app.worker")
        with closing(sqlite3.connect(run.db, timeout=30)) as db:
            active = "SELECT count(*) FROM jobs WHERE owner!='' AND due>?"
            until(lambda: db.execute(active, (time.time(),)).fetchone()[0], lambda n: n >= replicas)
            started = time.monotonic()
            for i in range(10):
                run.send(healthy, i, "probe")
            occupancy, lock_ms = [], []
            while len(run.receipts(healthy)) < 60:
                assert time.monotonic() - started < 120
                occupancy.append(db.execute(active, (time.time(),)).fetchone()[0])
                tick = time.perf_counter()
                db.execute("BEGIN IMMEDIATE")
                db.rollback()
                lock_ms.append((time.perf_counter() - tick)*1000)
                time.sleep(.1)
            receipts = run.receipts(healthy)
            times = dict(db.execute("SELECT j.id,e.accepted FROM jobs j JOIN events e USING(seq) WHERE j.tenant=?", (healthy,)))
            samples = sorted(r["at"] - times[r["id"]] for r in receipts)
            pending = db.execute("SELECT count(*) FROM jobs WHERE state='pending'").fetchone()[0]
            elapsed = time.monotonic() - started
        print(json.dumps(dict(source="staged HTTP then healthy HTTP probe", replicas=replicas,
                              tenants=len(config), endpoints=sum(len(c[1]) for c in config.values()),
                              slow_tenants=slow_tenants, healthy_receipts=len(receipts),
                              healthy_p95_s=samples[math.ceil(.95*len(samples))-1],
                              healthy_receipts_per_s=len(receipts)/elapsed, pending=pending,
                              peak_sampled_claims=max(occupancy,default=0),
                              max_sqlite_write_wait_ms=max(lock_ms,default=0))), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--replicas", type=int, choices=(1, 2), required=True)
    parser.add_argument("--slow-tenants", type=int, choices=(1, 2), default=1)
    args = parser.parse_args()
    profile(args.replicas, args.slow_tenants)
