"""Load fixtures use the production insertion transaction. Probe events use HTTP."""
import json
import math
import sqlite3
import time
import uuid
from contextlib import closing

from app.db import insert_event
from harness.stack import stack, until


def seed(path, tenants, count):
    prefix = uuid.uuid4().hex[:12]
    with closing(sqlite3.connect(path, timeout=30)) as conn:
        for start in range(0, count, 500):
            with conn:
                for i in range(start, min(start + 500, count)):
                    for tenant in tenants:
                        insert_event(conn, tenant, f"{prefix}-{i}", f"key-{i % 100}", "{}")


def noisy_neighbor():
    with stack({t: (1, [("healthy", 500)]) for t in ["A", "B"]}) as run:
        seed(run.db, ["A"], 100_000)
        # Observe the backlog in the same transaction as the first B acceptance.
        with closing(sqlite3.connect(run.db)) as conn, conn:
            conn.executescript("""
                CREATE TABLE arrival(depth INTEGER);
                CREATE TRIGGER observe_b AFTER INSERT ON events
                WHEN NEW.tenant='B' AND NOT EXISTS(SELECT 1 FROM arrival)
                BEGIN INSERT INTO arrival SELECT count(*) FROM jobs WHERE tenant='A' AND state='pending'; END;
            """)
        run.workers()
        until(lambda: run.receipts("A"), bool)
        expected = []
        for i in range(10):
            expected.extend(run.send("B", i))
        receipts = until(lambda: run.receipts("B"), lambda rows: len(rows) == 10)
        assert [row["id"] for row in receipts] == expected
        with closing(sqlite3.connect(run.db)) as conn:
            depth = conn.execute("SELECT depth FROM arrival").fetchone()[0]
            accepted = dict(conn.execute("SELECT j.id,e.accepted FROM jobs j JOIN events e USING(seq) WHERE j.tenant='B'"))
        samples = [row["at"] - accepted[row["id"]] for row in receipts]
        p95 = sorted(samples)[math.ceil(.95 * len(samples)) - 1]
        print(json.dumps(dict(test="equal_weight", generated=100000, pending_at_first_B=depth,
                              samples_s=[round(n, 4) for n in samples], p95_s=round(p95, 4))), flush=True)
        assert depth >= 99000 and min(samples) >= 0 and p95 < 2


def weighted():
    with stack({"A": (3, [("healthy", 1000)]), "B": (1, [("healthy", 1000)])}) as run:
        seed(run.db, ["A", "B"], 15000)
        run.workers()
        until(lambda: run.receipts("B"), bool)
        start = time.time()
        time.sleep(60)
        with closing(sqlite3.connect(run.receipt_db)) as conn:
            counts = dict(conn.execute("SELECT tenant,count(*) FROM receipts WHERE at>=? AND at<? GROUP BY tenant",
                                       (start, start + 60)))
        ratio = counts["A"] / counts["B"]
        with closing(sqlite3.connect(run.db)) as conn:
            pending = dict(conn.execute("SELECT tenant,count(*) FROM jobs WHERE state='pending' GROUP BY tenant"))
        print(json.dumps(dict(test="weighted", seconds=60, receipts=counts, pending=pending, ratio=round(ratio, 4))), flush=True)
        assert min(pending.values()) > 0 and len(pending) == 2 and 2.7 <= ratio <= 3.3


if __name__ == "__main__":
    noisy_neighbor()
    noisy_neighbor()
    weighted()
