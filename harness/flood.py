"""Load fixtures use the production insertion transaction. Probe events use HTTP."""
import argparse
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
        for start in range(0, count, 10000):
            with conn:
                for i in range(start, min(start + 10000, count)):
                    for tenant in tenants:
                        insert_event(conn, tenant, f"{prefix}-{i}", f"key-{i % 100}", "{}")


def reconcile_backlog(run, total, timeout):
    def count():
        with closing(sqlite3.connect(run.db)) as conn:
            return conn.execute("SELECT count(*) FROM jobs WHERE state='done'").fetchone()[0]

    deadline = time.monotonic() + timeout
    while count() < total:
        if time.monotonic() >= deadline:
            raise AssertionError(f"Only {count()} of {total} jobs acknowledged")
        time.sleep(2)
    with closing(sqlite3.connect(run.db)) as conn:
        conn.execute("ATTACH DATABASE ? AS partner", (str(run.receipt_db),))
        missing = conn.execute("""
            SELECT count(*) FROM jobs j LEFT JOIN partner.receipts r ON r.id=j.id
            WHERE r.id IS NULL OR r.seq!=j.seq OR r.part!=j.part OR r.tenant!=j.tenant
        """).fetchone()[0]
        receipts = conn.execute("SELECT count(*) FROM partner.receipts").fetchone()[0]
        inversions = conn.execute("""
            SELECT count(*) FROM (
                SELECT seq,lag(seq) OVER(PARTITION BY tenant,endpoint,part ORDER BY n) AS prev
                FROM partner.receipts
            ) WHERE seq<=prev
        """).fetchone()[0]
    assert count() == total == receipts and missing == inversions == 0
    print(json.dumps(dict(test="full_drain", accepted=total, receipts=receipts,
                          missing=missing, inversions=inversions)), flush=True)


def noisy_neighbor(drain=False):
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
        if p95 >= 2:
            with closing(sqlite3.connect(run.db)) as conn:
                print("B timeline (accept, ack, attempts)", list(conn.execute("""
                    SELECT e.accepted,j.finished,j.attempts FROM events e JOIN jobs j USING(seq)
                    WHERE e.tenant='B' ORDER BY e.seq""")), flush=True)
            with closing(sqlite3.connect(run.receipt_db)) as conn:
                print("Receipts per second", list(conn.execute("""
                    SELECT cast(at AS int),tenant,count(*) FROM receipts GROUP BY 1,2 ORDER BY 1,2""")), flush=True)
        assert depth >= 99000 and min(samples) >= 0 and p95 < 2
        if drain:
            reconcile_backlog(run, 100010, timeout=3600)


def weighted():
    with stack({"A": (3, [("healthy", 1000)]), "B": (1, [("healthy", 1000)])}) as run:
        # Each 1,000/s bucket admits at most 61,000 requests in one minute,
        # including its initial burst. Keep both tenants backlogged on fast hosts.
        seed(run.db, ["A", "B"], 100000)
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
        print(json.dumps(dict(test="weighted", seconds=60, fixture_per_tenant=100000, receipts=counts, pending=pending, ratio=round(ratio, 4))), flush=True)
        assert len(pending) == 2 and min(pending.values()) > 0 and 2.7 <= ratio <= 3.3


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--drain", action="store_true", help="Reconcile every delivery from the first flood")
    args = parser.parse_args()
    noisy_neighbor(drain=args.drain)
    noisy_neighbor()
    weighted()
