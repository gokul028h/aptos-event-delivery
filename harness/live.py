"""Black-box crash, retry, endpoint-control, rotation and replay checks."""
from concurrent.futures import ThreadPoolExecutor
from itertools import groupby
import threading
import json
import sqlite3
import time
from contextlib import closing

from harness.stack import stack, until


def reconciled(run, tenant, accepted):
    rows = until(lambda: run.receipts(tenant), lambda rows: len(rows) >= len(accepted), 120)
    assert {r["id"] for r in rows} == set(accepted) and len(rows) == len(accepted)
    previous = {}
    for row in rows:
        key = (row["endpoint"], row["part"])
        assert row["seq"] > previous.get(key, 0), (key, row)
        previous[key] = row["seq"]
    for delivery in accepted:
        until(lambda: run.explain(delivery)["state"], lambda state: state == "done")
    return rows


def crash_and_mixed():
    with stack({"chaos": (1, [("crash", 100)]),
                "mixed": (1, [(m, 100) for m in ["healthy", "slow", "flap", "limited"]])}) as run:
        first = run.launch("app.worker")
        ids = run.send("chaos", 1) + run.send("chaos", 2)
        until(lambda: run.receipts("chaos"), lambda rows: len(rows) == 1)
        assert run.explain(ids[0])["reason"] == "attempt_in_progress"
        first.kill()
        first.wait()
        run.workers()
        mixed = run.send("mixed", 1) + run.send("mixed", 2)
        reconciled(run, "chaos", ids)
        reconciled(run, "mixed", mixed)
        with closing(sqlite3.connect(run.receipt_db)) as conn:
            attempts = conn.execute("SELECT count(*) FROM calls WHERE id=?", (ids[0],)).fetchone()[0]
            limited = conn.execute("SELECT status,at FROM calls WHERE ep='limited' ORDER BY n").fetchall()
        assert attempts >= 2
        assert [s for s, _ in limited] == [429, 200, 429, 200]
        pauses = [limited[i + 1][1] - limited[i][1] for i in (0, 2)]
        assert min(pauses) >= 30
        print(json.dumps(dict(test="crash_and_mixed", crash_attempts=attempts, crash_effects=2,
                              ordered_mixed=8, retry_after_gaps_s=pauses)), flush=True)


def flap_recovery():
    with stack({"mixed": (1, [(m, 100) for m in ["healthy", "slow", "flap", "limited"]]),
                "peer": (1, [("healthy", 100)])}) as run:
        with closing(sqlite3.connect(run.db)) as conn:
            conn.executescript("""
                CREATE TABLE flap_claims(at REAL, opened REAL);
                CREATE TRIGGER log_flap AFTER UPDATE OF owner ON jobs
                WHEN NEW.ep='mixed/flap' AND NEW.owner!=''
                BEGIN INSERT INTO flap_claims SELECT NEW.due-45,opened FROM endpoints WHERE id=NEW.ep; END;
            """)
        accepted = [i for n in range(20) for i in run.send("mixed", n, str(n))]
        def circuit():
            response = run.client.get(run.api + "/metrics")
            response.raise_for_status()
            return next(e for e in response.json()["endpoints"] if e["id"] == "mixed/flap")
        run.workers()
        deadline = until(circuit, lambda e: e["opened"] > time.time())["opened"]
        extra = run.send("mixed", "during-cooldown", "independent")
        accepted.extend(extra)
        peer = run.send("peer", "progress")
        assert reconciled(run, "peer", peer)[0]["at"] < deadline
        until(lambda: run.receipts("mixed"),
              lambda rs: any(r["endpoint"] == "healthy" and deadline-30 <= r["at"] < deadline for r in rs))
        # Limited jobs have their own Retry-After checks in crash_and_mixed.
        def calls():
            with closing(sqlite3.connect(run.receipt_db)) as conn:
                return conn.execute("SELECT status,at FROM calls WHERE ep='flap' ORDER BY n").fetchall()
        attempts = until(calls, lambda rows: len(rows) >= 25, 160)
        assert [s for s, _ in attempts[:5]] == [500]*5
        assert attempts[4][1] - attempts[0][1] <= 10
        assert sum(s == 500 for s, _ in attempts[:25]) == 10
        with closing(sqlite3.connect(run.db)) as conn:
            claims = conn.execute("SELECT at,opened FROM flap_claims").fetchall()
        assert not any(deadline-30 < at < deadline for at, _ in claims), claims
        probes = [at for at, opened in claims if opened == deadline]
        assert len(probes) == 1 and probes[0] >= deadline, probes
        until(circuit, lambda e: e["opened"] == 0, 90)
        # Verify every queued flap delivery and compare receiver sequence within each key.
        flap_ids = set(accepted[::4])
        rows = until(lambda: [r for r in run.receipts("mixed") if r["endpoint"] == "flap"],
                     lambda rows: len(rows) == len(flap_ids), 160)
        assert {r["id"] for r in rows} == flap_ids
        print(json.dumps(dict(test="flap_recovery", sample=25, failures=10,
                              cooldown_s=30, peer_progress=True, same_tenant_progress=True)), flush=True)


def rotate_under_traffic(run):
    stopping = threading.Event()

    def produce():
        ids = []
        while not stopping.is_set():
            ids.extend(run.send("keys", len(ids)))
            stopping.wait(.04)
        return ids

    def verified():
        with closing(sqlite3.connect(run.receipt_db)) as conn:
            return [row[0] for row in conn.execute("SELECT versions FROM signatures ORDER BY rowid")]

    run.rotate({"v1": run.keys["v1"]})
    with ThreadPoolExecutor(1) as pool:
        producer = pool.submit(produce)
        try:
            for keys in [["v1"], ["v1", "v2"], ["v2"]]:
                run.rotate({k: run.keys[k] for k in keys})
                label = ",".join(keys)
                until(verified, lambda versions: versions.count(label) >= 3)
        finally:
            stopping.set()
        ids = producer.result()
    reconciled(run, "keys", ids)
    stages = [(stage, len(list(group))) for stage, group in groupby(verified())]
    assert [stage for stage, count in stages] == ["v1", "v1,v2", "v2"]
    assert sum(count for stage, count in stages) == len(ids)
    assert dict(stages)["v1,v2"] >= 3  # Both alternating trust policies were exercised.
    return dict(stages)


def controls():
    with stack({"demo": (1, [("healthy", 100), ("pause", 100)]),
                "dlq": (1, [("poison", 100)]), "circuit": (1, [("breaker", 100)]),
                "keys": (1, [("rotate", 100)]), "meter": (1, [("meter", 1)])}, limit=2) as run:
        run.workers()
        paid = run.send("demo", "paid", "order-42")
        shipped = run.send("demo", "shipped", "order-42")
        until(lambda: run.receipts("demo"), lambda rows: len(rows) == 2)
        blocked = until(lambda: run.explain(shipped[1]), lambda e: e.get("head", {}).get("last_status") == 429)
        assert blocked["reason"] == "earlier_delivery_pending" and blocked["head"]["id"] == paid[1]
        assert blocked["head"]["reason"] == "endpoint_retry_after" and blocked["controls"]["endpoint_retry_after"] > time.time()
        assert run.explain(shipped[0])["reason"] == "acknowledged"
        with closing(sqlite3.connect(run.db)) as conn:
            conn.executescript("""
                CREATE TABLE breaker_claims(at REAL);
                CREATE TRIGGER observe_breaker AFTER UPDATE OF owner ON jobs
                WHEN NEW.ep='circuit/breaker' AND NEW.owner!=''
                BEGIN INSERT INTO breaker_claims VALUES(NEW.due-45); END;
            """)
        circuit = [run.send("circuit", i, str(i))[0] for i in range(9)]
        def breaker():
            data = run.client.get(run.api + "/metrics").json()
            return next(e for e in data["endpoints"] if e["id"] == "circuit/breaker")
        opened = until(breaker, lambda ep: ep["opened"] > time.time())["opened"]
        replay = run.send("dlq", "first") + run.send("dlq", "second")
        until(lambda: run.explain(replay[0])["state"], lambda s: s == "dead")
        replay += run.send("dlq", "third")
        assert all(run.explain(i)["state"] == "dead" for i in replay)
        response = run.client.post(f"{run.api}/deliveries/{replay[-1]}/replay")
        response.raise_for_status()
        assert response.json()["restored"] == 3
        reconciled(run, "dlq", replay)
        invalid = run.client.post(run.receiver + "/hooks/rotate", content=b"{}",
                                  headers={"X-Signature": "v1=invalid"})
        assert invalid.status_code == 401
        versions = rotate_under_traffic(run)
        # Observe dispatch reservations independently of receiver/network jitter.
        with closing(sqlite3.connect(run.db)) as conn:
            conn.executescript("""
                CREATE TABLE meter_claims(deadline REAL);
                CREATE TRIGGER observe_meter AFTER UPDATE OF owner ON jobs
                WHEN NEW.tenant='meter' AND NEW.owner!=''
                BEGIN INSERT INTO meter_claims VALUES(NEW.due); END;
            """)
        meter = [run.send("meter", i, str(i))[0] for i in range(4)]
        metered = reconciled(run, "meter", meter)
        gaps = [b["at"] - a["at"] for a, b in zip(metered, metered[1:])]
        with closing(sqlite3.connect(run.db)) as conn:
            deadlines = [row[0] for row in conn.execute("SELECT deadline FROM meter_claims ORDER BY rowid")]
        claim_gaps = [b-a for a,b in zip(deadlines, deadlines[1:])]
        assert len(deadlines) == 4 and min(claim_gaps) >= 1, claim_gaps
        reconciled(run, "demo", paid + shipped)
        reconciled(run, "circuit", circuit)
        assert breaker()["opened"] == 0
        with closing(sqlite3.connect(run.receipt_db)) as conn:
            calls = conn.execute("SELECT status,at FROM calls WHERE ep='breaker' ORDER BY n").fetchall()
        # Reservations before the threshold may complete during cooldown.
        with closing(sqlite3.connect(run.db)) as conn:
            claims = [at for at, in conn.execute("SELECT at FROM breaker_claims")]
        assert not any(opened-30 < at < opened for at in claims), claims
        print(json.dumps(dict(test="controls", blocked=blocked, after=run.explain(shipped[1]), replay=len(replay),
                              key_stages=versions, receipt_gaps_s=gaps, claim_gaps_s=claim_gaps, circuit_until=opened, circuit_calls=calls)), flush=True)


def slow_isolation():
    with stack({"slow": (1, [("slow", 500)]), "fast": (1, [("healthy", 500)])}) as run:
        run.env["SLOW_ENDPOINTS"] = '["slow/slow"]'
        slow = [run.send("slow", i, str(i))[0] for i in range(12)]
        run.workers()
        until(lambda: sum(run.explain(i)["reason"] == "attempt_in_progress" for i in slow), lambda n: n == 6)
        start = time.time()
        delivery = run.send("fast", 1)
        rows = reconciled(run, "fast", delivery)
        elapsed = rows[0]["at"] - start
        assert elapsed < 2
        reconciled(run, "slow", slow)
        print(json.dumps(dict(test="slow_isolation", slow_claims=6, fast_latency_s=elapsed)), flush=True)


if __name__ == "__main__":
    crash_and_mixed()
    flap_recovery()
    controls()
    slow_isolation()
