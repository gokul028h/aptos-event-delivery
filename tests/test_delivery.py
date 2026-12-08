import concurrent.futures
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from app import db,worker,api


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path=patch.object(db,"PATH",str(Path(self.tmp.name)/"events.db"))
        self.path.start()
        self.addCleanup(self.path.stop)
        db.init()
        with db.transaction(True) as conn:
            for tenant,weight in [("A",3),("B",1)]:
                conn.execute("INSERT INTO tenants VALUES(?,?,0)",(tenant,weight))
                conn.execute("INSERT INTO endpoints(id,tenant,url,rate,tokens) VALUES(?,?,?,1000,1000)",
                             (tenant,tenant,"http://localhost"))

    def send(self,i,tenant="A",part="order"):
        return db.ingest(tenant,str(i),part,{"i":i})["deliveries"][0]

    def test_parallel_ingest_and_claim(self):
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            self.assertEqual(len(set(pool.map(self.send,[1]*16))),1)
            jobs=list(pool.map(worker.claim,[100]*8))
        self.assertEqual(sum(j is not None for j in jobs),1)
        with self.assertRaises(ValueError):
            db.ingest("A","1","order",{})

    def test_unknown_outcome_and_fencing(self):
        first=self.send(1)
        second=self.send(2)
        old=worker.claim(100)
        replacement=worker.claim(146)
        self.assertEqual(replacement["id"],first)
        worker.finish(old,200,None,147)
        self.assertIsNone(worker.claim(148))
        worker.finish(replacement,200,None,149)
        self.assertEqual(worker.claim(150)["id"],second)

    def test_quarantine_includes_new_arrivals(self):
        a,b=self.send(1),self.send(2)
        with patch.object(worker,"LIMIT",1):
            worker.finish(worker.claim(100),500,None,100)
        c=self.send(3)
        self.assertIsNone(worker.claim(200))
        self.assertEqual(api.replay(c)["restored"],3)
        for expected in (a,b,c):
            j=worker.claim(201)
            self.assertEqual(j["id"],expected)
            worker.finish(j,200,None,201)

    def test_rate_pause_explain_and_isolation(self):
        import time
        now=time.time()
        a=self.send(1)
        b=self.send(2)
        worker.finish(worker.claim(now),429,"30",now)
        self.send(1,"B")
        self.assertEqual(worker.claim(now+1)["tenant"],"B")
        self.assertIsNone(worker.claim(now+29))
        self.assertEqual(api.explain(b)["head"]["reason"],"endpoint_retry_after")
        self.assertEqual(worker.claim(now+30)["id"],a)

    def test_breaker_single_probe(self):
        for i in range(7):
            self.send(i,part=str(i))
        for i in range(5):
            worker.finish(worker.claim(100),500,None,100)
        self.assertIsNone(worker.claim(129))
        probe=worker.claim(130)
        self.assertIsNone(worker.claim(131))
        worker.finish(probe,200,None,131)
        self.assertIsNotNone(worker.claim(131))

    def test_weighted_share(self):
        for i in range(50):
            for tenant in ["A","B"]:
                self.send(i,tenant,str(i))
        tenants=[]
        for i in range(40):
            j=worker.claim(100)
            tenants.append(j["tenant"])
            worker.finish(j,200,None,100)
        self.assertEqual(tenants.count("A"),30)

    def test_busy_tenant_leaves_capacity_for_peer(self):
        ids = [self.send(i, part=str(i)) for i in range(8)]
        import time
        now = time.time()
        for _ in range(7):
            self.assertEqual(worker.claim(now)["tenant"], "A")
        self.assertIsNone(worker.claim(now))
        self.assertEqual(api.explain(ids[-1])["reason"], "tenant_concurrency_limit")
        self.send(1, "B")
        self.assertEqual(worker.claim(now)["tenant"], "B")

    def test_latency_window_and_unfinished_counts(self):
        self.send(1)
        self.send(2)
        import time
        now = time.time()
        worker.finish(worker.claim(now), 200, None, now + 1)
        a, b = api.latency()["tenants"]
        self.assertEqual((a["samples"], a["pending"], a["dead"]), (1, 1, 0))
        self.assertGreaterEqual(a["p95_s"], 1)
        self.assertEqual(a["p50_s"], a["p95_s"])
        self.assertIsNone(b["p95_s"])

    def test_idle_tenant_has_bounded_catchup(self):
        for i in range(30):
            self.send(i, "B", str(i))
            worker.finish(worker.claim(100), 200, None, 100)
        for i in range(20):
            self.send(i, "A", str(i))
            self.send(i+30, "B", str(i))
        window = []
        for i in range(12):
            job = worker.claim(100)
            window.append(job["tenant"])
            worker.finish(job, 200, None, 100)
        self.assertIn("B", window[:6])
        self.assertGreaterEqual(window.count("B"), 2)
        self.assertGreaterEqual(window.count("A"), 8)

    def test_monitor_counts_filter_and_history(self):
        first=self.send(1)
        self.send(2)
        self.send(1,"B")
        import time
        now=time.time()
        worker.finish(worker.claim(now),200,None,now)
        snapshot=api.monitor_data("A")
        self.assertEqual(snapshot["counts"],{"done":1,"pending":1})
        self.assertEqual(len(snapshot["series"]),30)
        self.assertEqual({row["tenant"] for row in snapshot["deliveries"]},{"A"})
        self.assertEqual(sum(row["accepted"] for row in snapshot["series"]),2)
        self.assertEqual(sum(row["completed"] for row in snapshot["series"]),1)
        self.assertEqual(api.monitor_data("missing")["deliveries"],[])

    def test_monitor_historical_windows(self):
        now=1800000000
        ages=[10,600,7200,2*86400,40*86400,400*86400]
        for i,age in enumerate(ages):
            delivery=self.send(i,part=str(i))
            with db.transaction(True) as conn:
                conn.execute("UPDATE events SET accepted=? WHERE seq=(SELECT seq FROM jobs WHERE id=?)",(now-age,delivery))
                conn.execute("UPDATE jobs SET state='done',finished=? WHERE id=?",(now-age+1,delivery))
        with patch("app.api.time.time",return_value=now):
            for window,expected in [("5m",1),("1h",2),("1d",3),("1mo",4),("1y",5),("all",6)]:
                data=api.monitor_data("A",window)
                self.assertEqual(sum(p["accepted"] for p in data["series"]),expected)
                self.assertEqual(sum(p["completed"] for p in data["series"]),expected)
                self.assertEqual(len(data["series"]),30)
            empty=api.monitor_data("B","all")
            self.assertEqual(sum(p["accepted"] for p in empty["series"]),0)

    def test_eight_expired_claims_quarantine_and_replay(self):
        first, second = self.send(1), self.send(2)
        with patch.object(worker, "LIMIT", 8):
            for attempt in range(1, 9):
                job = worker.claim(attempt * 46)
                self.assertEqual((job["id"], job["attempts"]), (first, attempt))
            self.assertIsNone(worker.claim(9 * 46))
            worker.finish(job, 200, None, 9 * 46)
            third = self.send(3)
            self.assertEqual([api.explain(i)["state"] for i in (first, second, third)], ["dead"] * 3)
            self.assertEqual(api.replay(second)["restored"], 3)
            for expected in (first, second, third):
                replayed = worker.claim(500)
                self.assertEqual(replayed["id"], expected)
                worker.finish(replayed, 200, None, 500)

    def test_single_replica_reserves_a_slot_from_one_busy_tenant(self):
        for i in range(6):
            self.send(i, part=str(i))
        for _ in range(3):
            self.assertEqual(worker.claim(100, worker_id="survivor")["tenant"], "A")
        self.assertIsNone(worker.claim(100, worker_id="survivor"))
        self.send(50, "B")
        self.assertEqual(worker.claim(100, worker_id="survivor")["tenant"], "B")

    def test_protected_dispatch_skips_configured_slow_endpoints(self):
        self.send(1, "A")
        self.send(1, "B")
        self.assertEqual(worker.claim(100, excluded_endpoints=["A"])["tenant"], "B")
        self.assertEqual(worker.claim(100)["tenant"], "A")
