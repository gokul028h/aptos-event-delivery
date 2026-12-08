"""Replace the two Compose workers during HTTP traffic and reconcile every acceptance."""
import argparse
import json
import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import httpx

from harness.stack import until


def verify(project, api, partner):
    prefix = uuid.uuid4().hex
    accepted = {}
    stopped = threading.Event()

    def compose(*args):
        return subprocess.check_output(["docker", "compose", "-p", project, *args], text=True).strip()

    def submit(client, event, key, hold=False, tenant="B"):
        response = client.post(api + "/events", json={"tenant": tenant, "event_id": prefix + event,
                               "partition_key": prefix + key, "payload": {"event": event, "_rollout_hold": hold}})
        response.raise_for_status()
        body = response.json()
        return body["deliveries"][0], (prefix + key, body["sequence"])

    def traffic():
        with httpx.Client(timeout=30, trust_env=False) as client:
            i = 0
            while not stopped.is_set():
                delivery, stream = submit(client, str(i), str(i % 12))
                accepted[delivery] = stream
                i += 1
                stopped.wait(.04)

    with httpx.Client(timeout=30, trust_env=False) as client, ThreadPoolExecutor(1) as pool:
        future = pool.submit(traffic)
        peers = []
        try:
            until(lambda: len(accepted), lambda count: count >= 20)
            for worker in ("worker1", "worker2"):
                before = compose("ps", "-q", worker)
                assert before, f"{worker} is missing"
                def log():
                    result = subprocess.run(["docker", "logs", before], text=True, capture_output=True, check=True)
                    return result.stdout.splitlines()

                held = dict(submit(client, worker + str(i), worker + str(i), hold=True) for i in range(4))
                peers.extend(held.items())
                def inflight():
                    applied = {r["id"] for r in client.get(partner + "/receipts", params={"tenant": "B"}).json()}
                    for line in reversed(log()):
                        delivery = line.removeprefix("claimed ")
                        if delivery in held and delivery in applied and client.get(f"{api}/deliveries/{delivery}/explain").json().get("reason") == "attempt_in_progress":
                            return delivery
                active = until(inflight, bool, 25)
                assert active in held
                start = time.monotonic()
                stopping = subprocess.Popen(["docker", "compose", "-p", project, "stop", worker])
                try:
                    until(log, lambda lines: "draining" in lines, 8)
                    marker, stream = submit(client, worker, worker, tenant="A")
                    until(lambda: client.get(f"{api}/deliveries/{marker}/explain").json()["state"], lambda s: s == "done")
                    assert stopping.poll() is None, "peer marker completed after drain exited"
                    peers.append((marker, stream))
                finally:
                    assert stopping.wait(timeout=25) == 0
                assert time.monotonic() - start <= 25
                lines = log()
                assert not any(line.startswith("claimed ") for line in lines[lines.index("draining")+1:])
                exit_code = subprocess.check_output(
                    ["docker", "inspect", "--format", "{{.State.ExitCode}}", before], text=True).strip()
                assert exit_code == "0", (worker, exit_code)
                compose("up", "-d", "--no-deps", "--force-recreate", worker)
                assert compose("ps", "-q", worker) != before
        finally:
            stopped.set()
            future.result()
        accepted.update(peers)
        seen = {}
        previous = {}
        cursor = 0

        def collect():
            nonlocal cursor
            response = client.get(partner + "/receipts", params={"after": cursor})
            response.raise_for_status()
            for row in response.json():
                cursor = row["n"]
                if not row["part"].startswith(prefix):
                    continue
                key, seq = accepted[row["id"]]
                assert (row["part"], row["seq"]) == (key, seq) and seq > previous.get(key, 0)
                assert row["id"] not in seen
                seen[row["id"]] = seq
                previous[key] = seq
            return len(seen)

        until(collect, lambda count: count == len(accepted), 120)
        assert seen.keys() == accepted.keys()
        for delivery in accepted:
            until(lambda: client.get(f"{api}/deliveries/{delivery}/explain").json()["state"], lambda s: s == "done")
        counts = json.loads(compose("exec", "-T", "partner", "python", "-c",
            "import json,os,sqlite3; c=sqlite3.connect(os.environ.get('RECEIPT_DB','/data/receipts.db')); "
            "print(json.dumps(dict(c.execute('SELECT id,count(*) FROM calls GROUP BY id'))))"))
        repeated = sum(max(0, counts.get(delivery, 0)-1) for delivery in accepted)
        print(json.dumps(dict(test="rolling", accepted=len(accepted), distinct_receipts=len(seen),
                              streams=len(previous), graceful_exits=2, peer_only_receipts=2, observed_inflight=2, repeated_attempts=repeated, inversions=0)))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--project", default="aptos-p4")
    p.add_argument("--api", default="http://127.0.0.1:8000")
    p.add_argument("--partner", default="http://127.0.0.1:8001")
    args = p.parse_args()
    verify(args.project, args.api, args.partner)
