# Ordered partner delivery

A retailer can publish `paid` and `shipped` for the same order while shipping and analytics are running at different speeds. Each partner gets a separate, signed delivery. At the shipping endpoint, the payment acknowledgement releases the shipment. Operators can inspect the exact dependency through `GET /deliveries/{id}/explain`.

The [two-page design](Design.pdf) covers acceptance, ordering, fairness and failure recovery. [Verification evidence](evidence/results.json) includes observed samples and CI runs.

## Run the stack

From this directory, with Docker Compose v2 and a Linux container engine:

```sh
docker compose up -d --build --wait
docker compose ps
```

Open the [tenant latency dashboard](http://127.0.0.1:8000/dashboard) or the [interactive API](http://127.0.0.1:8000/docs). The API listens on port 8000 and the mock partner on 8001, both on loopback. `API_PORT` and `PARTNER_PORT` override the host ports. API, worker1 and worker2 share one application database on a named local volume. The partner records calls and applied deliveries on a separate volume. `docker compose stop` stops the processes. `docker compose up -d` starts them again with their data.

### Follow one order

In the interactive API, open `POST /events`, choose **Try it out**, and send this event. Then send it again with `event_id` set to `order-42-shipped` and the payload status set to `shipped`. Use fresh IDs for each demonstration.

```json
{"tenant":"demo","event_id":"order-42-paid","partition_key":"order-42","payload":{"status":"paid"}}
```

A 202 response contains the acceptance sequence and delivery IDs in endpoint-name order. For `demo` the order is `flap`, `healthy`, `limited`, `slow`. Inspect the third ID from the shipment response using `GET /deliveries/{id}/explain`. While the payment is paused, the shipment shows `earlier_delivery_pending`, the payment ID and sequence, its last status of 429, and the deadline in `controls.endpoint_retry_after` (Unix seconds). The healthy copy can already show `acknowledged`. The limited fixture asks for 30 seconds on the first attempt **of each delivery**, so both updates eventually experience a pause. The live test also includes a partner that pauses payment alone.

| Operation | Result |
|---|---|
| `POST /events` | Atomically accepts and fans out. A matching tenant/event ID retry returns the same IDs. Conflicting content returns 409. |
| `GET /deliveries/{id}/explain` | Snapshot of the head and constraints, or the acknowledgement time. A constraint deadline is the earliest eligibility time. |
| `POST /deliveries/{id}/replay` | Restores a quarantined stream from any dead member ID and returns the number restored. |
| `GET /health`, `GET /metrics` | Database readiness, queue counts, oldest acceptance, retry counts by state, and endpoint control deadlines. |
| `GET /metrics/latency`, `GET /dashboard` | Nearest-rank median and p95 for the latest 500 acknowledgements per tenant, plus current pending and dead counts. |
| Partner `GET /receipts?tenant=demo&after=0` | Applied delivery IDs, stream, sequence and receipt time in application order. Page with the last row's `n`. |

### Run the checks

The first three commands use just the built image and Docker. Each live or load suite creates fresh databases, keys, HTTP servers and worker processes inside its own container. Benchmarks should run one at a time on an otherwise idle host.

```sh
docker compose run --rm --no-deps api python -m unittest discover -s tests -v
docker compose run --rm --no-deps api python -m harness.live
docker compose run --rm --no-deps api python -m harness.flood
```

* **Unit tests** exercise concurrent idempotency and claims, expired ownership, stream replay, shared pauses, the half-open probe, tenant isolation, idle re-entry, weighted share and latency reporting.
* **Live HTTP checks** kill a worker after a receipt but before acknowledgement. They check stable retry IDs, ordered effects across four partner types, Retry-After timestamps, circuit opening and recovery, token-bucket spacing, replay with a new arrival, the payment explanation before and after recovery, and three signing stages. The slow-partner check fills seven dispatch slots and measures a healthy peer in the eighth.
* **Load checks** stage 100,000 A events with the normal storage insertion routine in batches of 10,000, then submit ten B events on one order through HTTP. A test-only database trigger records A's pending depth inside the first B acceptance. Each sample is the receiver timestamp minus the event acceptance timestamp. With ten samples the nearest-rank p95 is the maximum. Two fresh equal-weight trials each require p95 below two seconds. A separate one-minute trial starts with 100,000 events on each side, checks both still have backlog, and requires a receipt ratio of 2.7 to 3.3 at 3:1 weights.
* **Full reconciliation** adds a final drain of the first 100,010 deliveries. It compares identities, tenant, key and sequence against the independent receiver database and checks every stream for inversions. Allow up to an hour for the drain, depending on disk and CPU.

```sh
docker compose run --rm --no-deps api python -m harness.flood --drain
```

For a native run, install Python 3.10+ in a virtual environment, then run `python -m pip install -r requirements.txt`. The same `python -m unittest discover -s tests -v`, `python -m harness.live` and `python -m harness.flood` commands work from this directory. The native suites use temporary ports and leave the Compose stack independent.

### Replace each worker during traffic

With the Compose stack running, execute this on the host with the Python dependencies installed and Docker on PATH:

```sh
python -m harness.rolling
```

The producer continues submitting to twelve keys. The harness gracefully stops one worker, checks its exit status, and waits for its peer to acknowledge a fresh marker before recreating the stopped worker. It repeats for the other worker, then compares every accepted ID and sequence with actual receipts and terminal API state. The default Compose project is `aptos-p4`. For another project or host ports, pass `--project`, `--api`, and `--partner`.

## Configuration and release checks

The API bootstraps tenants, weights, endpoint URLs and rates from `SUBSCRIPTIONS` in Compose. Existing rows keep their stored settings. The shipped demonstration includes healthy tenants A and B and a four-partner demo tenant. Each tenant subscribes to all its configured endpoints. The `rate` field is tokens per second with capacity `max(1, rate)`. Worker defaults are four threads per process, a 45-second lease, a 15-second HTTP client timeout per network operation, and eight attempts before quarantine. `MAX_ATTEMPTS` can override the attempt limit.

Workers read the mounted `config/signing.json` at send time. Its values are public test fixtures. To rotate, distribute the new verifier key, atomically replace the signing file with old and new versions, allow in-flight requests to settle, then remove the old version. The live check gives the receiver a separate verification file and independently validates every advertised digest over the raw request bytes.

The repository's [verification workflow](.github/workflows/verify.yml) runs unit, live and fairness tests, builds a candidate image, checks it with Trivy, and deploys that same image to an ephemeral Compose environment for the rollout check. A test failure, scanner failure or CRITICAL finding blocks deployment. Manual `failing-test` and `critical-image` controls exercise both failure paths. The latter scans a disposable image with a known vulnerable dependency. The workflow uses read-only repository permissions.

## Known limits and another week

* SQLite WAL and the named volume require a single database host. An acknowledged delivery survives worker loss, while loss of the volume requires recovery from a backup. API acceptance uses SQLite FULL synchronization. Worker transactions use WAL NORMAL synchronization. Machine power loss can roll back recent worker progress and cause redelivery of a stable ID. WAL permits one writer at a time. Runtime latency depends on host contention and receiver capacity.
* Delivery attempts are at least once. Partners must atomically deduplicate the delivery ID with their business update. The sequence reflects API acceptance order. A producer that submits shipment first defines that order.
* The scheduler measures dispatch opportunities. Slow HTTP calls consume worker threads, and two slow tenants together can saturate the pool. The seven-claim limit assumes the supplied eight-slot deployment. Circuit pauses apply to future claims. Requests already in flight may finish during a pause.
* The dashboard covers completed deliveries and marks an empty sample explicitly. Pending and DLQ counts make unfinished work visible. There is no retention policy, full application-side attempt history, tenant authentication or per-endpoint secret store in this local assessment build.
* With another week, I would first load-test the 30-tenant, 200-endpoint distribution with different partner latencies and measure write-lock waits. I would use those results to size isolated HTTP capacity or move stream heads and claims to PostgreSQL. Before exposing ingress, I would add credential-based tenant identity, scoped operator access, a secret manager and restore testing. Attempt history and retention would follow the same stream and delivery IDs.

The submission ZIP also contains `history.bundle`. To inspect the private commit history offline, use `git clone history.bundle review-history`.

## Interactive operator dashboard

Open [the dashboard](http://localhost:8000/) or [the monitor](http://localhost:8000/monitor). The dashboard polls /monitor/data every two seconds and charts actual accepted events and acknowledged deliveries in time buckets for the selected range. Choose the demo tenant and click the paid/shipped demo button. Inspect a limited-partner shipment to see its earlier payment and pause deadline, then watch acknowledgement after recovery.

Publish event accepts a JSON object. Inspect opens a live explanation. Replay is available for quarantined deliveries and restores the stream in order. The light/dark setting persists in your browser. Empty chart windows mean no recent activity. Connection failures show a retry status with the last observed values retained.

AUTHOR_NAME and AUTHOR_EMAIL configure attribution. The local demonstration assumes trusted operator access.

Every automatic claim consumes an attempt, including a lease that expires with an unknown remote outcome. Exhaustion clears ownership and quarantines the stream. Ordered replay starts a fresh attempt budget with the original IDs. A partner that already applied the head must deduplicate its replay.

## Hardening verification

Run `python -m unittest discover -s tests -v`, `python -m harness.live`, and `python -m harness.flood` from this directory. To profile contention, run `python -m harness.topology --replicas 1` and `python -m harness.topology --replicas 2 --slow-tenants 2`.

For rolling verification, set `TRACE_WORKER_CLAIMS=1` before starting Compose. In PowerShell, run `$env:TRACE_WORKER_CLAIMS='1'`, then `docker compose up -d --build --wait`, then `python -m harness.rolling`. The trace logs claim IDs and the drain marker for this disposable verification stack.

Deploy verifier trust in the new key, enable both signer versions, allow existing requests to drain, then use only the new signer and retire old verifier trust. A partner that trusts either signer version can accept valid overlap requests.

See [hardening verification](evidence/hardening.md) for the starting revision and publishing status.

Set `SLOW_ENDPOINTS` to a JSON array of tenant-qualified endpoint IDs. One thread per worker skips these endpoints, keeping capacity for other endpoints when several known slow partners are active. This depends on correct classification.
