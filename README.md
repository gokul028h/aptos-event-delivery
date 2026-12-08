# Aptos Event Delivery

An event delivery engine designed for ordered, reliable, and tenant-fair webhook distribution. For example, a retailer can publish `paid` and `shipped` events for the same order while downstream shipping and analytics services run at different speeds. Each endpoint receives a separate, signed delivery, and strict per-stream ordering ensures a shipping endpoint won't receive a `shipped` event until `paid` is acknowledged.

Operators can inspect exact dependency states and pause deadlines via `GET /deliveries/{id}/explain`.

| **Artifact** | **Path / Link** | **Description** |
| :--- | :--- | :--- |
| **Architecture & Design** | [Design.pdf](Design.pdf) | Acceptance, ordering, fairness, and failure recovery design |
| **Benchmarks & CI Runs** | [evidence/results.json](evidence/results.json) | Observed latency samples, fairness ratios, and CI verification runs |
| **CI Pipeline** | [.github/workflows/verify.yml](.github/workflows/verify.yml) | Automated test, Trivy vulnerability scan, and rolling deployment workflow |

---

## Quick Start

Requires **Docker Compose v2** and a Linux container engine.

```bash
docker compose up -d --build --wait
docker compose ps
```

### Services & Endpoints

The stack runs an API, two worker processes (`worker1`, `worker2`), and a mock partner service on loopback:

| **Component / Interface** | **URL / Default Port** | **Override Env** | **Storage / Notes** |
| :--- | :--- | :--- | :--- |
| **Live Monitor UI** | `http://localhost:8000/` (or `/monitor`) | `API_PORT` | Selectable activity history, demo triggers, and DLQ replay |
| **Tenant Latency Dashboard** | `http://127.0.0.1:8000/dashboard` | `API_PORT` | Tenant p50/p95 delivery latency breakdown |
| **Interactive API Docs** | `http://127.0.0.1:8000/docs` | `API_PORT` | Swagger UI; shares a single SQLite database on a named volume |
| **Mock Partner Service** | `http://127.0.0.1:8001` | `PARTNER_PORT` | Records incoming calls and applied deliveries on a separate volume |

To stop and restart while preserving volume state:

```bash
docker compose stop
docker compose up -d
```

---

## Interactive Walkthrough

### 1. Using the Live Monitor
Open `http://localhost:8000/`. The monitor polls `/monitor/data` every two seconds, charting accepted events and acknowledged deliveries in time buckets for the selected range.

* Select the **`demo`** tenant and click the **paid/shipped demo** button.
* Inspect the **`limited`** partner's shipment delivery to see it blocked by the earlier payment (`429`) alongside its retry deadline, then watch it acknowledge automatically once recovered.
* You can also publish custom JSON events, inspect live delivery explanations, replay quarantined (DLQ) deliveries in order, and toggle persistent light/dark themes. *(Note: Empty chart windows indicate idle periods; connection drops display a retry status while retaining last-known metrics.)*

### 2. Using the API Directly
In `/docs`, open **`POST /events`** and submit a payment event (use fresh IDs per run):

```json
{
  "tenant": "demo",
  "event_id": "order-42-paid",
  "partition_key": "order-42",
  "payload": {"status": "paid"}
}
```

Send a second request with `event_id` set to `order-42-shipped` and `payload.status` set to `shipped`.

* The `202` response returns the acceptance sequence and delivery IDs sorted by endpoint name (`flap`, `healthy`, `limited`, `slow`).
* Call **`GET /deliveries/{id}/explain`** using the third delivery ID (`limited`) from the shipment response.
* Because the `limited` fixture enforces a 30-second pause on first attempts, the shipment reports `earlier_delivery_pending`, referencing the payment ID, its `429` status, and the `controls.endpoint_retry_after` Unix timestamp—even while the `healthy` endpoint has already acknowledged both.

---

## Verification & Benchmarks

The test suites spin up isolated databases, signing keys, HTTP servers, and worker processes. Run benchmarks one at a time on an idle host.

| **Suite** | **Docker Command** | **What It Validates** |
| :--- | :--- | :--- |
| **Unit Tests** | `docker compose run --rm --no-deps api python -m unittest discover -s tests -v` | Concurrent idempotency, claim leases/expiration, stream replay, shared pauses, half-open probes, tenant isolation, idle re-entry, weighted share, and latency reporting |
| **Live HTTP & Faults** | `docker compose run --rm --no-deps api python -m harness.live` | Mid-flight worker kills, stable retry IDs, ordered effects across 4 partner types, `Retry-After` handling, circuit breakers, token-bucket pacing, 3-stage key rotation, and slow-partner isolation (protected dispatch slot per worker) |
| **Load & Fairness** | `docker compose run --rm --no-deps api python -m harness.flood` | Stages 100k `A` events in 10k batches and submits 10 `B` events (`p95 < 2.0s` across two equal-weight trials); runs a 60s backlog trial with 100k events/tenant verifying a `3:1` receipt ratio within `[2.7, 3.3]` |
| **Full Reconciliation** | `docker compose run --rm --no-deps api python -m harness.flood --drain` | Drains 100,010 deliveries and verifies identities, tenant, key, and sequence against the receiver DB with zero inversions *(takes up to 1 hour)* |

### Rolling Restarts & Native Execution

To test zero-downtime worker restarts against the running Compose stack (requires Python 3.10+ and `docker` on `PATH`):

Set `TRACE_WORKER_CLAIMS=1` before starting Compose. Use `$env:TRACE_WORKER_CLAIMS = "1"` in PowerShell or `export TRACE_WORKER_CLAIMS=1` in Bash.

```bash
docker compose up -d --build --wait
python -m harness.rolling
```

This streams events across 12 keys while gracefully stopping and recreating `worker1` and `worker2` in turn, verifying exit codes, peer takeover, and zero lost or out-of-order deliveries. Pass `--project`, `--api`, or `--partner` if overriding the default `aptos-p4` project or ports.

> **Native Execution:** Create a Python 3.10+ virtual environment, run `python -m pip install -r requirements.txt`, and invoke `unittest`, `harness.live`, or `harness.flood` directly using temporary ports without touching the Compose stack.

---

## Configuration & Operations

| **Setting / Component** | **Default / Behavior** |
| :--- | :--- |
| **`SUBSCRIPTIONS`** | Bootstraps tenants (`A`, `B`, `demo`), weights, URLs, and token-bucket rates (`capacity = max(1, rate)`). Existing DB rows retain their stored settings. |
| **Worker Defaults** | 4 threads per process, 45s claim lease, 15s HTTP timeout, and 8 max attempts before quarantine (overridable via `MAX_ATTEMPTS`). |
| **Signing & Rotation** | Workers read `config/signing.json` at send time. To rotate keys: distribute the new verifier key, atomically update `signing.json` with both old and new versions, let in-flight requests drain, then remove the old key. |
| **Git Attribution** | Configure `AUTHOR_NAME` and `AUTHOR_EMAIL` environment variables if needed. |

### CI/CD gates

* **CI Pipeline:** The repository's [verify.yml](.github/workflows/verify.yml) workflow runs unit, live, and fairness suites, builds a candidate Docker image, scans it with Trivy (`CRITICAL` severity fails the build), and deploys that exact image to an ephemeral Compose stack for rolling verification. Manual workflow inputs (`failing-test` and `critical-image`) validate both failure gates.
* See the [hardening verification record](evidence/hardening.md). The ZIP embeds its source commit in the archive comment.

---

## Trade-offs & Production Roadmap

| **Area** | **Current Assessment Implementation** | **Production Next Steps (1-Week Roadmap)** |
| :--- | :--- | :--- |
| **Storage & Concurrency** | Single-host SQLite WAL on a named volume (`FULL` sync on API writes; `NORMAL` sync on worker writes). Hard power loss may trigger at-least-once redeliveries; single-writer WAL serializes writes under contention. | Load-test a 30-tenant, 200-endpoint topology under mixed latencies to measure write-lock waits; migrate stream heads and claims to PostgreSQL. |
| **Scheduling & Isolation** | Sequence strictly reflects API acceptance order. Slow HTTP calls hold worker threads (the 7-slot slow-tenant cap assumes the default 8-thread deployment). Circuit pauses block new claims while in-flight requests finish. | Size and isolate HTTP worker pools based on latency profiles so slow endpoints cannot saturate shared thread capacity. |
| **Security & Governance** | Assumes trusted operator access; omits tenant authentication, per-endpoint secret stores, full attempt history logs, and retention policies. | Add credential-based tenant identity, scoped operator RBAC, external secret management, automated restore testing, and retention policies tied to stream/delivery IDs. |

Configured slow endpoints are listed in `SLOW_ENDPOINTS`, a JSON array of tenant-qualified IDs. One thread per worker skips those endpoints. Expired claims consume attempts and ordered replay preserves delivery IDs. To exercise the staged 30-tenant topology, run `python -m harness.topology --replicas 2 --slow-tenants 2`.
