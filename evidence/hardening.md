# Hardening verification

Baseline: `7388fc5aee80af34335367095d2efc6b407ce669`.

Criteria: candidate-provided P4 requirements, worked examples, definition of done and rubric summary. Original assessment PDFs were unavailable in the workspace and local attachment search.

- Native runtime: Python 3.10.11, SQLite 3.40.1, FastAPI 0.136.1, Uvicorn 0.46.0, HTTPX 0.28.1. Container requirements pin Uvicorn 0.38.0.
- Baseline unit suite: 11 passed. Compose configuration validated. Docker engine 29.6.1.
- Disposable expired-lease fixture: expected eight claims then quarantine. Observed attempts 1 through 9.
- Disposable receiver fixtures: expected 200 for a dual-signed valid body with either trusted key. Observed 401 from both the v1-only and v2-only verifiers.
- GitHub API reported the existing repository public. Publishing and new GitHub gate runs are blocked by the requested privacy condition.

## Local milestone measurements

- Baseline native live and fairness suites exited 0. Equal-weight B p95 was 0.1224 s and 0.148 s. The one-minute 3:1 trial received 8,953 A and 2,991 B deliveries.
- The first in-flight rollout check reconciled 338 deliveries across 26 streams. Both stopped workers drained and their peers acknowledged markers.
- Staged HTTP topology with 30 tenants and 200 endpoints, before protected slots: one worker with one slow tenant had 60 healthy receipts at 6.454 s p95; two workers with two slow tenants had 60 healthy receipts at 50.868 s p95, eight observed active claims and 43.232 ms maximum sampled write-lock wait.
- With protected slots and two marked slow tenants: one worker had 5.572 s p95, 9.65 healthy receipts/s, 42 pending and 16.636 ms maximum sampled writer wait. Two workers had 3.601 s p95, 14.22 healthy receipts/s, 42 pending and 54.016 ms maximum sampled writer wait. Both observed all 60 healthy receipts. This staged comparison does not establish performance under continuous ingress. Classification is operator supplied.
