# Hardening verification

Baseline: `7388fc5aee80af34335367095d2efc6b407ce669`.

Criteria: candidate-provided P4 requirements, worked examples, definition of done and rubric summary. Original assessment PDFs were unavailable in the workspace and local attachment search.

- Native runtime: Python 3.10.11, SQLite 3.40.1, FastAPI 0.136.1, Uvicorn 0.46.0, HTTPX 0.28.1. Container requirements pin Uvicorn 0.38.0.
- Baseline unit suite: 11 passed. Compose configuration validated. Docker engine 29.6.1.
- Disposable expired-lease fixture: expected eight claims then quarantine. Observed attempts 1 through 9.
- Disposable receiver fixtures: expected 200 for a dual-signed valid body with either trusted key. Observed 401 from both the v1-only and v2-only verifiers.
- GitHub API reported the existing repository public. Publishing and new GitHub gate runs are blocked by the requested privacy condition.
