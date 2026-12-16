# Implementation Plan

Design v1 — 2026-12-16. Milestones are sequential unless noted; each ends with real
test/lint runs and honest results (dev rules 8–9). Assumptions A1–A14 are in
`architecture.md` §3.

> **Status (2026-12-16, iteration 3):** M0–M6 — done (M6: CI workflow, README,
> LICENSE, production-readiness audit with fixes; pip-audit and load smoke remain
> optional extras, see below). Verified: migrations 0001–0003 up/down/up on a
> scratch DB, full 5-service compose stack all healthy, 111 tests passed (incl.
> real-broker integration), coverage ~90%, Ruff + mypy strict clean.
> Audit fixes: NUL validation, Argon2 threadpool offload, restart policies, API
> healthcheck, LOG_LEVEL validation, listing rate limits, OpenAPI error responses,
> worker loop tests. Backlog §4 unchanged; additionally deferred: pip-audit in CI,
> load smoke with measured numbers, isolated test broker.

## 1. Project structure (target)

```
my_pastebin/
├── docs/                      # this design + learning-notes.md + decisions/
├── src/pastebin/              # application package (see architecture.md §5)
│   ├── main.py  worker.py
│   ├── core/  db/  users/  pastes/  outbox/  events/  analytics/
├── alembic/                   # env.py (async), versions/
├── tests/                     # conftest.py, factories.py, unit/, api/, worker/
├── docker/Dockerfile          # multi-stage, uv, non-root user; one image for api+worker
├── docker-compose.yml         # api, worker, postgres, redis, kafka (profile: events)
├── .github/workflows/ci.yml
├── pyproject.toml  uv.lock  alembic.ini
├── .env.example  .gitignore  .dockerignore  README.md
```

## 2. Dependencies (each with a purpose — dev rule 4)

Runtime: `fastapi`, `uvicorn[standard]` (ASGI server), `sqlalchemy[asyncio]`,
`asyncpg` (PG driver), `alembic` (migrations), `pydantic`, `pydantic-settings` (env
config), `email-validator` (EmailStr), `argon2-cffi` (password hashing), `pyjwt`
(JWT), `redis` (async cache/rate limits), `aiokafka` (events), `structlog` (JSON logs).

Dev: `pytest`, `pytest-asyncio`, `pytest-cov`, `httpx` (ASGI test client), `ruff`,
`mypy`. Nothing else without a new justification.

## 3. Milestones

### M0 — Skeleton & infrastructure (FIRST, prioritized)

Scope:
- `pyproject.toml` + uv lock; `src/pastebin` package; ruff + mypy + pytest config.
- `core/config.py` (pydantic-settings, `.env.example`, fail-fast on weak `JWT_SECRET`),
  `core/logging.py` (structlog JSON + request-ID middleware), `core/errors.py`
  (exception hierarchy + uniform handlers).
- `db/` engine/session factory; Dockerfile (multi-stage, non-root);
  `docker-compose.yml` with api + postgres + redis (kafka behind `events` profile).
- `GET /health` (DB + Redis checks); OpenAPI skeleton.
- Alembic initialized (async env), empty baseline; CI workflow: ruff + mypy + pytest
  with postgres/redis service containers.
- Tests: config loading, error envelope shape, `/health` (integration), request-ID
  propagation.

Acceptance: `docker compose up` → `/health` 200; `alembic upgrade head` runs clean;
ruff/mypy/pytest green locally and in CI; no secrets in Git.

### M1 — Users & authentication (depends: M0)

Scope: users migration; register/login/me; Argon2id hashing; JWT issue/verify
(pinned alg, exp); `get_current_user` / optional-auth dependencies; auth rate limits
(Redis Lua fixed window); dummy-hash timing equalization on login.
Tests: full auth flow; wrong password/unknown email → identical 401; expired/tampered
token → 401; duplicate email → 409 (constraint-driven); rate limit → 429; password
never in logs/responses.
Acceptance: auth matrix tests green; coverage of `users` + `core/security` ≥ 90%.

### M2 — Pastes CRUD core, no cache/events yet (depends: M1)

Scope: pastes migration (all indexes/constraints); create/read/update/delete;
public-id generation with collision retry; expiration computation + SQL read-time
filtering; access rules module; owner listing with pagination + title search
(escaped ILIKE); public listing; body-size middleware; `Location` header.
Tests: parametrized access matrix (visibility × role × method); expired paste 404
for everyone incl. owner; boundary sizes (512 KiB ± 1 byte); pagination/search
correctness; PATCH partial semantics; delete → 404 on repeat.
Acceptance: matrix + expiration + validation suites green; OpenAPI shows all paste
endpoints with examples.

### M3 — Redis caching & rate limiting for pastes (depends: M2)

Scope: cache-aside on public/unlisted reads (TTL ≤ 300 s + jitter, capped by remaining
lifetime, private never cached); post-commit invalidation on PATCH/DELETE; fail-open
wrappers; create/read rate limits.
Tests: second read served without DB query (query-count fixture); update/delete
invalidates; TTL never exceeds `expires_at`; Redis outage ⇒ still 200 (degraded);
429 paths.
Acceptance: cache behavior proven by tests, not by assertion in prose.

### M4 — Outbox & Kafka publishing (depends: M2; parallel with M3)

Scope: outbox migration; service writes `paste.created/updated/deleted` in the same
tx; `events/` envelope schemas + topic constants + aiokafka producer wrapper;
compose `events` profile (apache/kafka KRaft, dual listeners: `kafka:9092` internal,
`localhost:29092` host); worker entrypoint running the publisher loop
(`SKIP LOCKED`, acks=all, idempotent producer, backoff); topic provisioning at worker
startup.
Tests: mutation ⇒ outbox row atomically (forced failure ⇒ neither); publisher with a
fake producer: marks published, crash-simulation republishes; rollback on Kafka
error. Real-broker integration test optional behind a marker.
Acceptance: end-to-end on compose: create paste → event visible in `paste-events`
(console consumer), outbox row marked published.

### M5 — Analytics worker & maintenance (depends: M4)

Scope: best-effort `paste.viewed` publish from read path (BackgroundTasks);
`paste-views` topic; consumer group with manual commits; `processed_events`
migration; batched idempotent `view_count` updates; CRUD-event audit handler;
retry/DLQ policy; maintenance loop (expired cleanup, outbox/dedupe retention).
Tests: double delivery counts once; offset-commit-after-DB-commit ordering; poison
message → DLQ (fake producer assert); systemic failure → seek-back redelivery;
cleanup deletes expired only; view of deleted paste is a no-op.
Acceptance: full compose demo: create → view ×N → `view_count` converges to N;
duplicate event replay does not inflate counters.

### M6 — Hardening & delivery (depends: M3, M5)

Scope: CI full pipeline (services, migrations from scratch, coverage gate);
README (quickstart, architecture map, API examples, honest limitations);
docs final pass; `pip-audit` in CI; manual end-to-end walkthrough recorded in
README; load smoke (e.g. 100 concurrent reads) with measured numbers, not claims.
Acceptance: green CI on GitHub; cold-start instructions work on a clean machine;
every doc matches the code.

## 4. MVP boundary

**MVP = M0–M6.** Everything in the product requirements except paste passwords is
covered. Postponed backlog (each with a reason, none silently dropped):

| Feature | Why postponed |
|---------|----------------|
| Paste password protection | Second secret lifecycle + unlock flow + cache bypass; Argon2 already demonstrated (A6). |
| Anonymous pastes | Ownership/abuse policy scope; additive later (A1). |
| Refresh tokens / server logout | Needs token table + rotation; access-only JWT is honest for MVP (A12). |
| Keyset pagination | Offset is fine ≤ 1M rows with the owner index; teach both later. |
| `pg_trgm` search index | Search is owner-scoped; sequential scan within owner is cheap. |
| Daily analytics tables + stats endpoint | `view_count` covers F9; aggregates are a natural M5 extension. |
| Prometheus `/metrics`, tracing | Logs + `/health` sufficient at this scale. |
| Delayed double-delete, cache stampede lock | TTL-bounded staleness acceptable; document first, optimize if measured. |
| Optimistic locking (`version`) on PATCH | Last-writer-wins acceptable single-user-per-paste. |
| Email verification | Needs SMTP infra; rate limiting mitigates abuse. |

## 5. Testing strategy (applies to every milestone)

- **Unit** (no I/O): expiration mapping, access rules, public-id generator,
  pagination math, event envelope (de)serialization, LIKE-escaping.
- **API integration**: httpx `ASGITransport` → real app → real PostgreSQL + Redis
  from compose (dedicated test DB, `TRUNCATE ... CASCADE` between tests, Redis test
  DB index flushed). Kafka producer replaced via DI override with a capturing fake;
  outbox rows asserted directly in DB.
- **Worker tests**: handlers invoked with constructed envelopes against real DB;
  publisher against a fake producer with injectable failures (crash windows).
- **Security suite**: parametrized access matrix, JWT tampering/expiry, rate limits,
  oversized bodies, SQL-injection-shaped `q` inputs, log-scrubbing checks.
- **Real-broker tests**: marked `integration`, run in CI job with Kafka service;
  never required for the fast local loop.
- Tools: pytest-asyncio, pytest-cov (gate ≥ 85% on `src/`), ruff, mypy strict.
- Rule: no milestone is "done" without pasted, inspected test output.

## 6. Risks & mitigations

| Risk | Mitigation |
|------|------------|
| Kafka KRaft compose config is fiddly (listeners!) | Dual-listener config validated in M4 acceptance; apache/kafka official image (bitnami images changed distribution in 2025 — avoid). |
| Async SQLAlchemy session misuse (lazy loads after commit) | `expire_on_commit=False`, explicit selectinload where needed, mypy + tests. |
| Outbox tx held during network I/O | Small batches, 5 s produce timeout; claim-column protocol is documented backlog. |
| Test flakiness from shared compose state | Isolated test DB/Redis index; no cross-test ordering assumptions. |
| Scope creep (passwords, refresh, metrics) | Backlog table above; changes require an ADR update first. |

## 7. First milestone to execute

**M0 — Skeleton & infrastructure.** It unblocks everything, is verifiable end-to-end
(`/health` through Docker), and establishes the quality gates (ruff/mypy/pytest/CI)
before any business logic exists. Estimated deliverables: ~15 files, 4–6 tests,
compose stack of 3 containers. Awaiting approval to start.
