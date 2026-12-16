# Architecture

Design v1 — 2026-12-16.

> **Implementation status (2026-12-16, iteration 2).** The target design is now
> implemented except M6 (CI pipeline, README, load smoke). Live: auth (Argon2id +
> JWT HS256), ownership-based access control incl. `private`, owner listing/search,
> Redis cache-aside + fixed-window rate limiting, transactional outbox, Kafka
> (KRaft) topics, worker process (publisher + idempotent consumer + maintenance),
> daily analytics + `/api/v1/stats`, Docker Compose with 5 services.
> 101 tests pass (incl. 2 real-broker integration tests), Ruff + mypy strict clean.
> **Deviation history:** D1 (anonymous pastes) and D2 (private rejected) — resolved
> in iteration 2, `owner_id` is NOT NULL (migration 0002 dropped anonymous rows).
> D3 (no events) — resolved: outbox + worker live (migration 0003). D5 (no owner
> listing, no rate limits) — resolved. **D4 remains:** health is at
> `/api/v1/health`, not `/health`.
> Known operational nuance: dev and test runs share one Kafka broker, so the dev
> worker also consumes events produced by integration tests (analytics counters in
> the dev DB include test traffic). Isolated brokers per environment are future work.
>
> **Audit pass (2026-12-16, iteration 3 / M6).** Fixed: NUL bytes in content/title
> now 422 instead of a driver 500; Argon2 hashing offloaded to a threadpool
> (`anyio.to_thread`) so it no longer blocks the event loop; `restart: unless-stopped`
> on all services (worker is fail-fast by design); API container healthcheck;
> `LOG_LEVEL` validation; read rate limit extended to listings; common error
> responses in OpenAPI; worker loop tests (seek-back, stop, maintenance).
> Added: README, MIT LICENSE, GitHub Actions CI (lint/types, migrations up/down/up,
> coverage gate 85%, Docker build), `docs/interview-preparation.md` (120 Q&A).
> 111 tests pass, coverage ~90%, Ruff + mypy strict clean, all 5 containers healthy.
>
> **Post-audit fix pass (2026-12-16).** Model PKs aligned with the BIGINT Identity
> migrations (`alembic check` clean, no new migration needed). Cache hits are
> re-authorized against the DB (visibility + expiry, DB clock): stale entries can
> no longer bypass access rules; TTL is strictly capped by remaining lifetime.
> Consumer loop survives DLQ/Kafka failures (seek back, no offset commit, backoff);
> event type / schema_version / payload are validated, unsupported records go to
> the DLQ and are never marked processed. Write rate limit 60/min/user added to
> PATCH/DELETE. 130 tests pass, coverage 95%, Ruff + mypy strict clean.

## 1. Overview

A Pastebin-like backend: authenticated users create text/code pastes with expiration
policies and visibility levels, read them by a short public identifier, manage their
own pastes, and get eventually-consistent view statistics. The system is a **modular
monolith** with two deployable processes (HTTP API and background worker) sharing one
codebase and one PostgreSQL database.

Goals, in priority order:

1. Correctness and security (access control, expiration enforcement, no secret leaks).
2. Clarity and maintainability (portfolio-grade, reviewable by a stranger).
3. Demonstrable engineering: caching, reliable event publishing (transactional outbox),
   async event processing (Kafka), migrations, tests, CI.
4. Performance sufficient for the assumed load — not beyond.

## 2. Requirements

### 2.1 Functional (from product requirements)

| # | Requirement | Where covered |
|---|-------------|---------------|
| F1 | Create text/code pastes | `POST /api/v1/pastes` |
| F2 | Unique public identifier per paste | `pastes.public_id`, ADR-0002 |
| F3 | Expiration: 10m, 1h, 1d, 1w, never | `expires_in` enum → `expires_at`, ADR-0003 |
| F4 | Visibility: public, unlisted, private | access matrix, ADR-0008 |
| F5 | Register, authenticate, manage own pastes | `users` module, JWT, ADR-0004 |
| F6 | Title, content, language metadata | schema + validation |
| F7 | Edit/delete own pastes | `PATCH`/`DELETE`, owner-only |
| F8 | Pagination + basic search over own pastes | `GET /users/me/pastes`, offset pagination |
| F9 | Creation and view statistics | outbox events + Kafka analytics worker |
| F10 | Expired pastes inaccessible before cleanup | read-time filtering, ADR-0003 |

Password protection (F6 "if justified") is **deferred post-MVP** — see ADR-0008 and
`implementation-plan.md` backlog.

### 2.2 Non-functional (explicit targets, portfolio scale)

| Aspect | Target |
|--------|--------|
| Load | ≤ 100 RPS reads, ≤ 10 RPS writes, ≤ 1M pastes (assumption A8) |
| Latency | p95 < 100 ms for cached paste reads; < 300 ms uncached |
| Availability | Single instance per process; no HA claims. Redis outage degrades, not breaks (fail-open) |
| Durability | PostgreSQL volume; Kafka/Redis are derived/rebuildable state |
| Security | OWASP Top-10 basics: hashed passwords (Argon2id), pinned JWT algorithm, parameterized SQL, input caps, rate limits, no secrets in Git/logs |
| Quality | Ruff + mypy clean; meaningful test coverage ≥ 85% on `src/`; CI on every push |
| Operability | `docker compose up` runs everything; explicit Alembic migrations; structured JSON logs with request IDs; `/health` |

## 3. Assumptions (ambiguous requirements resolved)

Recorded per dev rule 3. Each is cheap to revisit; none blocks the design.

| ID | Assumption | Rationale / impact if wrong |
|----|------------|------------------------------|
| A1 | **Paste creation requires authentication.** No anonymous pastes in MVP. | Requirements only describe registered users managing pastes. Anonymous pastes would add orphaned-content policy, abuse controls, and nullable ownership. Extension is additive (nullable `owner_id`), listed in backlog. |
| A2 | Defaults on create: `visibility=unlisted`, `expires_in=1w`. | Safe defaults: not publicly listed, bounded storage. Client can override explicitly. |
| A3 | Expiration policy is editable via PATCH; `expires_at` is recomputed from the update time. `never` → `expires_at = NULL`. | Simplest coherent rule; alternative (immutable expiry) is a one-line change. |
| A4 | Expired pastes are inaccessible to **everyone, including the owner** (404), and excluded from all listings. Physical deletion is asynchronous. | Requirement F10 says "must not be accessible"; uniform behavior avoids a confusing owner-only ghost state. |
| A5 | A "view" = one successful `GET /api/v1/pastes/{public_id}` (any viewer, including the owner). Counter is eventually consistent (seconds of lag). | Simple, honest definition; analytics-grade accuracy is not required. |
| A6 | Paste password protection is deferred post-MVP. | Adds a second secret lifecycle, an unlock flow, and cache-bypass rules; Argon2 is already demonstrated on user passwords. |
| A7 | Limits: content ≤ 512 KiB UTF-8; title ≤ 200 chars; language = free-form slug ≤ 32 chars (`^[a-z0-9+#.\-]{1,32}$`), no server-side highlighting. | Highlighting is a frontend concern; a `languages` table would be overengineering. |
| A8 | Portfolio-scale load (see NFR table). No sharding, no read replicas, no HA. | Keeps infrastructure minimal per constraints. |
| A9 | Search = case-insensitive substring match on **title**, scoped to the caller's own pastes. | "Basic search"; trigram index is backlog, not MVP. |
| A10 | Repository docs are written in English (public portfolio artifact); `learning-notes.md` and all discussions with the author are in Russian. | Matches "public API naming: English" + portfolio goal; learning material stays Russian. |
| A11 | Registration is open (no email verification), rate-limited. Login is email + password. | Email verification needs an SMTP dependency — unjustified here. |
| A12 | Access-only JWT (30 min TTL). No refresh tokens, no server-side logout in MVP. | Stateless and simple; refresh/denylist is backlog. |
| A13 | No user-account deletion endpoint in MVP. FK `ON DELETE CASCADE` is defined anyway for future use. | Not in requirements. |
| A14 | A public "recent pastes" listing exists — otherwise `public` visibility is indistinguishable from `unlisted`. | Minimal endpoint, same repository code as the owner listing. |

## 4. System context

```mermaid
flowchart LR
    C[HTTP client] --> API[api: FastAPI + uvicorn]
    API --> PG[(PostgreSQL 17)]
    API --> RD[(Redis 7)]
    API -. best-effort view events .-> K[(Kafka, KRaft single node)]
    W[worker: outbox publisher + analytics consumer + maintenance] --> PG
    W --> K
```

Two processes from one image, different commands:

| Process | Command | Responsibilities |
|---------|---------|------------------|
| `api` | `uvicorn pastebin.main:app` | HTTP, auth, CRUD, cache-aside reads, rate limiting, best-effort view events |
| `worker` | `python -m pastebin.worker` | Outbox → Kafka publisher; analytics consumer (view counters, audit); expired-paste cleanup; outbox/dedupe retention |

Infrastructure (Docker Compose): `postgres:17-alpine`, `redis:7-alpine`,
`apache/kafka:3.9.x` (KRaft, single broker, no ZooKeeper). Kafka is behind a compose
profile until milestone M4 so early milestones stay light. No Celery, no Kubernetes,
no Schema Registry, no Debezium — see ADR-0009 and ADR-0006 for why each is unnecessary.

**Trust boundaries:** everything except PostgreSQL is allowed to fail without losing
committed user data. Redis holds only cache entries and rate-limit counters
(rebuildable). Kafka holds analytics events; the *source of truth* for "an event must
exist" is the `outbox_events` table inside PostgreSQL.

## 5. Layers and modules

Module-first layout (each business module owns its router → service → repository →
models), with shared `core` and infrastructure packages. This is the "modular" part of
modular monolith: boundaries are packages with enforced import rules, not network calls.

```
src/pastebin/
├── main.py            # app factory, lifespan (redis pool, kafka producer), middleware
├── worker.py          # worker entrypoint: gathers publisher/consumer/maintenance loops
├── core/              # config, security (JWT/Argon2), logging, errors, rate limit, pagination
├── db/                # DeclarativeBase, async engine/session factory
├── users/             # router, schemas, service, repository, models, auth deps
├── pastes/            # router, schemas, service, repository, models, cache, access rules
├── outbox/            # model, repository, publisher loop
├── events/            # event envelope schemas, topic constants, aiokafka producer wrapper
└── analytics/         # consumer loop, handlers, maintenance (cleanup/retention)
```

### 5.1 Dependency rules (enforced in review; checked by import-linter later if needed)

```
api routers ──▶ services ──▶ repositories ──▶ db / models
                   │
                   ├──▶ core (config, security, errors)
                   ├──▶ pastes.cache ──▶ redis
                   └──▶ events (producer port) ──▶ aiokafka
```

1. **Routers** do HTTP only: parse/validate (Pydantic), call one service method, map
   result/exceptions to responses. No SQL, no business rules, no `session.commit()`.
2. **Services** own business rules (access control, expiration computation, public-id
   generation) and **transaction boundaries**. A mutating service method runs inside
   one explicit `async with session.begin():` and writes the outbox row in the *same*
   transaction.
3. **Repositories** are thin, concrete classes (no ABC/interfaces) encapsulating SQL
   for one aggregate. Justification: they keep queries in one place and make the
   service testable; an abstract port would add indirection without a second
   implementation ever existing.
4. **Models** are SQLAlchemy persistence models only — no business methods. Domain
   rules live in services and small pure helpers (e.g. `pastes/access.py`,
   expiration mapping), which are trivially unit-testable.
5. **Cross-module imports:** `pastes` may import `users.models` (FK) and `users.deps`
   (current-user dependency) but never `users.service`. `analytics` imports models and
   `events` schemas, never routers. `events` schemas are the shared contract.
6. **Dependency injection:** FastAPI `Depends` provides request-scoped `AsyncSession`,
   repositories, services, current user, rate limiter. Infrastructure singletons
   (engine, Redis pool, Kafka producer) live in `app.state`, created in lifespan.
   Tests override dependencies at the same seams.

### 5.2 Transaction policy

- One `AsyncSession` per request (`expire_on_commit=False`), created by dependency.
- Reads: no explicit transaction needed (SQLAlchemy autobegin; read-only autocommit on
  session close).
- Writes: exactly one explicit transaction per service method, started in the service,
  never in the router or repository. Paste mutation + outbox insert commit atomically.
- Worker loops manage their own short transactions (publisher claim/mark, consumer
  effect + dedupe insert, cleanup batches).

## 6. Technology choices

| Component | Choice | Why (and why not the alternative) |
|-----------|--------|-----------------------------------|
| Web framework | FastAPI + uvicorn | Required stack; async, Pydantic validation, free OpenAPI. |
| ORM / driver | SQLAlchemy 2.0 async + asyncpg | Required; 2.0 typed `Mapped[]` style; asyncpg is the fastest maintained PG driver. |
| Migrations | Alembic (async env) | Required; explicit `upgrade head` step, never auto-run at app startup (multi-replica race). |
| Settings | pydantic-settings | Typed env config, `.env.example`, `SecretStr` for secrets. |
| Password hashing | argon2-cffi (Argon2id) | OWASP-recommended; direct library instead of passlib (unmaintained, wraps the same code). |
| JWT | PyJWT, HS256 | Small, maintained. Single service ⇒ symmetric key is fine; RS256 adds key management with no consumer of the public key (ADR-0004). |
| Redis client | redis-py (`redis.asyncio`) | Official async client; Lua scripting for atomic rate limits. |
| Kafka client | aiokafka | Native asyncio, fits the stack; confluent-kafka is faster but callback-based — unjustified complexity at this load. |
| Logging | structlog | Structured JSON logs + contextvars binding (request_id) with minimal boilerplate. |
| Email validation | email-validator | Required by Pydantic `EmailStr`; purpose-built, tiny. |
| Tests | pytest, pytest-asyncio, httpx | Required; httpx `ASGITransport` tests the real ASGI app without a socket. |
| Lint/format/types | ruff, mypy | Required ruff; mypy strict on `src/` catches async/typing bugs early. |
| Packaging | uv + pyproject.toml | Fast, lockfile for reproducible CI/Docker builds. |

Deliberately absent: Celery (worker is a plain asyncio loop — no task queue semantics
needed), Kubernetes (single-host compose is the deployment target), Schema Registry
(JSON events with `schema_version` field), Debezium/CDC (outbox polling is enough),
passlib, python-jose, testcontainers (tests use compose services).

## 7. Cross-cutting concerns

- **Configuration:** one `Settings` class (pydantic-settings), env vars with safe
  defaults, secrets only via env (`.env`, git-ignored). No secret defaults that work
  in production: app refuses to start if `JWT_SECRET` is unset/short.
- **Error handling:** domain exceptions (`NotFound`, `PermissionDenied`,
  `Conflict`, `RateLimited`, ...) raised in services, translated to a uniform JSON
  envelope by registered exception handlers. Unexpected exceptions → 500 with a
  generic message; full traceback only in logs, never in responses.
- **Logging:** structlog JSON to stdout; `X-Request-ID` middleware generates/propagates
  an ID, binds it to contextvars so every log line in a request carries it. Passwords,
  tokens, and paste content are never logged.
- **Observability (MVP):** `/health` (DB `SELECT 1`, Redis `PING`; 503 if DB down,
  `degraded` flag if Redis down), request latency log lines, worker loop heartbeat
  logs, outbox pending-count gauge logged periodically. Prometheus `/metrics` is
  backlog — logs + health are sufficient at this scale.
- **Security:** see `api.md` access matrix and ADR-0004/0005/0008. All API responses
  send `Cache-Control: no-store` and `X-Content-Type-Options: nosniff`; server-side
  Redis caching is an internal detail, never delegated to shared HTTP caches.
- **Time:** everything UTC, `timestamptz` in PG, `datetime.now(timezone.utc)` in code.
  Expiration comparisons happen in SQL (`expires_at > now()`) so app/DB clock skew
  cannot resurrect a paste.

## 8. What we deliberately do not build

Microservices; a frontend; Kafka in the synchronous CRUD path; a repository interface
per aggregate; generic "unit of work" frameworks; event sourcing; CQRS; multi-region
anything. Every one of these solves a problem this system does not have. The outbox +
worker split is the *only* distributed-systems pattern included, and it exists because
"DB commit + Kafka publish" is a genuine dual-write problem (ADR-0006).
