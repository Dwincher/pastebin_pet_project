# Pastebin Backend

A portfolio-grade Pastebin-like REST backend: authenticated users create text/code
pastes with expiration policies and visibility levels, share them by short
unguessable links, and get eventually-consistent view statistics powered by an
event-driven analytics pipeline.

Built as a **modular monolith** with a background worker, a transactional outbox,
and a strong emphasis on correctness, security, and testability.

## Features

- **Pastes**: create, read, update, delete; title, content (≤ 512 KiB), language slug.
- **Expiration policies**: 10 minutes, 1 hour, 1 day, 1 week, never — enforced at
  read time in SQL, so expired pastes are inaccessible even before physical cleanup.
- **Visibility**: `public` (listed), `unlisted` (link-only), `private` (owner-only).
- **Auth**: registration and login with Argon2id password hashing and JWT (HS256,
  30-minute access tokens); ownership-based authorization.
- **Sharing**: 8-character random base62 public ids, uniqueness enforced by the
  database with collision retry.
- **Listing & search**: paginated public feed and per-user listing with title search.
- **Caching**: Redis cache-aside for public/unlisted reads with TTL strictly capped
  by paste lifetime and post-commit invalidation; every cache hit is re-authorized
  against PostgreSQL (current visibility + expiry), so a stale entry can never
  bypass access rules; private pastes are never cached.
- **Rate limiting**: Redis fixed-window limits (Lua-atomic) on registration, login,
  paste creation, reads, and writes (PATCH/DELETE); fail-open on Redis outage.
- **Events**: transactional outbox → Kafka (`paste.created/updated/deleted`),
  best-effort view events (`paste.viewed`), idempotent analytics consumer with
  event-schema validation, dead-letter queue and backoff redelivery, daily
  aggregates and `/stats` endpoint.
- **Operations**: structured JSON logs with request ids, health checks for every
  container, graceful shutdown, Docker Compose one-command startup, Alembic
  migrations, GitHub Actions CI.

## Technology stack

| Layer | Technology |
|-------|------------|
| API | Python 3.12, FastAPI, Pydantic v2, uvicorn |
| Persistence | PostgreSQL 17, SQLAlchemy 2.0 (async, asyncpg), Alembic |
| Cache / limits | Redis 7 (redis-py asyncio, Lua scripting) |
| Events | Apache Kafka 3.9 (KRaft, no ZooKeeper), aiokafka |
| Auth | Argon2id (argon2-cffi), JWT (PyJWT, HS256) |
| Quality | pytest + pytest-asyncio + httpx, Ruff, mypy (strict), GitHub Actions |
| Packaging | uv, multi-stage Docker image (non-root), Docker Compose |

## Architecture

Two processes from one image; PostgreSQL is the single source of truth. Redis and
Kafka hold derived, rebuildable state — the API keeps serving even when they are down.

```mermaid
flowchart LR
    C[HTTP client] --> API[api: FastAPI]
    API --> PG[(PostgreSQL 17)]
    API --> RD[(Redis 7)]
    API -. best-effort view events .-> K[(Kafka KRaft)]
    W[worker: outbox publisher + analytics consumer + maintenance] --> PG
    W --> K
```

Inside each process: `router → service (business rules + transaction boundaries) →
repository → SQLAlchemy models`. Cross-cutting concerns (config, security, errors,
middleware, rate limiting) live in `core/`.

- CRUD mutations write an **outbox row in the same transaction** as the paste change
  (no dual-write problem). The worker publishes pending rows with `acks=all` and
  marks them published — at-least-once delivery.
- The analytics consumer deduplicates by `event_id` (`processed_events` table) and
  commits Kafka offsets **after** the database transaction — exactly-once *effect*
  over at-least-once *delivery*.
- View events are published best-effort after the response: high-volume, low-value
  data does not justify a database write per read.

### Why PostgreSQL, Redis, and Kafka?

- **PostgreSQL** — durable source of truth: pastes, users, outbox, dedupe state,
  analytics. Constraints (UNIQUE, CHECK, FK) enforce invariants even against bugs.
- **Redis** — two justified use cases: cache-aside reads (content served without the
  large DB transfer; a lightweight indexed access check keeps authorization
  authoritative) and atomic fixed-window rate limiting. Both fail open on outage.
- **Kafka** — decouples slow analytics from fast CRUD, buffers events during worker
  downtime, and gives per-paste ordering via message keys. It is never on the
  synchronous request path.

## Database schema

```mermaid
erDiagram
    users ||--o{ pastes : owns
    users {
        bigint id PK
        varchar email UK
        text password_hash
        timestamptz created_at
    }
    pastes {
        bigint id PK
        varchar public_id UK
        bigint owner_id FK
        varchar title
        text content
        varchar language
        varchar visibility
        timestamptz expires_at
        bigint view_count
        timestamptz created_at
        timestamptz updated_at
    }
    outbox_events {
        bigint id PK
        uuid event_id UK
        text event_type
        text aggregate_id
        jsonb payload
        timestamptz published_at
    }
    processed_events {
        uuid event_id PK
        timestamptz processed_at
    }
    analytics_daily {
        date day PK
        int created_count
        int deleted_count
        bigint view_count
    }
```

Migrations: `0001` users + pastes, `0002` ownership NOT NULL, `0003` outbox +
dedupe + analytics. All reversible (`alembic downgrade base` works).

## Quickstart

Prerequisites: Docker (with Compose v2) and [uv](https://docs.astral.sh/uv/).

```bash
git clone <your-fork-url> pastebin && cd pastebin
cp .env.example .env            # then edit JWT_SECRET (openssl rand -hex 32)

docker compose up -d --build    # postgres, redis, kafka, api, worker
docker compose run --rm api alembic upgrade head

curl http://localhost:8000/api/v1/health
# {"status":"ok","checks":{"postgres":"ok","redis":"ok"},"degraded":false}
```

Interactive OpenAPI docs: <http://localhost:8000/docs>.

### API examples

```bash
# Register and log in
curl -s -X POST http://localhost:8000/api/v1/auth/register \
  -H 'Content-Type: application/json' \
  -d '{"email":"alice@example.com","password":"correct-horse-battery"}'

TOKEN=$(curl -s -X POST http://localhost:8000/api/v1/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"email":"alice@example.com","password":"correct-horse-battery"}' \
  | python3 -c 'import sys,json;print(json.load(sys.stdin)["access_token"])')

# Create a paste (defaults: unlisted, expires in 1 week)
curl -s -X POST http://localhost:8000/api/v1/pastes \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"title":"nginx config","content":"server { listen 80; }","language":"nginx","visibility":"public","expires_in":"1h"}'
# 201 + Location: /api/v1/pastes/aB3xK9Qz

# Read (anyone), update/delete (owner only)
curl -s http://localhost:8000/api/v1/pastes/aB3xK9Qz
curl -s -X PATCH http://localhost:8000/api/v1/pastes/aB3xK9Qz \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"content":"server { listen 8080; }"}'
curl -s -X DELETE http://localhost:8000/api/v1/pastes/aB3xK9Qz \
  -H "Authorization: Bearer $TOKEN" -o /dev/null -w '%{http_code}\n'   # 204

# Listings, search, analytics
curl -s 'http://localhost:8000/api/v1/pastes?page=1&page_size=20'
curl -s 'http://localhost:8000/api/v1/users/me/pastes?q=nginx' -H "Authorization: Bearer $TOKEN"
curl -s http://localhost:8000/api/v1/stats
```

Errors use a uniform envelope:

```json
{"error": {"code": "paste_not_found", "message": "Paste not found.", "details": null}}
```

Access rules: unreadable paste → `404` (existence of private pastes is never
disclosed); readable but not owned → `403` on writes; expired → `404` for everyone.

## Configuration

All configuration is environment-driven (pydantic-settings); see `.env.example`.

| Variable | Default | Purpose |
|----------|---------|---------|
| `DATABASE_URL` | `postgresql+asyncpg://pastebin:pastebin@localhost:5432/pastebin` | Async PostgreSQL DSN |
| `REDIS_URL` | `redis://localhost:6379/0` | Cache + rate limits |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:29092` | Event broker |
| `JWT_SECRET` | — (**required**, ≥ 32 chars) | HS256 signing key; app refuses to start without it |
| `JWT_TTL_SECONDS` | `1800` | Access token lifetime |
| `LOG_LEVEL` | `INFO` | DEBUG/INFO/WARNING/ERROR/CRITICAL |
| `CACHE_TTL_SECONDS` | `300` | Max cache lifetime (capped by paste expiry) |
| `CACHE_TTL_JITTER_SECONDS` | `30` | Random TTL jitter |
| `BODY_MAX_BYTES` | `1048576` | Request body cap (also for chunked uploads) |
| `POSTGRES_USER/PASSWORD/DB` | `pastebin` | Compose-only DB initialization |

No secrets are committed; `.env` is git-ignored. The example secret is for local
development only — generate your own for anything else.

## Testing

```bash
docker compose up -d postgres redis kafka   # test infrastructure
uv sync
uv run pytest                               # 130 tests; creates pastebin_test, runs real migrations
uv run pytest --cov --cov-fail-under=85     # coverage gate (currently ~95%)
uv run ruff check . && uv run ruff format --check .
uv run mypy                                 # strict
```

- API tests drive the real ASGI app via httpx against real PostgreSQL/Redis;
  Kafka is replaced by a capturing fake at the DI seam.
- Worker tests cover the publisher (failure → rows stay pending → recovery),
  idempotent processing (duplicate delivery counts once), poison → DLQ,
  offset commit ordering, and maintenance cleanup.
- Two integration tests run against a **real Kafka broker** (auto-skipped when
  unreachable): outbox → broker publication and duplicate view delivery.
- CI (GitHub Actions) runs lint, strict typing, migrations up/down/up from a
  scratch database, the full suite with coverage gate, and a Docker build.

## Project structure

```
src/pastebin/
├── main.py            # app factory, lifespan, middleware
├── worker.py          # outbox publisher + consumer + maintenance loops
├── core/              # config, security, errors, middleware, rate limit, logging
├── db/                # engine/session factory, declarative base
├── users/             # auth: router, service, repository, models, deps
├── pastes/            # CRUD: router, service, repository, models, cache, access
├── outbox/            # outbox model, repository, publisher loop
├── events/            # versioned event schemas, topics, producer
└── analytics/         # idempotent consumer, daily stats, maintenance, /stats
alembic/               # migrations (0001–0003)
tests/                 # unit / api / worker (+ real-broker integration)
docs/                  # architecture, database, api, data-flow, ADRs, learning notes
```

## Documentation

- [docs/architecture.md](docs/architecture.md) — layers, modules, dependency rules
- [docs/database.md](docs/database.md) — schema, indexes, transaction decisions
- [docs/api.md](docs/api.md) — endpoint contract, access matrix, rate limits
- [docs/data-flow.md](docs/data-flow.md) — request and event lifecycles, failure modes
- [docs/kafka-explained.md](docs/kafka-explained.md) — event pipeline walkthrough (Russian)
- [docs/decisions/](docs/decisions/) — 10 Architecture Decision Records
- [docs/interview-preparation.md](docs/interview-preparation.md) — 120 implementation-specific Q&A (Russian)

## Known limitations

- Single Kafka broker (RF=1): broker loss loses unprocessed in-topic events;
  CRUD events remain recoverable from the outbox. Production would use RF=3.
- Access-only JWT: no refresh tokens or server-side revocation (30-minute window).
- Cached responses may show a stale `view_count` for up to the cache TTL; the
  database value converges within seconds.
- Cached content/metadata can be stale for up to the TTL (≤ 300 s) due to the
  repopulation race; confidentiality is unaffected — every cache hit is
  re-authorized against the database (visibility, deletion, expiry).
- Each cache hit costs one lightweight indexed SELECT (access re-check); the cache
  saves the content transfer, not the round-trip itself.
- Offset pagination (fine at this scale; keyset is future work).
- Rate-limit identity is the direct client IP — behind a reverse proxy, configure
  trusted forwarded headers first.
- Registration reveals email existence (409) — mitigated by rate limiting; email
  verification is future work.
- The outbox publisher holds a DB transaction during network I/O (batch ≤ 100,
  5 s timeout) — acceptable here, claim-protocol is future work.

## Future improvements

Refresh tokens + denylist, paste password protection, anonymous pastes, keyset
pagination, trigram search, Prometheus metrics, delayed double-delete, optimistic
locking on PATCH, isolated test broker, load testing.

## License

[MIT](LICENSE)
