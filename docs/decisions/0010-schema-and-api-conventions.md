# ADR-0010: Schema and API conventions (VARCHAR+CHECK, timestamptz, offset pagination)

Status: Accepted · 2026-12-16

## Context
Small recurring choices that are painful to reverse: enum representation, timestamp
types, id types, pagination style, delete semantics for stats.

## Decision
- **Enums as VARCHAR + CHECK** (`visibility`): adding a value is a one-line
  migration; PG `ALTER TYPE ... ADD VALUE` cannot run inside a transaction and
  complicates Alembic. Pydantic enums validate at the edge.
- **`timestamptz` everywhere, UTC**; expiration compared against DB `now()`.
- **`bigint` identity PKs** internally; public identifiers only where the API needs
  them (ADR-0002). UUID PKs would bloat every index/FK with no distribution benefit
  in one database.
- **Offset pagination** (`page`, `page_size` ≤ 100, `total` via COUNT) for MVP:
  simple, matches "basic" requirement, fine ≤ 1M rows with the owner index. Keyset
  pagination is backlog — the `(created_at DESC, id DESC)` indexes already support
  it, so migration is additive.
- **`view_count` as a column on `pastes`**, updated only by the worker; dies with the
  paste on hard delete. Event history in Kafka/audit logs outlives it. A separate
  stats table (daily aggregates) is backlog.
- **Limits enforced twice** (Pydantic + DB CHECK) for content size and language slug:
  the app gives good errors, the DB guarantees the invariant against any other
  writer (worker, future scripts, manual SQL).

## Consequences
- Predictable, boring schema; every convention has a reversal path that does not
  require rewriting data.
- Offset pagination can show duplicates/skips under concurrent inserts — accepted
  for a personal listing; documented.
