# ADR-0008: Ownership-based access control, uniform 404, hard delete; passwords deferred

Status: Accepted · 2026-12-16 · Implemented in iteration 2; capability-based writes (D1) replaced by ownership checks, private enabled

## Context
Three visibilities × three viewer roles × four operations need one coherent rule set.
Distinguishing 403/404 for private pastes leaks existence. Soft delete adds tombstone
filtering everywhere for no product requirement. Paste password protection ("if
justified") competes with MVP scope.

## Decision
- Creation requires authentication (A1); every paste has an owner.
- Read: public/unlisted → anyone with the id; private → owner only. Expired → nobody.
- Write rule, in one place (`pastes/access.py`): *cannot read → 404; can read but not
  owner → 403*. Private pastes of others are indistinguishable from missing ones.
- Login returns one uniform 401; registration 409 is an accepted enumeration
  trade-off (mitigated by rate limiting; email verification is backlog).
- DELETE is a hard delete in one transaction with the outbox event; repeats → 404.
- Paste password protection is **deferred**: it needs a second Argon2 secret per
  paste, an unlock endpoint/flow, and cache-bypass rules (protected content must
  never be served from a shared cache key). User passwords already demonstrate
  Argon2; the feature adds scope without new architectural lessons. Backlog.

## Consequences
- One matrix (api.md §2) drives implementation and the parametrized security tests.
- No tombstones: listings need no `deleted_at` filter; storage reclaimed immediately.
- If anonymous pastes arrive later, `owner_id` becomes nullable and the matrix gains
  a row — additive change, no rewrite.
