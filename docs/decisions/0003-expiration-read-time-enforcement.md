# ADR-0003: Expiration enforced at read time; physical cleanup is asynchronous

Status: Accepted · 2026-12-16

## Context
F10: expired pastes must be inaccessible even before physical cleanup. Options:
per-paste timers (fragile, lost on restart), TTL-only in Redis (wrong source of
truth), periodic deletion only (violates F10 between runs), read-time filtering.

## Decision
Store `expires_at timestamptz NULL` (NULL = never), computed server-side from the
policy enum. Every read/list query filters
`expires_at IS NULL OR expires_at > now()` **in SQL** (single clock, no app/DB skew
issues). Cache TTL is capped by remaining lifetime, and cached payloads re-check
expiry. A worker maintenance loop deletes expired rows in batches of 1000 every 60 s.
Expired pastes return 404 to everyone, including the owner (A4).

## Consequences
- Correctness never depends on the cleanup job; it only reclaims storage.
- One extra predicate per query, supported by a partial index for cleanup scans.
- PATCH with a new `expires_in` recomputes from the update time (A3) — documented,
  predictable semantics.
