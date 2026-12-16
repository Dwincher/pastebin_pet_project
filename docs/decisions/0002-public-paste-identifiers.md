# ADR-0002: Random base62 public identifiers, separate from the primary key

Status: Accepted · 2026-12-16

## Context
Pastes need a unique public identifier (F2). Options: sequential id, UUIDv4,
UUIDv7, short random slug. Sequential ids leak volume and enable enumeration of
unlisted pastes. UUIDs are safe but ugly in URLs (36 chars).

## Decision
Internal PK: `bigint` identity (compact FKs, index locality). Public identifier:
8 characters from `[A-Za-z0-9]` generated with `secrets` (62^8 ≈ 2.2×10^14 space),
stored in `pastes.public_id varchar(12)` with a UNIQUE constraint. On unique-violation
the service regenerates and retries (≤ 5 attempts) — the constraint, not a
pre-SELECT, is the collision arbiter.

## Consequences
- Short shareable URLs; unguessable ids make `unlisted` a real capability.
- Random ids scatter B-tree inserts slightly — irrelevant at this scale.
- 8 chars is not a secret-grade token: private pastes still require ownership checks;
  the id is an address, not authorization.
- With 1M existing pastes, collision probability per insert ≈ 1M / 62^8 ≈ 5×10^-9 —
  negligible, but still handled by constraint + retry, never by trusting randomness
  alone.
