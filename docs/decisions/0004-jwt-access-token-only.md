# ADR-0004: Access-only JWT (HS256, 30 min), no refresh tokens in MVP

Status: Accepted · 2026-12-16 · Implemented in iteration 2 (core/security.py, users/deps.py)

## Context
Stateless auth fits the API. Full refresh-token rotation adds a token table, reuse
detection, and revocation logic — significant scope for a portfolio MVP. HS256 vs
RS256: only this one service issues and verifies tokens; no third party needs a
public key.

## Decision
PyJWT, HS256 with the algorithm pinned at decode; claims `sub` (user id), `iat`,
`exp` (30 min). Secret ≥ 32 bytes from env (`SecretStr`); app refuses to start with a
missing/weak secret. Passwords hashed with Argon2id (argon2-cffi defaults, params
embedded in the hash). Login verifies a dummy hash for unknown emails to equalize
timing. `get_current_user` reloads the user from DB so deleted users cannot act.
Logout is client-side token disposal — an honest, documented limitation.

## Consequences
- No server-side session state; horizontal scaling trivial.
- Stolen token valid ≤ 30 min; no revocation in MVP. Refresh tokens + Redis denylist
  are backlog and would not change the token format.
- Symmetric key means every verifier can also sign — fine within one trust domain;
  switch to RS256 only if a second verifying service appears.
