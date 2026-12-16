# ADR-0005: Redis for cache-aside reads and fixed-window rate limiting; fail-open

Status: Accepted · 2026-12-16

## Context
Reads dominate (assumed 10:1). Two justified Redis use cases: hot paste reads and
abuse protection. Private pastes are owner-only; caching them under a shared key
risks cross-user disclosure and complicates invalidation.

## Decision
1. **Cache-aside** for public/unlisted single-paste reads: key `paste:{public_id}`,
   value = response DTO JSON, `TTL = min(300 s + jitter, seconds_until_expiry)`
   (jitter never extends the TTL past the paste's lifetime). Private pastes are
   never cached. Invalidation = `DEL` after the mutating transaction commits
   (delete, don't rewrite). **Every cache hit is re-authorized against PostgreSQL**
   with a lightweight indexed SELECT (visibility, owner_id, non-expired filter, DB
   clock): a stale entry can never expose a paste that is currently private,
   deleted, or expired — even if invalidation failed or a repopulation race
   occurred. Trade-off: one small SELECT per hit; the cache saves the large
   content transfer, not the round-trip. All HTTP responses carry
   `Cache-Control: no-store` — Redis is a server-side detail.
2. **Rate limiting**: fixed window, Lua `INCR` + `EXPIRE` atomically, key
   `rl:{scope}:{identity}:{floor(now/window)}`. Limits: register 5/h/IP, login
   10/min/IP, create 30/min/user, write (PATCH+DELETE, shared bucket) 60/min/user,
   read 120/min/IP. 429 + `Retry-After`.
3. **Fail-open** on Redis outage for both uses (log + `degraded` health flag):
   availability over strictness at this scale.

## Consequences
- Stale repopulation after invalidation can serve stale *content/metadata* for
  ≤ TTL, but never stale *authorization* (per-hit DB re-check). Delayed
  double-delete is therefore a freshness optimization, not a security requirement.
- Other accepted trade-offs: 2× burst at window boundaries; brute-force window
  during a Redis outage. Mitigations (sliding window, fail-closed auth limits) are
  backlog with triggers: measure first.
- `view_count` served from cache can lag by TTL — documented eventual consistency.
- No stampede lock in MVP: at ≤ 100 RPS a cold key causes a few concurrent DB reads,
  not an outage.
