# Data Flow

Step-by-step lifecycles for the important operations, including failure behavior.
Design v1 — 2026-12-16. Component names match `architecture.md` §5.

> **Implementation status (iteration 2).** All flows below are implemented as
> written, with two concrete details: (1) the auth dependency ends its read
> transaction (`commit`) before the service opens the explicit write transaction —
> otherwise `session.begin()` raises "already begun"; (2) write paths lock the row
> with `FOR UPDATE`. The analytics consumer additionally upserts `analytics_daily`
> (created/deleted/view counters per UTC day) in the same transaction as the
> `view_count` increments and dedupe inserts. Verified live: create → outbox row
> published within ~0.5 s → 4 GETs → `view_count = 4` in DB (cached responses may
> show the old counter until TTL expiry — documented lag, not a bug).

## 1. Create paste — `POST /api/v1/pastes`

1. Middleware: assign/propagate `X-Request-ID`, bind to log context; reject bodies
   > 1 MiB (413).
2. Router: `get_current_user` dependency decodes JWT (pinned HS256, `exp` verified),
   loads user from DB (401 if missing/invalid/deleted user).
3. Rate limiter: Redis Lua `INCR`+`EXPIRE` on `rl:create:{user_id}:{window}`;
   over limit → 429 + `Retry-After`.
4. Pydantic validates the body (byte-length content check, enums, slug pattern).
5. `PasteService.create()` opens **one transaction**:
   a. compute `expires_at = now() + policy_seconds` (or NULL);
   b. generate `public_id` (8 base62 chars via `secrets`);
   c. INSERT paste; on unique-violation of `public_id` regenerate and retry (≤ 5);
   d. INSERT `outbox_events` row (`paste.created`, uuid4 `event_id`, payload without
      content) — **same session, same transaction**;
   e. COMMIT.
6. Router returns 201 + `Location` header. No cache write (nothing cached yet).

**Failures:** any error before COMMIT ⇒ full rollback ⇒ neither paste nor event
exists (no phantom events). Kafka being down is irrelevant here — the API never talks
to Kafka on the CRUD path. DB down ⇒ 500, nothing written.

## 2. Read paste — `GET /api/v1/pastes/{public_id}`

1. Request-ID middleware; rate limit `rl:read:{ip}:{window}`.
2. Optional auth: no header ⇒ anonymous; invalid header ⇒ 401.
3. If paste could be public/unlisted, try cache: `GET paste:{public_id}` (Redis).
   - **Hit:** one lightweight authoritative SELECT (`visibility`, `owner_id`, with
     the non-expired filter, DB clock). If the row is gone, private, or expired, the
     stale entry is deleted and the DB path runs — a stale entry can never bypass
     current access rules. Otherwise the DTO is served from Redis; the cache saves
     the large content transfer, not the access check.
   - Private pastes are **never cached** (owner-only data must not sit under a
     world-readable key). For authenticated requests we go to DB first, then decide.
4. **Miss / private path:** repository SELECT with
   `WHERE public_id = :id AND (expires_at IS NULL OR expires_at > now())`.
   Expiration is enforced by SQL — cleanup lag cannot resurrect a paste (F10).
5. Access check (`pastes/access.py`): row missing ⇒ 404; `private` and viewer ≠ owner
   ⇒ 404 (existence not disclosed).
6. Build response DTO. On miss for public/unlisted: `SET paste:{id}` with
   `TTL = min(300, seconds_until_expiry) + jitter`, value = DTO JSON.
7. Schedule `paste.viewed` publish via FastAPI BackgroundTasks (runs after the
   response is sent): aiokafka `send()` to `paste-views`, key = `public_id`,
   best-effort — errors logged, never surfaced to the client.
8. Return 200 with `Cache-Control: no-store`.

**Failures:** Redis down ⇒ steps 3/6 fail open (log + DB path), reads still work.
Kafka down ⇒ view event lost (at-most-once, acceptable for analytics — ADR-0006).
`view_count` in the response may lag by the worker batch window (≤ ~5 s) plus cache
TTL on hits — documented eventual consistency, not a bug.

**Known race (accepted, freshness only):** a reader can repopulate the cache with a
pre-update value concurrently with an update's post-commit `DEL`. This can serve
stale *content/metadata* for ≤ TTL (300 s), but never stale *authorization*: every
hit is re-authorized against the DB, so visibility changes, deletions, and expiry
take effect immediately regardless of cache state (ADR-0005).

## 3. Update paste — `PATCH /api/v1/pastes/{public_id}`

1. Auth required; rate limit: `write` scope, 60/min per user (shared bucket with
   DELETE).
2. Service loads the paste (non-expired filter). Cannot read ⇒ 404; readable but not
   owner ⇒ 403.
3. One transaction: apply `exclude_unset` fields; if `expires_in` present recompute
   `expires_at` from now; set `updated_at`; INSERT `paste.updated` outbox row
   (payload lists changed field names, never content); COMMIT.
4. After commit: `DEL paste:{public_id}` in Redis (invalidation, not rewrite —
   cache-aside).
5. Return 200 with the fresh object.

**Failures:** rollback ⇒ no state change, no event, cache untouched (still consistent
with DB). Redis `DEL` failure after commit ⇒ stale entry lives ≤ TTL; logged.

## 4. Delete paste — `DELETE /api/v1/pastes/{public_id}`

1–2. Same access flow as update.
3. One transaction: DELETE paste; INSERT `paste.deleted` outbox row (payload keeps
   `public_id`, `owner_id`, `deleted_at` — outbox has no FK, so it survives); COMMIT.
4. After commit: `DEL paste:{public_id}`.
5. 204. Repeat call ⇒ 404 (hard delete; no soft-delete tombstones).

## 5. Reliable event publishing — outbox publisher (worker loop)

1. Every ~0.5 s: BEGIN; `SELECT * FROM outbox_events WHERE published_at IS NULL
   ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED`.
2. For each row: build envelope `{event_id, event_type, schema_version: 1,
   occurred_at, aggregate_id, payload}`; `await producer.send("paste-events",
   key=aggregate_id, value=envelope)` with `acks=all`, idempotent producer, 5 s
   timeout. Sequential await keeps per-aggregate order.
3. `UPDATE outbox_events SET published_at = now() WHERE id IN (batch)`; COMMIT
   (releases row locks).
4. Empty batch ⇒ sleep; Kafka errors ⇒ rollback, exponential backoff (1→30 s), retry
   the same rows later.

**Crash windows:** crash after Kafka ack but before COMMIT ⇒ rows stay pending ⇒
republished on restart ⇒ **at-least-once**; consumers dedupe by `event_id`. Crash
before ack ⇒ nothing published, rows pending ⇒ no loss. This is exactly the
dual-write problem the outbox exists to solve (ADR-0006).

## 6. Analytics consumption — worker consumer loop

1. Consumer group `analytics-worker`, manual offset commit, subscribes
   `paste-events` + `paste-views`.
2. Poll batch (≤ 500 records). Group by type:
   - **views:** dedupe-insert `event_id`s into `processed_events`
     (`ON CONFLICT DO NOTHING`); sum only newly-inserted events per `public_id`;
     `UPDATE pastes SET view_count = view_count + :delta WHERE public_id = :pid`
     (0 rows affected for deleted pastes — fine); one DB transaction for the batch.
   - **CRUD events:** dedupe-insert + structured audit log line (daily aggregate
     tables are backlog). Same transaction.
3. COMMIT DB transaction **first**, then commit Kafka offsets.
4. Poison records — malformed JSON, unsupported `event_type` or `schema_version`,
   invalid payload for the type — are deterministic failures: published to
   `paste-events-dlq` and skipped, **never** inserted into `processed_events`.
   No in-process retries (retrying identical bytes cannot succeed).
5. Systemic error (DB unreachable, DLQ publication failure, Kafka unavailable,
   timeouts) ⇒ do **not** commit offsets, `seek()` back to the batch start, sleep
   with exponential backoff (1→30 s), re-poll ⇒ redelivery after recovery. No
   message in the batch is acknowledged before the whole batch is handled.

**Idempotency:** offset commit after DB commit means redelivery is normal (rebalance,
crash). The dedupe table makes the *effect* exactly-once even though *delivery* is
at-least-once. Dedupe retention (14 d) exceeds topic retention (7 d) so redelivery
can never outrun dedupe state.

**Ordering:** key = `public_id` ⇒ per-paste order within a partition. Counters are
commutative anyway; a `paste.viewed` for an already-deleted paste updates 0 rows.

## 7. Maintenance loop (worker)

Every 60 s, in short transactions:
1. delete expired pastes in batches of 1000 (loop until drained);
2. purge `outbox_events` with `published_at < now() - 7 days`;
3. purge `processed_events` older than 14 days.

Correctness never depends on this loop (read-time filtering already hides expired
pastes); it only reclaims storage. Multiple worker instances are safe: deletes are
idempotent, publisher uses `SKIP LOCKED`, consumer partitions are assigned by the
group coordinator.

## 8. Failure-mode summary

| Failure | Effect | Mitigation |
|---------|--------|------------|
| PostgreSQL down | API writes/reads 500; `/health` 503; worker pauses | Nothing to mitigate locally — PG is the source of truth; restart policy in compose. |
| Redis down | Cache misses go to DB; rate limits fail open | Fail-open + `degraded` health flag + logs. |
| Kafka down | CRUD unaffected (outbox buffers in PG); view events lost | Outbox backlog drains on recovery; views are at-most-once by design. |
| API crash mid-request | Tx rolls back (no partial state) | Atomicity via single transaction. |
| Worker crash mid-batch | Offsets uncommitted ⇒ redelivery; outbox rows republished | Dedupe table + idempotent effects. |
| Poison event (malformed / unsupported type or version / invalid payload) | DLQ + skip, never marked processed; alert via error logs. DLQ publish failure ⇒ seek back + backoff, no offset commit. |
| Cache/DB race on update | Stale cache entry ≤ TTL | Post-commit DEL + TTL cap; delayed double-delete backlog. |
| Clock skew app vs DB | Expiration decided by DB `now()` only | No app-clock comparisons in SQL filters. |
