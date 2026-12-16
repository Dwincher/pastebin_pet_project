# ADR-0006: Transactional outbox for CRUD events; best-effort direct publish for views

Status: Accepted · 2026-12-16 · Implemented in iteration 2 (outbox/, events/, worker.py)

## Context
"Commit to PG, then publish to Kafka" is a dual write: a crash between the steps
loses or phantomizes events. Alternatives: publish-after-commit (loss window),
Kafka transactions (do not span PostgreSQL), CDC/Debezium (heavy infra: Kafka
Connect, connectors, ops). Meanwhile, per-view outbox inserts would add a DB write
to every read, defeating the cache.

## Decision
- `paste.created/updated/deleted`: insert an `outbox_events` row in the **same
  transaction** as the mutation. A worker loop polls pending rows
  (`FOR UPDATE SKIP LOCKED`, batch 100), publishes to `paste-events`
  (acks=all, idempotent producer, 5 s timeout), marks `published_at`, commits.
  Delivery is at-least-once; consumers dedupe by `event_id`.
- `paste.viewed`: published directly from the read path via BackgroundTasks after
  the response, at-most-once, failures logged and swallowed. Views never write to
  the DB synchronously.

## Consequences
- CRUD events survive Kafka outages (they buffer in PG) and API crashes; publish
  latency ~0.5–1 s — fine for analytics.
- Two reliability tiers are explicit: valuable state-change events are reliable;
  high-volume, low-value view events are lossy. This is a deliberate trade-off,
  not an inconsistency.
- Publisher holds a DB transaction during network I/O; bounded by batch size and
  produce timeout. Claim-column protocol is backlog if contention ever appears.
- Outbox rows are purged 7 days after publishing.
