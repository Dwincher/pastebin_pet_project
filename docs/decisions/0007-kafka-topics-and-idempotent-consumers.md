# ADR-0007: Kafka topic layout, JSON envelopes, idempotent consumer with DLQ

Status: Accepted · 2026-12-16 · Implemented in iteration 2 (analytics/, compose kafka+worker)

## Context
Kafka is for asynchronous analytics only — never in the CRUD path. Reliable CRUD
events and lossy view events have different volume and retry semantics. Avro +
Schema Registry would add infrastructure for a single-consumer system.

## Decision
- Topics (single KRaft broker, RF=1 — dev/portfolio only):
  `paste-events` (CRUD, 3 partitions, retention 7 d),
  `paste-views` (3 partitions, retention 3 d),
  `paste-events-dlq` (retention 14 d).
  Key = `public_id` ⇒ per-paste ordering within a partition.
- Envelope: JSON `{event_id: uuid, event_type, schema_version: 1, occurred_at,
  aggregate_id, payload}`. Payloads never contain paste content. Readers validate
  `schema_version == 1`, the event type against the supported set, and the payload
  against its typed model; anything unsupported is poison (→ DLQ), never silently
  marked processed. Evolution: bump `schema_version` and teach the reader first.
- Consumer group `analytics-worker`, aiokafka, manual offset commit **after** the DB
  transaction with the effect. Batch ≤ 500; views aggregated per paste into one
  `UPDATE ... view_count + delta`.
- Idempotency: `processed_events(event_id PK)` inserted `ON CONFLICT DO NOTHING` in
  the same tx as the effect; only newly-inserted events take effect. Retention 14 d
  > topic retention 7 d.
- Poison handling: malformed JSON, unsupported event type / schema version, or
  invalid payload are deterministic failures → straight to the DLQ and skip (no
  in-process retries: retrying identical bytes cannot succeed); never inserted into
  `processed_events`. Systemic failures (DB down, DLQ publication failure, Kafka
  unavailable, timeouts): seek back to batch start, no offset commit, exponential
  backoff (1→30 s), re-poll. No message is acknowledged before the batch is handled.

## Consequences
- Exactly-once *effect* over at-least-once delivery; counters are commutative, so
  ordering across pastes does not matter.
- DLQ isolates poison messages instead of blocking the partition; replay is a manual
  ops action (documented).
- RF=1 means broker loss loses unprocessed events — acceptable: the outbox can
  republish CRUD events (purge only after publish), views are disposable. Production
  would use RF=3; noted honestly.
