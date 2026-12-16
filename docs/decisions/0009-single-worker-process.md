# ADR-0009: One worker process runs publisher, consumer, and maintenance loops

Status: Accepted · 2026-12-16 · Implemented in iteration 2 (worker.py: publisher + consumer + maintenance)

## Context
Three background duties exist: outbox publishing, analytics consumption, periodic
cleanup/retention. Options: three containers, Celery + beat, or one asyncio process
running three tasks. Celery adds a broker dependency and task-queue semantics we do
not need (no user-facing task submission, no retries-with-ETA, no fan-out).

## Decision
`python -m pastebin.worker` starts three asyncio tasks under one supervisor
(`asyncio.gather` with graceful shutdown: cancel tasks, stop producer/consumer,
dispose engine). Same image as the API, different command. Each loop owns its own
short transactions and backoff; a crash in one loop terminates the process and
compose restarts it (fail-fast, no zombie half-workers).

## Consequences
- One container instead of three; one place for worker observability.
- Loops share nothing mutable; scaling out is safe: `SKIP LOCKED` (publisher),
  consumer-group partition assignment (consumer), idempotent deletes (maintenance).
- If one duty ever needs independent scaling, splitting the entrypoint is a
  compose-level change, not a refactor — the loops are already separate modules.
- No Celery, no beat, no extra broker: each would be infrastructure without a
  concrete need.
