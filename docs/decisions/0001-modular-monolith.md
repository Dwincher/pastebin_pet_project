# ADR-0001: Modular monolith with module-first package layout

Status: Accepted · 2026-12-16

## Context
The system needs clear boundaries (users, pastes, outbox, analytics) and two runtime
roles (HTTP API, background worker). Microservices would add network failure modes,
distributed transactions, and deployment overhead at portfolio scale (≤ 100 RPS).

## Decision
One codebase, one database, two processes (`api`, `worker`) built from one image.
Business modules are packages (`users/`, `pastes/`) owning router → service →
repository → models; shared `core/`, `db/`, `events/` packages. Import rules:
routers never touch SQL; services own transactions; cross-module access goes through
models/deps, never another module's service.

## Consequences
- Single deployable unit, local reasoning, one migration stream.
- Module boundaries are conventions enforced in review (import-linter can formalize
  later); extracting a service later is possible because contracts (event schemas)
  are already explicit.
- The worker shares models with the API — schema changes must consider both processes
  (documented in migration policy).
