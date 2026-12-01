# Database & Persistence (`/database`)

AetherCode uses **PostgreSQL 18** for durable submission state, idempotency, multi-tenant isolation, and retention management.

## Implementations & Schema

| Stack | Database Package | Shared Migrations |
|---|---|---|
| **Go** | [`internal/db/`](../../../internal/db/) | [`migrations/`](../../../migrations/) (`001`–`009`) |
| **Rust** | [`crates/ae-db/`](../../../crates/ae-db/) | [`migrations/`](../../../migrations/) (`001`–`009`) |

## Core Design Principles

- **Pure Executor Architecture**: The engine never stores problems, problem versions, or curriculum test cases—callers always pass test cases in the request payload.
- **Atomic CAS State Transitions**: Status updates (`QUEUED` → `COMPILING` → `RUNNING` → terminal verdict) use Compare-And-Swap SQL semantics to prevent duplicate grading or inconsistent terminal states.
- **Advisory Locking & Embedded Migrations**: Migrations in `migrations/` are embedded into both the Go and Rust binaries and coordinated with PostgreSQL advisory locks on startup.
- **Row-Level Security (RLS)**: Optional `AC_DATABASE_APP_URL` routes tenant-scoped queries through the `aethercode_app` role with RLS enforcement.
- **Idempotency & Retention**: Supports idempotency keys on submission creation and background retention pruning (`009_retention_prune.sql`).
