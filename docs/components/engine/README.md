# Engine & HTTP Gateway (`/engine`)

The engine entrypoint and HTTP gateway handle request ingestion, authentication, rate limiting, admission control, and real-time verdict streaming.

## Implementations (Dual-Stack)

| Stack | Entrypoint | Gateway & Auth | Status |
|---|---|---|---|
| **Go** (live) | [`cmd/stj-exec/`](../../../cmd/stj-exec/) | [`internal/gateway/`](../../../internal/gateway/), [`internal/auth/`](../../../internal/auth/), [`internal/ratelimit/`](../../../internal/ratelimit/) | Production active |
| **Rust** (forward path) | [`crates/ae-engine/`](../../../crates/ae-engine/) | [`crates/ae-gateway/`](../../../crates/ae-gateway/) | Shadow / cutover |

Both stacks share identical HTTP routes, Redis stream schemas, PostgreSQL migrations, and Prometheus metric names.

## Request & Streaming Lifecycle

1. **Ingest (`POST /api/v1/execute`)**
   - Validates language, payload size, and test cases (pure executor: tests are always supplied in the request).
   - Enforces OIDC Bearer JWT validation (Zitadel JWKS) and per-user / per-IP sliding-window rate limits.
   - Checks queue-depth admission control (`AC_ADMISSION_MAX_QUEUE_DEPTH`); rejects excess load with `429`/`503` + `Retry-After`.
   - Persists submission row in PostgreSQL and atomically writes test data + `QUEUED` event + stream entry in Redis.
2. **Real-Time Delivery (`GET /api/v1/stream` & `GET /api/v1/ws`)**
   - Replays missed events from the Redis event log list (`ac:events:<jobID>:log`) before subscribing to live Redis Pub/Sub events.
   - Supports short-lived `stream_token` auth for unauthenticated callers.
   - Uses `TCP_NODELAY` and micro-batched SSE flushing for low-latency verdict delivery.
3. **Management & Health**
   - `GET /api/v1/health` — Checks PostgreSQL, Redis, and `go-judge` `/version`.
   - `GET /api/v1/languages` — Returns supported language toolchains and limits.
   - `GET /api/v1/submissions/{id}` / `DELETE /api/v1/submissions/{id}` — Status lookup and cancellation.
