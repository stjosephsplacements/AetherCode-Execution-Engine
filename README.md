# AetherCode Execution Engine

<p align="center">
  <img src="docs/assets/AetherCode.png" alt="AetherCode Execution Engine" width="100%">
</p>

An enterprise-grade, high-throughput, on-premise distributed code execution and evaluation engine (**Rust + Go** dual stack after the Pure-Go migration). AetherCode ingests untrusted code submissions over HTTP, safely runs them inside Linux process sandboxes (cgroups v2, seccomp-bpf, network namespaces, and tmpfs overlays), and streams real-time execution lifecycle events and test verdicts back to clients via Server-Sent Events (SSE).

Rust (`crates/`, `Dockerfile.rs`, binary `engine`) is the production engine. Go (`cmd/`, `internal/`, `Dockerfile`) is the earlier engine, no longer released — same HTTP API, Redis stream layout, Postgres migrations, and Prometheus metric names.

<p align="center">
  <a href="https://github.com/stjosephsplacements/AetherCode-Execution-Engine/actions/workflows/ci.yml"><img src="https://github.com/stjosephsplacements/AetherCode-Execution-Engine/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/stjosephsplacements/AetherCode-Execution-Engine/actions/workflows/rust.yml"><img src="https://github.com/stjosephsplacements/AetherCode-Execution-Engine/actions/workflows/rust.yml/badge.svg" alt="Rust"></a>
  <a href="https://github.com/stjosephsplacements/AetherCode-Execution-Engine/actions/workflows/security.yml"><img src="https://github.com/stjosephsplacements/AetherCode-Execution-Engine/actions/workflows/security.yml/badge.svg" alt="Security Scans"></a>
  <a href="https://github.com/stjosephsplacements/AetherCode-Execution-Engine/actions/workflows/scorecard.yml"><img src="https://api.scorecard.dev/projects/github.com/stjosephsplacements/AetherCode-Execution-Engine/badge" alt="OpenSSF Scorecard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache%202.0-blue.svg" alt="License: Apache-2.0"></a>
  <img src="https://img.shields.io/badge/Rust-1.99.1-DEA584?logo=rust&logoColor=white" alt="Rust">
  <img src="https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white" alt="Go">
  <img src="https://img.shields.io/badge/Docker-Ready-2496ED?logo=docker&logoColor=white" alt="Docker">
  <img src="https://img.shields.io/badge/Architecture-Distributed%20%26%20Zero--Allocation-success" alt="Architecture">
</p>

**Operational Status:** Battle-tested and production-hardened. Verified at **20,000 concurrent students** (`26,751` submissions, **0 lost jobs**, **0.0% error rate**, **0.820 ms p50 ingest**, **239.25 submissions/sec**) on the Rust engine (`engine-rs`).

| Metric | Result | Workload |
|---|---|---|
| **20,000-Student Stress Test** | **0.820 ms p50 ingest**, **239.25 jobs/s**, **0 lost** | `26,751` submissions (`c,cpp,python,java`) via `ae-loadgen` |
| **HTTP Ingest (`POST /api/v1/execute`)** | **12,784 req/s**, **2.064 ms p50**, **0 errors** | `c=64`, `n=2,000` (`ingest_bench.go`) |
| **HTTP Read (`GET /api/v1/languages`)** | **44,833 req/s**, **261 µs p50**, **0 errors** | `c=64`, `n=5,000` (`ingest_bench.go`) |
| **Zero-Alloc / SIMD Judge** | **33.19 ns** (`exact`), **116.96 ns** (`token`) | `0 B/op`, in-place scanner |

> **License:** Licensed under the [Apache License 2.0](LICENSE). Permissive open-source license with an explicit patent grant — free for academic, personal, and commercial deployments. See [NOTICE](NOTICE) and [License](#license) for details.

---

## Table of Contents

- [Key Architectural Highlights](#key-architectural-highlights)
- [Quickstart Guide](#quickstart-guide)
  - [Prerequisites](#prerequisites)
  - [Docker Compose Deployment](#docker-compose-deployment)
  - [Production Docker & Kubernetes Deployment](#production-docker--kubernetes-deployment)
  - [Local Source Compilation](#local-source-compilation)
  - [Systemd Production Service](#systemd-production-service)
  - [Verification and Benchmarking](#verification-and-benchmarking)
- [Dual Engine (Rust + Go)](#dual-engine-rust--go)
- [System Architecture](#system-architecture)
  - [Execution Flow](#execution-flow)
  - [Weighted Fair Queuing](#weighted-fair-queuing)
  - [Reliability and Self-Healing Invariants](#reliability-and-self-healing-invariants)
  - [Zero-Allocation Judge Evaluator](#zero-allocation-judge-evaluator)
- [Configuration Reference](#configuration-reference)
  - [Environment Variables](#environment-variables)
  - [Production Tuning Checklist](#production-tuning-checklist)
- [API Reference](#api-reference)
  - [POST /api/v1/execute](#post-apiv1execute)
  - [GET /api/v1/stream](#get-apiv1stream)
  - [GET /api/v1/ws](#get-apiv1ws)
  - [GET /api/v1/health](#get-apiv1health)
  - [GET /api/v1/languages](#get-apiv1languages)
  - [GET /api/v1/submissions/{id}](#get-apiv1submissionsid)
  - [DELETE /api/v1/submissions/{id}](#delete-apiv1submissionsid)
- [Supported Languages and Runtime Limits](#supported-languages-and-runtime-limits)
- [Operations and Observability](#operations-and-observability)
  - [Structured Logging](#structured-logging)
  - [Prometheus Metrics](#prometheus-metrics)
  - [Continuous Profiling (pprof)](#continuous-profiling-pprof)
  - [Graceful Two-Phase Shutdown](#graceful-two-phase-shutdown)
  - [Automated Database Migrations](#automated-database-migrations)
- [Performance Benchmarks](#performance-benchmarks)
  - [Rust Engine (`engine-rs`) — 20,000 Concurrent Students](#rust-engine-engine-rs--20000-concurrent-students)
  - [Live Production Cluster Benchmark (k3s — December 2026)](#live-production-cluster-benchmark-k3s--december-2026)
  - [Go Engine Historical Baseline (Round 3)](#go-engine-historical-baseline-round-3)
- [Release and Deployment Pipeline](#release-and-deployment-pipeline)
- [Performance Tuning](#performance-tuning)
- [Repository layout](#repository-layout)
- [Contributing](#contributing)
- [Security Model](#security-model)
- [License](#license)

---

## Key Architectural Highlights

- **Multi-Tenant Isolation and Sandbox Boundary:** Submissions execute within secure, unprivileged containers backed by `go-judge`. Every execution is bounded by Linux cgroups v2 (CPU time, memory quotas, swap isolation), PID limits, wall-clock watchdog timers, read-only root filesystems, and syscall filters.
- **Real-Time Streaming Lifecycle via SSE:** Clients receive immediate feedback across state changes (`QUEUED`, `COMPILING`, `RUNNING`, `TEST_RESULT`, `VERDICT`) over an efficient HTTP Server-Sent Events channel with automatic reconnect resilience and replay buffers.
- **Zero-Allocation & SIMD Output Evaluation:** Output evaluation (`exact`, `token`, `float`) runs through an in-place whitespace scanner with zero heap allocations (`0 B/op`) and SIMD-accelerated fast paths (`33.19 ns` `judge_exact`, `116.96 ns` `judge_token`).
- **Rust Hot-Path Architecture (`engine-rs`):** Global `mimalloc` allocator, full `[profile.release]` LTO, `TCP_NODELAY` (`ListenerExt::tap_io`), bounded HTTP intake and durable PostgreSQL acceptance before Redis notification.
- **Interactive Problems Support:** Full bidirectional inter-process communication (`pipeMapping`) connects student solutions with reactive interactor binaries live in the sandbox.
- **Multi-File Projects & Whitelisted Compiler Flags:** Supports multi-file project archives with strict path traversal validation and fine-grained compiler optimization flags (`-O3`, `-std=c++20`).
- **Custom Interactive Checkers:** Supports special judges and `testlib.h`-style checkers in C++, Python, or Go with SHA-256 binary caching.
- **HMAC-Signed Webhooks:** Provides automated asynchronous webhook callbacks (`X-AetherCode-Signature`) with exponential retries for bulk evaluations.
- **Prepared Statement Caching & Query Pipelining:** Configured with `pgx.QueryExecModeCacheDescribe` on all database pools, eliminating redundant query planning and parsing round-trips.
- **Dead-Letter Queue (DLQ) Stream Routing:** Failed submissions exceeding maximum retry thresholds are automatically extracted by background reclaimers and deposited into a dedicated `ac:dlq:poison` Redis stream for forensic inspection.
- **Compilation Artifact Caching:** Compiled binaries (C, C++, Go, Java) are deduplicated by cryptographic SHA-256 hashes and cached across worker nodes, eliminating redundant compile cycles and reducing p95 latency by up to 1,200 ms.
- **TCP Socket Optimization & SSE Batch Flushing:** Sandbox HTTP transports and SSE client sockets enforce `TCP_NODELAY` to bypass Nagle packet buffering delays, paired with micro-batched event flushes to streamline real-time test event delivery.
- **3-Tier Weighted Fair Queuing (WFQ):** Redis 7 Streams schedule message reads across the run, submit and bulk tiers. The weights count messages; sandbox cost varies by job.
- **Atomic State Persistence:** PostgreSQL owns accepted input and guards terminal writes with a renewable execution lease. A recovered attempt can repeat sandbox work, while a stale attempt cannot commit results.

---

## Quickstart Guide

### Prerequisites

| Component | Minimum Version | Default Network Address | Function |
|---|---|---|---|
| Rust | 1.99 (see `rust-toolchain.toml`) | Localhost | Forward-path engine workspace (`cargo`) |
| Go | 1.27+ | Localhost | The earlier engine |
| PostgreSQL | 18 | `127.0.0.1:5433` | Submissions, results, and RLS tenant records |
| Redis | 7+ | `127.0.0.1:6379` | Priority message streams, pub/sub, rate limiting, and cache |
| go-judge | v1.13.0 | `127.0.0.1:5050` | Isolated containerized execution sandbox |

### Docker Compose Deployment

The quickest path to spinning up the entire infrastructure stack (Gateway, Workers, PostgreSQL, Redis, and go-judge sandbox) is using Docker Compose:

```bash
# Build images and launch services in detached mode
make up

# Wait for healthy cluster response
curl -fsSL http://127.0.0.1:5100/api/v1/health | jq .

# Stop the stack and cleanup containers when finished
make down
```

The Rust engine runs beside Go under a compose profile on port 5101 (same API; see [Dual Engine](#dual-engine-rust--go)):

```bash
docker compose --profile rust up --build -d engine-rs
until curl -fsS http://127.0.0.1:5101/readyz; do sleep 1; done
```

> **Security Note:** In the local development compose file, the sandbox container runs with `privileged: true` solely to mount cgroups and configure nested namespaces on dev kernels. For bare-metal or cloud production deployments, run go-judge directly as a dedicated unprivileged system daemon or Kubernetes pod with configured cgroups v2 controllers.

### Production Docker & Kubernetes Deployment

- **Docker Compose (Rust `engine-rs` split gateway + scalable workers):**

```bash
cp .env.example .env   # set POSTGRES_PASSWORD and AC_JUDGE_TOKEN
docker compose -f docker-compose.rs.yml up -d --build --scale engine-rs-worker=3
```

**Existing Rust Compose installations.** PostgreSQL 18 uses the versioned cluster directory
`/var/lib/postgresql/18/docker`. The previous Compose file mounted a named volume at
`/var/lib/postgresql/data`. Before recreating an existing database container, identify the
mount containing its active cluster, take and verify a PostgreSQL backup, and restore or
migrate that cluster into the volume mounted at `/var/lib/postgresql`. Verify the restored
submissions and results before recreating the original service. A new empty project can
use the corrected Compose file directly.

Compose binds the gateway to host loopback by default. Set `AC_GATEWAY_BIND_IP` for a
deliberately exposed listener and configure its authentication first. With OIDC enabled,
execution requires credentials unless `AC_ALLOW_UNAUTH=true` is explicitly set. The local
`.env.example` enables anonymous access. Set `AC_ALLOW_UNAUTH=false` when enabling OIDC.
The Rust engine also supports service-key-only access with `AC_API_KEY` set and OIDC disabled.
Set `AC_API_KEY_ID` alongside it, to a stable name for that key: idempotency and the key's
read access are scoped by it, so naming the key is what lets you rotate `AC_API_KEY` without
every in-flight job losing its owner and every retry creating a second submission. Without an
id the principal is the key's digest, which changes with the key.
Use one active evaluator per database during a Go-to-Rust cutover.


- **Kubernetes (Rust gateway and workers):** set the image tag in the kustomization first.

```bash
kubectl apply -f deploy/k8s/migrate-networkpolicy.yaml
kubectl set image --local -f deploy/k8s/migrate.yaml "migrate=$ENGINE_IMAGE" -o yaml | kubectl create -f -
```

Wait for the migration Job to complete, then provision the runtime grants and secrets described
in [deployment secrets](deploy/SECRETS.md). Apply the manifests with the same engine image.

```bash
kubectl apply -k deploy/k8s/
```

`deploy/k8s/` is the deploy path: it renders the Rust gateway and worker Deployments, the shared
go-judge sandbox, and the namespace, config maps and policies they need. `deploy/k8s-overlays/rust/`
is kept as an alias for runbooks that still name it. The retired Go engine's own objects live in
`deploy/k8s-overlays/go-legacy/`, which is nothing a deploy applies: it is the rollback path.

#### Upgrading an installation that still runs the Go engine

`kubectl apply -k` creates and updates what the render contains; it does not delete objects
that dropped out of it. An installation that already runs the Go engine therefore keeps
`aethercode-exec` and `aethercode-exec-svc` running beside the Rust engine after the apply,
still consuming the shared Redis streams and still reachable through the old Service.
Finish the cutover by hand, in this order:

```bash
# 1. Confirm the Rust Service before moving any caller.
kubectl -n aethercode get svc aethercode-exec-rs-svc

# 2. Drain the Go workers, then the Go gateway.
kubectl -n aethercode scale deploy/aethercode-exec --replicas=0
kubectl -n aethercode get pods -l app.kubernetes.io/name=aethercode-exec

# 3. Delete the objects the base no longer renders.
kubectl -n aethercode delete deploy/aethercode-exec svc/aethercode-exec-svc
kubectl -n aethercode delete hpa/aethercode-exec-hpa pdb/aethercode-exec-pdb --ignore-not-found
```

Only one engine may consume the streams: a leftover Go worker grades jobs that the Rust
worker grades too, and the student sees whichever verdict lands last.

Rolling back is the same in reverse. Set the Go image tag, apply
`deploy/k8s-overlays/go-legacy/`, then delete the Rust objects by hand. The overlay drops
them from its render; it cannot remove what is already running, and a Rust HPA left behind
scales its Deployment straight back up.

Worker autoscaling needs an external metrics adapter serving `ac_queue_age_seconds_max`.
The deploy path does not install one, and without it the worker HPA holds its minimum
replicas; `deploy/k8s/hpa.yaml` documents the Prometheus Adapter and KEDA setups.

### Local Source Compilation

**Go engine** (the earlier engine, no longer released):

```bash
go build -o aethercode-exec ./cmd/stj-exec
sudo mkdir -p /etc/aethercode-exec
sudo cp deploy/systemd/env.example /etc/aethercode-exec/env
# edit DB credentials / judge token in /etc/aethercode-exec/env
./aethercode-exec
```

**Rust engine** (workspace at repo root; toolchain pinned in `rust-toolchain.toml`):

```bash
cargo build --release -p ae-engine --bin engine
docker build -f Dockerfile.rs -t aethercode-exec-rs:dev .
./target/release/engine --help
```

### Systemd Production Service

For persistent host deployment under Linux systemd:

```bash
# Copy systemd unit file and environment configuration
sudo cp deploy/systemd/aethercode-exec.service /etc/systemd/system/
sudo mkdir -p /etc/aethercode-exec
sudo cp deploy/systemd/env.example /etc/aethercode-exec/env

# Reload systemd daemon and activate service
sudo systemctl daemon-reload
sudo systemctl enable --now aethercode-exec

# Inspect live status
sudo systemctl status aethercode-exec
```

### Verification and Benchmarking

```bash
# 1. Service health check
curl -s http://127.0.0.1:5100/api/v1/health | jq .

# 2. Comprehensive end-to-end multi-language test suite
bash scripts/smoke_test.sh

# 3. Execute load generator (400 concurrent clients across 1,200 jobs)
go build -o /tmp/loadgen ./cmd/loadgen
/tmp/loadgen -concurrency 400 -total 1200 -timeout 120s
```

---

## Dual Engine (Rust + Go)

| | Go | Rust |
|---|---|---|
| Location | `cmd/`, `internal/` | `crates/` (`ae-engine`, `ae-gateway`, `ae-queue`, `ae-worker`, …) |
| Image | `Dockerfile` | `Dockerfile.rs` (distroless) |
| Compose | `engine` (default) | `engine-rs` (`--profile rust`) |
| Role today | Earlier engine, no longer released | Live traffic, published by releases |

- **Shadow:** set `AC_SHADOW_DATABASE_URL` to a read-only connection, then run `docker compose --profile rust-shadow up --build engine-rs-shadow` — compare-only worker; verdicts in `ac:shadow:<job_id>`, no Postgres writes. Diff with `ae-shadowdiff`. Details: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md), [`docs/benchmarks/rust-vs-go.md`](docs/benchmarks/rust-vs-go.md).
- **K8s:** `deploy/k8s/` (the Rust gateway and workers, and the shared go-judge sandbox).
- The Go engine stays buildable: it is the reference for shadow comparison.

---

## System Architecture

<p align="center">
  <img src="docs/assets/Architecture.png" alt="AetherCode Execution Engine System Architecture" width="100%">
</p>

The sections below describe the shared execution contract. Both engines implement it; production traffic is served by the Rust engine.

### Execution Flow

1. **Ingestion (`POST /api/v1/execute`):** The HTTP gateway checks rate limits and queue depths, validates schema constraints, generates a UUIDv7 job identifier, inserts the submission into PostgreSQL, and enqueues the payload into Redis alongside test case structures in an optimized Redis pipeline.
2. **Event Subscription (`GET /api/v1/stream?job_id=...`):** Clients establish an SSE connection. The gateway subscribes to the Redis pub/sub channel before replaying historical event logs to eliminate message-delivery race conditions.
3. **Worker Processing:** Workers dequeue jobs using `XREADGROUP`. For compiled languages, source code is checked against the compilation hash cache. If missing, it compiles the binary, stores the artifact file ID, and caches it.
4. **Sandboxed Test Runner:** The worker batches test cases into `/run` execution payloads against go-judge. Tests run with strict cgroup CPU and memory boundaries.
5. **Output Evaluation:** Actual output streams through the zero-allocation judge engine against expected test case outputs.
6. **Verdict Persistence and Event Dispatch:** The worker commits test verdicts and aggregate statistics to PostgreSQL via CAS updates, then broadcasts the terminal `VERDICT` event over Redis pub/sub to close client streams.

### Weighted Fair Queuing

The execution engine organizes execution traffic across Redis 7 Streams to prevent starvation:

- `ac:submissions:run`: Interactive code runs initiated by active users (P0 priority).
- `ac:submissions:submit`: Formal graded contest and assessment submissions (P1 priority).
- `ac:submissions:bulk`: Bulk re-evaluations and backfills (P2 priority).

The `DualConsumer` driver executes weighted fair queuing: it processes configured weight ratios of interactive jobs before processing submit jobs. When all streams run dry, it invokes an efficient multi-stream blocking read (`XREADGROUP ... BLOCK`), avoiding busy-wait CPU spinning.

### Reliability and Self-Healing Invariants

- **Orphan Job Reaper:** A background monitor periodically inspects PostgreSQL for submissions remaining in `queued` state longer than two minutes, re-enqueuing lost jobs into Redis.
- **Automatic Stream Reclaimer (`XAUTOCLAIM`):** If a worker node experiences sudden hardware failure or crash, unacknowledged pending messages idle for over 30 seconds are reclaimed and transferred to surviving workers.
- **Poison Message Dead-Letter Queue (DLQ):** Messages exceeding 5 failed processing attempts are flagged as poison messages, acknowledged out of the main stream, and published to `ac:dlq:poison` with complete diagnostic metadata.
- **Compare-And-Swap (CAS) Writes:** All PostgreSQL updates employ `WHERE status NOT IN ('completed', 'failed')` conditional queries, protecting terminal state on redelivery.
- **Crash Recovery:** Worker threads and reclaimer loops wrap top-level handlers with panic recovery and backoff restart procedures.

### Zero-Allocation Judge Evaluator

The output evaluation subsystem (`internal/worker/judge.go`) provides three grading strategies:

- `exact`: Normalizes line endings (`\r\n` to `\n`) and trims trailing whitespace on every line using zero-allocation streaming cursors without allocating intermediate normalized string buffers or slices.
- `token`: Evaluates tokens delimited by whitespace using cursor offset indices, comparing tokens directly from input buffers.
- `float`: Scans numeric tokens without allocating string arrays, parsing tokens via `strconv.ParseFloat` and validating differences against an absolute epsilon of `1e-6`.

Microbenchmarks demonstrate sustained 0 B/op and 0 allocs/op across `exact`, `token`, and `float` comparison passes during continuous evaluation cycles.

---

## Configuration Reference

### Environment Variables

Configuration parameters are loaded from environment variables on startup. Reference templates: [`deploy/systemd/env.example`](deploy/systemd/env.example) (standard) and [`deploy/systemd/env-20k.example`](deploy/systemd/env-20k.example) (tuned for **20,000+ concurrent students**, including `LimitNOFILE` and `sysctl` guidance).

| Variable | Default Value | Description |
|---|---|---|
| `AC_GATEWAY_ADDR` | `127.0.0.1:5100` | Gateway HTTP service listen address |
| `AC_DATABASE_URL` | `postgres://aethercode:aethercode@127.0.0.1:5433/aethercode_exec` | PostgreSQL connection DSN |
| `AC_REDIS_ADDR` | `127.0.0.1:6379` | Redis host address and port |
| `AC_REDIS_PASSWORD` | _(empty)_ | Redis password, when the server requires one |
| `AC_JUDGE_URL` | `http://127.0.0.1:5050` | go-judge sandbox REST API endpoint |
| `AC_JUDGE_TOKEN` | *(Required)* | Secret bearer token authenticating requests to go-judge |
| `AC_WORKERS` | `0` (a quarter of the cores, minimum 1) | Concurrency budget per worker pod. The Rust engine reads this; `AC_WORKER_COUNT` is the Go engine's name for the same budget and is used as the fallback when this is unset |
| `AC_WORKER_COUNT` | `8` | Total concurrent worker execution goroutines (Go engine). The Rust engine accepts it as the fallback for `AC_WORKERS` |
| `AC_JOB_TIMEOUT` | `90s` | Maximum default execution budget per submission |
| `AC_LOG_LEVEL` | `info` | Logging verbosity: `debug`, `info`, `warn`, `error` |
| `AC_LOG_FORMAT` | `json` | Logging format: `json` (production), `text` (development), `gcp` (Google Cloud Logging keys `severity`/`message`), or `cloudwatch` (AWS keys `level`/`message`/`timestamp`) |
| `AC_AUTH_ENABLED` | `true` | Enable Zitadel OIDC JWT token verification. With it on, the gateway refuses to start unless `AC_OIDC_ISSUER`, `AC_OIDC_JWKS_URL` and `AC_OIDC_AUDIENCE` are set; `AC_ALLOW_UNAUTH` does not bypass that. For an anonymous local run set this to `false` **and** either `AC_ALLOW_UNAUTH=true` or a 24+ character `AC_API_KEY`, which is what the disabled path requires |
| `AC_DB_SEPARATE_ROLES` | `false` | Rust split deployments require the migration Job and restricted runtime logins when enabled |
| `AC_FAIR_QUEUE_MAX_UNITS` | `0` | Rust per-tier outstanding work budget in estimated 100 ms CPU units. A zero value uses Redis dispatch |
| `AC_OIDC_ISSUER` | `https://sso.example.com` | Expected OIDC identity issuer URL |
| `AC_OIDC_JWKS_URL` | `http://127.0.0.1:8087/oauth/v2/keys` | Internal JWKS public key endpoint |
| `AC_OIDC_AUDIENCE` | *(Required if auth enabled)* | Target application client ID |
| `AC_RATE_LIMIT_PER_MINUTE` | `30` | Maximum submissions allowed per authenticated user per minute |
| `AC_RATE_LIMIT_BURST` | `10` | Maximum token burst capacity per user |
| `AC_RATE_LIMIT_UNAUTH_PER_MINUTE` | `0` | Per-IP rate limit for unauthenticated callers (0 disables) |
| `AC_RATE_LIMIT_UNAUTH_BURST` | `5` | Burst allowance for unauthenticated IP calls |
| `AC_ADMISSION_MAX_QUEUE_DEPTH` | `0` (workers × 2), required for `--role gateway` | Stream depth ceiling beyond which new jobs are rejected with 429. It is a queue depth, not a concurrency limit: set it to at least the concurrent submissions expected at peak. `0` means twice the effective worker count, which is only meaningful when this process runs workers; a gateway that runs none refuses to start without it |
| `AC_SUBMIT_WEIGHT` | `3` | Fair queuing weight of submit queue relative to run queue |
| `AC_CORS_ALLOWED_ORIGINS` | *(Empty, disabled)* | Comma-delimited list of accepted browser origins |
| `AC_STREAM_NAME` | `ac:submissions` | Legacy single-stream fallback key |
| `AC_SUBMIT_STREAM` | `ac:submissions:submit` | Redis stream key for submit jobs |
| `AC_RUN_STREAM` | `ac:submissions:run` | Redis stream key for run jobs |
| `AC_CONSUMER_GROUP` | `workers` | Redis Stream consumer group name |
| `AC_TEST_PARALLELISM` | `4` | Concurrency factor for batched test case runs |
| `AC_COMPILE_CACHE_TTL` | `300s` | In-memory compilation artifact cache expiration |
| `AC_BLOCK_READ_TIMEOUT` | `500ms` | Timeout for blocking reads on empty streams |
| `AC_GOGC` | `200` | Garbage collection target percentage for Go runtime |
| `AC_SANDBOX_STDOUT_MAX_BYTES` | `8388608` (8 MB) | Maximum standard output captured per test |
| `AC_SANDBOX_STDERR_MAX_BYTES` | `1048576` (1 MB) | Maximum standard error captured per test |
| `AC_DB_RETENTION_DAYS` | `0` (disabled) | When set to a positive integer, a background job hourly deletes `completed` and `failed` submissions (and their `submission_test_results`) whose `updated_at` is older than this many days. Use `SELECT count_submissions_eligible_for_retention(N)` in Postgres for a dry-run count before enabling. |

### Production Tuning Checklist

- [ ] **Secret Authentication:** Change `AC_JUDGE_TOKEN` to a cryptographically secure random string.
- [ ] **Identity Integration:** Activate `AC_AUTH_ENABLED=true` and configure matching `AC_OIDC_AUDIENCE` credentials.
- [ ] **Worker Sizing:** Align `AC_WORKER_COUNT` with host CPU core density and go-judge container parallelism (for example, 64 workers on 64 physical cores).
- [ ] **Queue Capacity:** `AC_ADMISSION_MAX_QUEUE_DEPTH` is required on a gateway that runs no workers and should be at least the expected concurrent submissions at peak, `20000` or higher for high-concurrency contest events. Too small a depth answers students with 429 "server is busy" while the engine has capacity.
- [ ] **Cross-Origin Protection:** Restrict `AC_CORS_ALLOWED_ORIGINS` strictly to authorized web app domains.

---

## API Reference

Default Base URL: `http://127.0.0.1:5100`

All endpoints return JSON responses. Every request emits a unique `X-Request-Id` response header for distributed tracing.

---

### POST /api/v1/execute

Submit code for evaluation against test cases.

**Request Headers:**
- `Content-Type: application/json` (Required)
- `Authorization: Bearer <token>` for OIDC requests, or `X-API-Key` for configured Rust service callers. Anonymous execution requires an explicit opt-in.
- `Idempotency-Key: <string>` (Optional; deduplicates retry attempts up to 255 characters)

**Request Body Schema:**

```json
{
  "language": "python",
  "source_code": "import sys\nlines = sys.stdin.read().split()\nif lines:\n    print(sum(map(int, lines)))",
  "tests": [
    {
      "input": "10 20 30\n",
      "expected_output": "60\n"
    },
    {
      "input": "5 -2\n",
      "expected_output": "3\n"
    }
  ],
  "time_limit_ms": 2000,
  "memory_limit_kb": 262144,
  "checker": "token"
}
```

**Field Specifications:**

| Field | Type | Required | Description |
|---|---|---|---|
| `language` | string | Yes | Supported language key: one of the nine in [Supported Languages and Runtime Limits](#supported-languages-and-runtime-limits). |
| `source_code` | string | Yes | Primary source text up to 64 KB |
| `tests` | array | Yes | Array of 1 to 100 test objects |
| `tests[].input` | string | Yes | Test standard input (max 8 MB per test) |
| `tests[].expected_output` | string | Yes | Expected test standard output (max 8 MB per test) |
| `tests[].env` | array | No | `KEY=VALUE` env vars for this test's run (`["TZ=UTC"]`); overrides `env` entries with the same key |
| `checker` | string | No | Output comparison mode: `exact` (default), `token`, `float`, or `custom` |
| `checker_code` | string | No | Custom checker source code (required when `checker: "custom"`, max 64 KB) |
| `checker_language` | string | No | Custom checker language (defaults to `python`) |
| `interactor_code` | string | No | Interactor source code for bidirectional interactive problems (max 64 KB) |
| `interactor_language` | string | No | Interactor language (defaults to `python`) |
| `files` | object | No | Multi-file submission map `{"helper.h": "...", "sol.cpp": "..."}` (max 10 files, 128 KB total) |
| `compiler_flags` | array | No | Whitelisted optimization/standard flags (`["-O3", "-std=c++23"]`) |
| `env` | array | No | `KEY=VALUE` env vars applied to every test's run (`["TZ=UTC", "LANG=en_US.UTF-8"]`). Max 32 vars, 4 KB per value, 8 KB total. Loader and runtime hooks (`LD_*`, `GLIBC_TUNABLES`, `JAVA_*`, `PYTHON*`, `NODE_*`, ...) and engine-set keys (`PATH`, `HOME`, ...) are rejected. Not applied to the compiler, checker, or interactor |
| `callback_url` | string | No | Optional HTTP/HTTPS webhook URL for asynchronous completion callback |
| `callback_secret` | string | No | Optional HMAC-SHA256 signature secret for webhook validation |
| `priority` | string | No | Priority tier: `run` (P0 default), `submit` (P1), or `bulk` (P2) |
| `time_limit_ms` | integer | No | Per-test CPU time ceiling in milliseconds (100 to 20000) |
| `memory_limit_kb` | integer | No | Per-test memory ceiling in kilobytes (16384 to 2097152) |
| `output` | string | No | How much output each test's result carries: `full` (default; stdout and stderr in full plus 256-byte previews), `preview` (previews only) or `none` |
| `stack_limit_kb` | integer | No | Per-test stack size limit in kilobytes (1024 to 1048576) |
| `max_processes` | integer | No | Per-test process/thread limit (1 to 512); the language default otherwise |
| `args` | array | No | Command-line arguments passed to the program on every test, as separate argv entries, never through a shell (max 16, 4 KB in total; not for `postgres` or `mysql`) |
| `idempotency_key` | string | No | Client key; duplicate submissions return the original job identifier |

**Successful Response (`201 Created`):**

```json
{
  "job_id": "019481a5-8cd3-7b8f-a912-9876543210ef",
  "stream_token": "a8f3b49910c82de471b802"
}
```

*Note:* `stream_token` is generated for unauthenticated clients to authorize subsequent calls to `GET /api/v1/stream` and cancellation requests.

**HTTP Error Codes:**
- `400 Bad Request`: Payload validation failure (unsupported language, empty source, missing tests, invalid limits).
- `401 Unauthorized`: Invalid or expired Bearer token.
- `415 Unsupported Media Type`: `Content-Type` header is not `application/json`.
- `429 Too Many Requests`: User rate limit exceeded or system admission queue depth reached. Check `Retry-After` header.
- `500 Internal Server Error`: Internal system failure.

---

### GET /api/v1/stream

Subscribe to real-time execution lifecycle events using Server-Sent Events (SSE). Clients that prefer WebSockets can use [`GET /api/v1/ws`](#get-apiv1ws) instead (same auth and event JSON).

**Query Parameters:**
- `job_id`: Target job UUID returned by `POST /api/v1/execute` (Required).
- `stream_token`: Token returned by execute endpoint (Required for unauthenticated callers).

**Request Headers:**
- `Last-Event-ID`: Resume stream playback from specific event ID (Optional; handled automatically by browser `EventSource`).
- `Authorization: Bearer <token>`: Required when authentication is active and no stream token is present.

**Response Type:** `text/event-stream`

#### Lifecycle Events

**1. QUEUED Event:**
```
id: 019481a5-8cd3-7b8f-a912-9876543210ef:1729680000000-1
event: QUEUED
data: {"id":"...","job_id":"019481a5-8cd3-7b8f-a912-9876543210ef","type":"QUEUED","ts":1729680000000}
```

**2. COMPILING Event (Compiled languages only):**
```
id: 019481a5-8cd3-7b8f-a912-9876543210ef:1729680000100-2
event: COMPILING
data: {"id":"...","job_id":"019481a5-8cd3-7b8f-a912-9876543210ef","type":"COMPILING","ts":1729680000100}
```

**3. RUNNING Event:**
```
id: 019481a5-8cd3-7b8f-a912-9876543210ef:1729680000350-3
event: RUNNING
data: {"id":"...","job_id":"019481a5-8cd3-7b8f-a912-9876543210ef","type":"RUNNING","ts":1729680000350}
```

**4. VERDICT Event (Terminal event, stream closes immediately after):**
```
id: 019481a5-8cd3-7b8f-a912-9876543210ef:1729680000720-4
event: VERDICT
data: {
  "id": "...",
  "job_id": "019481a5-8cd3-7b8f-a912-9876543210ef",
  "type": "VERDICT",
  "ts": 1729680000720,
  "data": {
    "verdict": "accepted",
    "test_count": 2,
    "tests_passed": 2,
    "cpu_time_ns": 45100000,
    "memory_bytes": 14221312,
    "results": [
      {
        "test_index": 0,
        "verdict": "accepted",
        "cpu_time_ns": 23000000,
        "memory_bytes": 14221312,
        "run_time_ns": 31000000,
        "exit_status": 0,
        "sandbox_status": "Accepted",
        "message": "",
        "stdout_preview": "60\n",
        "stderr_preview": ""
      },
      {
        "test_index": 1,
        "verdict": "accepted",
        "cpu_time_ns": 22100000,
        "memory_bytes": 13959168,
        "stdout_preview": "3\n",
        "stderr_preview": ""
      }
    ]
  }
}
```

#### Verdict Status Reference

| Verdict Name | Description |
|---|---|
| `accepted` | All test cases executed and matched expected output successfully. |
| `wrong_answer` | Execution finished within limits, but actual output did not match expected output. |
| `time_limit` | Process exceeded allocated CPU duration limit or wall-clock watchdog ceiling. |
| `memory_limit` | Process was terminated by cgroup memory quota enforcement. |
| `output_limit` | The program wrote more output than the sandbox captures; go-judge reports Output Limit Exceeded. Separate from the 8 MiB event budget: output past that budget is cut and the test carries `output_truncated`, while its verdict stays the one the comparison produced. |
| `runtime_error` | Process exited with non-zero status code or received an unhandled POSIX signal. |
| `compilation_error` | Compiler returned non-zero status. Diagnostic details provided in `compile_stderr`. |
| `cancelled` | Submission was cancelled via HTTP DELETE request prior to execution completion. |
| `internal_error` | Sandbox environment failure, database communication disruption, or system timeout. |

**Stream Maintenance Signals:**
- **Heartbeat:** To keep intermediate proxies and firewalls alive, a comment ping (`: heartbeat`) is emitted every 15 seconds.
- **Auto-Reconnection (`: reconnect`):** If the backend disconnects or the five-minute connection lifetime expires before a verdict is available, the server sends a reconnect comment and closes the stream. Reconnect with the last received event ID.

---

### GET /api/v1/ws

WebSocket alternative to `/api/v1/stream`. Uses the same query parameters (`job_id`, `stream_token`), headers (`Last-Event-ID`, `Authorization`), ownership checks, event-log replay, and live subscription. Each WebSocket **text** message is the JSON event object (equivalent to an SSE `data:` payload). Server keepalive uses WebSocket ping/pong (15s). The connection closes after a terminal `VERDICT` event or when the five-minute connection lifetime expires. Reconnect with `Last-Event-ID` if the connection closes before a verdict arrives.

---

### GET /api/v1/health

Comprehensive health check querying PostgreSQL, Redis, and sandbox subsystems.

**Response Example (`200 OK`):**

```json
{
  "status": "healthy",
  "version": "v0.1.0",
  "go_version": "go1.27.2",
  "uptime_seconds": 18450,
  "checks": {
    "database": "ok",
    "sandbox": "ok",
    "redis": "ok"
  },
  "sandbox_version": "1.13.0",
  "workers": {
    "active": 4,
    "configured": 16
  },
  "queues": {
    "ac:submissions:run": 0,
    "ac:submissions:submit": 2
  }
}
```

---

### GET /api/v1/languages

Returns metadata, compiler versions, and default constraints for supported language environments.

---

### GET /api/v1/submissions/{id}

Fetches the current persistent database record and verdict summary for a submission ID.

---

### DELETE /api/v1/submissions/{id}

Cancels an active or queued submission. Marks the submission record as `failed` with verdict `cancelled`. Requires bearer authorization or valid query parameter `?stream_token=...`.

---

## Supported Languages and Runtime Limits

Seven submission languages and two SQL databases. `crates/ae-sandbox/src/languages.toml` is the only
file that names a language or pins a version: the OpenAPI `Language` enum, the table below and the Go
engine's table are generated from it with `cargo run -p ae-sandbox --bin gen-languages`, and
`crates/ae-sandbox/tests/source_of_truth.rs` fails if the table, the sandbox image and the enum ever
disagree.

<!-- BEGIN GENERATED: languages -->
<!-- from crates/ae-sandbox/src/languages.toml, cargo run -p ae-sandbox --bin gen-languages; do not edit -->
| Language | Version | Runtime image | Compiled | Default CPU | Default memory | Support |
|---|---|---|---|---|---|---|
| `c` | C23 (ISO/IEC 9899:2024) | `gcc:16` | Yes | 2.0 s | 512 MB | No LTS model |
| `cpp` | C++23 (ISO/IEC 14882:2024) | `gcc:16` | Yes | 2.0 s | 512 MB | No LTS model |
| `go` | 1.27.5 | `golang:1.27.5-trixie` | Yes | 2.0 s | 512 MB | No LTS model |
| `java` | JDK 25 (Java SE 25) | `eclipse-temurin:25-jdk` | Yes | 2.0 s | 512 MB (min 256 MB) | LTS; Oracle release announcement of 16 September 2025 |
| `javascript` | 26.15.1 | `node:26.15.1-trixie-slim` | No | 2.0 s | 512 MB | Node 26 Active LTS; supported to April 2029 |
| `mysql` | 9.7 | `mysql:9.7` | No | 2.0 s | 256 MB | LTS; premier support to April 2031, extended support to April 2034 |
| `postgres` | 19 | `postgres:19` | No | 2.0 s | 256 MB | Supported to November 2031 |
| `python` | 3.15.3 | `python:3.15.3-slim-trixie` | No | 2.0 s | 512 MB | No LTS model; 3.15 supported to October 2031 |
| `typescript` | 26.15.1 | `node:26.15.1-trixie-slim` | No | 2.0 s | 512 MB | Node 26 Active LTS; Node strips types itself. Erasable syntax only: enum, namespace and parameter properties need a build step and are not supported |
<!-- END GENERATED: languages -->

At startup, and every five minutes, the engine checks that each language's compiler and runtime exist
in the sandbox: `GET /api/v1/languages` reports `available`, and `POST /api/v1/execute` answers `400`
for a language that is not installed.

`postgres` and `mysql` do not run in the sandbox image. Their SQL runs on their own servers: apply
`deploy/k8s/exec-postgres.yaml` and `deploy/k8s/exec-mysql.yaml` yourself; the kustomization does not
include them.

Compilation phase limits: C and C++ allow 10 s CPU and 256 MB RAM; Java allows 15 s CPU and 512 MB
RAM; Go allows 60 s CPU and 2 GB RAM.

---

## Operations and Observability

### Structured Logging

The engine outputs structured logs formatted as single-line JSON records on standard error:

```bash
# Monitor live systemd logs with jq formatting
journalctl -u aethercode-exec -f -o cat | jq .
```

Standard log attributes include `timestamp`, `level`, `submission_id`, `request_id`, `method`, `path`, `status`, `duration_ms`, and `remote_ip`.

### Prometheus Metrics

Instrumentation metrics are served on a separate administrative HTTP port at `http://127.0.0.1:6060/metrics`:

| Metric Name | Type | Description |
|---|---|---|
| `ac_http_requests_total{method,path,code}` | Counter | Total HTTP requests classified by route and status |
| `ac_http_request_duration_seconds{method,path}` | Histogram | Latency histogram for HTTP gateway requests |
| `ac_jobs_processed_total{verdict}` | Counter | Total completed evaluation jobs by verdict category |
| `ac_job_processing_duration_seconds` | Histogram | Execution time from dequeue to completion |
| `ac_compile_duration_seconds{language}` | Histogram | Time spent in compilation step per language |
| `ac_compile_cache_hits_total` | Counter | Compilation requests satisfied from in-memory cache |
| `ac_compile_cache_misses_total` | Counter | Compilation requests requiring compiler execution |
| `ac_active_workers` | Gauge | Count of worker goroutines currently executing jobs |
| `ac_queue_depth{stream}` | Gauge | Live message depth sampled every 15 seconds across streams |
| `ac_rate_limit_rejections_total{type}` | Counter | Rate limit denials categorized by user or IP address |
| `ac_poison_messages_total` | Counter | Cumulative messages routed to dead-letter queue |
| `ac_dlq_poison_stream_depth` | Gauge | Current `XLEN` of the configured dead-letter stream (`ac:dlq:poison`; `ac:dlq:poison:rust` in Rust shadow mode) sampled every 15 seconds |

For monitoring, import the DLQ poison Grafana dashboard at [`deploy/grafana/dlq-poison.json`](deploy/grafana/dlq-poison.json) ([setup guide](deploy/grafana/README.md)) and configure the Prometheus alert rules in [`deploy/monitoring/alerts.yml`](deploy/monitoring/alerts.yml).

### Continuous Profiling (pprof)

Go runtime profiling endpoints are exposed on localhost at `http://127.0.0.1:6060/debug/pprof/`:

```bash
# Analyze CPU profile
go tool pprof http://127.0.0.1:6060/debug/pprof/profile?seconds=30

# Inspect heap memory allocation
go tool pprof http://127.0.0.1:6060/debug/pprof/heap
```

### Graceful Two-Phase Shutdown

Upon receiving `SIGTERM` or `SIGINT`, the engine executes an ordered two-phase shutdown:

1. **Stop Ingestion:** Suspends reading new messages from Redis streams and stops accepting incoming execute requests.
2. **Drain In-Flight Workloads:** Allows running worker threads up to 120 seconds to finalize active test executions and persist verdicts.
3. **Terminate Background Jobs:** Halts orphan reapers and queue depth monitors.
4. **Flush SSE Streams:** Waits 5 seconds for connected clients to receive terminal events.
5. **Close Connection Pools:** Shuts down Redis clients and releases PostgreSQL pool connections cleanly.

### Automated Database Migrations

Embedded database migrations (`migrations/`) run automatically at service initialization. Concurrent instances coordinate via PostgreSQL transactional advisory locks, eliminating migration race conditions across auto-scaled replicas.

---

## Performance Benchmarks

### Rust Engine (`engine-rs`) — 20,000 Concurrent Students

Conducted on a 256-core x86_64 Linux host (499 GiB RAM) with `engine-rs` (`mimalloc`, LTO, `TCP_NODELAY`, `AC_WORKERS=128`, `AC_DB_MAX_CONNS=200`, `AC_BLOCK_READ_TIMEOUT=50ms`, `nofile=1048576`), `go-judge` (`-parallelism=128 -output-limit=128m`), Redis 7, and PostgreSQL 18 (`max_connections=350`):

**End-to-End 20,000-Student Stress Test (`ae-loadgen`, `--languages c,cpp,python,java --ramp 15s --duration 30s`):**

| Metric | Measured Result |
|---|---|
| **Concurrent Simulated Students** | **20,000** |
| **Total / Completed Submissions** | **26,751 / 26,751** |
| **Jobs Lost / Mismatched / Error Rate** | **0 / 0 / 0.00%** (`post_retries=0`) |
| **Sustained Throughput** | **239.25 submissions/sec** (wall time `111.81 s`) |
| **Ingest Latency (p50 / p95 / p99)** | **0.820 ms / 2.463 ms / 7.267 ms** |
| **Cold Verdict Latency (p50 / p95 / p99)** | **219.01 ms / 2,616.27 ms / 2,803.86 ms** (`11` cold samples) |
| **Verdict Mix** | `24,513` AC, `1,251` CE, `178` RE, `494` TLE, `315` WA |

**HTTP Ingest Micro-Benchmark (`ingest_bench.go`, concurrency `c=64`):**

| Endpoint | Requests | Throughput | p50 | p95 | p99 | Errors |
|---|---|---|---|---|---|---|
| `GET /api/v1/languages` | 5,000 | **44,833 req/s** | **261 µs** | 5.881 ms | 34.804 ms | 0 |
| `POST /api/v1/execute` | 2,000 | **12,784 req/s** | **2.064 ms** | 12.256 ms | 88.953 ms | 0 |

**SIMD / Zero-Allocation Judge Micro-Benchmarks:**
- `judge_exact`: **33.19 ns**
- `judge_token`: **116.96 ns**

### Live Production Cluster Benchmark (k3s — December 2026)

Measured directly against the live k3s production service (`aethercode-exec-rs-svc`, 2 `engine-rs` gateways, 3 `engine-rs` workers, `go-judge` v1.13.0, and Redis 7):

**HTTP Endpoint Throughput (`hey`, `n=5,000`, `c=64`):**

| Endpoint | Throughput | p50 | p95 | p99 |
|---|---|---|---|---|
| `GET /api/v1/languages` | **41,477 req/s** | **0.6 ms** | 3.3 ms | 31.4 ms |
| `GET /api/v1/health` (DB + Redis + Sandbox) | **1,533 req/s** | **2.0 ms** | 3.1 ms | 139.7 ms |

**Per-Language Warm End-to-End Verdict Latency (Submit + Poll to `accepted`):**

| Language | Cold E2E | Warm p50 E2E | Warm Min |
|---|---|---|---|
| `go` | 28.6 ms | **29.1 ms** | 28.4 ms |
| `python` | 30.6 ms | **31.1 ms** | 30.4 ms |
| `cpp` | 33.4 ms | **32.3 ms** | 32.1 ms |
| `java` | 61.5 ms | **57.3 ms** | 28.9 ms |
| `javascript` | 109.1 ms | **111.8 ms** | 85.7 ms |

**Concurrent Mixed-Language Load Test (`c=32`, `n=200` across `cpp`, `python`, `go`, `javascript`):**
- **Throughput:** **317.15 jobs/sec** (`200/200` `accepted`, `0` errors, `0.63 s` wall time)
- **Ingest Latency:** **2.19 ms** p50 / **14.82 ms** p95 / **19.49 ms** p99
- **End-to-End Verdict Latency:** **82.6 ms** p50 / **163.4 ms** p95 / **173.4 ms** p99

**Core Stress Test (`c=256` Read & `c=128`, `n=1,000` Multi-Testcase Jobs / `3,000` Testcases):**
- **`GET /api/v1/languages` (`n=25,000`, `c=256`):** **44,447 req/s** (`0.56 s` total), **2.1 ms** p50 / **18.3 ms** p95 / **39.9 ms** p99
- **1,000-Job Multi-Testcase Stress (`c=128`, polling `GET /api/v1/submissions/{id}` every 25 ms):**
  - **Ingest Latency (`POST /api/v1/execute`):** **1.99 ms** p50 / **8.38 ms** p95 / **16.99 ms** p99
  - **Completed:** `938/1,000` jobs (`26.12 jobs/s`, `78.36 testcases/s`, `35.91 s` wall time; `62` client timeouts at `30s` due to PostgreSQL pool contention on aggressive `25ms` polling — use SSE `GET /api/v1/stream` under heavy concurrency to bypass DB polling)

### Go Engine Historical Baseline (Round 3)

Conducted on a dual-socket, 256-thread Linux host with 512 GB RAM and NVMe storage (`go-judge` parallelism 64, 64 engine workers):

| Concurrency Profile | Total Submissions | Total Duration | Mean Throughput | Jobs Lost |
|---|---|---|---|---|
| 100 concurrent clients | 400 jobs | 5.6 s | 71.4 jobs/sec | 0 (0.00%) |
| 400 concurrent clients | 1,200 jobs | 12.2 s | 98.4 jobs/sec | 0 (0.00%) |
| 800 concurrent clients | 2,400 jobs | 21.6 s | 111.1 jobs/sec | 0 (0.00%) |
| **5,000 concurrent clients** | **15,000 jobs** | **124.0 s** | **121.0 jobs/sec** | **0 (0.00%)** |

Review [`docs/benchmarks/benchmark-results.md`](docs/benchmarks/benchmark-results.md) for in-depth percentiles (p50, p95, p99), cold vs. queue-saturated latencies, and configuration notes.

---

## Release and Deployment Pipeline

The repository follows a trunk-based promotion model with strict branch protection rules:

```
feature/* / fix/*  ──>  development (CI Gate)  ──>  production (Protected Gate)
```

1. **Development Branch (`development`):** Active baseline branch. Topic branches (`feat/*`, `fix/*`, `docs/*`, `perf/*`) require full green status on CodeQL security scanning, unit testing, formatting checks, and benchmark validation before squashing.
2. **Production Branch (`production`):** Stable branch representing production deployments. Pull requests from `development` into `production` are verified by full CI test matrices and branch protection rulesets.
3. **Automated Bots:** Automated workflows handle issue assignment (FCFS with active assignment limits), pull request triage, merge conflict notifications, and stale assignment reclamation.

---

## Performance Tuning

**Find the stage first.** A slow p99 is usually queueing, not execution. Per job, the engine records where the time went:

| Metric | Meaning |
|---|---|
| `ac_queue_wait_seconds{stream}` | Enqueue to a worker reading the job |
| `ac_job_stage_seconds{stage}` | `claim`, `load_tests`, `run`, `persist`, `publish` |
| `ac_compile_duration_seconds{language}` | The compile step, per language |
| `ac_job_processing_duration_seconds{language,verdict}` | Dequeue to verdict |

```promql
histogram_quantile(0.99, sum by (le) (rate(ac_queue_wait_seconds_bucket[5m])))
histogram_quantile(0.99, sum by (le, stage) (rate(ac_job_stage_seconds_bucket[5m])))
```

If queue wait dominates, add capacity; if `run` dominates, look at the language and the limits; if `persist` or `publish` do, look at PostgreSQL and Redis.

**Sizing.**
- Keep `AC_WORKER_COUNT` equal to go-judge's `-parallelism`; more workers than sandbox slots only queue inside go-judge.
- On a multi-socket host, run one engine plus one go-judge per NUMA node (for example `numactl --cpunodebind=0 --membind=0` for each pair, each with its own listen address and `-parallelism` set to that node's physical cores) rather than one pair on one node. The published benchmark used a single node of a 256-thread host.
- Raise go-judge's `-pre-fork` toward its parallelism so a burst does not wait for sandbox creation.

**Pools.** The database pool defaults to 32 connections (`AC_DB_MAX_CONNS`) and the Redis pool to 256 (`AC_REDIS_POOL_SIZE`, with `AC_REDIS_MIN_IDLE_CONNS` kept open). Ingest can use up to 512 database connections at once, so under heavy submission traffic raise `AC_DB_MAX_CONNS` (and PostgreSQL's `max_connections`) first; watch `ac_job_stage_seconds{stage="claim"}` and `{stage="persist"}`. The engine refuses to start when `AC_DB_MAX_CONNS` is not smaller than the server's `max_connections`, because every process opens its own pool and a pool larger than the database allows loses accepted submissions rather than serving them.

**Compiles.** Jobs with the same source, language, files and flags that arrive together share one compile (the rest wait for it), and later ones hit the compile cache (`AC_COMPILE_CACHE_TTL`). A caller that submits one job per test of the same program therefore compiles once, but a single job with all the tests is cheaper still: one queue entry, one event stream and one compile.

**Output.** A job's full stdout and stderr go through Redis, the event log and every SSE client. Send `"output": "preview"` or `"none"` when only verdicts matter.

**Overload.** `AC_ADMISSION_MAX_QUEUE_DEPTH` bounds how long a job can wait. A job admitted at the limit waits about depth ÷ completion rate, so lower the limit if that exceeds your verdict SLO. Rejected callers receive `Retry-After` computed from the measured completion rate. The other direction matters more in an exam: a depth smaller than the burst sheds students who would have been served a few seconds later, and the answer they get is indistinguishable from an engine failure. A gateway that runs no workers has no way to derive the number from its own core count and refuses to start without it.

## Repository layout

| Path | Contents |
|---|---|
| `crates/`, `Cargo.toml` | Rust engine workspace (live; binary `engine`) |
| `Dockerfile.rs` | Distroless Rust engine image |
| `cmd/stj-exec`, `cmd/loadgen` | Go engine binary and load generator (the earlier engine) |
| `internal/` | Go gateway, queue, worker, sandbox client, database layer |
| `Dockerfile` | Go engine image |
| `api/openapi.yaml` | The HTTP API contract |
| `migrations/` | Embedded PostgreSQL migrations (shared) |
| `deploy/systemd/` | systemd units and environment templates |
| `deploy/k8s/`, `deploy/k8s-overlays/` | Kustomize manifests: the Rust engine deploy path, and the retired Go engine for rollback |
| `deploy/monitoring/` | Prometheus alert rules |
| `docker/go-judge/` | Sandbox image (go-judge and language toolchains) |
| `scripts/` | Smoke and end-to-end shell tests |
| `fuzz/` | cargo-fuzz targets |
| `docs/` | [Documentation Hub](docs/README.md): architecture, [`components/`](docs/components/engine/README.md) (`/engine`, `/worker`, `/sandbox`, `/database`), `benchmarks/`, `assets/` |

## Contributing

Contributions are welcome. Please consult:
- [CONTRIBUTING.md](.github/CONTRIBUTING.md): Workflow guidelines, development standards, and testing rules.
- [CODE_OF_CONDUCT.md](.github/CODE_OF_CONDUCT.md): Community engagement standards.
- [AGENTS.md](AGENTS.md): Architectural instructions for automated coding agents.

### Branch & PR Policy
- **Target `development`:** All feature, fix, docs, and chore PRs must target `development`. `production` only accepts promotion PRs from `development` (or maintainer `hotfix/*` branches).
- **Conventional PR Titles:** Use Conventional Commits (e.g. `feat(worker): ...`, `fix(gateway): ...`) so release notes and changelogs stay accurate.
- **Releases:** Semantic version tags (`v*.*.*`) on `production` publish the Rust engine: the image `ghcr.io/stjosephsplacements/aethercode-exec-rs`, a Linux amd64 archive of the binary with its checksum, build provenance for both, and the notes of that version from `CHANGELOG.md`.

Before submitting pull requests:

```bash
# Go
gofmt -s -w .
go test -race -count=1 ./...
golangci-lint run ./...

# Rust (from repo root)
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo deny check && cargo audit
```

---

## Security Model

Security vulnerability reporting procedures are detailed in [SECURITY.md](.github/SECURITY.md).

### Sandbox Mount Security

Untrusted user code executes in an isolated environment governed by `docker/go-judge/mount.yaml`. Host directories like `/home`, `/root`, and cloud credential paths are strictly omitted from mounts. Only immutable system runtime libraries (`/lib`, `/usr/lib`, `/bin`) are exposed in read-only mode (`READONLY_DIR`), backed by ephemeral tmpfs scratch mounts.

---

## License

This project is licensed under the [Apache License, Version 2.0](LICENSE) — see the [LICENSE](LICENSE) and [NOTICE](NOTICE) files for details.

AetherCode is engineered to power coding platforms, competitive programming portals, educational LMS systems, and enterprise assessments with permissive adoption and an explicit patent grant.
