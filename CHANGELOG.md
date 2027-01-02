# Changelog

All notable changes to the AetherCode Execution Engine are documented here.

This project follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and uses [semantic versioning](https://semver.org/).


## [Unreleased]

### Changed

- **One language list** — six submission languages (C, C++, Java, Python, JavaScript, Go) and two
  SQL databases (MySQL, PostgreSQL), down from ten in the Rust table and sixteen in the Go table.
  `crates/ae-sandbox/src/languages.toml` is now the only file that names a language or pins a version;
  the OpenAPI `Language` enum, the `listLanguages` example, the README table and the Go engine's table
  are generated from it, and `crates/ae-sandbox/tests/source_of_truth.rs` fails if the table, the
  sandbox image and the enum disagree.
- **Sandbox image** — moves Java from Temurin 27 (not an LTS) to Temurin 25 LTS, and drops Bun and
  SQLite.
- **Pins** — C23 (ISO/IEC 9899:2024) and C++23 (ISO/IEC 14882:2024) on gcc 16, JDK 25 LTS,
  Python 3.15.3, Node 26 Active LTS, Go 1.27.5, PostgreSQL 19, MySQL 9.7 LTS.
- **CI covers both engines** — the required `test` and `lint` checks now run the Go engine as well
  (`go build ./...`, `go test ./...`, `gofmt -s -l`, `go vet`, `golangci-lint`), so a Go regression can no
  longer merge untested. `cargo deny check` runs without the `--all-features` flag that made it exit
  before checking anything, and the scanners that are not merge gates (CodeQL, TruffleHog, supply
  chain, manifests, OpenAPI) only run when a file they cover changes.
- **Docs** — the ADRs moved from `markdowns/adr/` to `docs/adr/`, and `CONTRIBUTING.md` now describes
  the branches, merge policy and required checks that actually exist.

### Removed

- **`bash`, `rust`, `php`, `ruby`, `kotlin`, `typescript` and `sqlite`** — no longer accepted by either
  engine. `POST /api/v1/execute` answers 400 `unsupported language` for them; the Go engine's
  `ae-pg-run`/`ae-mysql-run` hooks go with its table. `GET /api/v1/languages` no longer lists them.
- **C#** — the entry declared a Roslyn compile and a `dotnet exec` run, and nothing in CI ever executed
  it. The first run of the new language self-test showed why: the .NET runtime aborts inside the sandbox
  (`compile: Signalled`), so the language was never runnable in this image. A language a student can pick
  and fail on is worse than one that is absent, so the entry, its toolchain and its documentation are
  gone. Making the .NET runtime work here is a sandbox problem to solve first, not a table entry to fix.

### Fixed

- **Java programs with more than one class** — only `Main.class` was kept after compiling, so nested, anonymous and
  helper classes failed with `NoClassDefFoundError`. All classes now go into one jar. The self-test program has a nested
  class, and the compile cache no longer reuses a binary built by another command.

## [2.0.0] — 2026-12-29

The engine is now written in Rust, and it runs SQL on real PostgreSQL and MySQL servers. The API of
`POST /api/v1/execute` changed; read "Removed" before you upgrade.

### Removed — BREAKING

- Migration 007 drops legacy problem bank tables (`problems`, `problem_versions`, `test_cases`), obsolete columns `submissions.problem_version_id` and `submissions.mode`, and the legacy 4-column idempotency index `idx_submissions_idempotency`.
- `POST /api/v1/execute` no longer accepts `mode` or `problem_version_id`; the engine is a pure executor. Requests with `mode` other than `run`, or with any `problem_version_id`, now get `400` instead of being silently ignored; a leftover `"mode":"run"` is tolerated.
- `tests` is always required (at least one). Callers that used `mode: submit` must now send their own tests.
- Idempotency keys are no longer scoped by mode: the same key and user returns the original job ID.
- Every new job receives a `stream_token` (previously only unauthenticated run-mode jobs).
- Per-test results are no longer masked for hidden tests. By default the `VERDICT` event and the webhook carry the full
  `stdout`/`stderr` (see `output`); the database keeps previews only.
- Migration 006 clears the idempotency key on every later row with the same tenant, user and key (the oldest row keeps it).
- Upgrade order: move callers off `mode: submit` (send `tests`) before deploying this release.
- Unauthenticated `DELETE /api/v1/submissions/{id}` requires `stream_token`; the `404` for an unknown problem version is gone.

### Added

- **Rust engine** — gateway, workers and queue as one binary, `engine` (`crates/`, `Dockerfile.rs`). Releases publish it as
  `ghcr.io/stjosephsplacements/aethercode-exec-rs` and as a Linux amd64 binary.
- **PostgreSQL 19 and MySQL 26.10** — SQL runs on their own servers (`deploy/k8s/exec-postgres.yaml`,
  `deploy/k8s/exec-mysql.yaml`), one throwaway schema or database for each run, with statements checked before they run.
- **TypeScript** — beside C, C++, Java, Go, Python, JavaScript and SQLite.
- **API key** — `AC_API_KEY` asks for `X-API-Key` on every route but `/livez`, `/readyz` and `/api/v1/health`.
- **Reclaimer jitter (Go engine only)** — the queue reclaimer now waits a random 0–30s between
  cycles instead of a fixed 30s, so nodes that restart together no longer scan
  Redis in lock-step. A new
  `ac_reclaimer_claims_total{stream, result}` counter records each message the reclaimer recovers (`recovered`) or dead-letters
  (`poison`), counted only once the message is acknowledged. Failed handlers,
  failed DLQ writes and failed ACKs leave the message pending and are not
  counted.
- **Richer results** — each test in the `VERDICT` event and the webhook
  now carries `exit_status`, `sandbox_status` and `message`
  beside the existing CPU, wall-clock (`run_time_ns`) and memory figures.
- **Run controls** — `stack_limit_kb`, `max_processes` and `args` (command-line
  arguments) on `POST /api/v1/execute`, validated at the gateway and stored with
  the job.
- **Language availability** — the engine checks at startup, and every five
  minutes, that each registered language's compiler and runtime exist in the
  sandbox. `GET /api/v1/languages` reports `available`, and `POST
  /api/v1/execute` answers 400 for a language that is not installed instead of
  failing the job later.
- Per-request `checker` field on `POST /api/v1/execute` (`exact` | `token` | `float` | `custom`); `custom`
  takes `checker_code` and an optional `checker_language`.

### Changed

- **License** — Apache-2.0 instead of AGPL-3.0.
- **C++23 by default (Rust engine only)** — C++ compiles as C++23 with a precompiled standard header; `-std=c23` is allowed for C.
- **One compile for the same source** — jobs with the same source, language, files and flags that arrive together share a single compile instead of each starting their own. A source that does not compile fails the same way for all of them; a sandbox error in the one compiling makes the others try for themselves.
- **`output` mode** — `POST /api/v1/execute` accepts `output`: `full` (default), `preview` or `none`, to keep full stdout and stderr out of the event log, SSE and webhook when only verdicts are needed.
- **Pool sizes** — `AC_DB_MAX_CONNS`, `AC_REDIS_POOL_SIZE` and `AC_REDIS_MIN_IDLE_CONNS` (defaults 128, 256, 32, as before).
- **Latency alerts** — Prometheus rules for queue-wait p99, slow database or Redis stages, and a compile cache that almost never hits.
- **Where the time goes (Go engine only)** — new histograms `ac_queue_wait_seconds{stream}` (time between enqueue and a worker reading the job) and `ac_job_stage_seconds{stage}` (`claim`, `load_tests`, `run`, `persist`, `publish`), beside the existing `ac_compile_duration_seconds`.
- **Lower latency per job** — a worker now fetches a job's tests from Redis while it claims the job in PostgreSQL, instead of one after the other.
- **One Redis subscription per gateway** — SSE clients share a single pattern subscription instead of one subscription each. A client that falls behind is closed so it reconnects and replays from the event log; no event is dropped silently.
- **Honest `Retry-After`** — when the queue is full, `429` carries the time the queue needs to fall under the admission limit at the measured completion rate (1 to 60 s), not a fixed 10.
- **Leaner JVM** — `java`, and `kotlin` in the Go engine, start with the serial collector and shared class data, which also lowers the thread count of each run.
- **Rust edition 2021 (Go engine only)** — `rust` compiles with `--edition=2021` instead of rustc's default 2015, so `try_into`, `TryFrom` and `FromIterator` work without imports. `compiler_flags: ["--edition=2018"]` still works: it replaces the default rather than adding a second `--edition`, which rustc rejects.
- Requests accept `time_limit_ms` and `memory_limit_kb`; runs also get a wall-clock limit (2x CPU + 1 s).
- VERDICT results include the complete `stdout`/`stderr`; test data up to 8 MB, output up to 8 MB.
- Job deadline grows to the worst case of its tests and limits instead of cutting off late tests.
- Unauthenticated requests are rate limited by IP only when `AC_RATE_LIMIT_UNAUTH_PER_MINUTE` is above 0 (default 0);
  `AC_TRUST_PROXY` is removed.
- Output comparison treats CRLF and lone CR as line breaks.

### Fixed

- **MySQL queries over their limit** — a statement over 2 s is always a timeout. Its session is ended on the server and
  never used again, and its database is dropped.
- **WebSocket origins** — the handshake accepts the origins CORS allows.
- **First PostgreSQL run after a restart failed** — `exec-postgres` had no health
  probe. When its new pod got a recently used address, the host still held the old
  pod's hardware address and dropped connections for about 11 s, longer than the
  5 s a run waits, so it ended as `internal_error`. A readiness probe now makes the
  host correct the address before the pod receives traffic.
- **Blank SQL values** — PostgreSQL results of any type but text, booleans,
  integers and floats (NUMERIC, so every `AVG` and `ROUND`, and dates, times,
  arrays, JSON) printed as an empty cell, so two different answers could look the
  same and be accepted. Values now print as PostgreSQL itself prints them.
  Expected outputs stored before this fix must be generated again where they
  hold such a value.
- **SQL runs that broke the ones after them** — a PostgreSQL run that failed
  before its query, or was given up on, handed its connection back inside a
  failed transaction, and every later run on it failed until the worker
  restarted. The pool now owns the transaction and always undoes it.
- **SQL workers blocking each other** — sandbox schemas and databases were named
  after the process ID, which is 1 in every container, so several workers could
  pick the same name. Names are now unique, and building the tables no longer
  counts against the candidate's two seconds.
- **`exec-postgres` hanging under load** — its pod ran with the default AppArmor
  profile, which on the campus hosts refuses the signals PostgreSQL wakes its
  sessions with.
- **Verdicts dropped between replicas** — the SSE and WebSocket streams compared
  event IDs, which start with a per-process epoch, to skip
  repeats. A run queued by a newer replica and judged by an older one had its
  live events, the `VERDICT` included, discarded; the stream hung for 5 minutes
  and then reported no test results. Streams now skip only IDs already sent, and
  `Last-Event-ID` resumes from that event's place in the job's log.
  Applies to the Go and Rust gateways.
- **Kotlin compile (Go engine only)** — `kotlinc` ran past the sandbox process budget and failed
  as output limit exceeded. It now runs with the same JVM flags as `javac` plus a
  512 MB heap cap, and
  a compile failure with empty stderr reports stdout or the sandbox error.

### Security

- The sandbox has a read-only disk, SQL servers do not run as root, and dependencies and images are patched and pinned.

## [0.1.0] — 2026-10-04

First open-source release.

### Added

- **Gateway** — HTTP ingest (`POST /api/v1/execute`), SSE delivery
  (`GET /api/v1/stream`), logging / CORS / client-IP middleware, and
  Prometheus metrics + pprof.
- **Queue** — Redis 7 Streams with a `DualConsumer` (weighted submit:run),
  a reclaimer via `XAUTOCLAIM`, poison-message dead-lettering, and an
  orphan reaper.
- **Worker** — language-aware compile (with caching) and per-test run for
  C, C++, Java 21, Go, Python 3, JavaScript, and SQLite; verdict
  normalization with trailing-whitespace tolerance.
- **Sandbox** — go-judge client with per-language compile/run command
  builders and CPU/memory/output limits.
- **Persistence** — PostgreSQL 18 as the system of record, embedded
  migrations guarded by an advisory lock, tenant RLS, and idempotency.
- **Auth** — optional OIDC (Zitadel) JWT validation with tenant/user
  auto-provisioning and a TTL resolution cache.
- **Rate limiting & admission** — sliding-window per-user limits plus a
  queue-depth admission gate.
- **Releases & tooling** — AGPL-3.0 license, `Makefile`, root and
  go-judge `Dockerfile`s, `docker-compose.yml` full dev stack,
  `deploy/` systemd unit + env example, and `.github/workflows/ci.yml`
  (build, vet, gofmt, `go test -race`, golangci-lint).
- **Tests** — hermetic unit tests for the judge, event log, client-IP
  parsing, config validation, and the rate limiter (in-process miniredis).

### Verified

- Zero lost jobs at up to 5,000 concurrent connections / 15,000 submissions
  (see `docs/benchmarks/benchmark-results.md`).
