# AetherCode Execution Engine Documentation

Welcome to the documentation hub for **AetherCode Execution Engine** (`stjosephsplacements/AetherCode-Execution-Engine`).

## Architecture & Core Components

- [System Architecture Overview](ARCHITECTURE.md)
- **Component Guides**
  - [`/engine` — HTTP Gateway, Auth, Rate Limiting & Dual-Stack Shadow](components/engine/README.md)
  - [`/worker` — Worker Pool, Weighted Fair Queueing, Compile Cache & Judge](components/worker/README.md)
  - [`/sandbox` — `go-judge` Isolation, cgroups v2, Seccomp & Mount Security](components/sandbox/README.md)
  - [`/database` — PostgreSQL 18, CAS State Machine, RLS & Migrations](components/database/README.md)

## Operations, Security & Benchmarks

- [OpenAPI 3.1 Specification](../api/openapi.yaml)
- [Secrets Management](../deploy/SECRETS.md)
- [Security Policy](../.github/SECURITY.md)
- **Architecture decisions**
  - [ADR 0001 — Durable execution](adr/0001-durable-execution.md)
  - [ADR 0002 — Runtime roles and the fleet queue](adr/0002-runtime-roles-and-fleet-queue.md)
  - [ADR 0003 — SQL execution identities](adr/0003-sql-execution-identities.md)
- **Benchmarks**
  - [Rust vs Go Benchmarks](benchmarks/rust-vs-go.md)
  - [Production Benchmark Results](benchmarks/benchmark-results.md)
  - [Sandbox Spike Results](benchmarks/spike-results.md)
