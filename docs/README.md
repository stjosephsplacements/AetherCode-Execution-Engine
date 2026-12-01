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
- [gVisor Runtime Guide](GVISOR.md)
- [Secrets Management](../deploy/SECRETS.md)
- [Security Policy](../.github/SECURITY.md)
- **Benchmarks**
  - [Rust vs Go Benchmarks](benchmarks/rust-vs-go.md)
  - [Production Benchmark Results](benchmarks/benchmark-results.md)
  - [Sandbox Spike Results](benchmarks/spike-results.md)
