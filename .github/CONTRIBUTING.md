# Contributing

Thanks for contributing to the AetherCode Execution Engine. This project
executes **untrusted user code** at scale, so the bar for correctness and
security is high. Please read this before opening a PR.

## Prerequisites

- **Go 1.27.5** (the version `go.mod` declares; `go` downloads the matching toolchain itself)
- **Rust 1.99.1** (pinned in `rust-toolchain.toml`; `rustup` picks it up)
- **Docker + Docker Compose** (for the full dev stack, and for the Rust integration tests)
- Optionally **golangci-lint v2.16.0** (the version CI pins; config in `.golangci.yml`) if you don't want to lean on CI

## Before you start

For **bug fixes and small improvements**, go ahead and open a PR — no prior
discussion needed.

For **new features, API changes, or anything that touches the sandbox boundary,
auth, or the queue**, open an issue first. Describing the problem and your
proposed approach before writing code prevents wasted effort and helps
maintainers give early feedback on the design.

## Getting started

```bash
git clone https://github.com/stjosephsplacements/AetherCode-Execution-Engine.git
cd AetherCode-Execution-Engine

make help        # list all targets
make build       # build the engine binary
make test        # run unit tests
make lint        # run golangci-lint
```

### Full local stack

The fastest way to run everything (engine + PostgreSQL + Redis + go-judge
sandbox) is Docker Compose:

```bash
make up          # docker compose up --build
curl http://127.0.0.1:5100/api/v1/health
make e2e         # run the end-to-end suite against the stack
make down        # stop the stack
```

> The go-judge container runs with `privileged: true` in the dev stack because
> its sandbox needs cgroups + namespaces. That is fine for a machine you
> control; use the systemd deployment with explicit limits in production.

## Development workflow

```bash
# Branch from development (the default branch)
git checkout development
git pull
git checkout -b feat/my-change

# Edit, then verify the full local gate matches CI:
make build
make test
make lint
make fmt          # only if you want gofmt applied for you
```

Run the same checks CI runs before pushing. All four checks below are required on
every PR to `development` or `production`; the first two are the ones that cover
both engines:

| Check | What it runs |
|---|---|
| `test` | `go build ./...`, `go test ./...`, then the Rust workspace: `cargo build -p ae-engine`, the migration chain on a fresh database, and `cargo test --workspace` |
| `lint` | `gofmt -s -l .`, `go vet ./...`, `golangci-lint run`, `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings` |
| `Target Branch Policy` | the PR's base branch |
| `Conventional PR Title` | the PR title |

Beyond those, these run on a PR but are not merge gates: CodeQL (Rust and Go),
TruffleHog, `cargo deny`, osv-scanner, the Trivy image scan, the k8s manifest
render, actionlint + zizmor, Redocly OpenAPI lint, and Dependency Review.

## Branches & release flow

Two long-lived branches:

| Branch | Role |
|---|---|
| `development` | The default branch. Every contribution targets it. |
| `production` | What is served. It only receives promotion PRs from `development`, or a maintainer `hotfix/*` branch from this repository. |

### Rules

- **No direct pushes.** Everything goes through a pull request, and the ruleset
  enforces that on both branches.
- A PR merges only when `test`, `lint`, `Target Branch Policy` and
  `Conventional PR Title` are green. Reviews are assigned through
  `.github/CODEOWNERS`; the ruleset does not require an approving review.
- Merges are **squash only**, and both branches require linear history.
- Nothing is promoted automatically. A maintainer opens the promotion PR from
  `development` to `production` when a release is due; `Target Branch Policy`
  accepts it because the head branch is `development`.

### Hotfixes

If a regression reaches `production`, branch from `production` so the fix
contains exactly what is live:

```bash
git checkout production
git pull
git checkout -b hotfix/my-fix

# Fix, test, push, open a PR into production (a maintainer merges it)

# Then back-port: open a PR from hotfix/my-fix into development so the next
# promotion does not reintroduce the bug.
```

## Code style

- **gofmt-clean** — run `gofmt -s -w .` (or `make fmt`) before committing.
- **errcheck matters.** This engine has *intentional* fail-open paths (best-effort
  logging, connection reuse, advisory-lock release). Those are marked with a
  `//nolint:errcheck // reason` comment. A bare ignored error without a reason is
  a review blocker.
- **Keep the linters honest.** The enabled set is in `.golangci.yml`. Don't
  weaken it to silence a finding; fix the finding, or add a scoped, reasoned
  `//nolint`.
- Follow the existing structure: `docs/ARCHITECTURE.md` for the system shape and
  `docs/components/` for the per-component guides.

## Tests

- **Go unit tests must be hermetic.** They run in CI with no external services. The
  rate-limiter tests use an in-process `miniredis`; follow that pattern if you
  need Redis in a test.
- **Rust integration tests start their own infrastructure.** `crates/*/tests`
  bring up PostgreSQL and Redis through testcontainers, so they need a running
  Docker daemon; that is why CI asserts `docker info` before `cargo test`.
  `AC_TEST_DATABASE_URL` and `AC_TEST_REDIS_ADDR` point the harnesses that honour
  them (ae-db, ae-engine, ae-gateway) at services you already run, which is what
  lets those suites run without Docker; several others still start testcontainers
  unconditionally, so `cargo test --workspace` needs a daemon either way. Every test
  takes its own Redis database (1..=15, never 0), and the gateway harness only
  flushes one when `AC_TEST_REDIS_DISPOSABLE` is set: without it the run will not
  delete keys on a server it cannot prove it owns, so point `AC_TEST_REDIS_ADDR` at
  a throwaway server and set that variable if you want a clean database per test.
- **Never run real submissions in a test or in the sandbox from a test.** Expected
  outputs live in the worker, not in the sandbox environment.
- Add tests for new behavior. `make e2e` exercises the full pipeline but requires
  a running stack — it is not part of the hermetic unit suite.

## Design invariants

Several invariants make "zero lost jobs" provable. If a change touches them,
call it out explicitly in the PR description:

- **Insert before enqueue** — the PG row exists before the Redis `XADD`.
- **Subscribe before replay** — SSE subscribes before reading the event log.
- **Cancel-safe writes** — DB/publish and `XAck` use `context.WithoutCancel`.
- **CAS verdict writes** — `UPDATE … WHERE status NOT IN ('completed','failed')`.

## Commit messages

Use imperative, scoped messages: `worker: deduplicate test-case output trims`.
Keep the body focused; reference the invariant you touched if relevant.

## Pull requests

A good PR description covers:

1. **What changed** — one sentence summary.
2. **Why** — the motivation (links to an issue if one exists).
3. **How it was tested** — unit tests added, `make e2e` run, manual steps.
4. **Invariants touched** — if any of the four design invariants above apply,
   say which one and why the change is still safe.
5. **Security/correctness reasoning** — required for anything touching the
   sandbox boundary, auth, the queue, or rate limiting.

Other guidelines:

- Small, focused diffs. One concern per PR.
- CI must be green (`test` and `lint`) before requesting review.
