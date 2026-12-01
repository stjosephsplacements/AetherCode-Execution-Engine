# Worker, Queue & Judge (`/worker`)

The worker subsystem consumes jobs from Redis Streams, compiles user code (with caching), executes batched test cases in the sandbox, evaluates outputs, and dispatches verdicts.

## Implementations (Dual-Stack)

| Stack | Queue | Worker & Judge | Core Models |
|---|---|---|---|
| **Go** | [`internal/queue/`](../../../internal/queue/) | [`internal/worker/`](../../../internal/worker/) | [`internal/config/`](../../../internal/config/) |
| **Rust** | [`crates/ae-queue/`](../../../crates/ae-queue/) | [`crates/ae-worker/`](../../../crates/ae-worker/) | [`crates/ae-core/`](../../../crates/ae-core/) |

## Key Subsystems

### 1. Weighted Fair Queuing (Redis 7 Streams)
- Three priority tiers: `ac:submissions:run`, `ac:submissions:submit`, and `ac:submissions:bulk`.
- Prevents batch/bulk grading jobs from starving interactive user runs.
- **Self-Healing Reclaimer & DLQ**: Background reclaimers recover idle pending messages via `XAUTOCLAIM`; poison messages exceeding max delivery attempts are routed to `ac:dlq:poison`.

### 2. SHA-256 Compile Cache (L1 + L2)
- Compiled binaries (C, C++, Go, Java, Rust, Kotlin) are deduplicated by `SHA-256(language + compiler_flags + source)`.
- Eliminates redundant compilation on repeated or identical submissions.

### 3. Batched Execution
- Up to **32 tests per `/run` call** to `go-judge`, minimizing HTTP round-trips and maximizing parallel sandbox throughput.
- Interpreted languages upload source once and reference it by file ID across tests.

### 4. Zero-Allocation Judge Evaluator
- Supports `exact`, `token`, and `float` (1e-6 tolerance) comparison modes via an in-place scanner with zero heap allocations.
- Supports custom `testlib.h`-style checkers and bidirectional interactive pipes (`pipeMapping`).

### 5. Webhooks
- Optional asynchronous callback delivery signed with `X-AetherCode-Signature` (HMAC-SHA256) and exponential backoff retries.
