# ADR 0001 - Durable execution and worker ownership

Status — implemented in the engine source


The submission transaction owns the execution envelope, the stream token hash and the
initial dispatch obligation. Redis is the delivery and live-event projection. The original
priority and queue expiry stay with the durable envelope. A dispatcher can notify the queue
again until a worker claims the row. Workers renew a short execution lease. Status and
terminal writes from an expired owner are rejected. A replacement attempt may repeat an
external sandbox action, so execution remains retryable rather than exactly once.

A terminal status transition records its verdict notification and moves the optional
callback credential into a delivery record in the same transaction. The results transaction records the full verdict event. Cancellation, expiry and other
terminal status updates record the committed verdict and aggregate counts. Redis replay and the fallback notification
use the same verdict ID. Delivery workers retry callbacks independently of execution.
Receivers should deduplicate deliveries by submission ID. Callback secrets use the configured
webhook master key while awaiting delivery.

Migration `012_durable_execution_input.sql` adds the intake, lease and delivery data.
The retry guarantee applies to submissions admitted after durable intake is active. Submissions
already in flight at migration time can still use their legacy Redis test hash and its existing
callback path; they cannot recover input or callback state that Redis lost before migration.
Legacy callbacks require the documented worker retry path and must be drained before removal.
Rollout requires both
gateway and worker binaries to understand the new schema and envelope. Drain an already
deployed Go authority before routing traffic to the Rust overlay.

The judge Service uses node-local endpoints and published workers keep sandbox file IDs
local to their process. A systemd or Compose deployment must likewise point each worker
at a stable judge instance. Go reference caching requires `AC_JUDGE_TOOLCHAIN_ID` to
identify that instance's immutable toolchain build. SQL execution is only announced after
a successful probe of its configured database. PostgreSQL and MySQL cap the requested
time limit at two seconds per statement. Their memory is governed by the database
deployment and the engine's result limit.
