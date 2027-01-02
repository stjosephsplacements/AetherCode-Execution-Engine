# ADR 0002 - Database roles and cost-weighted dispatch

The Rust Kubernetes gateway and worker use separate database logins. A third login
applies tenant and user RLS to authenticated reads, polls and cancellations. The gateway
needs an internal service connection to provision identities and handle scoped-token jobs.
Migration 013 defines these grants. The migration Job alone receives the schema owner
credential, and runtime startup checks the migration ledger and role memberships.

Migration 014 adds a cost-weighted durable queue. Admission serializes the outstanding
work check and the insert per priority tier. Work units estimate 100 milliseconds of
allowed CPU per test with an allowance for custom checkers and interactors. The estimate
is a queue budget, while the worker scheduler still enforces the CPU and memory it reserves.
An oversized request may enter an empty tier and temporarily fill its budget.

A worker with a free slot claims a durable job and advances its tier's virtual finish time
in one PostgreSQL transaction. All Rust replicas share that clock. A tier that becomes
eligible again starts at the current fleet floor. Work within each tier remains ordered by
submission ID. A crashed worker's lease expires and the next attempt is charged again.
Legacy Redis deliveries retain their original path during the cutover. Redis continues
to serve live events for both paths. Drain the durable cost queue before rolling back
to an engine that reads only Redis deliveries.

PostgreSQL SQL test scopes are created inside a transaction. MySQL SQL test scopes are
protected by a session lock and periodically reclaimed after the lock holder disconnects.
The MySQL reaper recognizes the `sb_run_` namespace. Older `sb_` scopes are cleared with
the SQL service's existing disposable database storage when that service is replaced.

The release runs a Python fixture through both newly built images using a disposable
PostgreSQL database, Redis, a separate gateway and worker, and the restricted database
roles. The Kubernetes policies require a CNI that enforces NetworkPolicy and existing
cluster-specific service selectors.
