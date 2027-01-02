# ADR 0003 - SQL execution identities

Each PostgreSQL and MySQL test scope uses a short-lived login. A worker-side
provisioning session owns the scope lock and creates the account with access to one
schema or database. Fixture setup and candidate SQL run through a different connection
authenticated as that account. Gateway catalogue checks use credentials with connection
access only. The provisioning users run on dedicated SQL services.

PostgreSQL registers the scope and login in one transaction. MySQL creates the database
before the login so reconciliation can recover an interrupted provision. Normal cleanup
removes both. A reaper acquires the scope lock after a worker disconnects and completes
cleanup. MySQL closes sessions belonging to the ephemeral account before removing it.
PostgreSQL uses a fixed connection role so concurrent provisioning does not update the
database ACL for every query login.

Each worker allows four concurrent scopes per SQL backend. At the overlay's 20-worker
ceiling the two connections per scope use up to 160 sessions on each SQL service,
leaving room under the service's 200-connection limit for health checks and cleanup.
