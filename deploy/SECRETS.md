# Campus secrets (names only — never values)

Secrets are created out of band on the server (`kubectl -n aethercode create secret …`) and mirrored to Infisical by the owner. This file lists **names and keys only**.

## `aethercode-exec-secrets`

| Key | Consumer | Purpose | Rotation |
|---|---|---|---|
| `AC_DATABASE_URL` | `aethercode-exec` pods | App role DSN via `pg-main` → PgBouncer (`aether_exec_app` / DB `aethercode_exec`) | Rotate app password; update secret; rollout restart |
| `AC_DATABASE_APP_URL` | `aethercode-exec` (optional RLS pool) | App-role URL when auth/RLS enabled | Same as above |
| `AC_REDIS_ADDR` | `aethercode-exec` | In-cluster Redis Service host:port | Redeploy Redis / bump clients |
| `AC_REDIS_PASSWORD` | `aethercode-exec`, Redis | Redis AUTH | Rotate Redis + secret together |
| `AC_JUDGE_TOKEN` | `aethercode-exec`, `go-judge` | Bearer token engine ↔ sandbox | Rotate both consumers; rolling restart |
| `AC_OIDC_ISSUER` | `aethercode-exec` | Zitadel / IdP issuer | Config change + restart |
| `AC_OIDC_JWKS_URL` | `aethercode-exec` | JWKS endpoint | Config change + restart |
| `AC_OIDC_AUDIENCE` | `aethercode-exec` | Expected audience | Config change + restart |
| `AC_WEBHOOK_MASTER_KEY` | `aethercode-exec` | 32-byte hex AES key for callback secrets | Rotate carefully (re-encrypt stored secrets) |
| `AC_ALLOW_UNAUTH` | Gateway | Explicit permission for anonymous execution | Prefer authenticated execution on shared listeners |

## Rust Kubernetes database roles

| Secret | Key | Database login membership |
|---|---|---|
| `aethercode-exec-gateway-db` | `AC_DATABASE_URL` | `aether_exec_gateway` |
| `aethercode-exec-gateway-db` | `AC_DATABASE_APP_URL` | `aether_exec_scoped` |
| `aethercode-exec-worker-db` | `AC_DATABASE_URL` | `aether_exec_worker` |
| `aethercode-exec-migrator` | `AC_DATABASE_URL` | Schema owner with permission to create migration roles |

Keep the migrator secret exclusive to the migration Job. Keep runtime database DSNs in
their respective database secrets. The runtime connections require a separate login for
each membership and verify the schema version, ownership and RLS privileges at boot.
Remove legacy database DSNs from the shared Rust runtime secret after the Go drain.

Run the migration Job with the same Rust image as the intended rollout. Migration 013
creates the runtime grant roles. Provision their login memberships before starting the
new gateway and workers. The standalone migration policy assumes the same PostgreSQL
selector as the overlay. Match both to the actual database endpoint in staging.

## Owner action after secret changes

Run the Infisical sync from the workstation (`/data/production/_ops/infisical-sync/`). Do not copy values into git, chat, or `DEPLOY-LOG.md`.

## SQL execution

| Secret | Keys | Login |
|---|---|---|
| `aethercode-sql-server-secrets` | `POSTGRES_PASSWORD`, `POSTGRES_RUNNER_PASSWORD`, `MYSQL_PASSWORD` | Bootstrap credentials for the dedicated SQL services |
| `aethercode-sql-server-secrets` | `POSTGRES_HEALTH_PASSWORD`, `MYSQL_HEALTH_PASSWORD` | Catalogue probe passwords for `sandbox_health` |
| `aethercode-exec-sql-provisioner` | `EXEC_POSTGRES_URL`, `EXEC_MYSQL_URL` | Worker URLs for `sandbox_runner` |
| `aethercode-exec-sql-health` | `EXEC_POSTGRES_URL`, `EXEC_MYSQL_URL` | Gateway URLs for `sandbox_health` |

Use a randomly generated hex value of at least 32 characters for `MYSQL_HEALTH_PASSWORD`.
Use the `sandbox` PostgreSQL database in both URLs. The MySQL health URL uses no default
database. The provisioner creates a new query login per scope and deletes it with the
scope. Create these users on dedicated SQL execution services. The query logins have no
submission-store access, and the gateway receives only the probe credentials.

Deploy the SQL service manifests with the new secret keys before starting workers that
use the scope provisioner. Their bootstrap scripts configure roles on new disposable
databases. Drain jobs using the old SQL services before replacing their pods. Leaving
out a backend's URL keeps that backend unavailable to the corresponding process.
