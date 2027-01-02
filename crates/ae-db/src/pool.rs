use crate::Result;
use ae_core::Config;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{Postgres, Transaction};
use std::str::FromStr;
use std::time::Duration;

/// Main pool plus the optional row-level-security pool.
#[derive(Clone)]
pub struct Db {
    pub(crate) pool: PgPool,
    app: Option<PgPool>,
}

/// Opens the main pool (`db_max_conns`, min a sixteenth clamped to 4..=16) and, when
/// `AC_DATABASE_APP_URL` is set, the small RLS pool (4..=32 connections).
///
/// # Errors
/// Fails when `db_max_conns` is outside 4..=2000 or a database is unreachable.
pub async fn connect(cfg: &Config) -> Result<Db> {
    let max = cfg.db_max_conns;
    if !(4..=2000).contains(&max) {
        return Err(crate::Error::Value(format!(
            "max connections {max} outside 4-2000"
        )));
    }
    let pool = open(&cfg.database_url, (max / 16).clamp(4, 16), max).await?;
    let app = if cfg.database_app_url.is_empty() {
        None
    } else {
        Some(open(&cfg.database_app_url, 4, 32).await?)
    };
    Ok(Db { pool, app })
}

/// Bound on one statement, so a pathological query cannot hold a pooled connection (and the
/// worker behind it) forever. Migrations clear it for their own transaction.
const STATEMENT_TIMEOUT: &str = "60s";
/// Bound on waiting for a lock, so a contended advisory lock fails instead of hanging.
const LOCK_TIMEOUT: &str = "30s";

/// How long a pooled connection may live before it is replaced.
///
/// Postgres restarting kills every connection at once. A connection whose socket died is only
/// discovered when it is used, and until then it is handed out and fails; recycling on a
/// lifetime bound is what turns "the database restarted" into a bounded window of failures
/// instead of one that lasts as long as the pool's own defaults (sqlx uses 30 minutes).
const MAX_LIFETIME: Duration = Duration::from_secs(300);
/// How long an idle connection is kept. Shorter than the lifetime so a pool that has been
/// quiet for a while reconnects before it hands out a connection that died in the meantime.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

async fn open(url: &str, min: usize, max: usize) -> Result<PgPool> {
    // Bounds are validated or constant, so the narrowing cannot truncate.
    #[allow(clippy::cast_possible_truncation)]
    let pool = PgPoolOptions::new()
        .min_connections(min as u32)
        .max_connections(max as u32)
        .max_lifetime(MAX_LIFETIME)
        .idle_timeout(IDLE_TIMEOUT)
        .acquire_timeout(Duration::from_secs(10))
        .connect_with(PgConnectOptions::from_str(url)?.options([
            ("statement_timeout", STATEMENT_TIMEOUT),
            ("lock_timeout", LOCK_TIMEOUT),
        ]))
        .await?;
    // A pool larger than the server allows is not a bigger pool, it is a queue of connect
    // attempts that fail: every process opens its own, and the server's `max_connections`
    // (100 by default) is the real ceiling. The load pass found this the expensive way. Two
    // processes configured for 128 connections each, against a server allowing 100, lost 856 of
    // the 10,494 submissions the gateway had accepted: the gateway's own acquire timed out and
    // answered 500, the workers could not claim what had been accepted, the reaper could not
    // re-enqueue, and the lease reaper marked the leftovers failed. Raising the server's limit
    // to 300 in the same run took the losses to zero, so the number was the bug. Refusing to
    // start beats discovering it as acquire timeouts under load.
    if let Ok(server_max) = sqlx::query_scalar::<_, i32>("SHOW max_connections")
        .fetch_one(&pool)
        .await
    {
        if i64::try_from(max).unwrap_or(i64::MAX) >= i64::from(server_max) {
            return Err(crate::Error::Value(format!(
                "AC_DB_MAX_CONNS is {max} but the server's max_connections is {server_max}. This \
                 process alone asks for more connections than the database will ever have, and a \
                 deployment runs at least two processes that each open their own pool, so the \
                 arithmetic is {max} x processes against {server_max}. The server refuses the \
                 excess, callers see acquire timeouts, and accepted submissions are lost. Set \
                 AC_DB_MAX_CONNS to at most {server_max} divided by the number of processes \
                 sharing this database, or raise max_connections."
            )));
        }
    }
    Ok(pool)
}

impl Db {
    /// Verifies the runtime pool and gateway caller pool are least-privilege roles.
    ///
    /// # Errors
    /// Fails if a pool uses the wrong role, owns engine tables, or can bypass RLS.
    pub async fn require_runtime_roles(&self, gateway: bool) -> Result<()> {
        let role = if gateway {
            "aether_exec_gateway"
        } else {
            "aether_exec_worker"
        };
        check_runtime_role(&self.pool, role).await?;
        if gateway {
            let app = self.app.as_ref().ok_or_else(|| {
                crate::Error::Value(
                    "AC_DATABASE_APP_URL is required for a separated gateway".to_owned(),
                )
            })?;
            check_runtime_role(app, "aether_exec_scoped").await?;
        }
        Ok(())
    }

    /// Begins a transaction scoped to an authenticated tenant and user.
    ///
    /// # Errors
    /// Fails if opening or scoping the transaction fails.
    pub async fn caller_tx(
        &self,
        tenant: uuid::Uuid,
        user: uuid::Uuid,
    ) -> Result<Transaction<'static, Postgres>> {
        let mut tx = self.app_tx(&tenant.to_string()).await?;
        sqlx::query("SELECT set_config('app.user_id', $1, true)")
            .bind(user.to_string())
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }

    /// Pool for auth lookups governed by RLS. Falls back to the main pool (owner role,
    /// bypassing RLS) when `AC_DATABASE_APP_URL` is unset, as the Go engine does.
    #[must_use]
    pub fn app_pool(&self) -> &PgPool {
        self.app.as_ref().unwrap_or(&self.pool)
    }

    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Begins a transaction on the app pool scoped to `tenant_id` (`app.tenant_id` is set
    /// locally, which is what the RLS policies read). Without `AC_DATABASE_APP_URL` this runs
    /// on the owner pool like [`Db::app_pool`], which bypasses RLS: the scoping then has no
    /// effect, so do not rely on it for isolation.
    ///
    /// # Errors
    /// Fails when the transaction cannot start.
    pub async fn app_tx(&self, tenant_id: &str) -> Result<Transaction<'static, Postgres>> {
        let mut tx = self.app_pool().begin().await?;
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(tenant_id)
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }
}

async fn check_runtime_role(pool: &PgPool, required: &str) -> Result<()> {
    let allowed: bool = sqlx::query_scalar(
        "SELECT NOT (rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb)
            AND pg_has_role(oid, to_regrole($1), 'USAGE')
            AND NOT has_schema_privilege(oid, 'public', 'CREATE')
            AND NOT EXISTS (
                SELECT 1 FROM pg_roles elevated WHERE elevated.rolname IN (
                    'aether_exec_gateway', 'aether_exec_worker', 'aether_exec_scoped', 'aethercode_app'
                ) AND elevated.rolname <> $1 AND pg_has_role(runtime.oid, elevated.oid, 'MEMBER')
            )
            AND NOT EXISTS (
                SELECT 1 FROM pg_class c WHERE c.oid IN (
                    'public.submissions'::regclass, 'public.submission_test_results'::regclass,
                    'public.execution_job_payloads'::regclass, 'public.schema_version'::regclass
                ) AND pg_has_role(runtime.oid, c.relowner, 'MEMBER')
            )
         FROM pg_roles runtime WHERE rolname = current_user",
    )
    .bind(required)
    .fetch_one(pool)
    .await?;
    if !allowed {
        return Err(crate::Error::Value(format!(
            "database must use only the restricted {required} role"
        )));
    }
    Ok(())
}
