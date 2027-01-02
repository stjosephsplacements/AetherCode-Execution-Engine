use crate::Result;
use ae_core::Config;
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::{Postgres, Transaction};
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

async fn open(url: &str, min: usize, max: usize) -> Result<PgPool> {
    // Bounds are validated or constant, so the narrowing cannot truncate.
    #[allow(clippy::cast_possible_truncation)]
    Ok(PgPoolOptions::new()
        .min_connections(min as u32)
        .max_connections(max as u32)
        .acquire_timeout(Duration::from_secs(10))
        .connect(url)
        .await?)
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
                    'public.execution_job_payloads'::regclass,
                    'public.execution_terminal_deliveries'::regclass,
                    'public.execution_tier_service'::regclass, 'public.schema_version'::regclass,
                    'public.tenants'::regclass, 'public.users'::regclass,
                    'public.languages'::regclass, 'public.problems'::regclass,
                    'public.problem_versions'::regclass, 'public.test_cases'::regclass
                ) AND pg_has_role(runtime.oid, c.relowner, 'MEMBER')
            )
            AND NOT EXISTS (
                SELECT 1
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public'
                  AND c.relkind = 'r'
                  AND (
                    has_table_privilege(runtime.oid, c.oid, 'INSERT')
                    OR has_table_privilege(runtime.oid, c.oid, 'UPDATE')
                    OR has_table_privilege(runtime.oid, c.oid, 'DELETE')
                    OR has_table_privilege(runtime.oid, c.oid, 'TRUNCATE')
                    OR has_table_privilege(runtime.oid, c.oid, 'REFERENCES')
                    OR has_table_privilege(runtime.oid, c.oid, 'TRIGGER')
                  )
                  AND NOT (
                    ($1 = 'aether_exec_gateway' AND c.relname IN (
                        'users','submissions','execution_job_payloads'
                    ))
                    OR ($1 = 'aether_exec_worker' AND c.relname IN (
                        'submissions','submission_test_results','execution_job_payloads',
                        'execution_terminal_deliveries'
                    ))
                    OR ($1 = 'aether_exec_scoped' AND c.relname IN (
                        'submissions','submission_test_results'
                    ))
                  )
            )
            AND NOT EXISTS (
                SELECT 1
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public'
                  AND c.relkind = 'r'
                  AND has_table_privilege(runtime.oid, c.oid, 'SELECT')
                  AND NOT (
                    ($1 = 'aether_exec_gateway' AND c.relname IN (
                        'tenants','users','submissions','submission_test_results','schema_version'
                    ))
                    OR ($1 = 'aether_exec_worker' AND c.relname IN (
                        'schema_version','submissions','submission_test_results',
                        'execution_job_payloads','execution_terminal_deliveries'
                    ))
                    OR ($1 = 'aether_exec_scoped' AND c.relname IN (
                        'submissions','submission_test_results'
                    ))
                  )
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
