use crate::{Db, Error, Result};

/// Same key as the Go runner so Go and Rust engines serialise against each other.
const LOCK_ID: i64 = 5_523_798_343;

macro_rules! m {
    ($v:expr, $f:literal) => {
        ($v, $f, include_str!(concat!("../../../migrations/", $f)))
    };
}

pub const MIGRATIONS: &[(i32, &str, &str)] = &[
    m!(1, "001_initial.sql"),
    m!(2, "002_step3.sql"),
    m!(3, "003_unique_schema_version.sql"),
    m!(4, "004_orphan_reaper_index.sql"),
    m!(5, "005_idempotency_mode.sql"),
    m!(6, "006_idempotency_without_mode.sql"),
    m!(7, "007_drop_legacy_problem_bank.sql"),
    m!(8, "008_webhook_delivered.sql"),
    m!(9, "009_retention_prune.sql"),
    m!(
        10,
        "010_drop_redundant_test_results_idx_and_add_status_check.sql"
    ),
    m!(11, "011_add_submissions_user_idx.sql"),
    m!(12, "012_durable_execution_input.sql"),
    m!(13, "013_execution_database_roles.sql"),
    m!(14, "014_cost_weighted_queue.sql"),
    m!(15, "015_legacy_terminal_delivery_worker_grant.sql"),
    m!(16, "016_submission_principal.sql"),
];

impl Db {
    /// Checks that the separately provisioned migrator has installed the engine schema.
    ///
    /// # Errors
    /// Fails if the migration ledger is unavailable or behind the binary.
    pub async fn require_current_schema(&self) -> Result<()> {
        let required = MIGRATIONS.last().map_or(0, |entry| entry.0);
        let current: i32 =
            sqlx::query_scalar("SELECT COALESCE(MAX(version), 0) FROM schema_version")
                .fetch_one(&self.pool)
                .await?;
        if current < required {
            return Err(Error::Value(format!(
                "schema version {current} is below required version {required}"
            )));
        }
        Ok(())
    }

    /// Applies pending migrations, tracked in the Go runner's `schema_version` table.
    /// Each one runs in its own transaction holding `pg_advisory_xact_lock` on the key the
    /// Go runner locks (session-level) so the two engines exclude each other.
    ///
    /// # Errors
    /// Fails when a migration cannot be applied; that migration's transaction is rolled back.
    pub async fn migrate(&self) -> Result<()> {
        self.migrate_to(i32::MAX).await
    }

    /// Like [`Db::migrate`] but stops after `max_version`.
    ///
    /// # Errors
    /// See [`Db::migrate`].
    pub async fn migrate_to(&self, max_version: i32) -> Result<()> {
        for &(version, name, sql) in MIGRATIONS {
            if version > max_version {
                break;
            }
            self.apply(version, name, sql)
                .await
                .map_err(|source| Error::Migration {
                    name: name.to_owned(),
                    source,
                })?;
        }
        Ok(())
    }

    async fn apply(
        &self,
        version: i32,
        name: &str,
        sql: &'static str,
    ) -> std::result::Result<(), sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        // A migration may legitimately run longer than the pool's statement timeout, and the
        // wait for the advisory lock is bounded here rather than by the pool default: a second
        // engine applying migrations should fail loudly instead of hanging startup forever.
        sqlx::query("SET LOCAL statement_timeout = 0")
            .execute(&mut *tx)
            .await?;
        sqlx::query("SET LOCAL lock_timeout = '30s'")
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(LOCK_ID)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS schema_version (
                version INTEGER NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )",
        )
        .execute(&mut *tx)
        .await?;
        let current: i32 =
            sqlx::query_scalar("SELECT COALESCE(MAX(version), 0) FROM schema_version")
                .fetch_one(&mut *tx)
                .await?;
        if version <= current {
            return tx.commit().await;
        }
        tracing::info!(file = name, version, "applying migration");
        // Simple-query protocol: migrations hold several statements.
        sqlx::Executor::execute(&mut *tx, sql).await?;
        sqlx::query("INSERT INTO schema_version (version) VALUES ($1)")
            .bind(version)
            .execute(&mut *tx)
            .await?;
        tx.commit().await
    }
}
