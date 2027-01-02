use crate::{Db, Error, Result};
use ae_core::model::Submission;
use sqlx::{PgConnection, Postgres, Transaction};
use uuid::Uuid;

#[derive(Clone, Copy)]
pub struct ScheduledIntake {
    pub work_units: i32,
    pub tier_weight: i32,
    pub max_units: i64,
}

impl ScheduledIntake {
    pub(crate) async fn reserve(
        self,
        tx: &mut Transaction<'_, Postgres>,
        stream: &str,
    ) -> Result<()> {
        // Admission across gateways must read and insert the new work in one transaction.
        sqlx::query("SELECT pg_advisory_xact_lock(145917593, hashtext($1))")
            .bind(stream)
            .execute(&mut **tx)
            .await?;
        let pending: i64 = sqlx::query_scalar("SELECT execution_backlog_units($1)")
            .bind(stream)
            .fetch_one(&mut **tx)
            .await?;
        let incoming = i64::from(self.work_units).min(self.max_units);
        if pending + incoming > self.max_units {
            return Err(Error::QueueCapacity);
        }
        Ok(())
    }
}

pub struct Dispatch<'a> {
    pub stream: &'a str,
    pub expires_at_ms: i64,
    pub scheduled: Option<ScheduledIntake>,
}

const PICK: &str = "WITH eligible AS (
    SELECT DISTINCT ON (p.stream) p.stream, p.submission_id, p.work_units, p.tier_weight
    FROM execution_job_payloads p JOIN submissions s ON s.id = p.submission_id
    WHERE p.work_units > 0 AND (
        (s.status = 'queued' AND p.expires_at_ms > (extract(epoch FROM now()) * 1000)::bigint)
        OR (s.status IN ('compiling', 'running') AND s.execution_attempts < 5
            AND s.execution_lease_until <= now())
    )
    ORDER BY p.stream, p.submission_id
)
SELECT e.submission_id, e.stream,
    greatest(coalesce(c.finish, 0), $1) AS start,
    greatest(coalesce(c.finish, 0), $1) + greatest(1, (e.work_units::bigint * 4096) / e.tier_weight) AS finish
FROM eligible e JOIN submissions s ON s.id = e.submission_id
LEFT JOIN execution_tier_service c ON c.stream = e.stream
ORDER BY finish, e.submission_id LIMIT 1 FOR UPDATE OF s SKIP LOCKED";

async fn set_finish(conn: &mut PgConnection, stream: &str, finish: i64) -> sqlx::Result<()> {
    sqlx::query(
        "INSERT INTO execution_tier_service (stream, finish) VALUES ($1, $2)
                 ON CONFLICT (stream) DO UPDATE SET finish = EXCLUDED.finish",
    )
    .bind(stream)
    .bind(finish)
    .execute(conn)
    .await?;
    Ok(())
}

impl Db {
    /// Reads pending jobs and oldest dispatchable queue age for an execution tier.
    ///
    /// # Errors
    /// Fails when PostgreSQL cannot sample the queue.
    pub async fn scheduled_metrics(&self, stream: &str) -> Result<(i64, f64)> {
        Ok(sqlx::query_as(
            "SELECT count(*), coalesce(extract(epoch FROM (now() - min(s.created_at) FILTER (
                WHERE s.status = 'queued' AND p.expires_at_ms > (extract(epoch FROM now()) * 1000)::bigint
            ))), 0)::double precision
             FROM execution_job_payloads p JOIN submissions s ON s.id = p.submission_id
             WHERE p.stream = $1 AND p.work_units > 0",
        ).bind(stream).fetch_one(self.pool()).await?)
    }

    /// Leases the next durable job according to the fleet-wide weighted finish time.
    ///
    /// # Errors
    /// Fails when the scheduling transaction cannot be read or committed.
    pub async fn claim_scheduled(&self, owner: &str) -> Result<Option<Submission>> {
        let owner = Uuid::parse_str(owner).map_err(|_| Error::InvalidId(owner.to_owned()))?;
        let mut tx = self.pool().begin().await?;
        let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(145917594)")
            .fetch_one(&mut *tx)
            .await?;
        if !acquired {
            // Another claim holds the fleet lock. Release this transaction before returning:
            // a dropped transaction rolls back asynchronously, and until that rollback lands
            // the session keeps the advisory lock, so the next poll would refuse too.
            tx.rollback().await?;
            return Ok(None);
        }
        // The empty key holds the fleet floor. An idle tier rejoins at that floor.
        let floor = sqlx::query_scalar::<_, i64>(
            "SELECT finish FROM execution_tier_service WHERE stream = ''",
        )
        .fetch_optional(&mut *tx)
        .await?
        .unwrap_or_default();
        let Some((id, stream, start, finish)) = sqlx::query_as::<_, (Uuid, String, i64, i64)>(PICK)
            .bind(floor)
            .fetch_optional(&mut *tx)
            .await?
        else {
            // Nothing dispatchable. Commit the read-only transaction so the advisory lock is
            // released here rather than by a deferred rollback; otherwise an immediate next
            // poll can see the lock still held and report no work for a row that is ready.
            tx.commit().await?;
            return Ok(None);
        };
        let submission = Self::lease_scheduled_on(&mut tx, id, owner).await?;
        set_finish(&mut tx, "", start).await?;
        set_finish(&mut tx, &stream, finish).await?;
        tx.commit().await?;
        Ok(Some(submission))
    }
}
