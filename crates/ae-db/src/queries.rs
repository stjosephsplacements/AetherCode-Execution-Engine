use crate::{Db, Error, Result};
use ae_core::eventlog::Event;
use ae_core::model::{Status, Submission, TestResult, Verdict};
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, Row};
use uuid::Uuid;

const PREVIEW_BYTES: usize = 256;

pub struct TerminalDelivery {
    pub event: Event,
    pub publish: bool,
    pub callback: Option<Vec<u8>>,
}

/// Cuts `s` to at most `max_bytes` without splitting a character.
#[must_use]
pub fn truncate(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut cut = max_bytes;
    while !s.is_char_boundary(cut) {
        cut -= 1;
    }
    &s[..cut]
}

/// [`truncate`] for a `text` column holding program output: PostgreSQL rejects U+0000
/// (SQLSTATE 22021), so the byte becomes U+FFFD instead of aborting the transaction that
/// persists the verdict.
fn preview(s: &str, max_bytes: usize) -> String {
    let t = truncate(s, max_bytes);
    if t.contains('\0') {
        t.replace('\0', "\u{FFFD}")
    } else {
        t.to_owned()
    }
}

/// Idempotency scope of a submission whose caller did not name one: its user, or none.
///
/// No principal means no idempotency, which is what an anonymous caller had before: the
/// unique index skips NULL principals, and one shared "anonymous" scope would let two
/// unrelated callers collide on a key and hand one of them the other's job id. Requests
/// that carry an API key name their own principal.
fn principal_of(s: &Submission) -> Option<String> {
    s.user_id.clone()
}

fn id(s: &str) -> Result<Uuid> {
    Uuid::parse_str(s).map_err(|_| Error::InvalidId(s.to_owned()))
}

fn opt_id(s: Option<&str>) -> Result<Option<Uuid>> {
    s.map(id).transpose()
}

fn wire<T: serde::Serialize>(v: T) -> Result<String> {
    match serde_json::to_value(v) {
        Ok(serde_json::Value::String(s)) => Ok(s),
        other => Err(Error::Value(format!("{other:?}"))),
    }
}

fn unwire<T: serde::de::DeserializeOwned>(s: String) -> Result<T> {
    serde_json::from_value(serde_json::Value::String(s.clone())).map_err(|_| Error::Value(s))
}

fn submission(r: &PgRow) -> Result<Submission> {
    Ok(Submission {
        id: r.try_get("id")?,
        tenant_id: r.try_get("tenant_id")?,
        user_id: r.try_get("user_id")?,
        idempotency_key: r.try_get("idempotency_key")?,
        language: r.try_get("language")?,
        source_code: r.try_get("source_code")?,
        status: unwire(r.try_get("status")?)?,
        verdict: r
            .try_get::<Option<String>, _>("verdict")?
            .map(unwire)
            .transpose()?,
        compile_stderr: r
            .try_get::<Option<String>, _>("compile_stderr")?
            .unwrap_or_default(),
        cpu_time_ns: r.try_get::<Option<i64>, _>("cpu_time_ns")?.unwrap_or(0),
        memory_bytes: r.try_get::<Option<i64>, _>("memory_bytes")?.unwrap_or(0),
        test_count: r.try_get::<Option<i32>, _>("test_count")?.unwrap_or(0),
        tests_passed: r.try_get::<Option<i32>, _>("tests_passed")?.unwrap_or(0),
        created_at: r.try_get("created_ms")?,
        updated_at: r.try_get("updated_ms")?,
    })
}

const INSERT: &str = "INSERT INTO submissions (id, tenant_id, user_id, idempotency_key, \
    language, source_code, status, created_at, updated_at) \
    VALUES ($1, $2, $3, $4, $5, $6, $7, now(), now())";

const INSERT_IDEMPOTENT: &str = "INSERT INTO submissions (id, tenant_id, user_id, idempotency_key, \
    language, source_code, status, principal_id, created_at, updated_at) \
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now(), now()) \
    ON CONFLICT DO NOTHING RETURNING id::text";

const GET_SUBMISSION: &str = "SELECT id::text, tenant_id::text, user_id::text, idempotency_key, language, \
    source_code, status, verdict, compile_stderr, cpu_time_ns, memory_bytes, test_count, \
    tests_passed, (extract(epoch from created_at) * 1000)::bigint AS created_ms, \
    (extract(epoch from updated_at) * 1000)::bigint AS updated_ms \
    FROM submissions WHERE id = $1";

impl Db {
    /// Reports the recent completion rate across all authoritative workers.
    ///
    /// # Errors
    /// Fails when PostgreSQL cannot read the terminal submission index.
    pub async fn terminal_drain_rate(&self) -> Result<f64> {
        Ok(sqlx::query_scalar(
            "SELECT count(*)::double precision / 10
             FROM submissions WHERE status IN ('completed', 'failed')
             AND updated_at > now() - interval '10 seconds'",
        )
        .fetch_one(&self.pool)
        .await?)
    }

    /// # Errors
    /// Fails on a malformed id or a database error (including FK or unique violations).
    pub async fn insert_submission(&self, s: &Submission) -> Result<()> {
        sqlx::query(INSERT)
            .bind(id(&s.id)?)
            .bind(id(&s.tenant_id)?)
            .bind(opt_id(s.user_id.as_deref())?)
            .bind(&s.idempotency_key)
            .bind(&s.language)
            .bind(&s.source_code)
            .bind(wire(s.status)?)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Inserts unless `(tenant, user, key)` already exists. Returns the surviving id and
    /// whether this call created it.
    ///
    /// # Errors
    /// Fails on a malformed id or a database error.
    /// Same caveat as [`Db::accept_with_dispatch`]: the principal comes from `user_id`, so an
    /// API-key intake must go through [`Db::accept_with_dispatch_as`] instead.
    pub async fn insert_submission_idempotent(&self, s: &Submission) -> Result<(String, bool)> {
        let mut conn = self.pool.acquire().await?;
        let principal = principal_of(s);
        Self::insert_idempotent(&mut conn, s, principal.as_deref()).await
    }

    /// `principal` scopes the idempotency key: the identity's user id, or the id derived from
    /// the API key for a caller without one. Both share one unique index, so an API-key caller
    /// dedupes exactly like an authenticated one.
    async fn insert_idempotent(
        conn: &mut PgConnection,
        s: &Submission,
        principal: Option<&str>,
    ) -> Result<(String, bool)> {
        // The conflict target is deliberately unnamed. Migration 016 adds the principal index
        // but keeps the older `(tenant, user_id, key)` one, because the Go engine is the rollback
        // path and names it as its conflict target. A row written before 016, or by the Go engine,
        // therefore holds this key with no principal, and naming one index would turn that
        // collision into a unique violation. A violation is not recoverable here: it aborts the
        // surrounding transaction, and `accept_with_dispatch_as` runs this insert inside one, so
        // the lookup below would fail on an aborted transaction and the caller would get a 500.
        // Matching every unique index keeps the insert silent, and the row it collided with is
        // found by the lookup that follows.
        let inserted: Option<String> = sqlx::query_scalar(INSERT_IDEMPOTENT)
            .bind(id(&s.id)?)
            .bind(id(&s.tenant_id)?)
            .bind(opt_id(s.user_id.as_deref())?)
            .bind(&s.idempotency_key)
            .bind(&s.language)
            .bind(&s.source_code)
            .bind(wire(s.status)?)
            .bind(principal)
            .fetch_optional(&mut *conn)
            .await?;
        if let Some(new_id) = inserted {
            return Ok((new_id, true));
        }
        // Either the new scope already holds this key, or an older row holds it under the user
        // scope. Both are the caller's own retry; a row this caller cannot see is a conflict,
        // not an internal error.
        let existing: Option<String> = sqlx::query_scalar(
            "SELECT id::text FROM submissions \
             WHERE tenant_id = $1 AND idempotency_key = $3 \
               AND (principal_id = $2 OR ($4::uuid IS NOT NULL AND user_id = $4))",
        )
        .bind(id(&s.tenant_id)?)
        .bind(principal)
        .bind(&s.idempotency_key)
        .bind(opt_id(s.user_id.as_deref())?)
        .fetch_optional(conn)
        .await?;
        existing
            .map(|id| (id, false))
            .ok_or(Error::IdempotencyConflict)
    }

    /// Commits the submission, executable input, and stream credential together.
    ///
    /// # Errors
    /// Fails when the database cannot commit the complete execution.
    pub async fn accept_execution(
        &self,
        submission: &Submission,
        payload: &[u8],
        callback: Option<&[u8]>,
        stream: &str,
        expires_at_ms: i64,
        token: &str,
    ) -> Result<(String, bool)> {
        self.accept_with_dispatch(
            submission,
            payload,
            callback,
            token,
            crate::Dispatch {
                stream,
                expires_at_ms,
                scheduled: None,
            },
        )
        .await
    }

    /// Persists a submission and admits its estimated work to the durable tier.
    ///
    /// # Errors
    /// Fails if admitting the cost or committing the execution fails.
    pub async fn accept_with_dispatch(
        &self,
        submission: &Submission,
        payload: &[u8],
        callback: Option<&[u8]>,
        token: &str,
        dispatch: crate::Dispatch<'_>,
    ) -> Result<(String, bool)> {
        let principal = principal_of(submission);
        self.accept_with_dispatch_as(
            submission,
            payload,
            callback,
            token,
            dispatch,
            principal.as_deref(),
        )
        .await
    }

    /// [`Db::accept_with_dispatch`] with the idempotency principal named by the caller, so an
    /// API-key request dedupes on the key rather than on a user it does not have.
    ///
    /// Any intake path that authenticates with an API key must call this variant: the plain
    /// `accept_with_dispatch` derives the principal from `user_id` alone, which is NULL for
    /// such a caller, so the row would get no principal and lose both the deduplication and
    /// the key's read grant.
    ///
    /// # Errors
    /// See [`Db::accept_with_dispatch`].
    pub async fn accept_with_dispatch_as(
        &self,
        submission: &Submission,
        payload: &[u8],
        callback: Option<&[u8]>,
        token: &str,
        dispatch: crate::Dispatch<'_>,
        principal: Option<&str>,
    ) -> Result<(String, bool)> {
        let mut tx = self.pool.begin().await?;
        let accepted = Self::insert_idempotent(&mut tx, submission, principal).await?;
        if accepted.1 {
            let sid = id(&accepted.0)?;
            if let Some(intake) = dispatch.scheduled {
                intake.reserve(&mut tx, dispatch.stream).await?;
            }
            sqlx::query(
                "INSERT INTO execution_job_payloads (submission_id, payload, callback, stream, expires_at_ms, work_units, tier_weight)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(sid)
            .bind(payload)
            .bind(callback)
            .bind(dispatch.stream)
            .bind(dispatch.expires_at_ms)
            .bind(dispatch.scheduled.map_or(0, |intake| intake.work_units))
            .bind(dispatch.scheduled.map_or(1, |intake| intake.tier_weight))
            .execute(&mut *tx)
            .await?;
            sqlx::query("UPDATE submissions SET stream_token_hash = sha256($2) WHERE id = $1")
                .bind(sid)
                .bind(token.as_bytes())
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(accepted)
    }

    /// Reads the durable input for an active submission.
    ///
    /// # Errors
    /// Fails when the submission ID or database lookup is invalid.
    pub async fn execution_payload(&self, submission_id: &str) -> Result<Option<Vec<u8>>> {
        Ok(sqlx::query_scalar(
            "SELECT payload FROM execution_job_payloads WHERE submission_id = $1",
        )
        .bind(id(submission_id)?)
        .fetch_optional(&self.pool)
        .await?)
    }

    /// Checks the durable credential. None means the submission predates durable intake.
    ///
    /// # Errors
    /// Fails when the submission ID or database lookup is invalid.
    pub async fn verify_execution_token(
        &self,
        submission_id: &str,
        token: &str,
    ) -> Result<Option<bool>> {
        Ok(sqlx::query_scalar(
            "SELECT stream_token_hash = sha256($2) AND created_at > now() - interval '30 minutes'
             FROM submissions WHERE id = $1 AND stream_token_hash IS NOT NULL",
        )
        .bind(id(submission_id)?)
        .bind(token.as_bytes())
        .fetch_optional(&self.pool)
        .await?)
    }

    /// True when a weighted row is queued and nothing can pick it up without the fair queue.
    ///
    /// A row written while `AC_FAIR_QUEUE_MAX_UNITS` was set carries `work_units > 0`. The Redis
    /// dispatcher is gated on `work_units = 0` and the orphan reaper excludes weighted rows, so
    /// those rows are served only by the worker's fair-queue poll. Turn the setting off on a
    /// database that already holds them and every one waits until it expires and fails.
    ///
    /// # Errors
    /// Fails when the database cannot be read.
    pub async fn has_queued_weighted_work(&self) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM execution_job_payloads p
                 JOIN submissions s ON s.id = p.submission_id
                 WHERE p.work_units > 0
                   AND s.status IN ('queued', 'running', 'compiling')
                   -- An expired row is not work anyone can do: the dispatch pass fails it as
                   -- soon as a worker runs. Counting it here would refuse to start the very
                   -- worker that would clear it, and the row would stay queued forever.
                   AND (p.expires_at_ms = 0
                        OR p.expires_at_ms > (extract(epoch FROM now()) * 1000)::bigint)
             )",
        )
        .fetch_one(&self.pool)
        .await?)
    }

    /// Schedules the next notification attempt before handing out due queued jobs.
    ///
    /// # Errors
    /// Fails when the dispatch batch cannot be read or reserved.
    pub async fn due_dispatches(&self) -> Result<Vec<(String, String, i64)>> {
        sqlx::query(
            "WITH stale AS (
                SELECT s.id
                FROM submissions s
                WHERE s.status IN ('running', 'compiling')
                  AND NOT EXISTS (
                      SELECT 1 FROM execution_job_payloads p WHERE p.submission_id = s.id
                  )
                  AND COALESCE(s.execution_lease_until, s.updated_at + interval '45 seconds') <= now()
                ORDER BY s.updated_at
                LIMIT 100 FOR UPDATE OF s SKIP LOCKED
             ),
             failed AS (
                UPDATE submissions s
                SET status = 'failed', verdict = 'internal_error',
                    compile_stderr = 'execution lease expired before recovery',
                    updated_at = now()
                FROM stale
                WHERE stale.id = s.id
                  AND s.status IN ('running', 'compiling')
                RETURNING s.id, s.updated_at
             )
             INSERT INTO execution_terminal_deliveries (submission_id, event, next_attempt_at)
             SELECT f.id, convert_to(jsonb_build_object(
                 'id', f.id::text || ':verdict', 'job_id', f.id::text,
                 'type', 'VERDICT', 'ts', (extract(epoch FROM f.updated_at) * 1000)::bigint,
                 'data', jsonb_build_object(
                     'verdict', 'internal_error',
                     'compile_stderr', 'execution lease expired before recovery'
                 )
             )::text, 'UTF8'), now()
             FROM failed f
             ON CONFLICT (submission_id) DO NOTHING",
        ).execute(&self.pool).await?;
        sqlx::query(
            "WITH exhausted AS (
                SELECT s.id FROM submissions s JOIN execution_job_payloads p ON p.submission_id = s.id
                WHERE (s.status = 'queued' AND p.expires_at_ms <= (extract(epoch FROM now()) * 1000)::bigint)
                   OR (s.status IN ('running', 'compiling') AND s.execution_attempts >= 5
                       AND s.execution_lease_until <= now())
                ORDER BY s.updated_at LIMIT 100 FOR UPDATE OF s SKIP LOCKED
             )
             UPDATE submissions s
             SET status = 'failed', verdict = 'internal_error',
                 compile_stderr = CASE WHEN s.status = 'queued'
                    THEN 'job expired in the queue before a worker picked it up'
                    ELSE 'execution retry limit exceeded' END,
                 updated_at = now()
             FROM exhausted
             WHERE exhausted.id = s.id
               AND (
                 (s.status = 'queued'
                  AND EXISTS (
                      SELECT 1 FROM execution_job_payloads p
                      WHERE p.submission_id = s.id
                        AND p.expires_at_ms <= (extract(epoch FROM now()) * 1000)::bigint
                  ))
                 OR (
                   s.status IN ('running', 'compiling')
                   AND s.execution_attempts >= 5
                   AND s.execution_lease_until <= now()
                 )
               )",
        ).execute(&self.pool).await?;
        Ok(sqlx::query_as(
            "WITH due AS (
                SELECT p.submission_id
                FROM execution_job_payloads p JOIN submissions s ON p.submission_id = s.id
                WHERE p.work_units = 0 AND p.next_dispatch_at <= now() AND
                      (s.status = 'queued' OR
                       (s.status IN ('running', 'compiling')
                        AND COALESCE(s.execution_lease_until, s.updated_at + interval '45 seconds') <= now()))
                ORDER BY p.next_dispatch_at
                LIMIT 100 FOR UPDATE OF p SKIP LOCKED
             )
             UPDATE execution_job_payloads p
             SET next_dispatch_at = now() + interval '30 seconds'
             FROM due WHERE p.submission_id = due.submission_id
             RETURNING p.submission_id::text, p.stream,
                CASE WHEN (SELECT status FROM submissions WHERE id = p.submission_id) = 'queued'
                     THEN p.expires_at_ms ELSE 0 END",
        )
        .fetch_all(&self.pool)
        .await?)
    }

    /// Reserves a terminal delivery for the notification worker.
    ///
    /// # Errors
    /// Fails on a database read or write error.
    pub async fn claim_terminal_delivery(&self) -> Result<Option<TerminalDelivery>> {
        let delivery: Option<(Vec<u8>, bool, Option<Vec<u8>>)> = sqlx::query_as(
            "WITH due AS (
                SELECT submission_id FROM execution_terminal_deliveries
                WHERE next_attempt_at <= now() AND (published_at IS NULL OR callback IS NOT NULL)
                ORDER BY next_attempt_at LIMIT 1 FOR UPDATE SKIP LOCKED
             )
             UPDATE execution_terminal_deliveries d
             SET next_attempt_at = now() + interval '1 minute'
             FROM due WHERE d.submission_id = due.submission_id
             RETURNING d.event, d.published_at IS NULL, d.callback",
        )
        .fetch_optional(&self.pool)
        .await?;
        delivery
            .map(|(event, publish, callback)| {
                Ok(TerminalDelivery {
                    event: serde_json::from_slice(&event)
                        .map_err(|e| Error::Value(e.to_string()))?,
                    publish,
                    callback,
                })
            })
            .transpose()
    }

    /// Marks a terminal event published after Redis acknowledges the write.
    ///
    /// # Errors
    /// Fails on invalid input or a database error.
    pub async fn mark_terminal_published(&self, submission_id: &str) -> Result<()> {
        sqlx::query("UPDATE execution_terminal_deliveries SET published_at = now() WHERE submission_id = $1")
            .bind(id(submission_id)?)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Callbacks the dispatcher gave up on in the last hour: the credential was discarded
    /// after the retry limit, so the verdict exists and the caller was never told.
    ///
    /// # Errors
    /// Fails on a database read error.
    pub async fn dropped_callbacks(&self) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "SELECT count(*) FROM execution_terminal_deliveries \
             WHERE callback IS NULL AND callback_attempts >= 8 \
               AND next_attempt_at > now() - interval '1 hour'",
        )
        .fetch_one(&self.pool)
        .await?)
    }

    /// Records a callback result and discards the credential after success or the retry limit.
    ///
    /// # Errors
    /// Fails on invalid input or a database error.
    pub async fn record_callback_attempt(
        &self,
        submission_id: &str,
        delivered: bool,
    ) -> Result<()> {
        let id = id(submission_id)?;
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "UPDATE execution_terminal_deliveries
             SET callback_attempts = callback_attempts + 1,
                 callback = CASE WHEN $2 OR callback_attempts + 1 >= 8 THEN NULL ELSE callback END
             WHERE submission_id = $1 AND callback IS NOT NULL",
        )
        .bind(id)
        .bind(delivered)
        .execute(&mut *tx)
        .await?;
        if delivered {
            sqlx::query("UPDATE submissions SET webhook_delivered_at = now() WHERE id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// # Errors
    /// Fails on a malformed id or a database error.
    pub async fn get_submission(&self, sub_id: &str) -> Result<Option<Submission>> {
        let row = sqlx::query(GET_SUBMISSION)
            .bind(id(sub_id)?)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(submission).transpose()
    }

    /// Reads a public submission owned by the authenticated tenant and user.
    ///
    /// # Errors
    /// Fails on a malformed ID or database error.
    pub async fn get_owned_submission(
        &self,
        sub_id: &str,
        tenant: Uuid,
        user: Uuid,
    ) -> Result<Option<Submission>> {
        let mut tx = self.caller_tx(tenant, user).await?;
        let sql = format!("{GET_SUBMISSION} AND tenant_id = $2 AND user_id = $3");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id(sub_id)?)
            .bind(tenant)
            .bind(user)
            .fetch_optional(&mut *tx)
            .await?;
        tx.commit().await?;
        row.as_ref().map(submission).transpose()
    }

    /// The idempotency principal that created a submission: its user, or the API key's id.
    ///
    /// # Errors
    /// Fails on a malformed id or a database read error.
    pub async fn submission_principal(&self, sub_id: &str) -> Result<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT principal_id FROM submissions WHERE id = $1")
                .bind(id(sub_id)?)
                .fetch_optional(&self.pool)
                .await?
                .flatten(),
        )
    }

    /// Hard-deletes a submission and its test results in one transaction.
    ///
    /// # Errors
    /// Fails on a malformed id or a database error.
    pub async fn delete_submission(&self, sub_id: &str) -> Result<bool> {
        let sid = id(sub_id)?;
        let mut tx = self.pool.begin().await?;
        sqlx::query("DELETE FROM submission_test_results WHERE submission_id = $1")
            .bind(sid)
            .execute(&mut *tx)
            .await?;
        let n = sqlx::query("DELETE FROM submissions WHERE id = $1")
            .bind(sid)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        tx.commit().await?;
        Ok(n > 0)
    }

    /// Moves a non-terminal submission to `status`. False when it is missing or terminal.
    ///
    /// # Errors
    /// Fails on a malformed id or a database error.
    pub async fn set_status(&self, sub_id: &str, status: Status) -> Result<bool> {
        let n = sqlx::query(
            "UPDATE submissions SET status = $2, updated_at = now() \
             WHERE id = $1 AND status NOT IN ('completed', 'failed')",
        )
        .bind(id(sub_id)?)
        .bind(wire(status)?)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(n > 0)
    }

    /// # Errors
    /// See [`Db::set_status`].
    pub async fn set_running(&self, sub_id: &str) -> Result<bool> {
        self.set_status(sub_id, Status::Running).await
    }

    /// Claims a queued job or takes over a job whose previous worker lease expired.
    ///
    /// # Errors
    /// Fails on an invalid ID or a database write error.
    pub async fn claim_execution(&self, sub_id: &str, owner: &str) -> Result<bool> {
        let result = sqlx::query(
            "UPDATE submissions
             SET status = 'running', execution_owner = $2, execution_lease_until = now() + interval '45 seconds',
                 execution_attempts = execution_attempts + 1, updated_at = now()
             WHERE id = $1 AND status NOT IN ('completed', 'failed')
               AND NOT EXISTS (SELECT 1 FROM execution_job_payloads p WHERE p.submission_id = submissions.id AND p.work_units > 0)
               AND (execution_lease_until IS NULL OR execution_lease_until <= now())
               AND (status <> 'queued' OR NOT EXISTS (
                   SELECT 1 FROM execution_job_payloads p WHERE p.submission_id = submissions.id
                     AND p.expires_at_ms <= (extract(epoch FROM now()) * 1000)::bigint
               ))
               AND (execution_attempts < 5 OR NOT EXISTS (
                   SELECT 1 FROM execution_job_payloads p WHERE p.submission_id = submissions.id
               ))",
        )
        .bind(id(sub_id)?)
        .bind(id(owner)?)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    pub(crate) async fn lease_scheduled_on(
        conn: &mut PgConnection,
        id: Uuid,
        owner: Uuid,
    ) -> Result<Submission> {
        sqlx::query(
            "UPDATE submissions SET status = 'running', execution_owner = $2,
                 execution_lease_until = now() + interval '45 seconds',
                 execution_attempts = execution_attempts + 1, updated_at = now() WHERE id = $1",
        )
        .bind(id)
        .bind(owner)
        .execute(&mut *conn)
        .await?;
        let row = sqlx::query(GET_SUBMISSION).bind(id).fetch_one(conn).await?;
        submission(&row)
    }

    /// Updates an attempt's state and extends its lease while it owns the job.
    ///
    /// # Errors
    /// Fails on an invalid ID, status or database write error.
    pub async fn update_execution(
        &self,
        sub_id: &str,
        owner: &str,
        status: Option<Status>,
    ) -> Result<bool> {
        let result = sqlx::query(
            "UPDATE submissions SET status = COALESCE($3, status),
                 execution_lease_until = now() + interval '45 seconds', updated_at = now()
             WHERE id = $1 AND execution_owner = $2 AND execution_lease_until > now()
               AND status NOT IN ('completed', 'failed')",
        )
        .bind(id(sub_id)?)
        .bind(id(owner)?)
        .bind(status.map(wire).transpose()?)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Bumps `updated_at` so the orphan reaper does not re-enqueue a live job.
    ///
    /// # Errors
    /// Fails on a malformed id or a database error.
    pub async fn touch_submission(&self, sub_id: &str) -> Result<()> {
        sqlx::query("UPDATE submissions SET updated_at = now() WHERE id = $1")
            .bind(id(sub_id)?)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Claims a stale queued submission for the orphan reaper: bumps `updated_at` only while the
    /// row is still `queued` and still stale, so a worker that claimed it meanwhile, or another
    /// reaper pass, wins and this returns false.
    ///
    /// # Errors
    /// Fails on a malformed id or a database error.
    pub async fn claim_orphan(&self, sub_id: &str) -> Result<bool> {
        let n = sqlx::query(
            "UPDATE submissions SET updated_at = now() \
             WHERE id = $1 AND status = 'queued' AND updated_at < now() - interval '2 minutes'",
        )
        .bind(id(sub_id)?)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(n > 0)
    }

    /// Writes the results and the terminal state in one transaction. Redelivery is a
    /// no-op: results conflict on `(submission_id, test_index)` and the update only
    /// touches non-terminal rows. Returns true when this call finished the submission, false
    /// when it was already terminal (nothing is written then).
    ///
    /// # Errors
    /// Fails on a malformed id or a database error; nothing is written then.
    pub async fn finish_with_results(
        &self,
        sub_id: &str,
        verdict: Verdict,
        results: &[TestResult],
    ) -> Result<bool> {
        self.finish_execution(sub_id, None, verdict, results).await
    }

    /// Commits results only for the current execution owner when an owner is provided.
    ///
    /// # Errors
    /// Fails on an invalid ID or an error persisting the result transaction.
    pub async fn finish_execution(
        &self,
        sub_id: &str,
        owner: Option<&str>,
        verdict: Verdict,
        results: &[TestResult],
    ) -> Result<bool> {
        self.finish_execution_with_event(sub_id, owner, verdict, results, None)
            .await
    }

    /// Commits the winning attempt and its full terminal event together.
    ///
    /// # Errors
    /// Fails if PostgreSQL cannot commit the results and terminal notification.
    pub async fn finish_execution_with_event(
        &self,
        sub_id: &str,
        owner: Option<&str>,
        verdict: Verdict,
        results: &[TestResult],
        event: Option<&Event>,
    ) -> Result<bool> {
        let sid = id(sub_id)?;
        let passed = results
            .iter()
            .filter(|r| r.verdict == Verdict::Accepted)
            .count();
        let cpu: i64 = results.iter().map(|r| r.cpu_time_ns).sum();
        let peak = results.iter().map(|r| r.memory_bytes).max().unwrap_or(0);
        let count =
            i32::try_from(results.len()).map_err(|_| Error::Value("too many results".into()))?;
        let passed = i32::try_from(passed).map_err(|_| Error::Value("too many results".into()))?;
        let mut tx = self.pool.begin().await?;
        let finished = sqlx::query(
            "UPDATE submissions SET status = 'completed', verdict = $2, compile_stderr = '', \
             cpu_time_ns = $3, memory_bytes = $4, test_count = $5, tests_passed = $6, \
             updated_at = now() WHERE id = $1 AND status NOT IN ('completed', 'failed') \
             AND ($7::uuid IS NULL OR (execution_owner = $7 AND execution_lease_until > now()))",
        )
        .bind(sid)
        .bind(wire(verdict)?)
        .bind(cpu)
        .bind(peak)
        .bind(count)
        .bind(passed)
        .bind(opt_id(owner)?)
        .execute(&mut *tx)
        .await?
        .rows_affected()
            > 0;
        if !finished {
            return Ok(false);
        }
        if !results.is_empty() {
            let verdicts = results
                .iter()
                .map(|r| wire(r.verdict))
                .collect::<Result<Vec<_>>>()?;
            sqlx::query(
                "INSERT INTO submission_test_results \
                 (submission_id, test_index, verdict, cpu_time_ns, memory_bytes, \
                  stdout_preview, stderr_preview) \
                 SELECT $1, * FROM UNNEST($2::int[], $3::text[], $4::bigint[], $5::bigint[], \
                                          $6::text[], $7::text[]) \
                 ON CONFLICT (submission_id, test_index) DO NOTHING",
            )
            .bind(sid)
            .bind(results.iter().map(|r| r.test_index).collect::<Vec<_>>())
            .bind(verdicts)
            .bind(results.iter().map(|r| r.cpu_time_ns).collect::<Vec<_>>())
            .bind(results.iter().map(|r| r.memory_bytes).collect::<Vec<_>>())
            .bind(
                results
                    .iter()
                    .map(|r| preview(&r.stdout_preview, PREVIEW_BYTES))
                    .collect::<Vec<_>>(),
            )
            .bind(
                results
                    .iter()
                    .map(|r| preview(&r.stderr_preview, PREVIEW_BYTES))
                    .collect::<Vec<_>>(),
            )
            .execute(&mut *tx)
            .await?;
        }
        if let Some(event) = event {
            sqlx::query(
                "UPDATE execution_terminal_deliveries SET event = $2 WHERE submission_id = $1",
            )
            .bind(sid)
            .bind(event.to_json())
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(finished)
    }

    /// Marks a non-terminal submission failed with `verdict` and `compile_stderr`
    /// (truncated to 4096 bytes). False when it was already terminal.
    ///
    /// # Errors
    /// Fails on a malformed id or a database error.
    pub async fn fail_submission(
        &self,
        sub_id: &str,
        verdict: Verdict,
        stderr: &str,
    ) -> Result<bool> {
        self.fail_execution(sub_id, None, false, verdict, stderr)
            .await
    }

    /// Returns a running attempt to the queue after a transient failure, so the durable
    /// dispatcher or the Redis reclaimer hands it to a worker again. False when the attempt is
    /// no longer ours, is terminal, or has used its attempt budget.
    ///
    /// # Errors
    /// Fails on an invalid ID or a database write error.
    pub async fn release_execution(&self, sub_id: &str, owner: &str) -> Result<bool> {
        let n = sqlx::query(
            "UPDATE submissions SET status = 'queued', execution_owner = NULL, \
             execution_lease_until = NULL, updated_at = now() \
             WHERE id = $1 AND execution_owner = $2 AND status IN ('running', 'compiling') \
               AND execution_attempts < 5",
        )
        .bind(id(sub_id)?)
        .bind(id(owner)?)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(n > 0)
    }

    /// Records a failed execution, optionally restricted to its claim or the queued state.
    ///
    /// # Errors
    /// Fails on an invalid ID or a database write error.
    pub async fn fail_execution(
        &self,
        sub_id: &str,
        owner: Option<&str>,
        queued_only: bool,
        verdict: Verdict,
        stderr: &str,
    ) -> Result<bool> {
        let n = sqlx::query(
            "UPDATE submissions SET status = 'failed', verdict = $2, compile_stderr = $3, \
             cpu_time_ns = 0, memory_bytes = 0, test_count = 0, tests_passed = 0, \
             updated_at = now() WHERE id = $1 AND status NOT IN ('completed', 'failed') \
             AND ($4::uuid IS NULL OR (execution_owner = $4 AND execution_lease_until > now())) \
             AND (NOT $5 OR status = 'queued')",
        )
        .bind(id(sub_id)?)
        .bind(wire(verdict)?)
        .bind(preview(stderr, 4096))
        .bind(opt_id(owner)?)
        .bind(queued_only)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(n > 0)
    }

    /// Recovers a legacy pre-migration submission whose lease or queue expiry has elapsed
    /// and that has no durable execution payload.
    pub async fn fail_expired_legacy(
        &self,
        sub_id: &str,
        verdict: Verdict,
        stderr: &str,
    ) -> Result<bool> {
        let n: i64 = sqlx::query_scalar(
            "WITH failed AS (
                UPDATE submissions s SET status = 'failed', verdict = $2,
                 compile_stderr = $3, cpu_time_ns = 0, memory_bytes = 0,
                 test_count = 0, tests_passed = 0, updated_at = now()
                 WHERE s.id = $1 AND s.status NOT IN ('completed', 'failed')
                   AND NOT EXISTS (
                       SELECT 1 FROM execution_job_payloads p WHERE p.submission_id = s.id
                   )
                   AND (
                       s.status = 'queued'
                       OR (
                           s.status IN ('running', 'compiling')
                           AND COALESCE(s.execution_lease_until, s.updated_at + interval '45 seconds') <= now()
                       )
                   )
                 RETURNING s.id, s.updated_at
             ),
             delivered AS (
                INSERT INTO execution_terminal_deliveries (submission_id, event, next_attempt_at)
                SELECT f.id, convert_to(jsonb_build_object(
                    'id', f.id::text || ':verdict', 'job_id', f.id::text,
                    'type', 'VERDICT', 'ts', (extract(epoch FROM f.updated_at) * 1000)::bigint,
                    'data', jsonb_build_object('verdict', $2, 'compile_stderr', $3)
                )::text, 'UTF8'), now()
                FROM failed f
                ON CONFLICT (submission_id) DO NOTHING
                RETURNING submission_id
             )
             SELECT count(*) FROM delivered",
        )
        .bind(id(sub_id)?)
        .bind(wire(verdict)?)
        .bind(preview(stderr, 4096))
        .fetch_one(&self.pool)
        .await?;
        Ok(n > 0)
    }

    /// Test results ordered by index. Fields the table does not store come back zeroed.
    ///
    /// # Errors
    /// Fails on a malformed id or a database error.
    pub async fn get_test_results(&self, sub_id: &str) -> Result<Vec<TestResult>> {
        let mut conn = self.pool.acquire().await?;
        Self::read_test_results(&mut conn, id(sub_id)?, None).await
    }

    /// Reads results in the authenticated caller's tenant transaction.
    ///
    /// # Errors
    /// Fails on a malformed ID or database error.
    pub async fn get_owned_test_results(
        &self,
        sub_id: &str,
        tenant: Uuid,
        user: Uuid,
    ) -> Result<Vec<TestResult>> {
        let mut tx = self.caller_tx(tenant, user).await?;
        let results = Self::read_test_results(&mut tx, id(sub_id)?, Some((tenant, user))).await?;
        tx.commit().await?;
        Ok(results)
    }

    async fn read_test_results(
        conn: &mut PgConnection,
        sub_id: Uuid,
        owner: Option<(Uuid, Uuid)>,
    ) -> Result<Vec<TestResult>> {
        let rows = sqlx::query(
            "SELECT test_index, verdict, cpu_time_ns, memory_bytes, stdout_preview, \
             stderr_preview FROM submission_test_results \
             WHERE submission_id = $1
               AND ($2::uuid IS NULL OR EXISTS (
                 SELECT 1 FROM submissions WHERE id = $1 AND tenant_id = $2 AND user_id = $3
               )) ORDER BY test_index",
        )
        .bind(sub_id)
        .bind(owner.map(|(tenant, _)| tenant))
        .bind(owner.map(|(_, user)| user))
        .fetch_all(conn)
        .await?;
        rows.iter()
            .map(|r| {
                Ok(TestResult {
                    test_index: r.try_get("test_index")?,
                    verdict: unwire(r.try_get("verdict")?)?,
                    cpu_time_ns: r.try_get::<Option<i64>, _>("cpu_time_ns")?.unwrap_or(0),
                    memory_bytes: r.try_get::<Option<i64>, _>("memory_bytes")?.unwrap_or(0),
                    run_time_ns: 0,
                    exit_status: 0,
                    sandbox_status: String::new(),
                    message: String::new(),
                    stdout_preview: r
                        .try_get::<Option<String>, _>("stdout_preview")?
                        .unwrap_or_default(),
                    stderr_preview: r
                        .try_get::<Option<String>, _>("stderr_preview")?
                        .unwrap_or_default(),
                })
            })
            .collect()
    }

    /// Queued submissions untouched for over two minutes (oldest first, at most 100).
    ///
    /// # Errors
    /// Fails on a database error.
    pub async fn orphaned_submissions(&self) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar(
            "SELECT id::text FROM submissions \
             WHERE status = 'queued' AND updated_at < now() - interval '2 minutes' \
             AND NOT EXISTS (SELECT 1 FROM execution_job_payloads WHERE submission_id = submissions.id) \
             ORDER BY updated_at LIMIT 100",
        )
        .fetch_all(&self.pool)
        .await?)
    }

    /// Cancels a queued submission. False when it is missing or no longer queued.
    ///
    /// # Errors
    /// Fails on a malformed id or a database error.
    pub async fn cancel_submission(&self, sub_id: &str) -> Result<bool> {
        let mut conn = self.pool.acquire().await?;
        Self::cancel_on(&mut conn, id(sub_id)?, None).await
    }

    /// Cancels queued execution under the caller's tenant scope.
    ///
    /// # Errors
    /// Fails on a malformed ID or database error.
    pub async fn cancel_owned_submission(
        &self,
        sub_id: &str,
        tenant: Uuid,
        user: Uuid,
    ) -> Result<bool> {
        let mut tx = self.caller_tx(tenant, user).await?;
        let cancelled = Self::cancel_on(&mut tx, id(sub_id)?, Some((tenant, user))).await?;
        tx.commit().await?;
        Ok(cancelled)
    }

    async fn cancel_on(
        conn: &mut PgConnection,
        sub_id: Uuid,
        owner: Option<(Uuid, Uuid)>,
    ) -> Result<bool> {
        let n = sqlx::query(
            "UPDATE submissions SET status = 'failed', verdict = 'cancelled', updated_at = now() \
             WHERE id = $1 AND status = 'queued'
               AND ($2::uuid IS NULL OR (tenant_id = $2 AND user_id = $3))",
        )
        .bind(sub_id)
        .bind(owner.map(|(tenant, _)| tenant))
        .bind(owner.map(|(_, user)| user))
        .execute(conn)
        .await?
        .rows_affected();
        Ok(n > 0)
    }

    /// True only for the call that first records webhook delivery (atomic).
    ///
    /// # Errors
    /// Fails on a malformed id or a database error.
    pub async fn mark_webhook_delivered(&self, sub_id: &str) -> Result<bool> {
        let n = sqlx::query(
            "UPDATE submissions SET webhook_delivered_at = now() \
             WHERE id = $1 AND webhook_delivered_at IS NULL
               AND NOT EXISTS (SELECT 1 FROM execution_terminal_deliveries WHERE submission_id = $1)",
        )
        .bind(id(sub_id)?)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(n > 0)
    }
}
