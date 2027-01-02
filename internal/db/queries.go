package db

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/eventlog"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/model"
)

func InsertSubmission(ctx context.Context, pool *pgxpool.Pool, sub *model.Submission) error {
	_, err := pool.Exec(ctx, `
		INSERT INTO submissions (id, tenant_id, user_id, idempotency_key,
		                         language, source_code, status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, now(), now())`,
		sub.ID, sub.TenantID, sub.UserID, sub.IdempotencyKey,
		sub.Language, sub.SourceCode, sub.Status)
	if err != nil {
		return fmt.Errorf("db: insert submission: %w", err)
	}
	return nil
}

// AcceptExecution commits the input and credential together with its submission.
func AcceptExecution(ctx context.Context, pool *pgxpool.Pool, sub *model.Submission,
	payload, callback []byte, stream string, expiresAt int64, token string) (uuid.UUID, bool, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return uuid.Nil, false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	tag, err := tx.Exec(ctx, `
		INSERT INTO submissions (id, tenant_id, user_id, idempotency_key, language, source_code, status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, now(), now())
		ON CONFLICT (tenant_id, user_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING`,
		sub.ID, sub.TenantID, sub.UserID, sub.IdempotencyKey, sub.Language, sub.SourceCode, sub.Status)
	if err != nil {
		return uuid.Nil, false, err
	}
	if tag.RowsAffected() == 0 {
		var existing uuid.UUID
		err = tx.QueryRow(ctx, `SELECT id FROM submissions WHERE tenant_id = $1 AND user_id = $2 AND idempotency_key = $3`,
			sub.TenantID, sub.UserID, sub.IdempotencyKey).Scan(&existing)
		return existing, false, err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO execution_job_payloads (submission_id, payload, callback, stream, expires_at_ms)
		VALUES ($1, $2, $3, $4, $5)`, sub.ID, payload, callback, stream, expiresAt); err != nil {
		return uuid.Nil, false, err
	}
	if _, err := tx.Exec(ctx, "UPDATE submissions SET stream_token_hash = sha256($2::bytea) WHERE id = $1",
		sub.ID, []byte(token)); err != nil {
		return uuid.Nil, false, err
	}
	return sub.ID, true, tx.Commit(ctx)
}

func ExecutionPayload(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID) ([]byte, error) {
	var payload []byte
	err := pool.QueryRow(ctx, "SELECT payload FROM execution_job_payloads WHERE submission_id = $1", id).Scan(&payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return payload, err
}

func VerifyExecutionToken(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID, token string) bool {
	var valid bool
	err := pool.QueryRow(ctx, `
		SELECT stream_token_hash = sha256($2::bytea) AND created_at > now() - interval '30 minutes'
		FROM submissions WHERE id = $1 AND stream_token_hash IS NOT NULL`, id, []byte(token)).Scan(&valid)
	return err == nil && valid
}

type Dispatch struct {
	ID     string
	Stream string
}

// DueDispatches reserves notifications for queued jobs and expired worker leases.
func DueDispatches(ctx context.Context, pool *pgxpool.Pool) ([]Dispatch, error) {
	if _, err := pool.Exec(ctx, `
		WITH exhausted AS (
			SELECT s.id FROM submissions s JOIN execution_job_payloads p ON p.submission_id = s.id
			WHERE (s.status = 'queued' AND p.expires_at_ms <= (extract(epoch FROM now()) * 1000)::bigint)
			   OR (s.status IN ('running', 'compiling') AND s.execution_attempts >= 5 AND s.execution_lease_until <= now())
			ORDER BY s.updated_at LIMIT 100 FOR UPDATE OF s SKIP LOCKED
		)
		UPDATE submissions s SET status = 'failed', verdict = 'internal_error',
			compile_stderr = 'job expired or execution retry limit exceeded', updated_at = now()
		FROM exhausted WHERE exhausted.id = s.id`); err != nil {
		return nil, err
	}
	rows, err := pool.Query(ctx, `
		WITH due AS (
			SELECT p.submission_id FROM execution_job_payloads p JOIN submissions s ON p.submission_id = s.id
			WHERE p.work_units = 0 AND p.next_dispatch_at <= now() AND (
				s.status = 'queued' OR (s.status IN ('running', 'compiling') AND s.execution_lease_until <= now())
			)
			ORDER BY p.next_dispatch_at LIMIT 100 FOR UPDATE OF p SKIP LOCKED
		)
		UPDATE execution_job_payloads p SET next_dispatch_at = now() + interval '30 seconds'
		FROM due WHERE p.submission_id = due.submission_id RETURNING p.submission_id::text, p.stream`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Dispatch])
}

// InsertSubmissionIdempotent attempts an insert; if the idempotency key already exists,
// it returns the existing submission's ID and isNew=false.
func InsertSubmissionIdempotent(ctx context.Context, pool *pgxpool.Pool, sub *model.Submission) (uuid.UUID, bool, error) {
	var insertedID *uuid.UUID
	err := pool.QueryRow(ctx, `
		INSERT INTO submissions (id, tenant_id, user_id, idempotency_key,
		                         language, source_code, status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, now(), now())
		ON CONFLICT (tenant_id, user_id, idempotency_key) WHERE idempotency_key IS NOT NULL
		DO NOTHING
		RETURNING id`,
		sub.ID, sub.TenantID, sub.UserID, sub.IdempotencyKey,
		sub.Language, sub.SourceCode, sub.Status).Scan(&insertedID)

	if err == pgx.ErrNoRows {
		// Conflict: fetch the existing submission's ID
		var existingID uuid.UUID
		err2 := pool.QueryRow(ctx, `
			SELECT id FROM submissions
			WHERE tenant_id = $1 AND user_id = $2 AND idempotency_key = $3`,
			sub.TenantID, sub.UserID, sub.IdempotencyKey).Scan(&existingID)
		if err2 != nil {
			return uuid.Nil, false, fmt.Errorf("db: idempotent lookup: %w", err2)
		}
		return existingID, false, nil
	}
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("db: idempotent insert: %w", err)
	}
	return *insertedID, true, nil
}

const submissionSelect = `
		SELECT id, tenant_id, user_id, idempotency_key,
		       language, source_code, status, verdict,
		       compile_stderr, cpu_time_ns, memory_bytes,
		       test_count, tests_passed, created_at, updated_at
		FROM submissions WHERE id = $1`

func GetSubmission(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID) (*model.Submission, error) {
	return scanSubmission(pool.QueryRow(ctx, submissionSelect, id))
}

func CallerTransaction(ctx context.Context, pool *pgxpool.Pool, tenant, user uuid.UUID) (pgx.Tx, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, "SELECT set_config('app.tenant_id', $1, true), set_config('app.user_id', $2, true)", tenant.String(), user.String()); err != nil {
		_ = tx.Rollback(ctx)
		return nil, err
	}
	return tx, nil
}

func GetOwnedSubmission(ctx context.Context, pool *pgxpool.Pool, id, tenant, user uuid.UUID) (*model.Submission, error) {
	tx, err := CallerTransaction(ctx, pool, tenant, user)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	sub, err := scanSubmission(tx.QueryRow(ctx, submissionSelect+" AND tenant_id = $2 AND user_id = $3", id, tenant, user))
	if err != nil {
		return nil, err
	}
	return sub, tx.Commit(ctx)
}

func scanSubmission(row pgx.Row) (*model.Submission, error) {
	var sub model.Submission
	var verdict, compileStderr *string
	var cpuTimeNs, memoryBytes *int64
	var testCount, testsPassed *int
	err := row.Scan(
		&sub.ID, &sub.TenantID, &sub.UserID, &sub.IdempotencyKey,
		&sub.Language, &sub.SourceCode, &sub.Status, &verdict,
		&compileStderr, &cpuTimeNs, &memoryBytes,
		&testCount, &testsPassed, &sub.CreatedAt, &sub.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("db: get submission: %w", err)
	}
	if verdict != nil {
		sub.Verdict = model.Verdict(*verdict)
	}
	if compileStderr != nil {
		sub.CompileStderr = *compileStderr
	}
	if cpuTimeNs != nil {
		sub.CPUTimeNs = *cpuTimeNs
	}
	if memoryBytes != nil {
		sub.MemoryBytes = *memoryBytes
	}
	if testCount != nil {
		sub.TestCount = *testCount
	}
	if testsPassed != nil {
		sub.TestsPassed = *testsPassed
	}
	return &sub, nil
}

// ClaimSubmission reserves the work for this attempt while its lease remains live.
func ClaimSubmission(ctx context.Context, pool *pgxpool.Pool, id, owner uuid.UUID) (bool, error) {
	tag, err := pool.Exec(ctx, `
        UPDATE submissions SET status = $2, updated_at = now(), execution_owner = $3,
            execution_lease_until = now() + interval '45 seconds',
            execution_attempts = execution_attempts + 1
        WHERE id = $1 AND status NOT IN ('completed', 'failed')
          AND (execution_lease_until IS NULL OR execution_lease_until <= now())
		  AND NOT EXISTS (
		      SELECT 1 FROM execution_job_payloads p WHERE p.submission_id = submissions.id
		      AND (p.work_units > 0 OR submissions.execution_attempts >= 5 OR
		           (submissions.status = 'queued' AND p.expires_at_ms <= (extract(epoch FROM now()) * 1000)::bigint))
		  )`,
		id, model.StatusRunning, owner)
	return tag.RowsAffected() != 0, err
}

func optionalOwner(owners []uuid.UUID) *uuid.UUID {
	if len(owners) != 0 {
		return &owners[0]
	}
	return nil
}

func UpdateSubmissionStatus(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID, status model.Status, owner ...uuid.UUID) error {
	tag, err := pool.Exec(ctx, `
        UPDATE submissions SET status = $2, updated_at = now()
        WHERE id = $1 AND status NOT IN ('completed', 'failed')
          AND ($3::uuid IS NULL OR (execution_owner = $3 AND execution_lease_until > now()))`,
		id, status, optionalOwner(owner))
	if err != nil {
		return fmt.Errorf("db: update status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: already terminal or lease lost: %s", id)
	}
	return nil
}

func RenewExecution(ctx context.Context, pool *pgxpool.Pool, id, owner uuid.UUID) (bool, error) {
	tag, err := pool.Exec(ctx, `
        UPDATE submissions SET execution_lease_until = now() + interval '45 seconds', updated_at = now()
        WHERE id = $1 AND execution_owner = $2 AND execution_lease_until > now()
          AND status NOT IN ('completed', 'failed')`, id, owner)
	return tag.RowsAffected() != 0, err
}

// TouchSubmissionUpdatedAt bumps updated_at without changing status.
// Used by the orphan reaper after re-enqueue to prevent tight re-enqueue loops.
func TouchSubmissionUpdatedAt(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID) error {
	_, err := pool.Exec(ctx, `UPDATE submissions SET updated_at = now() WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("db: touch updated_at: %w", err)
	}
	return nil
}

func UpdateSubmissionVerdict(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID,
	status model.Status, verdict model.Verdict, compileStderr string,
	cpuTimeNs, memoryBytes int64, testCount, testsPassed int, owner ...uuid.UUID) error {
	return updateSubmissionVerdict(ctx, pool, id, status, verdict, compileStderr, cpuTimeNs, memoryBytes, testCount, testsPassed, optionalOwner(owner))
}

type verdictWriter interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func updateSubmissionVerdict(ctx context.Context, writer verdictWriter, id uuid.UUID,
	status model.Status, verdict model.Verdict, compileStderr string,
	cpuTimeNs, memoryBytes int64, testCount, testsPassed int, owner *uuid.UUID) error {
	tag, err := writer.Exec(ctx, `
		UPDATE submissions
		SET status = $2, verdict = $3, compile_stderr = $4,
		    cpu_time_ns = $5, memory_bytes = $6,
		    test_count = $7, tests_passed = $8, updated_at = now()
		WHERE id = $1 AND status NOT IN ('completed', 'failed')
          AND ($9::uuid IS NULL OR (execution_owner = $9 AND execution_lease_until > now()))`,
		id, status, verdict, compileStderr, cpuTimeNs, memoryBytes, testCount, testsPassed, owner)
	if err != nil {
		return fmt.Errorf("db: update verdict: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: verdict already written for %s", id)
	}
	return nil
}

func InsertTestResults(ctx context.Context, pool interface {
	SendBatch(context.Context, *pgx.Batch) pgx.BatchResults
}, submissionID uuid.UUID, results []model.TestResult) error {
	if len(results) == 0 {
		return nil
	}

	batch := &pgx.Batch{}
	for _, r := range results {
		batch.Queue(`
			INSERT INTO submission_test_results
				(submission_id, test_index, verdict, cpu_time_ns, memory_bytes, stdout_preview, stderr_preview)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (submission_id, test_index) DO UPDATE SET
				verdict = EXCLUDED.verdict,
				cpu_time_ns = EXCLUDED.cpu_time_ns,
				memory_bytes = EXCLUDED.memory_bytes,
				stdout_preview = EXCLUDED.stdout_preview,
				stderr_preview = EXCLUDED.stderr_preview`,
			submissionID, r.TestIndex, r.Verdict, r.CPUTimeNs, r.MemoryBytes,
			Truncate(r.StdoutPreview, 256), Truncate(r.StderrPreview, 256))
	}

	br := pool.SendBatch(ctx, batch)
	defer br.Close() //nolint:errcheck // pgx BatchResults.Close() is a no-op that always returns nil

	var firstErr error
	for i := range results {
		if _, err := br.Exec(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("db: insert test result[%d]: %w", i, err)
		}
	}
	return firstErr
}

// GetTestResults fetches all test results for a given submission ordered by test_index.
func GetTestResults(ctx context.Context, pool interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, submissionID uuid.UUID) ([]model.TestResult, error) {
	rows, err := pool.Query(ctx, `
		SELECT test_index, verdict, cpu_time_ns, memory_bytes, stdout_preview, stderr_preview
		FROM submission_test_results
		WHERE submission_id = $1
		ORDER BY test_index ASC`, submissionID)
	if err != nil {
		return nil, fmt.Errorf("db: query test results: %w", err)
	}
	defer rows.Close()

	var results []model.TestResult
	for rows.Next() {
		var r model.TestResult
		var verdict string
		var stdout, stderr *string
		if err := rows.Scan(&r.TestIndex, &verdict, &r.CPUTimeNs, &r.MemoryBytes, &stdout, &stderr); err != nil {
			return nil, fmt.Errorf("db: scan test result: %w", err)
		}
		r.Verdict = model.Verdict(verdict)
		if stdout != nil {
			r.StdoutPreview = *stdout
		}
		if stderr != nil {
			r.StderrPreview = *stderr
		}
		results = append(results, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate test results: %w", err)
	}
	return results, nil
}

// InsertResultsAndVerdict commits test rows only after the guarded terminal update succeeds.
func InsertResultsAndVerdict(ctx context.Context, pool *pgxpool.Pool, submissionID uuid.UUID,
	results []model.TestResult, status model.Status, verdict model.Verdict, compileStderr string,
	cpuTimeNs, memoryBytes int64, testCount, testsPassed int, owner ...uuid.UUID) error {
	return commitExecution(ctx, pool, submissionID, results, status, verdict, compileStderr, cpuTimeNs,
		memoryBytes, testCount, testsPassed, optionalOwner(owner), nil)
}

func FinishExecution(ctx context.Context, pool *pgxpool.Pool, submissionID, owner uuid.UUID,
	results []model.TestResult, verdict model.Verdict, cpuTimeNs, memoryBytes int64, testsPassed int, event eventlog.Event) error {
	return commitExecution(ctx, pool, submissionID, results, model.StatusCompleted, verdict, "",
		cpuTimeNs, memoryBytes, len(results), testsPassed, &owner, &event)
}

func commitExecution(ctx context.Context, pool *pgxpool.Pool, submissionID uuid.UUID,
	results []model.TestResult, status model.Status, verdict model.Verdict, compileStderr string,
	cpuTimeNs, memoryBytes int64, testCount, testsPassed int, owner *uuid.UUID, event *eventlog.Event) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("db: begin verdict transaction: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after a successful commit
	if err := updateSubmissionVerdict(ctx, tx, submissionID, status, verdict, compileStderr,
		cpuTimeNs, memoryBytes, testCount, testsPassed, owner); err != nil {
		return err
	}
	if err := InsertTestResults(ctx, tx, submissionID, results); err != nil {
		return err
	}
	if event != nil {
		if err := updateTerminalEvent(ctx, tx, submissionID, *event); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// OrphanedSubmissions returns submissions stuck in queued state for re-enqueuing.
func OrphanedSubmissions(ctx context.Context, pool *pgxpool.Pool) ([]uuid.UUID, error) {
	rows, err := pool.Query(ctx, `
		SELECT id FROM submissions
		WHERE updated_at < now() - interval '2 minutes'
          AND (status = 'queued' OR (status IN ('compiling', 'running') AND execution_lease_until <= now()))
          AND NOT EXISTS (SELECT 1 FROM execution_job_payloads p WHERE p.submission_id = submissions.id)
		ORDER BY updated_at
		LIMIT 100`)
	if err != nil {
		return nil, fmt.Errorf("db: orphaned submissions: %w", err)
	}
	defer rows.Close()

	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// CancelSubmission transitions a queued submission to failed/cancelled.
// Returns an error if the submission is not found or is already in a terminal state.
func CancelOwnedSubmission(ctx context.Context, pool *pgxpool.Pool, id, tenant, user uuid.UUID) error {
	tx, err := CallerTransaction(ctx, pool, tenant, user)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	tag, err := tx.Exec(ctx, `UPDATE submissions SET status = 'failed', verdict = 'cancelled', updated_at = now()
        WHERE id = $1 AND status = 'queued' AND tenant_id = $2 AND user_id = $3`, id, tenant, user)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return pgx.ErrNoRows
	}
	return tx.Commit(ctx)
}

func CancelSubmission(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID) error {
	tag, err := pool.Exec(ctx, `
		UPDATE submissions SET status = 'failed', verdict = 'cancelled', updated_at = now()
		WHERE id = $1 AND status = 'queued'`, id)
	if err != nil {
		return fmt.Errorf("db: cancel submission: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: submission not cancellable (not found or already terminal): %s", id)
	}
	return nil
}

func Truncate(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	// Walk back to avoid splitting a multi-byte rune
	cut := maxBytes
	for cut > 0 && cut < len(s) && s[cut]>>6 == 0b10 {
		cut--
	}
	return s[:cut]
}
