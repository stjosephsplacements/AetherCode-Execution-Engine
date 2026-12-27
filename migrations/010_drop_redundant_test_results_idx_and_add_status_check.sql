-- Drop redundant non-unique index (covered by submission_test_results_submission_id_test_index_key)
-- and enforce valid submission status values at the database layer.
-- No CONCURRENTLY: both runners apply a migration inside a transaction, where PostgreSQL refuses it.
DROP INDEX IF EXISTS public.idx_test_results_submission;

ALTER TABLE public.submissions DROP CONSTRAINT IF EXISTS submissions_status_check;
ALTER TABLE public.submissions
    ADD CONSTRAINT submissions_status_check
    CHECK (status IN ('queued', 'compiling', 'running', 'completed', 'failed'));
