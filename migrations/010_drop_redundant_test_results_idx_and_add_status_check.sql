-- Drop redundant non-unique index (covered by submission_test_results_submission_id_test_index_key)
-- and enforce valid submission status values at the database layer.
DROP INDEX CONCURRENTLY IF EXISTS public.idx_test_results_submission;

ALTER TABLE public.submissions
    ADD CONSTRAINT submissions_status_check
    CHECK (status IN ('queued', 'compiling', 'running', 'completed', 'failed')) NOT VALID;

ALTER TABLE public.submissions
    VALIDATE CONSTRAINT submissions_status_check;
