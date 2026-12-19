-- Allow 'compiling' status written by ae-worker before running compiled submissions.
ALTER TABLE public.submissions
    DROP CONSTRAINT IF EXISTS submissions_status_check;

ALTER TABLE public.submissions
    ADD CONSTRAINT submissions_status_check
    CHECK (status IN ('queued', 'compiling', 'running', 'completed', 'failed')) NOT VALID;

ALTER TABLE public.submissions
    VALIDATE CONSTRAINT submissions_status_check;
