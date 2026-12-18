CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_submissions_user_id
    ON public.submissions (user_id);
