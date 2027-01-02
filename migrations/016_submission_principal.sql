-- Idempotency keyed by principal, not by user id.
--
-- The unique index was (tenant_id, user_id, idempotency_key), and an API-key caller has no
-- user id: PostgreSQL treats NULLs as distinct and `user_id = NULL` is never true, so a
-- duplicate POST from the platform inserted a second submission and ran the unit twice.
--
-- principal_id is the identity's user id when there is one and a stable id derived from the
-- API key when there is not, so one index and one lookup cover both.
ALTER TABLE submissions ADD COLUMN IF NOT EXISTS principal_id text;

UPDATE submissions
   SET principal_id = user_id::text
 WHERE user_id IS NOT NULL
   AND principal_id IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS submissions_idempotency_principal
    ON submissions (tenant_id, principal_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL AND principal_id IS NOT NULL;
