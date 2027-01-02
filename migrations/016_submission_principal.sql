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

-- One definition of a duplicate. The old index is scoped by user_id, which no API-key
-- caller has, and leaving it in place would let a future change work against the narrower
-- index and half-succeed.
--
-- Deploy note: a pod running a build older than this migration uses the dropped index as its
-- ON CONFLICT target and will fail idempotent inserts until it is replaced. Roll the fleet
-- rather than adding one new pod at a time.
DROP INDEX IF EXISTS idx_submissions_idempotency_v2;
DROP INDEX IF EXISTS idx_submissions_idempotency;
