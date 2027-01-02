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

-- idx_submissions_idempotency_v2 is deliberately NOT dropped, although one definition of a
-- duplicate would be cleaner. The Go engine is still the documented rollback path and its
-- idempotent insert names that index as its ON CONFLICT target; dropping it makes every Go
-- idempotent insert fail with "no unique or exclusion constraint matching the ON CONFLICT
-- specification" (SQLSTATE 42P10), which the CI database tests caught. Removing it means
-- either porting the principal to the Go engine or retiring it; until then both indexes stay
-- and only the new one is used by this engine.
--
-- Known difference on a rollback to the Go engine: an API-key caller loses the idempotency
-- fix and the key's read grant, because Go derives the scope from user_id. That is exactly
-- the state production was in before this migration, so a rollback is survivable rather than
-- a regression.
