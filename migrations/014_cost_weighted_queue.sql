ALTER TABLE execution_job_payloads
    ADD COLUMN work_units integer NOT NULL DEFAULT 0 CHECK (work_units >= 0),
    ADD COLUMN tier_weight integer NOT NULL DEFAULT 1 CHECK (tier_weight > 0);

GRANT SELECT (work_units) ON execution_job_payloads TO aether_exec_gateway;

CREATE INDEX execution_scheduled_tier ON execution_job_payloads (stream, submission_id)
    WHERE work_units > 0;

CREATE TABLE execution_tier_service (
    stream text PRIMARY KEY,
    finish bigint NOT NULL
);

GRANT SELECT, INSERT, UPDATE ON execution_tier_service TO aether_exec_worker;

CREATE FUNCTION execution_backlog_units(tier text) RETURNS bigint
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT COALESCE(sum(work_units), 0) FROM public.execution_job_payloads WHERE stream = tier
$$;

REVOKE ALL ON FUNCTION execution_backlog_units(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION execution_backlog_units(text) TO aether_exec_gateway;
