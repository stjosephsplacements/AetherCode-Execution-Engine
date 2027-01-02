ALTER TABLE submissions
    ADD COLUMN stream_token_hash bytea,
    ADD COLUMN execution_owner uuid,
    ADD COLUMN execution_lease_until timestamptz,
    ADD COLUMN execution_attempts integer NOT NULL DEFAULT 0;

CREATE TABLE execution_job_payloads (
    submission_id uuid PRIMARY KEY REFERENCES submissions(id) ON DELETE CASCADE,
    payload bytea NOT NULL,
    callback bytea,
    stream text NOT NULL,
    expires_at_ms bigint NOT NULL,
    next_dispatch_at timestamptz NOT NULL DEFAULT (now() + interval '30 seconds')
);

CREATE INDEX execution_job_dispatch_due ON execution_job_payloads (next_dispatch_at);

CREATE TABLE execution_terminal_deliveries (
    submission_id uuid PRIMARY KEY REFERENCES submissions(id) ON DELETE CASCADE,
    event bytea NOT NULL,
    callback bytea,
    published_at timestamptz,
    next_attempt_at timestamptz NOT NULL DEFAULT (now() + interval '5 seconds'),
    callback_attempts integer NOT NULL DEFAULT 0
);

CREATE INDEX execution_terminal_delivery_due ON execution_terminal_deliveries (next_attempt_at)
    WHERE published_at IS NULL OR callback IS NOT NULL;

CREATE FUNCTION record_terminal_execution() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    INSERT INTO public.execution_terminal_deliveries (submission_id, event, callback)
    SELECT NEW.id, convert_to(jsonb_build_object(
        'id', NEW.id::text || ':verdict', 'job_id', NEW.id::text, 'type', 'VERDICT',
        'ts', (extract(epoch FROM NEW.updated_at) * 1000)::bigint,
        'data', jsonb_build_object(
            'verdict', NEW.verdict, 'compile_stderr', NEW.compile_stderr,
            'test_count', NEW.test_count, 'tests_passed', NEW.tests_passed,
            'cpu_time_ns', NEW.cpu_time_ns, 'memory_bytes', NEW.memory_bytes
        )
    )::text, 'UTF8'), p.callback
    FROM public.execution_job_payloads p
    WHERE p.submission_id = NEW.id;

    DELETE FROM public.execution_job_payloads WHERE submission_id = NEW.id;
    RETURN NEW;
END;
$$;

REVOKE ALL ON FUNCTION record_terminal_execution() FROM PUBLIC;

CREATE TRIGGER record_terminal_execution
    AFTER UPDATE OF status ON submissions
    FOR EACH ROW
    WHEN (OLD.status NOT IN ('completed', 'failed') AND NEW.status IN ('completed', 'failed'))
    EXECUTE FUNCTION record_terminal_execution();
