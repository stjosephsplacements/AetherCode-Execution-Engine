DO $$
DECLARE
    role_name text;
BEGIN
    FOREACH role_name IN ARRAY ARRAY['aether_exec_gateway', 'aether_exec_worker', 'aether_exec_scoped']
    LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN NOBYPASSRLS', role_name);
        END IF;
    END LOOP;
END;
$$;

GRANT USAGE ON SCHEMA public TO aether_exec_gateway, aether_exec_worker, aether_exec_scoped;
GRANT SELECT ON schema_version TO aether_exec_gateway, aether_exec_worker;

GRANT SELECT ON tenants, users TO aether_exec_gateway;
GRANT INSERT (tenant_id, external_subject_id, email, display_name), UPDATE (email) ON users TO aether_exec_gateway;
GRANT INSERT, SELECT ON submissions TO aether_exec_gateway;
GRANT UPDATE (stream_token_hash, status, verdict, updated_at) ON submissions TO aether_exec_gateway;
GRANT INSERT ON execution_job_payloads TO aether_exec_gateway;
GRANT SELECT ON submission_test_results TO aether_exec_gateway;

GRANT SELECT, DELETE ON submissions TO aether_exec_worker;
GRANT UPDATE (status, execution_owner, execution_lease_until, execution_attempts, verdict,
              compile_stderr, cpu_time_ns, memory_bytes, test_count, tests_passed,
              updated_at, webhook_delivered_at)
  ON submissions TO aether_exec_worker;
GRANT SELECT, INSERT, DELETE ON submission_test_results TO aether_exec_worker;
GRANT SELECT, UPDATE (next_dispatch_at) ON execution_job_payloads TO aether_exec_worker;
GRANT SELECT, UPDATE (next_attempt_at, published_at, callback_attempts, callback, event)
  ON execution_terminal_deliveries TO aether_exec_worker;
GRANT SELECT ON submissions, submission_test_results TO aether_exec_scoped;
GRANT UPDATE (status, verdict, updated_at) ON submissions TO aether_exec_scoped;

CREATE POLICY gateway_identity_lookup ON tenants FOR SELECT TO aether_exec_gateway USING (true);
CREATE POLICY gateway_identity_provision ON users TO aether_exec_gateway USING (true) WITH CHECK (true);
CREATE POLICY gateway_service_submissions ON submissions TO aether_exec_gateway USING (true) WITH CHECK (true);
CREATE POLICY gateway_service_results ON submission_test_results FOR SELECT TO aether_exec_gateway USING (true);
CREATE POLICY worker_submissions ON submissions TO aether_exec_worker USING (true) WITH CHECK (true);
CREATE POLICY worker_results ON submission_test_results TO aether_exec_worker USING (true) WITH CHECK (true);

CREATE POLICY scoped_submissions_read ON submissions FOR SELECT TO aether_exec_scoped
    USING (tenant_id::text = current_setting('app.tenant_id', true)
           AND user_id::text = current_setting('app.user_id', true));

CREATE POLICY scoped_submissions_cancel ON submissions FOR UPDATE TO aether_exec_scoped
    USING (tenant_id::text = current_setting('app.tenant_id', true)
           AND user_id::text = current_setting('app.user_id', true) AND status = 'queued')
    WITH CHECK (tenant_id::text = current_setting('app.tenant_id', true)
                AND user_id::text = current_setting('app.user_id', true)
                AND status = 'failed' AND verdict = 'cancelled');

CREATE POLICY scoped_results ON submission_test_results FOR SELECT TO aether_exec_scoped
    USING (EXISTS (SELECT 1 FROM submissions s WHERE s.id = submission_id));
