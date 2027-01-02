#!/usr/bin/env bash
# Exam-shaped load with the cache and the database restarted underneath it.
set -euo pipefail
engine_image=${1:?Pass the engine image tag}
judge_image=${2:?Pass the judge image tag}
concurrency=${3:-400}
duration=${4:-180}
# Seconds to hold Postgres down instead of restarting it, for the deliberate-loss run. Zero means
# a restart, which is the incident the normal run tests. Non-zero keeps the database away past the
# driver's window so submissions are lost on purpose and the classification query has something to
# classify: a harness that has never seen a failure is a harness nobody should trust.
postgres_down=${5:-0}
# The limiter is raised for this run only, and only here: the default 30 a minute per key with a
# burst of 10 would answer most of 400 concurrent callers itself and the run would measure the
# limiter instead of the engine. The verdict run leaves it alone, so what ships is unchanged.
export AC_FIXTURE_RATE_LIMIT_PER_MINUTE=${AC_FIXTURE_RATE_LIMIT_PER_MINUTE:-1000000}
# Sized to the burst: one queued job per concurrent caller, so a student is queued rather than
# told the server is busy. The engine's drain rate is what the run then measures.
export AC_FIXTURE_ADMISSION_MAX_QUEUE_DEPTH=${AC_FIXTURE_ADMISSION_MAX_QUEUE_DEPTH:-512}
# shellcheck source=scripts/e2e/fixture.sh
. "$(dirname "$0")/fixture.sh"

address=$(gateway_address)
export AC_LOAD_URL="http://$address:5100" AC_LOAD_KEY="$api_key"
export AC_LOAD_CONCURRENCY="$concurrency" AC_LOAD_DURATION="$duration"

# The driver runs the whole time; the incidents happen inside its window so that submissions
# are in flight when each service disappears.
python3 scripts/e2e/load.py > load.out 2>&1 &
driver=$!
# Three incidents, spaced so submissions are always in flight when one lands: the cache, then
# the sandbox, then the database. The sandbox kill is the one that exercises tonight's change,
# where a transient sandbox failure requeues the submission instead of failing it.
sleep $((duration / 4))
echo "restarting redis" >&2
docker restart "$fixture-redis" >/dev/null
sleep $((duration / 6))
echo "restarting go-judge" >&2
docker restart "$fixture-judge" >/dev/null
sleep $((duration / 6))
if [[ $postgres_down -gt 0 ]]; then
    echo "=== DELIBERATE-LOSS RUN: this run is expected to fail. It holds Postgres down for" >&2
    echo "=== ${postgres_down}s to leave submissions unfinished so the post-mortem query has" >&2
    echo "=== something to classify. A red result here is the job working, not a regression." >&2
    echo "stopping postgres for ${postgres_down}s" >&2
    docker stop "$fixture-pg" >/dev/null
    sleep "$postgres_down"
    docker start "$fixture-pg" >/dev/null
    # The post-mortem query runs against this database, so wait for it rather than reporting a
    # connection error as the classification.
    for attempt in {1..60}; do
        if docker exec "$fixture-pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; then
            break
        fi
        sleep 1
    done
    # Then wait longer than the re-dispatch interval before classifying. A submission that is
    # written but not yet notified is re-notified within about 35 seconds of being written, so a
    # query run the instant the database answers catches recovery in progress and would report a
    # hole that is not there. What is left after this grace is what actually failed to recover.
    echo "waiting ${AC_LOAD_RECOVERY_GRACE:-45}s of recovery grace before classifying" >&2
    sleep "${AC_LOAD_RECOVERY_GRACE:-45}"
else
    echo "restarting postgres" >&2
    docker restart "$fixture-pg" >/dev/null
fi

status=0
wait $driver || status=$?
cat load.out
if [[ -s lost_ids.txt ]]; then
    # The classification, from the rows themselves, before the fixture goes away.
    ids=$(sed "s/.*/'&'/" lost_ids.txt | paste -sd, -)
    echo "--- what became of the lost submissions" >&2
    docker exec "$fixture-pg" psql -U postgres -P pager=off -c "
        SELECT s.status,
               (p.submission_id IS NOT NULL) AS has_payload,
               s.execution_attempts,
               (s.execution_lease_until IS NOT NULL AND s.execution_lease_until <= now()) AS lease_expired,
               count(*) AS submissions
        FROM submissions s
        LEFT JOIN execution_job_payloads p ON p.submission_id = s.id
        WHERE s.id IN ($ids)
        GROUP BY 1, 2, 3, 4
        ORDER BY submissions DESC;" >&2 || echo "post-mortem query failed" >&2
fi
if [ "$status" -ne 0 ]; then
    echo "--- gateway log" >&2; docker logs --tail 120 "$fixture-gateway" >&2 || true
    echo "--- worker log" >&2; docker logs --tail 160 "$fixture-worker" >&2 || true
fi
exit "$status"
