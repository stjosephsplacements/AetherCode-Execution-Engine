#!/usr/bin/env bash
# Exam-shaped load with the cache and the database restarted underneath it.
set -euo pipefail
engine_image=${1:?Pass the engine image tag}
judge_image=${2:?Pass the judge image tag}
concurrency=${3:-120}
duration=${4:-180}
# shellcheck source=scripts/e2e/fixture.sh
. "$(dirname "$0")/fixture.sh"

address=$(gateway_address)
export AC_LOAD_URL="http://$address:5100" AC_LOAD_KEY="$api_key"
export AC_LOAD_CONCURRENCY="$concurrency" AC_LOAD_DURATION="$duration"

# The driver runs the whole time; the incidents happen inside its window so that submissions
# are in flight when each service disappears.
python3 scripts/e2e/load.py > load.out 2>&1 &
driver=$!
sleep $((duration / 3))
echo "restarting redis" >&2
docker restart "$fixture-redis" >/dev/null
sleep $((duration / 6))
echo "restarting postgres" >&2
docker restart "$fixture-pg" >/dev/null

status=0
wait $driver || status=$?
cat load.out
if [ "$status" -ne 0 ]; then
    echo "--- gateway log" >&2; docker logs --tail 120 "$fixture-gateway" >&2 || true
    echo "--- worker log" >&2; docker logs --tail 160 "$fixture-worker" >&2 || true
fi
exit "$status"
