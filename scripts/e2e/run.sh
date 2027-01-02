#!/usr/bin/env bash
# End-to-end verdict run: what the engine decides, not whether it starts.
set -euo pipefail
engine_image=${1:?Pass the engine image tag}
judge_image=${2:?Pass the judge image tag}
# shellcheck source=scripts/e2e/fixture.sh
. "$(dirname "$0")/fixture.sh"

if ! AC_E2E_URL="http://$address:5100" AC_E2E_KEY="$api_key" python3 scripts/e2e/verdicts.py; then
    echo "--- gateway log" >&2; docker logs --tail 80 "$fixture-gateway" >&2 || true
    echo "--- worker log" >&2; docker logs --tail 120 "$fixture-worker" >&2 || true
    echo "--- judge log" >&2; docker logs --tail 40 "$fixture-judge" >&2 || true
    exit 1
fi
