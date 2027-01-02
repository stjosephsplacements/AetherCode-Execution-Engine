#!/usr/bin/env bash
set -euo pipefail

engine_image=${1:?Pass the engine image tag}
judge_image=${2:?Pass the judge image tag}
fixture="ae-smoke-$(openssl rand -hex 6)"
db_password=$(openssl rand -hex 24)
api_key=$(openssl rand -hex 24)
judge_token=$(openssl rand -hex 24)

cleanup() {
    for component in gateway worker judge redis pg; do
        docker rm -f "$fixture-$component" >/dev/null 2>&1 || true
    done
    docker network rm "$fixture" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker network create --internal "$fixture" >/dev/null
docker run -d --name "$fixture-pg" --network "$fixture" --tmpfs /var/lib/postgresql \
    -e POSTGRES_PASSWORD="$db_password" postgres:18-alpine >/dev/null
docker run -d --name "$fixture-redis" --network "$fixture" redis:7-alpine >/dev/null
docker run -d --name "$fixture-judge" --network "$fixture" --privileged --cgroupns host \
    --tmpfs /opt/file-store "$judge_image" -http-addr=0.0.0.0:5050 -mount-conf=/opt/mount.yaml \
    -auth-token="$judge_token" -enable-cpu-rate -parallelism=2 -dir=/opt/file-store >/dev/null

pg_ready=false
for attempt in {1..30}; do
    if docker exec "$fixture-pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; then
        pg_ready=true
        break
    fi
    sleep 1
done
if [[ $pg_ready != true ]]; then
    docker logs "$fixture-pg" >&2
    exit 1
fi

docker run --rm --network "$fixture" \
    -e AC_DATABASE_URL="postgres://postgres:$db_password@$fixture-pg:5432/postgres" \
    "$engine_image" --migrate-only
docker exec -i "$fixture-pg" psql -U postgres -v ON_ERROR_STOP=1 -v fixture_password="$db_password" <<'SQL'
CREATE ROLE fixture_gateway LOGIN PASSWORD :'fixture_password' IN ROLE aether_exec_gateway;
CREATE ROLE fixture_worker LOGIN PASSWORD :'fixture_password' IN ROLE aether_exec_worker;
CREATE ROLE fixture_scoped LOGIN PASSWORD :'fixture_password' IN ROLE aether_exec_scoped;
SQL

runtime=(--network "$fixture" -e AC_DB_SEPARATE_ROLES=true -e AC_FAIR_QUEUE_MAX_UNITS=1000
    -e AC_REDIS_ADDR="$fixture-redis:6379" -e AC_JUDGE_URL="http://$fixture-judge:5050"
    -e AC_JUDGE_TOKEN="$judge_token" -e AC_WORKERS=1 -e AC_PREWARM=1)
docker run -d --name "$fixture-worker" "${runtime[@]}" \
    -e AC_DATABASE_URL="postgres://fixture_worker:$db_password@$fixture-pg:5432/postgres" \
    "$engine_image" --role worker >/dev/null
docker run -d --name "$fixture-gateway" "${runtime[@]}" \
    -e AC_DATABASE_URL="postgres://fixture_gateway:$db_password@$fixture-pg:5432/postgres" \
    -e AC_DATABASE_APP_URL="postgres://fixture_scoped:$db_password@$fixture-pg:5432/postgres" \
    -e AC_GATEWAY_ADDR=0.0.0.0:5100 -e AC_AUTH_ENABLED=false -e AC_API_KEY="$api_key" \
    "$engine_image" --role gateway >/dev/null

address=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$fixture-gateway")
if ! AC_SMOKE_URL="http://$address:5100" AC_SMOKE_KEY="$api_key" python3 - <<'PY'
import json
import os
import time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

base = os.environ["AC_SMOKE_URL"]
headers = {"X-API-Key": os.environ["AC_SMOKE_KEY"], "Content-Type": "application/json"}
for _ in range(45):
    try:
        with urlopen(base + "/readyz", timeout=1):
            break
    except (URLError, TimeoutError):
        time.sleep(1)
else:
    raise SystemExit("gateway did not become ready")

fixture = {"language": "python", "source_code": "print(42)",
           "tests": [{"input": "", "expected_output": "42"}]}
request = Request(base + "/api/v1/execute", data=json.dumps(fixture).encode(), headers=headers)
with urlopen(request, timeout=5) as response:
    if response.status != 201:
        raise SystemExit(f"unexpected execute status {response.status}")
    job = json.load(response)
query = urlencode({"stream_token": job["stream_token"]})
request = Request(base + "/api/v1/submissions/" + job["job_id"] + "?" + query, headers=headers)
for _ in range(30):
    with urlopen(request, timeout=5) as response:
        submission = json.load(response)
    if submission.get("verdict") == "accepted":
        print("Engine image and judge image accepted the Python fixture")
        break
    if submission.get("status") in {"completed", "failed"}:
        raise SystemExit(f"unexpected verdict {submission.get('verdict')}")
    time.sleep(1)
else:
    raise SystemExit("submission did not finish")
PY
then
    docker logs --tail 50 "$fixture-gateway" >&2
    docker logs --tail 50 "$fixture-worker" >&2
    docker logs --tail 20 "$fixture-judge" >&2
    exit 1
fi
