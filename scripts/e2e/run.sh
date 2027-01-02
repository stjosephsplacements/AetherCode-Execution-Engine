#!/usr/bin/env bash
# End-to-end verdict run: the real engine image against a real go-judge, Postgres and Redis.
# Same fixture as scripts/release/smoke.sh, which checks that the image starts; this one
# checks what it decides.
set -euo pipefail

engine_image=${1:?Pass the engine image tag}
judge_image=${2:?Pass the judge image tag}
fixture="ae-e2e-$(openssl rand -hex 6)"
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

for attempt in {1..30}; do
    if docker exec "$fixture-pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; then
        break
    fi
    sleep 1
done

docker run --rm --network "$fixture" \
    -e AC_DATABASE_URL="postgres://postgres:$db_password@$fixture-pg:5432/postgres" \
    "$engine_image" --migrate-only

runtime=(--network "$fixture" -e AC_REDIS_ADDR="$fixture-redis:6379"
    -e AC_JUDGE_URL="http://$fixture-judge:5050" -e AC_JUDGE_TOKEN="$judge_token"
    -e AC_WORKERS=2 -e AC_PREWARM=1)
docker run -d --name "$fixture-worker" "${runtime[@]}" \
    -e AC_DATABASE_URL="postgres://postgres:$db_password@$fixture-pg:5432/postgres" \
    "$engine_image" --role worker >/dev/null
docker run -d --name "$fixture-gateway" "${runtime[@]}" \
    -e AC_DATABASE_URL="postgres://postgres:$db_password@$fixture-pg:5432/postgres" \
    -e AC_GATEWAY_ADDR=0.0.0.0:5100 -e AC_AUTH_ENABLED=false -e AC_API_KEY="$api_key" \
    -e AC_ADMISSION_MAX_QUEUE_DEPTH=1000 \
    "$engine_image" --role gateway >/dev/null

address=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$fixture-gateway")
if ! AC_E2E_URL="http://$address:5100" AC_E2E_KEY="$api_key" python3 scripts/e2e/verdicts.py; then
    echo "--- gateway log" >&2; docker logs --tail 80 "$fixture-gateway" >&2 || true
    echo "--- worker log" >&2; docker logs --tail 120 "$fixture-worker" >&2 || true
    echo "--- judge log" >&2; docker logs --tail 40 "$fixture-judge" >&2 || true
    exit 1
fi
