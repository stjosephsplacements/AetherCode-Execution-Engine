#!/usr/bin/env bash
# The fixture the end-to-end checks share: the real engine image against a real go-judge,
# Postgres and Redis. Sourced by `run.sh` (verdicts) and `load.sh` (load and recovery), so the
# two cannot drift apart.
#
# Sets: fixture, address, api_key. The caller must have set engine_image and judge_image.
fixture="ae-e2e-$(openssl rand -hex 6)"
db_password=$(openssl rand -hex 24)
api_key=$(openssl rand -hex 24)
judge_token=$(openssl rand -hex 24)

cleanup() {
    for component in gateway worker judge redis pg; do
        docker rm -f "$fixture-$component" >/dev/null 2>&1 || true
    done
    docker volume rm "$fixture-pgdata" >/dev/null 2>&1 || true
    docker network rm "$fixture" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker network create --internal "$fixture" >/dev/null
# A named volume, not a tmpfs: the load run restarts this container on purpose, and a tmpfs is
# recreated empty, which wipes the schema and turns "the database restarted" into "the database
# was replaced". Redis stays on a tmpfs because losing the queue is the incident being tested.
docker volume create "$fixture-pgdata" >/dev/null
# max_connections raised above the stock 100 because the fixture runs a gateway and a worker,
# each with its own pool, and the engine's own default pool size is 128 per process. Leaving the
# stock limit in place makes the run measure Postgres refusing connections rather than the
# engine, and the symptom is indistinguishable from a pool that will not recover.
docker run -d --name "$fixture-pg" --network "$fixture" \
    -v "$fixture-pgdata:/var/lib/postgresql" \
    -e POSTGRES_PASSWORD="$db_password" postgres:18-alpine \
    -c max_connections=300 >/dev/null
docker run -d --name "$fixture-redis" --network "$fixture" redis:7-alpine >/dev/null
docker run -d --name "$fixture-judge" --network "$fixture" --privileged --cgroupns host \
    --tmpfs /opt/file-store "$judge_image" -http-addr=0.0.0.0:5050 -mount-conf=/opt/mount.yaml \
    -auth-token="$judge_token" -enable-cpu-rate -parallelism=2 -dir=/opt/file-store >/dev/null

pg_ready=false
for attempt in {1..60}; do
    if docker exec "$fixture-pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; then
        pg_ready=true
        break
    fi
    sleep 1
done
if [[ $pg_ready != true ]]; then
    echo "postgres never became ready" >&2
    docker logs "$fixture-pg" >&2 || true
    exit 1
fi

docker run --rm --network "$fixture" \
    -e AC_DATABASE_URL="postgres://postgres:$db_password@$fixture-pg:5432/postgres" \
    "$engine_image" --migrate-only

runtime=(--network "$fixture" -e AC_REDIS_ADDR="$fixture-redis:6379"
    -e AC_JUDGE_URL="http://$fixture-judge:5050" -e AC_JUDGE_TOKEN="$judge_token"
    -e AC_WORKERS=2 -e AC_PREWARM=1)
docker run -d --name "$fixture-worker" "${runtime[@]}" \
    -e AC_DATABASE_URL="postgres://postgres:$db_password@$fixture-pg:5432/postgres" \
    "$engine_image" --role worker >/dev/null
# A caller that wants the limiter out of the way for a throughput measurement sets this; the
# default stays the engine's own, so the verdict run measures the engine as it ships.
limit_env=()
if [[ -n ${AC_FIXTURE_RATE_LIMIT_PER_MINUTE:-} ]]; then
    limit_env=(-e "AC_RATE_LIMIT_PER_MINUTE=$AC_FIXTURE_RATE_LIMIT_PER_MINUTE"
        -e "AC_RATE_LIMIT_BURST=${AC_FIXTURE_RATE_LIMIT_BURST:-$AC_FIXTURE_RATE_LIMIT_PER_MINUTE}")
fi
# Admission control sheds with the same "server is busy" answer, and its cap is
# `AC_ADMISSION_MAX_QUEUE_DEPTH` or, unset, two per worker the gateway thinks it has. A gateway
# container runs no workers, so unset means two on a four-core runner and the queue refuses
# everything a 400-caller burst offers. A caller that wants the engine measured rather than the
# admission cap sets this; the default stays the engine's own.
# The gateway role refuses to start without this since #223, and the fixture's gateway runs no
# workers, so there is nothing to derive it from. A depth of 1000 is well past what either run
# offers, so the guard is not what these runs measure.
limit_env+=(-e "AC_ADMISSION_MAX_QUEUE_DEPTH=${AC_FIXTURE_ADMISSION_MAX_QUEUE_DEPTH:-1000}")
docker run -d --name "$fixture-gateway" "${runtime[@]}" "${limit_env[@]}" \
    -e AC_DATABASE_URL="postgres://postgres:$db_password@$fixture-pg:5432/postgres" \
    -e AC_GATEWAY_ADDR=0.0.0.0:5100 -e AC_AUTH_ENABLED=false -e AC_API_KEY="$api_key" \
    "$engine_image" --role gateway >/dev/null
# Address of the gateway container on the fixture network.
gateway_address() {
    # One address, and only once there is one. The template can yield more than one IP (a
    # container on two networks) or an empty string while the network is still attaching, and
    # either one turns the URL into something the client rejects: a second address glued on, or
    # a newline in the host. Take the first address that is actually there.
    local ip
    for attempt in {1..30}; do
        ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}' \
            "$fixture-gateway" 2>/dev/null | awk '{print $1}')
        if [[ -n $ip ]]; then
            echo "$ip"
            return 0
        fi
        sleep 1
    done
    echo "gateway never got an address on the fixture network" >&2
    return 1
}

# The header promises the caller gets the address; it has to be set here, after the gateway is
# up, or a caller that trusts the promise fails on an unbound variable with the fixture already
# built.
address=$(gateway_address)

# Stops a component and starts it again under the same name, on the same volume, so the engine
# sees the connection drop and the service come back exactly as it would in an incident.
restart_component() {
    local component=$1 image=$2
    shift 2
    docker kill "$fixture-$component" >/dev/null
    docker rm -f "$fixture-$component" >/dev/null
    docker run -d --name "$fixture-$component" --network "$fixture" "$@" "$image" >/dev/null
}
