#!/usr/bin/env bash

set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

fail() {
    echo "ERROR: $*" >&2
    exit 1
}

if [[ $# -ne 1 ]]; then
    fail "Usage: $0 <expected-image-id>"
fi

expected_id="$1"

if [[ ! "$expected_id" =~ ^sha256:[0-9a-f]{64}$ ]]; then
    fail "Invalid expected image ID."
fi

dc() {
    docker compose \
        -f docker-compose.app.yml \
        -f docker-compose.monitoring.yml "$@"
}

echo "--- Verify application containers ---"
echo "Expected image: $expected_id"

for service in api dispatcher worker; do
    containers="$(dc ps -q "$service")" ||
        fail "Unable to inspect $service containers"

    [[ -n "$containers" ]] ||
        fail "No running $service containers"

    count="$(printf '%s\n' "$containers" |
        grep -c '[^[:space:]]')" ||
        fail "Unable to count $service containers"

    if [[ "$service" == "worker" ]]; then
        [[ "$count" -eq 3 ]] ||
            fail "Expected three workers, found $count"
    else
        [[ "$count" -eq 1 ]] ||
            fail "Expected one $service, found $count"
    fi

    for container in $containers; do
        actual_id="$(docker inspect \
            --format '{{.Image}}' "$container")" ||
            fail "Unable to inspect container image"

        running="$(docker inspect \
            --format '{{.State.Running}}' "$container")" ||
            fail "Unable to inspect container state"

        if [[ "$actual_id" != "$expected_id" ]]; then
            fail "$service image mismatch: expected $expected_id, found $actual_id"
        fi

        [[ "$running" == "true" ]] ||
            fail "$service container is not running"
    done

    echo "PASS: ${service} (${count}) running expected image"
done

echo "--- Verify API readiness ---"

ready=0

for attempt in $(seq 1 30); do
    if curl -fsS --max-time 5 \
        http://127.0.0.1:8001/health |
        python3 -c '
import json
import sys

data = json.load(sys.stdin)
assert data["status"] == "healthy"
assert data["database"] is True
assert data["redis"] is True
' 2>/dev/null; then
        ready=1
        break
    fi

    sleep 2
done

[[ "$ready" -eq 1 ]] ||
    fail "API readiness check timed out"

echo "PASS: API, PostgreSQL and Redis healthy"

echo "--- Verify Docker API health status ---"

api="$(dc ps -q api)" ||
    fail "Unable to locate API container"

healthy=0

for attempt in $(seq 1 30); do
    status="$(docker inspect \
        --format '{{.State.Health.Status}}' "$api")" ||
        fail "Unable to inspect API health"

    if [[ "$status" == "healthy" ]]; then
        healthy=1
        break
    fi

    sleep 2
done

[[ "$healthy" -eq 1 ]] ||
    fail "Docker API health check timed out"

echo "PASS: Docker API health check passed"

echo "--- Verify monitoring infrastructure ---"

curl -fsS --max-time 10 \
    http://127.0.0.1:9090/-/ready >/dev/null ||
    fail "Prometheus is not ready"

echo "PASS: Prometheus ready"

curl -fsS --max-time 10 \
    http://127.0.0.1:3000/api/health |
    python3 -c '
import json
import sys

assert json.load(sys.stdin)["database"] == "ok"
' || fail "Grafana health check failed"

echo "PASS: Grafana healthy"

echo "PASS: Deployment verification completed"
