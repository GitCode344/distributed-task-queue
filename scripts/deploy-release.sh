#!/usr/bin/env bash

set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

fail() {
    echo "ERROR: $*" >&2
    exit 1
}

[[ $# -eq 2 ]] ||
    fail "Usage: $0 <release-image> <--check|--apply>"

image="$1"
mode="$2"

[[ "$mode" == "--check" || "$mode" == "--apply" ]] ||
    fail "Invalid deployment mode"

dc() {
    docker compose \
        -f docker-compose.app.yml \
        -f docker-compose.monitoring.yml "$@"
}

mkdir -p backups

lock="backups/deployment.lock"

mkdir "$lock" 2>/dev/null ||
    fail "Another deployment is active or a stale lock exists"

trap 'rmdir "$lock"' EXIT

echo "--- Execute deployment preflight ---"

preflight="$(bash scripts/deployment-preflight.sh "$image")" ||
    fail "Deployment preflight failed"

printf '%s\n' "$preflight"

previous_id="$(printf '%s\n' "$preflight" |
    sed -n 's/^PREVIOUS_IMAGE_ID=//p')"

candidate_id="$(printf '%s\n' "$preflight" |
    sed -n 's/^CANDIDATE_IMAGE_ID=//p')"

[[ "$previous_id" =~ ^sha256:[0-9a-f]{64}$ ]] ||
    fail "Invalid previous image ID"

[[ "$candidate_id" =~ ^sha256:[0-9a-f]{64}$ ]] ||
    fail "Invalid candidate image ID"

echo "--- Deployment plan ---"
echo "Previous image: $previous_id"
echo "Candidate image: $candidate_id"
echo "Services: api dispatcher worker"
echo "Worker replicas: 3"
echo "Infrastructure: preserved"
echo "Database migrations: disabled"

if [[ "$mode" == "--check" ]]; then
    echo "PASS: Deployment plan validated"
    echo "PASS: No containers modified"
    exit 0
fi

if [[ "$previous_id" == "$candidate_id" ]]; then
    echo "PASS: Requested release already deployed"
    exit 0
fi

previous_tag="distributed-task-queue:rollback-${previous_id#sha256:}"
candidate_tag="distributed-task-queue:deploy-${candidate_id#sha256:}"

docker image tag "$previous_id" "$previous_tag" ||
    fail "Unable to preserve previous image"

docker image tag "$candidate_id" "$candidate_tag" ||
    fail "Unable to preserve candidate image"

rollout() {
    local target="$1"

    TASKQUEUE_IMAGE="$target" dc up \
        -d \
        --no-deps \
        --no-build \
        --pull never \
        --force-recreate \
        --scale worker=3 \
        api dispatcher worker
}

infrastructure_ids() {
    local service

    for service in postgres redis prometheus grafana; do
        dc ps -q "$service" || return 1
    done
}

before="$(infrastructure_ids)" ||
    fail "Unable to capture infrastructure IDs"

[[ "$(printf '%s\n' "$before" | grep -c '[^[:space:]]')" -eq 4 ]] ||
    fail "Expected four infrastructure containers"

verify_infrastructure() {
    local after

    after="$(infrastructure_ids)" || return 1

    [[ "$before" == "$after" ]]
}

echo "--- Deploy candidate release ---"

if rollout "$candidate_tag" &&
    bash scripts/verify-deployment.sh "$candidate_id" &&
    verify_infrastructure &&
    python3 scripts/persist-release.py "$candidate_tag"; then

    echo "PASS: Infrastructure containers preserved"
    echo "PASS: Deployment successful"
    echo "DEPLOYED_IMAGE_ID=$candidate_id"
    exit 0
fi

echo "ERROR: Deployment failed; initiating rollback" >&2

if rollout "$previous_tag" &&
    bash scripts/verify-deployment.sh "$previous_id" &&
    verify_infrastructure &&
    python3 scripts/persist-release.py "$previous_tag"; then

    echo "PASS: Automatic rollback successful"
    echo "RESTORED_IMAGE_ID=$previous_id"
    exit 1
fi

echo "CRITICAL: Automatic rollback failed" >&2
echo "Recovery image: $previous_tag" >&2
exit 2
