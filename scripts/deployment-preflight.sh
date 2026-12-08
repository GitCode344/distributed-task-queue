#!/usr/bin/env bash

set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

fail() {
    echo "ERROR: $*" >&2
    exit 1
}

[[ $# -eq 1 ]] ||
    fail "Usage: $0 <release-image>"

image="$1"

[[ "$image" =~ ^distributed-task-queue:git-[0-9a-f]{40}$ ]] ||
    fail "Invalid release image tag"

revision="${image##*:git-}"

dc() {
    docker compose \
        -f docker-compose.app.yml \
        -f docker-compose.monitoring.yml "$@"
}

echo "--- Validate candidate release ---"

candidate_id="$(docker image inspect "$image" \
    --format '{{.Id}}')" ||
    fail "Candidate image does not exist"

actual_revision="$(docker image inspect "$image" \
    --format '{{index .Config.Labels "org.opencontainers.image.revision"}}')" ||
    fail "Unable to inspect candidate revision"

[[ "$actual_revision" == "$revision" ]] ||
    fail "Candidate revision mismatch"

actual_user="$(docker image inspect "$image" \
    --format '{{.Config.User}}')" ||
    fail "Unable to inspect runtime user"

[[ "$actual_user" == "10001:10001" ]] ||
    fail "Candidate runtime user is invalid"

echo "PASS: Candidate release metadata verified"

TASKQUEUE_IMAGE="$image" dc config --quiet ||
    fail "Invalid Compose configuration"

echo "PASS: Compose configuration valid"

api="$(dc ps -q api)" ||
    fail "Unable to locate API container"

[[ -n "$api" ]] ||
    fail "API container missing"

previous_id="$(docker inspect \
    --format '{{.Image}}' "$api")" ||
    fail "Unable to inspect current image"

bash scripts/verify-deployment.sh "$previous_id" ||
    fail "Current deployment verification failed"

echo "--- Verify database deployment readiness ---"

active_jobs="$(dc exec -T postgres \
    psql -U containeruser \
    -d taskqueue_containerized \
    -At -v ON_ERROR_STOP=1 \
    -c "SELECT COUNT(*) FROM jobs WHERE status IN ('QUEUED', 'RUNNING');")" ||
    fail "Unable to inspect active jobs"

[[ "$active_jobs" == "0" ]] ||
    fail "Unfinished jobs exist: $active_jobs"

unpublished="$(dc exec -T postgres \
    psql -U containeruser \
    -d taskqueue_containerized \
    -At -v ON_ERROR_STOP=1 \
    -c "SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL;")" ||
    fail "Unable to inspect outbox"

[[ "$unpublished" == "0" ]] ||
    fail "Unpublished outbox events exist"

echo "PASS: No unfinished jobs"
echo "PASS: No unpublished outbox events"

echo "--- Verify database schema compatibility ---"

database_revision="$(dc exec -T postgres \
    psql -U containeruser \
    -d taskqueue_containerized \
    -At -v ON_ERROR_STOP=1 \
    -c "SELECT version_num FROM alembic_version;")" ||
    fail "Unable to inspect database revision"

for image_id in "$previous_id" "$candidate_id"; do
    image_revision="$(docker run --rm --network none \
        --entrypoint python "$image_id" -c '
from alembic.config import Config
from alembic.script import ScriptDirectory

script = ScriptDirectory.from_config(Config("alembic.ini"))
print(script.get_current_head())
')" || fail "Unable to inspect image migration revision"

    [[ "$image_revision" == "$database_revision" ]] ||
        fail "Database schema mismatch for $image_id"

    echo "PASS: Image schema matches database revision"
done

echo "DATABASE_REVISION=${database_revision}"

echo "--- Verify Redis deployment readiness ---"

dc exec -T redis redis-cli --json \
    XINFO GROUPS taskqueue:jobs |
    python3 -c '
import json
import sys

groups = json.load(sys.stdin)
group = next(
    g for g in groups
    if g["name"] == "taskqueue:workers"
)

assert group["pending"] == 0, group
assert group["lag"] == 0, group

print("PASS: Zero pending messages")
print("PASS: Zero consumer group lag")
' || fail "Redis queue readiness check failed"

echo "PREVIOUS_IMAGE_ID=${previous_id}"
echo "CANDIDATE_IMAGE_ID=${candidate_id}"
echo "WORKER_COUNT=3"

echo "PASS: Deployment preflight completed"
