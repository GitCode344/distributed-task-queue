#!/usr/bin/env bash

set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

revision="$(git rev-parse HEAD)"

if [[ -n "$(git status --porcelain -- app worker migrations Dockerfile requirements.txt alembic.ini .dockerignore)" ]]; then
    echo "ERROR: Runtime source files contain uncommitted changes." >&2
    exit 1
fi

image="distributed-task-queue:git-${revision}"

echo "Building release: ${revision}"
echo "Release image: ${image}"

if docker image inspect "$image" >/dev/null 2>&1; then
    existing_revision="$(docker image inspect "$image" \
        --format '{{index .Config.Labels "org.opencontainers.image.revision"}}')"

    if [[ "$existing_revision" != "$revision" ]]; then
        echo "ERROR: Existing release image has incorrect revision." >&2
        exit 1
    fi

    echo "Reusing existing release image."
else
    docker build \
        --target runtime \
        --label "org.opencontainers.image.revision=${revision}" \
        --label "org.opencontainers.image.title=Distributed Task Queue" \
        --tag "$image" \
        .
fi

image_id="$(docker image inspect "$image" --format '{{.Id}}')"

actual_revision="$(docker image inspect "$image" \
    --format '{{index .Config.Labels "org.opencontainers.image.revision"}}')"

actual_user="$(docker image inspect "$image" \
    --format '{{.Config.User}}')"

[[ "$actual_revision" == "$revision" ]]
[[ "$actual_user" == "10001:10001" ]]

docker run --rm --network none \
    --entrypoint python "$image" -m pip check

echo "PASS: Release revision verified"
echo "PASS: Non-root runtime user verified"
echo "PASS: Python dependencies verified"
echo "RELEASE_IMAGE=${image}"
echo "RELEASE_IMAGE_ID=${image_id}"
