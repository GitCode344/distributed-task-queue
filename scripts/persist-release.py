import os
import re
import sys
import tempfile
from pathlib import Path

if len(sys.argv) != 2:
    raise SystemExit("Usage: persist-release.py <image-tag>")

image = sys.argv[1]

if not re.fullmatch(
    r"distributed-task-queue:(?:deploy|rollback)-[0-9a-f]{64}",
    image,
):
    raise SystemExit("ERROR: Invalid deployment image tag")

path = Path(__file__).resolve().parent.parent / ".env"

source = path.read_text() if path.exists() else ""

lines = [
    line for line in source.splitlines()
    if not re.match(r"^\s*(?:export\s+)?TASKQUEUE_IMAGE\s*=", line)
]

lines.append(f"TASKQUEUE_IMAGE={image}")

fd, temporary = tempfile.mkstemp(
    prefix=".env.",
    dir=path.parent,
)

try:
    with os.fdopen(fd, "w") as handle:
        handle.write("\n".join(lines) + "\n")

    os.chmod(temporary, 0o600)
    os.replace(temporary, path)
finally:
    if os.path.exists(temporary):
        os.unlink(temporary)

print(f"PASS: Active release persisted: {image}")
