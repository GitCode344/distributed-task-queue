import os

TEST_MODE = os.environ.get("TASKQUEUE_TEST_MODE", "local")

if TEST_MODE == "local":
    TEST_DATABASE_HOST = "127.0.0.1"
    TEST_DATABASE_PORT = 5434
    TEST_REDIS_HOST = "127.0.0.1"
    TEST_REDIS_PORT = 6380
elif TEST_MODE == "docker":
    TEST_DATABASE_HOST = "postgres-test"
    TEST_DATABASE_PORT = 5432
    TEST_REDIS_HOST = "redis-test"
    TEST_REDIS_PORT = 6379
else:
    raise RuntimeError(
        f"Unsupported test environment: {TEST_MODE!r}"
    )

TEST_DATABASE_NAME = "taskqueue_test"
TEST_DATABASE_USER = "testuser"

TEST_DATABASE_URL = (
    f"postgresql+psycopg://testuser:testpass"
    f"@{TEST_DATABASE_HOST}:{TEST_DATABASE_PORT}"
    f"/{TEST_DATABASE_NAME}"
)

TEST_REDIS_URL = (
    f"redis://{TEST_REDIS_HOST}:{TEST_REDIS_PORT}/0"
)
