import os
import sys

import pytest

from test_environment import (
    TEST_DATABASE_URL,
    TEST_REDIS_URL,
    TEST_DATABASE_HOST,
    TEST_DATABASE_PORT,
    TEST_REDIS_HOST,
    TEST_REDIS_PORT,
)


if any(
    name in sys.modules
    for name in (
        "app.core.config",
        "app.db.database",
        "app.core.redis_client",
    )
):
    raise RuntimeError(
        "Application configuration loaded before test isolation"
    )

os.environ["DATABASE_URL"] = TEST_DATABASE_URL
os.environ["REDIS_URL"] = TEST_REDIS_URL


@pytest.fixture(scope="session")
def test_infrastructure():

    from pathlib import Path
    from alembic import command
    from alembic.config import Config
    from alembic.migration import MigrationContext
    from alembic.script import ScriptDirectory
    from sqlalchemy import inspect, text
    from app.core.config import settings
    from app.db.database import engine
    from app.core.redis_client import redis_client


    if settings.database_url != TEST_DATABASE_URL:
        raise RuntimeError("Unsafe database configuration")

    if settings.redis_url != TEST_REDIS_URL:
        raise RuntimeError("Unsafe Redis configuration")

    if (
        engine.url.host != TEST_DATABASE_HOST
        or engine.url.port != TEST_DATABASE_PORT
        or engine.url.database != "taskqueue_test"
        or engine.url.username != "testuser"
    ):
        raise RuntimeError("Unsafe database engine")

    redis_config = redis_client.connection_pool.connection_kwargs

    if (
        redis_config.get("host") != TEST_REDIS_HOST
        or redis_config.get("port") != TEST_REDIS_PORT
        or redis_config.get("db") != 0
    ):
        raise RuntimeError("Unsafe Redis connection")

    with engine.connect() as connection:

        database, user = connection.execute(
            text("SELECT current_database(), current_user")
        ).one()

        if database != "taskqueue_test" or user != "testuser":
            raise RuntimeError("Connected to unexpected database")

    if not redis_client.ping():
        raise RuntimeError("Testing Redis unavailable")

    project_root = Path(__file__).resolve().parents[1]
    migration_config = Config(
        str(project_root / "alembic.ini")
    )

    try:
        command.upgrade(migration_config, "head")

        expected_heads = set(
            ScriptDirectory.from_config(
                migration_config
            ).get_heads()
        )

        with engine.connect() as connection:
            actual_heads = set(
                MigrationContext.configure(
                    connection
                ).get_current_heads()
            )

            if actual_heads != expected_heads:
                raise RuntimeError(
                    "Test database migration revision mismatch"
                )

            expected_tables = {
                "jobs",
                "outbox_events",
                "dead_letter_jobs",
                "alembic_version",
            }

            actual_tables = set(
                inspect(connection).get_table_names(
                    schema="public"
                )
            )

            if actual_tables != expected_tables:
                raise RuntimeError(
                    "Unexpected migrated test database schema"
                )

        yield engine, redis_client

    finally:
        engine.dispose()
        redis_client.close()


@pytest.fixture
def clean_test_state(test_infrastructure):

    from sqlalchemy import text
    from app.services.task_queue import initialize_queue

    engine, redis_client = test_infrastructure

    def reset():
        with engine.begin() as connection:
            connection.execute(
                text(
                    "TRUNCATE TABLE "
                    "dead_letter_jobs, outbox_events, jobs"
                )
            )

        redis_client.flushdb()

    reset()

    try:
        initialize_queue()
        yield
    finally:
        reset()


@pytest.fixture
def db_session(clean_test_state):

    from app.db.database import SessionLocal

    with SessionLocal() as db:
        yield db


@pytest.fixture
def client(clean_test_state):

    from fastapi.testclient import TestClient
    from app.main import app

    with TestClient(app) as test_client:
        yield test_client
