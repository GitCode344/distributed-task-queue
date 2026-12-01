import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

import pytest

from test_environment import (
    TEST_DATABASE_URL,
    TEST_REDIS_URL,
    TEST_DATABASE_HOST,
    TEST_DATABASE_PORT,
)
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import make_url

pytestmark = pytest.mark.integration

PROJECT_ROOT = Path(__file__).resolve().parents[2]

TEST_URL = make_url(TEST_DATABASE_URL)

APPLICATION_TABLES = {
    "jobs",
    "outbox_events",
    "dead_letter_jobs",
}


@pytest.fixture
def migration_database():
    database_name = f"taskqueue_migration_{uuid4().hex}"

    admin_engine = create_engine(
        TEST_URL.set(database="postgres"),
        isolation_level="AUTOCOMMIT",
        connect_args={"connect_timeout": 5},
    )

    migration_url = TEST_URL.set(database=database_name)

    migration_engine = create_engine(
        migration_url,
        connect_args={"connect_timeout": 5},
    )

    created = False

    try:
        assert admin_engine.url.host == TEST_DATABASE_HOST
        assert admin_engine.url.port == TEST_DATABASE_PORT
        assert admin_engine.url.username == "testuser"

        with admin_engine.connect() as connection:
            database, user = connection.execute(
                text("SELECT current_database(), current_user")
            ).one()

            assert database == "postgres"
            assert user == "testuser"

            databases = set(
                connection.execute(
                    text("SELECT datname FROM pg_database")
                ).scalars()
            )

            assert "taskqueue_test" in databases
            assert "taskqueue" not in databases
            assert database_name not in databases

            connection.execute(
                text(f'CREATE DATABASE "{database_name}"')
            )

            created = True

        with migration_engine.connect() as connection:
            database, user = connection.execute(
                text("SELECT current_database(), current_user")
            ).one()

            assert database == database_name
            assert user == "testuser"
            assert inspect(connection).get_table_names() == []
            assert inspect(connection).get_enums() == []

        yield migration_engine, migration_url

    finally:
        migration_engine.dispose()

        try:
            if created:
                with admin_engine.connect() as connection:
                    connection.execute(
                        text(f'DROP DATABASE "{database_name}"')
                    )
        finally:
            admin_engine.dispose()


def run_alembic(migration_url, *arguments):
    assert migration_url.host == TEST_DATABASE_HOST
    assert migration_url.port == TEST_DATABASE_PORT
    assert migration_url.username == "testuser"
    assert migration_url.database.startswith(
        "taskqueue_migration_"
    )

    environment = os.environ.copy()

    environment["DATABASE_URL"] = (
        migration_url.render_as_string(hide_password=False)
    )

    environment["REDIS_URL"] = (
        TEST_REDIS_URL
    )

    result = subprocess.run(
        [
            sys.executable,
            "-W",
            "error",
            "-m",
            "alembic",
            *arguments,
        ],
        cwd=PROJECT_ROOT,
        env=environment,
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert result.returncode == 0, (
        result.stdout + result.stderr
    )

    return result.stdout + result.stderr


def get_expected_heads():
    config = Config(str(PROJECT_ROOT / "alembic.ini"))

    return set(
        ScriptDirectory.from_config(config).get_heads()
    )


def assert_upgraded_schema(engine):
    with engine.connect() as connection:
        inspector = inspect(connection)

        assert set(
            inspector.get_table_names(schema="public")
        ) == APPLICATION_TABLES | {"alembic_version"}

        assert set(
            MigrationContext.configure(
                connection
            ).get_current_heads()
        ) == get_expected_heads()

        enums = {
            item["name"]: item["labels"]
            for item in inspector.get_enums(schema="public")
        }

        assert enums == {
            "jobstatus": [
                "QUEUED",
                "RUNNING",
                "COMPLETED",
                "FAILED",
            ],
            "failurereason": [
                "PERMANENT_FAILURE",
                "RETRIES_EXHAUSTED",
                "RECOVERY_EXHAUSTED",
                "LEGACY_FAILURE",
            ],
        }

        for table in APPLICATION_TABLES:
            assert connection.execute(
                text(f"SELECT COUNT(*) FROM {table}")
            ).scalar_one() == 0


def test_migration_single_head():
    assert len(get_expected_heads()) == 1


def test_migration_upgrade_from_empty_database(
    migration_database,
):
    engine, url = migration_database

    run_alembic(url, "upgrade", "head")

    assert_upgraded_schema(engine)


def test_migration_upgrade_is_idempotent(
    migration_database,
):
    engine, url = migration_database

    run_alembic(url, "upgrade", "head")
    run_alembic(url, "upgrade", "head")

    assert_upgraded_schema(engine)


def test_migration_matches_application_models(
    migration_database,
):
    engine, url = migration_database

    run_alembic(url, "upgrade", "head")

    output = run_alembic(url, "check")

    assert "No new upgrade operations detected" in output

    assert_upgraded_schema(engine)


def test_migration_downgrade_to_base(
    migration_database,
):
    engine, url = migration_database

    run_alembic(url, "upgrade", "head")
    run_alembic(url, "downgrade", "base")

    with engine.connect() as connection:
        inspector = inspect(connection)

        assert set(
            inspector.get_table_names(schema="public")
        ) == {"alembic_version"}

        assert inspector.get_enums(schema="public") == []

        assert MigrationContext.configure(
            connection
        ).get_current_heads() == ()

        assert connection.execute(
            text("SELECT COUNT(*) FROM alembic_version")
        ).scalar_one() == 0


def test_migration_reupgrade_after_downgrade(
    migration_database,
):
    engine, url = migration_database

    run_alembic(url, "upgrade", "head")
    run_alembic(url, "downgrade", "base")
    run_alembic(url, "upgrade", "head")

    assert_upgraded_schema(engine)

    output = run_alembic(url, "check")

    assert "No new upgrade operations detected" in output


def test_migration_schema_structure(
    migration_database,
):
    engine, url = migration_database

    run_alembic(url, "upgrade", "head")

    with engine.connect() as connection:
        inspector = inspect(connection)

        expected_columns = {
            "jobs": 12,
            "outbox_events": 8,
            "dead_letter_jobs": 12,
        }

        for table, count in expected_columns.items():
            assert len(inspector.get_columns(table)) == count

            assert inspector.get_pk_constraint(
                table
            )["constrained_columns"] == ["id"]

        foreign_keys = sum(
            len(inspector.get_foreign_keys(table))
            for table in APPLICATION_TABLES
        )

        check_constraints = sum(
            len(inspector.get_check_constraints(table))
            for table in APPLICATION_TABLES
        )

        unique_constraints = sum(
            len(inspector.get_unique_constraints(table))
            for table in APPLICATION_TABLES
        )

        indexes = [
            index
            for table in APPLICATION_TABLES
            for index in inspector.get_indexes(table)
            if not index.get("duplicates_constraint")
        ]

        assert foreign_keys == 3
        assert check_constraints == 5
        assert unique_constraints == 3
        assert len(indexes) == 6

        partial_indexes = {
            index["name"]
            for index in indexes
            if index.get(
                "dialect_options", {}
            ).get("postgresql_where")
        }

        assert partial_indexes == {
            "ix_outbox_unpublished",
            "ix_outbox_available_unpublished",
        }
