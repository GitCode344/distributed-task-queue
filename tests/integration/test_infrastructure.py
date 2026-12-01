import pytest

from test_environment import (
    TEST_DATABASE_HOST,
    TEST_DATABASE_PORT,
    TEST_REDIS_HOST,
    TEST_REDIS_PORT,
    TEST_REDIS_URL,
)
from sqlalchemy import inspect, select, func, text

from app.core.config import settings
from app.db.database import engine
from app.core.redis_client import redis_client
from app.models.job import Job
from app.models.outbox import OutboxEvent
from app.models.dead_letter import DeadLetterJob
from app.services.task_queue import STREAM_NAME, CONSUMER_GROUP

pytestmark = pytest.mark.integration


def test_database_isolation(test_infrastructure):

    assert engine.url.database == "taskqueue_test"
    assert engine.url.host == TEST_DATABASE_HOST
    assert engine.url.port == TEST_DATABASE_PORT
    assert engine.url.username == "testuser"

    with engine.connect() as connection:
        assert connection.execute(
            text("SELECT current_database()")
        ).scalar_one() == "taskqueue_test"


def test_redis_isolation(test_infrastructure):

    assert settings.redis_url == TEST_REDIS_URL
    assert redis_client.ping() is True

    config = redis_client.connection_pool.connection_kwargs

    assert config["host"] == TEST_REDIS_HOST
    assert config["port"] == TEST_REDIS_PORT
    assert config["db"] == 0


def test_database_schema(test_infrastructure):

    tables = set(inspect(engine).get_table_names())

    assert {
        "jobs",
        "outbox_events",
        "dead_letter_jobs"
    }.issubset(tables)


@pytest.mark.parametrize(
    "model",
    [Job, OutboxEvent, DeadLetterJob]
)
def test_database_starts_empty(db_session, model):

    count = db_session.scalar(
        select(func.count()).select_from(model)
    )

    assert count == 0


def test_redis_stream_starts_empty(clean_test_state):

    assert redis_client.xlen(STREAM_NAME) == 0

    groups = redis_client.xinfo_groups(STREAM_NAME)

    assert len(groups) == 1
    assert groups[0]["name"] == CONSUMER_GROUP
    assert groups[0]["pending"] == 0


def test_health_endpoint(client):

    response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["status"] == "healthy"
    assert response.json()["database"] is True
    assert response.json()["redis"] is True
