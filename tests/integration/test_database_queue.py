from uuid import uuid4
from unittest.mock import Mock

import pytest
from sqlalchemy import select, func
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from redis.exceptions import RedisError, ResponseError

from app.models.job import Job, JobStatus
from app.models.outbox import OutboxEvent
from app.core.redis_client import redis_client
from app.services.task_queue import (
    STREAM_NAME,
    CONSUMER_GROUP,
    initialize_queue,
    enqueue_job,
    get_queue_length
)

pytestmark = pytest.mark.integration


@pytest.fixture
def persisted_job(db_session):
    job = Job(
        task_type="example",
        payload={"value": 5}
    )

    db_session.add(job)
    db_session.commit()

    return job


def test_database_job_defaults(persisted_job):
    job = persisted_job

    assert job.id is not None
    assert job.status == JobStatus.QUEUED
    assert job.attempts == 0
    assert job.max_attempts == 3
    assert job.result is None
    assert job.error is None
    assert job.created_at.tzinfo is not None
    assert job.updated_at.tzinfo is not None
    assert job.started_at is None
    assert job.completed_at is None


def test_outbox_foreign_key_constraint(db_session):
    db_session.add(
        OutboxEvent(
            job_id=uuid4(),
            attempt_number=1
        )
    )

    with pytest.raises(IntegrityError) as exc:
        db_session.commit()

    assert exc.value.orig.sqlstate == "23503"

    db_session.rollback()


@pytest.mark.parametrize("attempt", [0, -1, -100])
def test_outbox_positive_attempt_constraint(
    db_session, persisted_job, attempt
):
    db_session.add(
        OutboxEvent(
            job_id=persisted_job.id,
            attempt_number=attempt
        )
    )

    with pytest.raises(IntegrityError) as exc:
        db_session.commit()

    assert exc.value.orig.sqlstate == "23514"

    db_session.rollback()


def test_outbox_unique_attempt_constraint(
    db_session, persisted_job
):
    job_id = persisted_job.id

    db_session.add(
        OutboxEvent(job_id=job_id, attempt_number=1)
    )

    db_session.commit()

    db_session.add(
        OutboxEvent(job_id=job_id, attempt_number=1)
    )

    with pytest.raises(IntegrityError) as exc:
        db_session.commit()

    assert exc.value.orig.sqlstate == "23505"

    db_session.rollback()

    assert db_session.scalar(
        select(func.count()).select_from(OutboxEvent)
    ) == 1


def test_outbox_allows_distinct_attempts(
    db_session, persisted_job
):
    for attempt in [1, 2, 3]:
        db_session.add(
            OutboxEvent(
                job_id=persisted_job.id,
                attempt_number=attempt
            )
        )

    db_session.commit()

    events = db_session.scalars(
        select(OutboxEvent).order_by(
            OutboxEvent.attempt_number
        )
    ).all()

    assert [event.attempt_number for event in events] == [
        1, 2, 3
    ]


def test_outbox_cascade_delete(db_session, persisted_job):
    db_session.add(
        OutboxEvent(
            job_id=persisted_job.id,
            attempt_number=1
        )
    )

    db_session.commit()

    db_session.delete(persisted_job)
    db_session.commit()

    assert db_session.scalar(
        select(func.count()).select_from(Job)
    ) == 0

    assert db_session.scalar(
        select(func.count()).select_from(OutboxEvent)
    ) == 0


def test_database_transaction_rollback(db_session):
    job = Job(
        task_type="example",
        payload={"value": 10}
    )

    db_session.add(job)
    db_session.flush()

    db_session.add(
        OutboxEvent(job_id=job.id, attempt_number=1)
    )

    db_session.flush()
    db_session.rollback()

    for model in [Job, OutboxEvent]:
        assert db_session.scalar(
            select(func.count()).select_from(model)
        ) == 0


def test_queue_initialization_idempotent(clean_test_state):
    redis_client.delete(STREAM_NAME)

    initialize_queue()
    initialize_queue()
    initialize_queue()

    groups = redis_client.xinfo_groups(STREAM_NAME)

    assert len(groups) == 1
    assert groups[0]["name"] == CONSUMER_GROUP
    assert get_queue_length() == 0


def test_queue_initialization_unexpected_error(
    clean_test_state, monkeypatch
):
    monkeypatch.setattr(
        redis_client,
        "xgroup_create",
        Mock(side_effect=ResponseError("Unexpected error"))
    )

    with pytest.raises(ResponseError, match="Unexpected error"):
        initialize_queue()


@pytest.mark.parametrize("attempt", [1, 2, 10])
def test_enqueue_job(clean_test_state, attempt):
    job_id = uuid4()

    message_id = enqueue_job(job_id, attempt)

    assert isinstance(message_id, str)
    assert get_queue_length() == 1

    messages = redis_client.xrange(STREAM_NAME)

    assert messages == [
        (
            message_id,
            {
                "job_id": str(job_id),
                "attempt_number": str(attempt)
            }
        )
    ]


@pytest.mark.parametrize(
    "attempt",
    [0, -1, True, False, None, "1", 1.0, 1.5]
)
def test_enqueue_invalid_attempt(clean_test_state, attempt):
    with pytest.raises(
        ValueError,
        match="Attempt number must be a positive integer"
    ):
        enqueue_job(uuid4(), attempt)

    assert get_queue_length() == 0


def test_queue_multiple_messages(clean_test_state):
    job_ids = [uuid4() for _ in range(5)]

    message_ids = [
        enqueue_job(job_id, 1)
        for job_id in job_ids
    ]

    assert len(set(message_ids)) == 5
    assert get_queue_length() == 5

    messages = redis_client.xrange(STREAM_NAME)

    assert [
        fields["job_id"]
        for _, fields in messages
    ] == [
        str(job_id) for job_id in job_ids
    ]


def test_queue_delivery_and_acknowledgment(clean_test_state):
    job_id = uuid4()
    message_id = enqueue_job(job_id, 1)

    messages = redis_client.xreadgroup(
        groupname=CONSUMER_GROUP,
        consumername="pytest-consumer",
        streams={STREAM_NAME: ">"},
        count=1
    )

    assert messages == [
        [
            STREAM_NAME,
            [
                (
                    message_id,
                    {
                        "job_id": str(job_id),
                        "attempt_number": "1"
                    }
                )
            ]
        ]
    ]

    pending = redis_client.xpending(
        STREAM_NAME, CONSUMER_GROUP
    )

    assert pending["pending"] == 1

    assert redis_client.xack(
        STREAM_NAME,
        CONSUMER_GROUP,
        message_id
    ) == 1

    assert redis_client.xpending(
        STREAM_NAME, CONSUMER_GROUP
    )["pending"] == 0

    assert get_queue_length() == 1


@pytest.mark.parametrize(
    "database_failure, redis_failure",
    [
        (False, False),
        (True, False),
        (False, True),
        (True, True)
    ]
)
def test_health_dependency_states(
    client, monkeypatch, database_failure, redis_failure
):
    import app.main as main_module

    if database_failure:
        monkeypatch.setattr(
            main_module.engine,
            "connect",
            Mock(
                side_effect=SQLAlchemyError(
                    "Simulated database failure"
                )
            )
        )

    if redis_failure:
        monkeypatch.setattr(
            main_module.redis.Redis,
            "from_url",
            Mock(
                side_effect=RedisError(
                    "Simulated Redis failure"
                )
            )
        )

    response = client.get("/health")

    healthy = not database_failure and not redis_failure

    assert response.status_code == (
        200 if healthy else 503
    )

    assert response.json() == {
        "status": "healthy" if healthy else "unhealthy",
        "database": not database_failure,
        "redis": not redis_failure
    }
