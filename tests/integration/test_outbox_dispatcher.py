from datetime import timedelta
from unittest.mock import Mock

import pytest
from sqlalchemy import select
from redis.exceptions import RedisError

from app.models.job import Job, JobStatus, utc_now
from app.models.outbox import OutboxEvent
from app.core.redis_client import redis_client
from app.services.task_queue import STREAM_NAME
from app.services import outbox_dispatcher as dispatcher

pytestmark = pytest.mark.integration


@pytest.fixture
def create_event(db_session):
    def create(delay=0, attempt=1, published=False):
        now = utc_now()

        job = Job(
            task_type="example",
            payload={"value": 5}
        )

        db_session.add(job)
        db_session.flush()

        event = OutboxEvent(
            job_id=job.id,
            attempt_number=attempt,
            created_at=now,
            available_at=now + timedelta(seconds=delay),
            published_at=now if published else None,
            publish_attempts=1 if published else 0
        )

        db_session.add(event)
        db_session.flush()

        event_id = event.id
        job_id = job.id

        db_session.commit()

        return event_id, job_id

    return create


def get_event(db_session, event_id):
    db_session.expire_all()
    return db_session.get(OutboxEvent, event_id)


def get_messages():
    return [
        fields
        for _, fields in redis_client.xrange(STREAM_NAME)
    ]


@pytest.mark.parametrize("batch_size", [0, -1, -100])
def test_invalid_batch_size(batch_size):
    with pytest.raises(
        ValueError,
        match="Batch size must be positive"
    ):
        dispatcher.dispatch_pending_events(batch_size)


def test_empty_outbox(clean_test_state):
    assert dispatcher.dispatch_pending_events() == 0
    assert get_messages() == []


@pytest.mark.parametrize("attempt", [1, 2, 5])
def test_successful_publication(
    create_event, db_session, attempt
):
    event_id, job_id = create_event(attempt=attempt)

    assert dispatcher.dispatch_pending_events() == 1

    event = get_event(db_session, event_id)

    assert event.published_at is not None
    assert event.published_at >= event.available_at
    assert event.publish_attempts == 1
    assert event.last_error is None

    assert get_messages() == [
        {
            "job_id": str(job_id),
            "attempt_number": str(attempt)
        }
    ]

    job = db_session.get(Job, job_id)

    assert job.status == JobStatus.QUEUED
    assert job.attempts == 0


def test_already_published_event_is_skipped(
    create_event, db_session
):
    event_id, _ = create_event(published=True)

    before = get_event(
        db_session, event_id
    ).published_at

    assert dispatcher.dispatch_pending_events() == 0

    event = get_event(db_session, event_id)

    assert event.published_at == before
    assert event.publish_attempts == 1
    assert get_messages() == []


def test_repeated_dispatch_does_not_republish(
    create_event, db_session
):
    event_id, _ = create_event()

    assert dispatcher.dispatch_pending_events() == 1
    assert dispatcher.dispatch_pending_events() == 0
    assert dispatcher.dispatch_pending_events() == 0

    event = get_event(db_session, event_id)

    assert event.publish_attempts == 1
    assert len(get_messages()) == 1


def test_future_event_is_not_published(
    create_event, db_session
):
    event_id, _ = create_event(delay=3600)

    assert dispatcher.dispatch_pending_events() == 0

    event = get_event(db_session, event_id)

    assert event.published_at is None
    assert event.publish_attempts == 0
    assert get_messages() == []


def test_delayed_event_published_when_available(
    create_event, db_session, monkeypatch
):
    event_id, job_id = create_event(delay=60)

    assert dispatcher.dispatch_pending_events() == 0

    event = get_event(db_session, event_id)
    available_at = event.available_at

    monkeypatch.setattr(
        dispatcher,
        "utc_now",
        lambda: available_at
    )

    assert dispatcher.dispatch_pending_events() == 1

    event = get_event(db_session, event_id)

    assert event.published_at == available_at
    assert event.publish_attempts == 1

    assert get_messages() == [
        {
            "job_id": str(job_id),
            "attempt_number": "1"
        }
    ]


def test_future_event_does_not_block_ready_event(
    create_event, db_session
):
    future_id, _ = create_event(delay=3600)
    ready_id, ready_job_id = create_event()

    assert dispatcher.dispatch_pending_events() == 1

    future = get_event(db_session, future_id)
    ready = get_event(db_session, ready_id)

    assert future.published_at is None
    assert future.publish_attempts == 0
    assert ready.published_at is not None

    assert get_messages() == [
        {
            "job_id": str(ready_job_id),
            "attempt_number": "1"
        }
    ]


@pytest.mark.parametrize("batch_size", [1, 2, 5, 10])
def test_batch_size_limit(
    create_event, db_session, batch_size
):
    for _ in range(5):
        create_event()

    expected = min(batch_size, 5)

    assert dispatcher.dispatch_pending_events(
        batch_size
    ) == expected

    db_session.expire_all()

    events = db_session.scalars(
        select(OutboxEvent)
    ).all()

    published = [
        event for event in events
        if event.published_at is not None
    ]

    assert len(published) == expected
    assert len(get_messages()) == expected

    assert dispatcher.dispatch_pending_events() == (
        5 - expected
    )

    assert len(get_messages()) == 5


def test_events_published_in_availability_order(
    create_event
):
    _, latest_job = create_event(delay=-10)
    _, earliest_job = create_event(delay=-30)
    _, middle_job = create_event(delay=-20)

    assert dispatcher.dispatch_pending_events() == 3

    assert [
        message["job_id"]
        for message in get_messages()
    ] == [
        str(earliest_job),
        str(middle_job),
        str(latest_job)
    ]


def test_redis_failure_preserves_unpublished_event(
    create_event, db_session, monkeypatch
):
    event_id, _ = create_event()

    publisher = Mock(
        side_effect=RedisError("Simulated Redis outage")
    )

    monkeypatch.setattr(
        dispatcher, "enqueue_job", publisher
    )

    assert dispatcher.dispatch_pending_events() == 0

    event = get_event(db_session, event_id)

    assert event.published_at is None
    assert event.publish_attempts == 1
    assert event.last_error == "Simulated Redis outage"
    assert get_messages() == []

    publisher.assert_called_once()


def test_redis_recovery_republishes_event(
    create_event, db_session, monkeypatch
):
    event_id, job_id = create_event()

    with monkeypatch.context() as patch:
        patch.setattr(
            dispatcher,
            "enqueue_job",
            Mock(side_effect=RedisError("Temporary outage"))
        )

        assert dispatcher.dispatch_pending_events() == 0
        assert dispatcher.dispatch_pending_events() == 0

    event = get_event(db_session, event_id)

    assert event.publish_attempts == 2
    assert event.published_at is None
    assert event.last_error == "Temporary outage"

    assert dispatcher.dispatch_pending_events() == 1

    event = get_event(db_session, event_id)

    assert event.publish_attempts == 3
    assert event.published_at is not None
    assert event.last_error is None

    assert get_messages() == [
        {
            "job_id": str(job_id),
            "attempt_number": "1"
        }
    ]

    assert dispatcher.dispatch_pending_events() == 0


def test_dispatch_stops_after_redis_failure(
    create_event, db_session, monkeypatch
):
    first_id, _ = create_event(delay=-20)
    second_id, _ = create_event(delay=-10)

    publisher = Mock(
        side_effect=RedisError("Redis unavailable")
    )

    monkeypatch.setattr(
        dispatcher, "enqueue_job", publisher
    )

    assert dispatcher.dispatch_pending_events() == 0

    first = get_event(db_session, first_id)
    second = get_event(db_session, second_id)

    assert first.publish_attempts == 1
    assert first.last_error == "Redis unavailable"
    assert first.published_at is None

    assert second.publish_attempts == 0
    assert second.last_error is None
    assert second.published_at is None

    publisher.assert_called_once()
    assert get_messages() == []


def test_partial_batch_failure_and_recovery(
    create_event, db_session, monkeypatch
):
    first_id, first_job = create_event(delay=-30)
    second_id, second_job = create_event(delay=-20)
    third_id, third_job = create_event(delay=-10)

    original_enqueue = dispatcher.enqueue_job

    def publish(job_id, attempt_number):
        if job_id == second_job:
            raise RedisError("Interrupted publication")

        return original_enqueue(job_id, attempt_number)

    with monkeypatch.context() as patch:
        patch.setattr(dispatcher, "enqueue_job", publish)

        assert dispatcher.dispatch_pending_events() == 1

    first = get_event(db_session, first_id)
    second = get_event(db_session, second_id)
    third = get_event(db_session, third_id)

    assert first.published_at is not None
    assert first.publish_attempts == 1

    assert second.published_at is None
    assert second.publish_attempts == 1
    assert second.last_error == "Interrupted publication"

    assert third.published_at is None
    assert third.publish_attempts == 0

    assert len(get_messages()) == 1

    assert dispatcher.dispatch_pending_events() == 2

    second = get_event(db_session, second_id)
    third = get_event(db_session, third_id)

    assert second.published_at is not None
    assert second.publish_attempts == 2
    assert second.last_error is None

    assert third.published_at is not None
    assert third.publish_attempts == 1

    assert [
        message["job_id"]
        for message in get_messages()
    ] == [
        str(first_job),
        str(second_job),
        str(third_job)
    ]

    assert dispatcher.dispatch_pending_events() == 0
