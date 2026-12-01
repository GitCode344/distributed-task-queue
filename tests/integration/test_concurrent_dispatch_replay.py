from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier
from collections import Counter

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session
from fastapi.testclient import TestClient

from app.main import app
from app.db.database import SessionLocal
from app.core.redis_client import redis_client
from app.models.job import Job, JobStatus, utc_now
from app.models.outbox import OutboxEvent
from app.models.dead_letter import DeadLetterJob, FailureReason
from app.services.task_queue import STREAM_NAME
from app.services.outbox_dispatcher import dispatch_pending_events
from app.services.dead_letter_replay import (
    replay_dead_letter,
    DeadLetterAlreadyReplayedError,
)
from worker.executor import process_job


pytestmark = [
    pytest.mark.integration,
    pytest.mark.concurrency,
]


def rows(db, model):
    return db.scalars(select(model)).all()


def create_event(db, available_at=None):
    now = utc_now()

    job = Job(
        task_type="example",
        payload={"value": 5},
        status=JobStatus.QUEUED,
        attempts=0,
        max_attempts=3,
    )

    db.add(job)
    db.flush()

    event = OutboxEvent(
        job_id=job.id,
        attempt_number=1,
        created_at=now,
        available_at=available_at or now,
    )

    db.add(event)
    db.commit()

    return job.id, event.id


def create_failure(db):
    now = utc_now()

    job = Job(
        task_type="example",
        payload={"value": "invalid"},
        status=JobStatus.FAILED,
        attempts=1,
        max_attempts=3,
        error="Original failure",
        completed_at=now,
    )

    db.add(job)
    db.flush()

    record = DeadLetterJob(
        job_id=job.id,
        task_type=job.task_type,
        payload={"value": "invalid"},
        failure_reason=FailureReason.PERMANENT_FAILURE,
        error=job.error,
        attempts=1,
        max_attempts=3,
        failed_at=now,
        created_at=now,
    )

    db.add(record)
    db.commit()

    return job.id, record.id


def published_messages():
    return Counter(
        (
            fields["job_id"],
            fields["attempt_number"],
        )
        for _, fields in redis_client.xrange(STREAM_NAME)
    )


@pytest.mark.parametrize("dispatcher_count", [2, 4, 8])
@pytest.mark.parametrize("event_count", [1, 12])
def test_concurrent_dispatch(
    db_session, dispatcher_count, event_count
):
    created = [
        create_event(db_session)
        for _ in range(event_count)
    ]

    barrier = Barrier(dispatcher_count)

    def competing_dispatcher():
        barrier.wait(timeout=10)
        return dispatch_pending_events(batch_size=100)

    with ThreadPoolExecutor(
        max_workers=dispatcher_count
    ) as pool:
        futures = [
            pool.submit(competing_dispatcher)
            for _ in range(dispatcher_count)
        ]

        results = [
            future.result(timeout=20)
            for future in futures
        ]

    assert sum(results) == event_count

    db_session.expire_all()

    events = rows(db_session, OutboxEvent)

    assert len(events) == event_count

    assert all(
        event.published_at is not None
        and event.publish_attempts == 1
        and event.last_error is None
        for event in events
    )

    expected = Counter(
        (str(job_id), "1")
        for job_id, _ in created
    )

    assert published_messages() == expected
    assert dispatch_pending_events() == 0


def test_dispatcher_skips_locked_event(db_session):
    first_job_id, first_event_id = create_event(db_session)
    second_job_id, second_event_id = create_event(db_session)

    with SessionLocal() as locker:
        locker.scalars(
            select(OutboxEvent)
            .where(OutboxEvent.id == first_event_id)
            .with_for_update()
        ).one()

        assert dispatch_pending_events() == 1

        with SessionLocal() as observer:
            assert observer.get(
                OutboxEvent, first_event_id
            ).published_at is None

            assert observer.get(
                OutboxEvent, second_event_id
            ).published_at is not None

        assert published_messages() == Counter({
            (str(second_job_id), "1"): 1
        })

        locker.rollback()

    assert dispatch_pending_events() == 1

    assert published_messages() == Counter({
        (str(first_job_id), "1"): 1,
        (str(second_job_id), "1"): 1,
    })


def test_concurrent_dispatch_respects_availability(db_session):
    ready = [
        create_event(db_session)
        for _ in range(5)
    ]

    future = [
        create_event(
            db_session,
            available_at=utc_now() + timedelta(hours=1),
        )
        for _ in range(5)
    ]

    barrier = Barrier(4)

    def dispatch():
        barrier.wait(timeout=10)
        return dispatch_pending_events()

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [
            pool.submit(dispatch)
            for _ in range(4)
        ]

        assert sum(
            f.result(timeout=20) for f in futures
        ) == 5

    db_session.expire_all()

    for _, event_id in future:
        event = db_session.get(OutboxEvent, event_id)

        assert event.published_at is None
        assert event.publish_attempts == 0

    assert published_messages() == Counter(
        (str(job_id), "1")
        for job_id, _ in ready
    )


@pytest.mark.parametrize("request_count", [2, 4, 8])
def test_concurrent_replay_service(
    db_session, request_count
):
    original_id, record_id = create_failure(db_session)

    barrier = Barrier(request_count)

    def competing_replay():
        with SessionLocal() as db:
            barrier.wait(timeout=10)

            try:
                replacement = replay_dead_letter(
                    db,
                    record_id,
                    payload={"value": 25},
                )

                replacement_id = replacement.id
                db.commit()

                return replacement_id

            except DeadLetterAlreadyReplayedError:
                db.rollback()
                return None

    with ThreadPoolExecutor(
        max_workers=request_count
    ) as pool:
        futures = [
            pool.submit(competing_replay)
            for _ in range(request_count)
        ]

        results = [
            future.result(timeout=20)
            for future in futures
        ]

    winners = [
        result for result in results
        if result is not None
    ]

    assert len(winners) == 1
    assert results.count(None) == request_count - 1

    db_session.expire_all()

    record = db_session.get(DeadLetterJob, record_id)
    original = db_session.get(Job, original_id)
    replacement = db_session.get(Job, winners[0])

    assert record.replayed_job_id == replacement.id
    assert record.replayed_at is not None
    assert original.status == JobStatus.FAILED
    assert original.payload == {"value": "invalid"}

    assert replacement.status == JobStatus.QUEUED
    assert replacement.attempts == 0
    assert replacement.payload == {"value": 25}

    assert len(rows(db_session, Job)) == 2
    assert len(rows(db_session, DeadLetterJob)) == 1

    events = rows(db_session, OutboxEvent)

    assert len(events) == 1
    assert events[0].job_id == replacement.id
    assert events[0].attempt_number == 1

    assert redis_client.xlen(STREAM_NAME) == 0


@pytest.mark.parametrize("request_count", [2, 4, 8])
def test_concurrent_replay_api(
    db_session, request_count
):
    original_id, record_id = create_failure(db_session)

    barrier = Barrier(request_count)

    def competing_request(value):
        with TestClient(app) as client:
            barrier.wait(timeout=10)

            response = client.post(
                f"/dead-letters/{record_id}/replay",
                json={"payload": {"value": value}},
            )

            return response.status_code, response.json()

    with ThreadPoolExecutor(
        max_workers=request_count
    ) as pool:
        futures = [
            pool.submit(competing_request, value)
            for value in range(request_count)
        ]

        results = [
            future.result(timeout=20)
            for future in futures
        ]

    statuses = Counter(
        status for status, _ in results
    )

    assert statuses == Counter({
        201: 1,
        409: request_count - 1,
    })

    winner = next(
        data for status, data in results
        if status == 201
    )

    for status, data in results:
        if status == 409:
            assert data["detail"] == (
                "Dead-letter record has already been replayed"
            )

    db_session.expire_all()

    record = db_session.get(DeadLetterJob, record_id)
    original = db_session.get(Job, original_id)
    replacement = db_session.get(
        Job, record.replayed_job_id
    )

    assert str(replacement.id) == winner["id"]
    assert replacement.payload == winner["payload"]
    assert replacement.status == JobStatus.QUEUED
    assert original.status == JobStatus.FAILED
    assert original.payload == {"value": "invalid"}

    assert len(rows(db_session, Job)) == 2
    assert len(rows(db_session, DeadLetterJob)) == 1
    assert len(rows(db_session, OutboxEvent)) == 1


def test_concurrent_independent_replays(db_session):
    created = [
        create_failure(db_session)
        for _ in range(4)
    ]

    barrier = Barrier(4)

    def replay(record_id):
        with SessionLocal() as db:
            barrier.wait(timeout=10)

            replacement = replay_dead_letter(
                db,
                record_id,
                payload={"value": 25},
            )

            replacement_id = replacement.id

            db.commit()

            return replacement_id

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [
            pool.submit(replay, record_id)
            for _, record_id in created
        ]

        replacements = [
            future.result(timeout=20)
            for future in futures
        ]

    assert len(set(replacements)) == 4

    db_session.expire_all()

    for (_, record_id), replacement_id in zip(
        created, replacements
    ):
        record = db_session.get(
            DeadLetterJob, record_id
        )

        assert record.replayed_job_id == replacement_id

    assert len(rows(db_session, Job)) == 8
    assert len(rows(db_session, DeadLetterJob)) == 4
    assert len(rows(db_session, OutboxEvent)) == 4

    assert dispatch_pending_events() == 4

    assert published_messages() == Counter(
        (str(job_id), "1")
        for job_id in replacements
    )


def test_publication_commit_failure_and_redelivery(
    db_session, monkeypatch
):
    job_id, event_id = create_event(db_session)

    def fail_commit(self):
        raise RuntimeError("Simulated commit failure")

    with monkeypatch.context() as patch:
        patch.setattr(Session, "commit", fail_commit)

        with pytest.raises(
            RuntimeError,
            match="Simulated commit failure",
        ):
            dispatch_pending_events()

    db_session.expire_all()

    event = db_session.get(OutboxEvent, event_id)

    assert event.published_at is None
    assert event.publish_attempts == 0

    assert published_messages() == Counter({
        (str(job_id), "1"): 1
    })

    assert dispatch_pending_events() == 1

    db_session.expire_all()

    event = db_session.get(OutboxEvent, event_id)

    assert event.published_at is not None
    assert event.publish_attempts == 1

    assert published_messages() == Counter({
        (str(job_id), "1"): 2
    })

    messages = redis_client.xrange(STREAM_NAME)

    results = [
        process_job(
            job_id,
            int(fields["attempt_number"]),
        )
        for _, fields in messages
    ]

    assert results == [True, False]

    db_session.expire_all()

    job = db_session.get(Job, job_id)

    assert job.status == JobStatus.COMPLETED
    assert job.attempts == 1
    assert job.result == {"input": 5, "result": 25}

    assert len(rows(db_session, OutboxEvent)) == 1
    assert rows(db_session, DeadLetterJob) == []
