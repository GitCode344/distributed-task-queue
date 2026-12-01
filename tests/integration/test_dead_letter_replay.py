from copy import deepcopy
from datetime import datetime, timezone
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.db.database import SessionLocal
from app.core.redis_client import redis_client
from app.models.job import Job, JobStatus
from app.models.dead_letter import DeadLetterJob, FailureReason
from app.models.outbox import OutboxEvent
from app.services.task_queue import STREAM_NAME
from app.services import dead_letter_replay as replay_module
from app.services.dead_letter_replay import (
    replay_dead_letter,
    DeadLetterNotFoundError,
    DeadLetterAlreadyReplayedError,
    DeadLetterInvalidStateError,
)


pytestmark = pytest.mark.integration

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)


def create_failure(
    db,
    reason=FailureReason.PERMANENT_FAILURE,
    status=JobStatus.FAILED,
):
    job = Job(
        task_type="example",
        payload={"value": "invalid", "nested": {"items": [1, 2]}},
        status=status,
        attempts=3,
        max_attempts=3,
        error="Original failure",
        completed_at=NOW,
    )

    db.add(job)
    db.flush()

    record = DeadLetterJob(
        job_id=job.id,
        task_type=job.task_type,
        payload=deepcopy(job.payload),
        failure_reason=reason,
        error=job.error,
        attempts=job.attempts,
        max_attempts=job.max_attempts,
        failed_at=NOW,
        created_at=NOW,
    )

    db.add(record)
    db.commit()

    return job, record


def rows(db, model):
    return db.scalars(select(model)).all()


def snapshot(record):
    return {
        column.name: deepcopy(getattr(record, column.name))
        for column in record.__table__.columns
    }


@pytest.mark.parametrize("reason", list(FailureReason))
def test_default_replay(db_session, reason):
    original, record = create_failure(db_session, reason)

    original_before = snapshot(original)
    record_before = snapshot(record)

    replacement = replay_dead_letter(
        db_session, record.id
    )

    db_session.commit()

    assert replacement.id != original.id
    assert replacement.task_type == original.task_type
    assert replacement.payload == original.payload
    assert replacement.status == JobStatus.QUEUED
    assert replacement.attempts == 0
    assert replacement.max_attempts == 3
    assert replacement.result is None
    assert replacement.error is None
    assert replacement.started_at is None
    assert replacement.completed_at is None
    assert replacement.created_at == replacement.updated_at

    assert record.replayed_job_id == replacement.id
    assert record.replayed_at == replacement.created_at

    events = rows(db_session, OutboxEvent)

    assert len(events) == 1

    event = events[0]

    assert event.job_id == replacement.id
    assert event.attempt_number == 1
    assert event.created_at == replacement.created_at
    assert event.available_at == replacement.created_at
    assert event.published_at is None
    assert event.publish_attempts == 0
    assert event.last_error is None

    assert snapshot(original) == original_before

    record_before["replayed_job_id"] = replacement.id
    record_before["replayed_at"] = replacement.created_at

    assert snapshot(record) == record_before
    assert len(rows(db_session, Job)) == 2
    assert len(rows(db_session, DeadLetterJob)) == 1
    assert redis_client.xlen(STREAM_NAME) == 0


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"value": 25},
        {"value": 0},
        {"nested": {"items": [3, 4]}},
    ],
)
def test_payload_override(db_session, payload):
    original, record = create_failure(db_session)

    before = snapshot(record)

    replacement = replay_dead_letter(
        db_session,
        record.id,
        payload=payload,
    )

    db_session.commit()

    assert replacement.payload == payload
    assert replacement.max_attempts == 3
    assert original.payload == before["payload"]
    assert record.payload == before["payload"]


@pytest.mark.parametrize("max_attempts", [1, 2, 5, 10])
def test_max_attempts_override(db_session, max_attempts):
    original, record = create_failure(db_session)

    replacement = replay_dead_letter(
        db_session,
        record.id,
        max_attempts=max_attempts,
    )

    db_session.commit()

    assert replacement.max_attempts == max_attempts
    assert replacement.payload == original.payload
    assert original.max_attempts == 3
    assert record.max_attempts == 3


def test_combined_overrides(db_session):
    original, record = create_failure(db_session)

    replacement = replay_dead_letter(
        db_session,
        record.id,
        payload={"value": 25},
        max_attempts=5,
    )

    db_session.commit()

    assert replacement.payload == {"value": 25}
    assert replacement.max_attempts == 5
    assert original.max_attempts == 3
    assert record.max_attempts == 3


def test_explicit_none_uses_defaults(db_session):
    original, record = create_failure(db_session)

    replacement = replay_dead_letter(
        db_session,
        record.id,
        payload=None,
        max_attempts=None,
    )

    db_session.commit()

    assert replacement.payload == original.payload
    assert replacement.max_attempts == original.max_attempts


def test_inherited_payload_is_deep_copied(db_session):
    original, record = create_failure(db_session)

    replacement = replay_dead_letter(
        db_session, record.id
    )

    assert replacement.payload is not record.payload

    assert (
        replacement.payload["nested"]
        is not record.payload["nested"]
    )

    replacement.payload["nested"]["items"].append(99)

    assert record.payload["nested"]["items"] == [1, 2]
    assert original.payload["nested"]["items"] == [1, 2]

    db_session.rollback()


def test_override_payload_is_deep_copied(db_session):
    _, record = create_failure(db_session)

    payload = {"nested": {"items": [1, 2]}}

    replacement = replay_dead_letter(
        db_session, record.id, payload=payload
    )

    assert replacement.payload is not payload
    assert replacement.payload["nested"] is not payload["nested"]

    payload["nested"]["items"].append(99)

    assert replacement.payload["nested"]["items"] == [1, 2]

    db_session.rollback()


@pytest.mark.parametrize(
    "payload",
    [[], "invalid", 123, True, 1.5],
)
def test_invalid_payload(db_session, payload):
    _, record = create_failure(db_session)

    with pytest.raises(
        ValueError, match="Payload must be a dictionary"
    ):
        replay_dead_letter(
            db_session, record.id, payload=payload
        )

    assert len(rows(db_session, Job)) == 1
    assert rows(db_session, OutboxEvent) == []
    assert record.replayed_job_id is None


@pytest.mark.parametrize(
    "max_attempts",
    [
        0, -1, 11, 100,
        True, False,
        1.0, 2.5,
        "3", [], {},
    ],
)
def test_invalid_max_attempts(db_session, max_attempts):
    _, record = create_failure(db_session)

    with pytest.raises(
        ValueError,
        match="Maximum attempts must be between 1 and 10",
    ):
        replay_dead_letter(
            db_session,
            record.id,
            max_attempts=max_attempts,
        )

    assert len(rows(db_session, Job)) == 1
    assert rows(db_session, OutboxEvent) == []
    assert record.replayed_job_id is None


def test_unknown_dead_letter(db_session):
    with pytest.raises(
        DeadLetterNotFoundError,
        match="Dead-letter record not found",
    ):
        replay_dead_letter(db_session, uuid4())

    assert rows(db_session, Job) == []
    assert rows(db_session, DeadLetterJob) == []
    assert rows(db_session, OutboxEvent) == []


@pytest.mark.parametrize(
    "status",
    [
        JobStatus.QUEUED,
        JobStatus.RUNNING,
        JobStatus.COMPLETED,
    ],
)
def test_invalid_original_status(db_session, status):
    original, record = create_failure(
        db_session, status=status
    )

    before = snapshot(original)

    with pytest.raises(
        DeadLetterInvalidStateError,
        match="Original job is not in a failed state",
    ):
        replay_dead_letter(db_session, record.id)

    assert snapshot(original) == before
    assert record.replayed_job_id is None
    assert rows(db_session, OutboxEvent) == []
    assert len(rows(db_session, Job)) == 1


def test_missing_original_defensive_branch(
    db_session, monkeypatch
):
    _, record = create_failure(db_session)

    real_get = db_session.get

    def simulated_get(model, identifier, *args, **kwargs):
        if model is Job:
            return None

        return real_get(model, identifier, *args, **kwargs)

    monkeypatch.setattr(db_session, "get", simulated_get)

    with pytest.raises(
        DeadLetterInvalidStateError,
        match="Original job is not in a failed state",
    ):
        replay_dead_letter(db_session, record.id)

    assert record.replayed_job_id is None
    assert rows(db_session, OutboxEvent) == []


def test_duplicate_replay_rejected(db_session):
    _, record = create_failure(db_session)

    replacement = replay_dead_letter(
        db_session, record.id
    )

    db_session.commit()

    replacement_id = replacement.id
    before = snapshot(record)

    with pytest.raises(
        DeadLetterAlreadyReplayedError,
        match="Dead-letter record has already been replayed",
    ):
        replay_dead_letter(
            db_session,
            record.id,
            payload={"value": 99},
            max_attempts=10,
        )

    db_session.rollback()

    assert snapshot(record) == before
    assert record.replayed_job_id == replacement_id
    assert len(rows(db_session, Job)) == 2
    assert len(rows(db_session, OutboxEvent)) == 1


def test_replay_requires_caller_commit(db_session):
    _, record = create_failure(db_session)

    record_id = record.id

    replacement = replay_dead_letter(
        db_session, record_id
    )

    replacement_id = replacement.id

    with SessionLocal() as observer:
        assert observer.get(Job, replacement_id) is None

        assert observer.get(
            DeadLetterJob, record_id
        ).replayed_job_id is None

        assert rows(observer, OutboxEvent) == []

    db_session.commit()

    with SessionLocal() as observer:
        assert observer.get(Job, replacement_id) is not None

        assert observer.get(
            DeadLetterJob, record_id
        ).replayed_job_id == replacement_id

        assert len(rows(observer, OutboxEvent)) == 1


def test_replay_atomic_rollback(db_session):
    original, record = create_failure(db_session)

    original_before = snapshot(original)
    record_before = snapshot(record)

    replacement = replay_dead_letter(
        db_session, record.id
    )

    replacement_id = replacement.id

    db_session.rollback()

    assert db_session.get(Job, replacement_id) is None
    assert snapshot(original) == original_before
    assert snapshot(record) == record_before
    assert rows(db_session, OutboxEvent) == []
    assert len(rows(db_session, Job)) == 1
    assert redis_client.xlen(STREAM_NAME) == 0

    successful_replay = replay_dead_letter(
        db_session, record.id
    )

    db_session.commit()

    assert record.replayed_job_id == successful_replay.id
    assert len(rows(db_session, Job)) == 2
    assert len(rows(db_session, OutboxEvent)) == 1


def test_outbox_failure_rolls_back_replay(
    db_session, monkeypatch
):
    original, record = create_failure(db_session)

    original_before = snapshot(original)
    record_before = snapshot(record)

    def fail_outbox(*args, **kwargs):
        raise RuntimeError("Simulated outbox failure")

    with monkeypatch.context() as patch:
        patch.setattr(
            replay_module, "OutboxEvent", fail_outbox
        )

        with pytest.raises(
            RuntimeError, match="Simulated outbox failure"
        ):
            replay_dead_letter(db_session, record.id)

        db_session.rollback()

    assert snapshot(original) == original_before
    assert snapshot(record) == record_before
    assert len(rows(db_session, Job)) == 1
    assert rows(db_session, OutboxEvent) == []
    assert redis_client.xlen(STREAM_NAME) == 0

    replacement = replay_dead_letter(
        db_session, record.id
    )

    db_session.commit()

    assert record.replayed_job_id == replacement.id
    assert len(rows(db_session, OutboxEvent)) == 1


def test_independent_dead_letters_can_be_replayed(db_session):
    first_job, first_record = create_failure(db_session)
    second_job, second_record = create_failure(db_session)

    first = replay_dead_letter(
        db_session, first_record.id
    )

    second = replay_dead_letter(
        db_session, second_record.id
    )

    db_session.commit()

    assert first.id != second.id
    assert first_record.replayed_job_id == first.id
    assert second_record.replayed_job_id == second.id

    assert first_job.status == JobStatus.FAILED
    assert second_job.status == JobStatus.FAILED

    assert len(rows(db_session, Job)) == 4
    assert len(rows(db_session, DeadLetterJob)) == 2
    assert len(rows(db_session, OutboxEvent)) == 2

    assert redis_client.xlen(STREAM_NAME) == 0
