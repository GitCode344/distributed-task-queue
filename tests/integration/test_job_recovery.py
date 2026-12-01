from datetime import datetime, timedelta, timezone
from uuid import UUID

import pytest
from sqlalchemy import select

from app.models.job import Job, JobStatus
from app.models.outbox import OutboxEvent
from app.models.dead_letter import DeadLetterJob, FailureReason
from app.services import job_recovery
from app.services.job_recovery import recover_stale_jobs


pytestmark = pytest.mark.integration

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
RECOVERY_ERROR = "Execution interrupted or timed out"


@pytest.fixture(autouse=True)
def fixed_clock(monkeypatch):
    monkeypatch.setattr(job_recovery, "utc_now", lambda: NOW)


def create_job(
    db,
    *,
    status=JobStatus.RUNNING,
    age=120,
    attempts=1,
    max_attempts=3,
    job_id=None,
):
    job = Job(
        task_type="example",
        payload={"value": 5},
        status=status,
        attempts=attempts,
        max_attempts=max_attempts,
        result={"previous": True},
        error="Previous error",
        created_at=NOW - timedelta(seconds=300),
        updated_at=NOW - timedelta(seconds=age),
        started_at=NOW - timedelta(seconds=age),
        completed_at=None,
    )

    if job_id is not None:
        job.id = job_id

    db.add(job)
    db.flush()
    db.commit()

    return job


def outbox_records(db):
    return db.scalars(select(OutboxEvent)).all()


def dead_letter_records(db):
    return db.scalars(select(DeadLetterJob)).all()


@pytest.mark.parametrize("timeout", [0, -1, -100])
def test_invalid_timeout(db_session, timeout):
    with pytest.raises(
        ValueError, match="Recovery timeout must be positive"
    ):
        recover_stale_jobs(db_session, timeout_seconds=timeout)


@pytest.mark.parametrize("batch_size", [0, -1, -100])
def test_invalid_batch_size(db_session, batch_size):
    with pytest.raises(
        ValueError, match="Recovery batch size must be positive"
    ):
        recover_stale_jobs(db_session, batch_size=batch_size)


def test_empty_database(db_session):
    assert recover_stale_jobs(db_session) == (0, 0)
    assert outbox_records(db_session) == []
    assert dead_letter_records(db_session) == []


@pytest.mark.parametrize(
    "attempts,max_attempts,expected_delay",
    [
        (1, 3, 2),
        (2, 3, 4),
        (3, 5, 8),
        (4, 6, 16),
        (5, 7, 32),
        (6, 8, 60),
        (9, 10, 60),
    ],
)
def test_recovery_retry_scheduling(
    db_session, attempts, max_attempts, expected_delay
):
    job = create_job(
        db_session,
        attempts=attempts,
        max_attempts=max_attempts,
    )

    assert recover_stale_jobs(db_session) == (1, 0)

    db_session.commit()
    db_session.refresh(job)

    assert job.status == JobStatus.QUEUED
    assert job.attempts == attempts
    assert job.max_attempts == max_attempts
    assert job.started_at is None
    assert job.completed_at is None
    assert job.result is None
    assert job.error == RECOVERY_ERROR
    assert job.payload == {"value": 5}

    events = outbox_records(db_session)

    assert len(events) == 1

    event = events[0]

    assert event.job_id == job.id
    assert event.attempt_number == attempts + 1
    assert event.created_at == NOW
    assert event.available_at == NOW + timedelta(
        seconds=expected_delay
    )
    assert event.published_at is None
    assert event.publish_attempts == 0
    assert event.last_error is None
    assert dead_letter_records(db_session) == []


@pytest.mark.parametrize("attempts", [1, 3, 10])
def test_recovery_exhausted(db_session, attempts):
    job = create_job(
        db_session,
        attempts=attempts,
        max_attempts=attempts,
    )

    original_started_at = job.started_at

    assert recover_stale_jobs(db_session) == (0, 1)

    db_session.commit()
    db_session.refresh(job)

    assert job.status == JobStatus.FAILED
    assert job.attempts == attempts
    assert job.max_attempts == attempts
    assert job.started_at == original_started_at
    assert job.completed_at == NOW
    assert job.result is None
    assert job.error == RECOVERY_ERROR
    assert outbox_records(db_session) == []

    records = dead_letter_records(db_session)

    assert len(records) == 1

    record = records[0]

    assert record.job_id == job.id
    assert record.task_type == job.task_type
    assert record.payload == job.payload
    assert record.failure_reason == FailureReason.RECOVERY_EXHAUSTED
    assert record.error == RECOVERY_ERROR
    assert record.attempts == attempts
    assert record.max_attempts == attempts
    assert record.failed_at == NOW
    assert record.replayed_job_id is None
    assert record.replayed_at is None


@pytest.mark.parametrize(
    "age,expected",
    [
        (0, (0, 0)),
        (59, (0, 0)),
        (60, (1, 0)),
        (61, (1, 0)),
    ],
)
def test_default_timeout_boundary(db_session, age, expected):
    job = create_job(db_session, age=age)

    assert recover_stale_jobs(db_session) == expected

    if expected == (0, 0):
        assert job.status == JobStatus.RUNNING
        assert outbox_records(db_session) == []
    else:
        assert job.status == JobStatus.QUEUED
        assert len(outbox_records(db_session)) == 1


@pytest.mark.parametrize(
    "age,expected",
    [
        (9, (0, 0)),
        (10, (1, 0)),
        (11, (1, 0)),
    ],
)
def test_custom_timeout_boundary(db_session, age, expected):
    create_job(db_session, age=age)

    assert recover_stale_jobs(
        db_session, timeout_seconds=10
    ) == expected


@pytest.mark.parametrize(
    "status",
    [
        JobStatus.QUEUED,
        JobStatus.COMPLETED,
        JobStatus.FAILED,
    ],
)
def test_non_running_jobs_are_unchanged(db_session, status):
    job = create_job(db_session, status=status)

    original_started_at = job.started_at
    original_updated_at = job.updated_at

    assert recover_stale_jobs(db_session) == (0, 0)

    db_session.refresh(job)

    assert job.status == status
    assert job.attempts == 1
    assert job.started_at == original_started_at
    assert job.updated_at == original_updated_at
    assert job.result == {"previous": True}
    assert job.error == "Previous error"
    assert outbox_records(db_session) == []
    assert dead_letter_records(db_session) == []


def test_running_job_without_start_time(db_session):
    job = create_job(db_session)
    job.started_at = None
    db_session.commit()

    assert recover_stale_jobs(db_session) == (0, 0)
    assert job.status == JobStatus.RUNNING
    assert outbox_records(db_session) == []
    assert dead_letter_records(db_session) == []


def test_mixed_recovery_batch(db_session):
    retry_job = create_job(db_session, attempts=1)
    exhausted_job = create_job(
        db_session, attempts=3, max_attempts=3
    )
    active_job = create_job(db_session, age=20)
    completed_job = create_job(
        db_session, status=JobStatus.COMPLETED
    )

    assert recover_stale_jobs(db_session) == (1, 1)

    db_session.commit()

    assert retry_job.status == JobStatus.QUEUED
    assert exhausted_job.status == JobStatus.FAILED
    assert active_job.status == JobStatus.RUNNING
    assert completed_job.status == JobStatus.COMPLETED

    assert len(outbox_records(db_session)) == 1
    assert len(dead_letter_records(db_session)) == 1


@pytest.mark.parametrize("batch_size", [1, 2, 3, 10])
def test_batch_limit(db_session, batch_size):
    jobs = [
        create_job(db_session, age=180),
        create_job(db_session, age=150),
        create_job(db_session, age=120),
    ]

    expected = min(batch_size, len(jobs))

    assert recover_stale_jobs(
        db_session, batch_size=batch_size
    ) == (expected, 0)

    db_session.commit()

    for index, job in enumerate(jobs):
        expected_status = (
            JobStatus.QUEUED
            if index < expected
            else JobStatus.RUNNING
        )
        assert job.status == expected_status

    assert len(outbox_records(db_session)) == expected

    assert recover_stale_jobs(db_session) == (
        len(jobs) - expected, 0
    )

    assert len(outbox_records(db_session)) == len(jobs)


def test_equal_timestamp_ordering(db_session):
    higher_id = create_job(
        db_session, job_id=UUID(int=2)
    )
    lower_id = create_job(
        db_session, job_id=UUID(int=1)
    )

    assert recover_stale_jobs(
        db_session, batch_size=1
    ) == (1, 0)

    assert lower_id.status == JobStatus.QUEUED
    assert higher_id.status == JobStatus.RUNNING


def test_repeated_recovery_is_idempotent(db_session):
    create_job(db_session)
    create_job(db_session, attempts=3, max_attempts=3)

    assert recover_stale_jobs(db_session) == (1, 1)

    db_session.commit()

    for _ in range(3):
        assert recover_stale_jobs(db_session) == (0, 0)
        db_session.commit()

    assert len(outbox_records(db_session)) == 1
    assert len(dead_letter_records(db_session)) == 1


def test_recovery_transaction_rollback(db_session):
    retry_job = create_job(db_session)
    failed_job = create_job(
        db_session, attempts=3, max_attempts=3
    )

    assert recover_stale_jobs(db_session) == (1, 1)

    db_session.rollback()

    assert retry_job.status == JobStatus.RUNNING
    assert failed_job.status == JobStatus.RUNNING
    assert retry_job.result == {"previous": True}
    assert failed_job.result == {"previous": True}
    assert outbox_records(db_session) == []
    assert dead_letter_records(db_session) == []

    assert recover_stale_jobs(db_session) == (1, 1)

    db_session.commit()

    assert len(outbox_records(db_session)) == 1
    assert len(dead_letter_records(db_session)) == 1


def test_recovery_failure_rolls_back_entire_batch(
    db_session, monkeypatch
):
    retry_job = create_job(db_session, age=180)
    failed_job = create_job(
        db_session,
        age=120,
        attempts=3,
        max_attempts=3,
    )

    original_record = job_recovery.record_dead_letter

    def insert_then_fail(*args, **kwargs):
        original_record(*args, **kwargs)
        raise RuntimeError("Simulated recovery failure")

    monkeypatch.setattr(
        job_recovery, "record_dead_letter", insert_then_fail
    )

    with pytest.raises(
        RuntimeError, match="Simulated recovery failure"
    ):
        recover_stale_jobs(db_session)

    db_session.rollback()

    assert retry_job.status == JobStatus.RUNNING
    assert failed_job.status == JobStatus.RUNNING
    assert retry_job.error == "Previous error"
    assert failed_job.error == "Previous error"
    assert outbox_records(db_session) == []
    assert dead_letter_records(db_session) == []

    monkeypatch.setattr(
        job_recovery, "record_dead_letter", original_record
    )

    assert recover_stale_jobs(db_session) == (1, 1)

    db_session.commit()

    assert retry_job.status == JobStatus.QUEUED
    assert failed_job.status == JobStatus.FAILED
    assert len(outbox_records(db_session)) == 1
    assert len(dead_letter_records(db_session)) == 1
