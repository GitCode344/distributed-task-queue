from datetime import datetime, timedelta, timezone, tzinfo
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.db.database import SessionLocal
from app.models.job import Job, JobStatus
from app.models.dead_letter import DeadLetterJob, FailureReason
from app.services.dead_letter import record_dead_letter


pytestmark = pytest.mark.integration

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)


class UndefinedOffset(tzinfo):
    def utcoffset(self, dt):
        return None


def create_job(db, status=JobStatus.FAILED):
    job = Job(
        task_type="example",
        payload={"value": "invalid"},
        status=status,
        attempts=1 if status == JobStatus.FAILED else 0,
        max_attempts=3,
        error="Expected a numeric value",
        completed_at=NOW if status == JobStatus.FAILED else None,
    )

    db.add(job)
    db.flush()
    db.commit()

    return job


def record_arguments(job, **overrides):
    arguments = {
        "job_id": job.id,
        "task_type": job.task_type,
        "payload": job.payload,
        "failure_reason": FailureReason.PERMANENT_FAILURE,
        "error": "Expected a numeric value",
        "attempts": 1,
        "max_attempts": 3,
        "failed_at": NOW,
    }

    arguments.update(overrides)

    return arguments


def all_records(db):
    return db.scalars(select(DeadLetterJob)).all()


@pytest.mark.parametrize("reason", list(FailureReason))
def test_record_failure_reason(db_session, reason):
    job = create_job(db_session)

    record_id = record_dead_letter(
        db_session,
        **record_arguments(job, failure_reason=reason),
    )

    assert isinstance(record_id, UUID)

    db_session.commit()

    record = db_session.get(DeadLetterJob, record_id)

    assert record is not None
    assert record.id == record_id
    assert record.job_id == job.id
    assert record.task_type == job.task_type
    assert record.payload == job.payload
    assert record.failure_reason == reason
    assert record.error == "Expected a numeric value"
    assert record.attempts == 1
    assert record.max_attempts == 3
    assert record.failed_at == NOW
    assert record.created_at.tzinfo is not None
    assert record.replayed_job_id is None
    assert record.replayed_at is None
    assert len(all_records(db_session)) == 1


@pytest.mark.parametrize(
    "attempts,max_attempts",
    [(1, 1), (1, 3), (3, 3), (10, 10)],
)
def test_valid_attempt_counts(
    db_session, attempts, max_attempts
):
    job = create_job(db_session)

    record_id = record_dead_letter(
        db_session,
        **record_arguments(
            job,
            attempts=attempts,
            max_attempts=max_attempts,
        ),
    )

    db_session.commit()

    record = db_session.get(DeadLetterJob, record_id)

    assert record.attempts == attempts
    assert record.max_attempts == max_attempts


@pytest.mark.parametrize(
    "reason",
    [None, "PERMANENT_FAILURE", "UNKNOWN", 1],
)
def test_invalid_failure_reason(db_session, reason):
    job = create_job(db_session)

    with pytest.raises(
        ValueError, match="Invalid failure reason"
    ):
        record_dead_letter(
            db_session,
            **record_arguments(job, failure_reason=reason),
        )

    assert all_records(db_session) == []


@pytest.mark.parametrize(
    "attempts,max_attempts",
    [
        (True, 3),
        (False, 3),
        (1, True),
        (1, False),
        (1.0, 3),
        (1, 3.0),
        ("1", 3),
        (1, "3"),
        (None, 3),
        (1, None),
    ],
)
def test_non_integer_attempt_counts(
    db_session, attempts, max_attempts
):
    job = create_job(db_session)

    with pytest.raises(
        ValueError, match="Attempt counts must be integers"
    ):
        record_dead_letter(
            db_session,
            **record_arguments(
                job,
                attempts=attempts,
                max_attempts=max_attempts,
            ),
        )

    assert all_records(db_session) == []


@pytest.mark.parametrize(
    "attempts,max_attempts",
    [(0, 3), (-1, 3), (4, 3), (1, 0), (1, -1)],
)
def test_invalid_attempt_ranges(
    db_session, attempts, max_attempts
):
    job = create_job(db_session)

    with pytest.raises(
        ValueError, match="Invalid attempt counts"
    ):
        record_dead_letter(
            db_session,
            **record_arguments(
                job,
                attempts=attempts,
                max_attempts=max_attempts,
            ),
        )

    assert all_records(db_session) == []


@pytest.mark.parametrize("error", [None, 123, [], {}])
def test_invalid_error_type(db_session, error):
    job = create_job(db_session)

    with pytest.raises(
        ValueError, match="Error must be a string"
    ):
        record_dead_letter(
            db_session,
            **record_arguments(job, error=error),
        )

    assert all_records(db_session) == []


@pytest.mark.parametrize(
    "failed_at",
    [None, "2026-01-01", 123],
)
def test_invalid_timestamp_type(db_session, failed_at):
    job = create_job(db_session)

    with pytest.raises(
        ValueError, match="Invalid failure timestamp"
    ):
        record_dead_letter(
            db_session,
            **record_arguments(job, failed_at=failed_at),
        )

    assert all_records(db_session) == []


@pytest.mark.parametrize(
    "failed_at",
    [
        datetime(2026, 1, 1),
        datetime(2026, 1, 1, tzinfo=UndefinedOffset()),
    ],
)
def test_timestamp_requires_timezone(
    db_session, failed_at
):
    job = create_job(db_session)

    with pytest.raises(
        ValueError,
        match="Failure timestamp must be timezone-aware",
    ):
        record_dead_letter(
            db_session,
            **record_arguments(job, failed_at=failed_at),
        )

    assert all_records(db_session) == []


def test_non_utc_timestamp(db_session):
    job = create_job(db_session)

    local_timestamp = NOW.astimezone(
        timezone(timedelta(hours=-5))
    )

    record_id = record_dead_letter(
        db_session,
        **record_arguments(
            job, failed_at=local_timestamp
        ),
    )

    db_session.commit()

    record = db_session.get(DeadLetterJob, record_id)

    assert record.failed_at == NOW


def test_duplicate_record_preserves_original(db_session):
    job = create_job(db_session)

    original_id = record_dead_letter(
        db_session, **record_arguments(job)
    )

    db_session.commit()

    duplicate_id = record_dead_letter(
        db_session,
        **record_arguments(
            job,
            payload={"changed": True},
            error="Different error",
            failure_reason=FailureReason.RETRIES_EXHAUSTED,
            attempts=3,
            failed_at=NOW + timedelta(seconds=10),
        ),
    )

    assert duplicate_id is None

    db_session.commit()

    records = all_records(db_session)

    assert len(records) == 1

    record = records[0]

    assert record.id == original_id
    assert record.payload == {"value": "invalid"}
    assert record.error == "Expected a numeric value"
    assert record.failure_reason == FailureReason.PERMANENT_FAILURE
    assert record.attempts == 1
    assert record.failed_at == NOW


def test_distinct_jobs_have_distinct_records(db_session):
    first = create_job(db_session)
    second = create_job(db_session)

    first_id = record_dead_letter(
        db_session, **record_arguments(first)
    )

    second_id = record_dead_letter(
        db_session, **record_arguments(second)
    )

    db_session.commit()

    assert first_id != second_id
    assert len(all_records(db_session)) == 2


def test_record_requires_caller_commit(db_session):
    job = create_job(db_session)

    record_id = record_dead_letter(
        db_session, **record_arguments(job)
    )

    assert db_session.get(
        DeadLetterJob, record_id
    ) is not None

    with SessionLocal() as observer:
        assert observer.get(
            DeadLetterJob, record_id
        ) is None

    db_session.commit()

    with SessionLocal() as observer:
        assert observer.get(
            DeadLetterJob, record_id
        ) is not None


def test_record_rollback(db_session):
    job = create_job(db_session)

    record_id = record_dead_letter(
        db_session, **record_arguments(job)
    )

    assert record_id is not None

    db_session.rollback()

    assert all_records(db_session) == []

    replacement_id = record_dead_letter(
        db_session, **record_arguments(job)
    )

    db_session.commit()

    assert replacement_id is not None
    assert len(all_records(db_session)) == 1


def test_job_and_record_atomic_rollback(db_session):
    job = create_job(
        db_session, status=JobStatus.QUEUED
    )

    job.status = JobStatus.FAILED
    job.attempts = 1
    job.completed_at = NOW

    db_session.flush()

    record_dead_letter(
        db_session, **record_arguments(job)
    )

    db_session.rollback()

    db_session.refresh(job)

    assert job.status == JobStatus.QUEUED
    assert job.attempts == 0
    assert job.completed_at is None
    assert all_records(db_session) == []


def test_missing_original_job_foreign_key(db_session):
    job = create_job(db_session)

    with pytest.raises(IntegrityError) as exc:
        record_dead_letter(
            db_session,
            **record_arguments(job, job_id=uuid4()),
        )

    assert exc.value.orig.sqlstate == "23503"

    db_session.rollback()

    assert all_records(db_session) == []


@pytest.mark.parametrize(
    "overrides",
    [
        {"attempts": 0},
        {"attempts": -1},
        {"attempts": 4},
        {"max_attempts": 0},
        {"max_attempts": -1},
    ],
)
def test_database_attempt_constraints(
    db_session, overrides
):
    job = create_job(db_session)

    record = DeadLetterJob(
        **record_arguments(job, **overrides)
    )

    db_session.add(record)

    with pytest.raises(IntegrityError) as exc:
        db_session.flush()

    assert exc.value.orig.sqlstate == "23514"

    db_session.rollback()

    assert all_records(db_session) == []


def test_database_unique_original_job(db_session):
    job = create_job(db_session)

    record_dead_letter(
        db_session, **record_arguments(job)
    )

    db_session.commit()

    db_session.add(
        DeadLetterJob(**record_arguments(job))
    )

    with pytest.raises(IntegrityError) as exc:
        db_session.flush()

    assert exc.value.orig.sqlstate == "23505"
    assert (
        exc.value.orig.diag.constraint_name
        == "uq_dead_letter_job"
    )

    db_session.rollback()

    assert len(all_records(db_session)) == 1


@pytest.mark.parametrize(
    "has_replay_id,has_replay_time",
    [(True, False), (False, True)],
)
def test_replay_consistency_constraint(
    db_session, has_replay_id, has_replay_time
):
    original = create_job(db_session)
    replacement = create_job(
        db_session, status=JobStatus.QUEUED
    )

    record = DeadLetterJob(
        **record_arguments(original),
        replayed_job_id=(
            replacement.id if has_replay_id else None
        ),
        replayed_at=NOW if has_replay_time else None,
    )

    db_session.add(record)

    with pytest.raises(IntegrityError) as exc:
        db_session.flush()

    assert exc.value.orig.sqlstate == "23514"
    assert (
        exc.value.orig.diag.constraint_name
        == "ck_dead_letter_replay_consistency"
    )

    db_session.rollback()


def test_self_replay_constraint(db_session):
    job = create_job(db_session)

    db_session.add(
        DeadLetterJob(
            **record_arguments(job),
            replayed_job_id=job.id,
            replayed_at=NOW,
        )
    )

    with pytest.raises(IntegrityError) as exc:
        db_session.flush()

    assert exc.value.orig.sqlstate == "23514"
    assert (
        exc.value.orig.diag.constraint_name
        == "ck_dead_letter_distinct_replay"
    )

    db_session.rollback()


def test_missing_replay_job_foreign_key(db_session):
    job = create_job(db_session)

    db_session.add(
        DeadLetterJob(
            **record_arguments(job),
            replayed_job_id=uuid4(),
            replayed_at=NOW,
        )
    )

    with pytest.raises(IntegrityError) as exc:
        db_session.flush()

    assert exc.value.orig.sqlstate == "23503"

    db_session.rollback()


def test_unique_replayed_job_constraint(db_session):
    first = create_job(db_session)
    second = create_job(db_session)
    replacement = create_job(
        db_session, status=JobStatus.QUEUED
    )

    db_session.add(
        DeadLetterJob(
            **record_arguments(first),
            replayed_job_id=replacement.id,
            replayed_at=NOW,
        )
    )

    db_session.commit()

    db_session.add(
        DeadLetterJob(
            **record_arguments(second),
            replayed_job_id=replacement.id,
            replayed_at=NOW,
        )
    )

    with pytest.raises(IntegrityError) as exc:
        db_session.flush()

    assert exc.value.orig.sqlstate == "23505"
    assert (
        exc.value.orig.diag.constraint_name
        == "uq_dead_letter_replayed_job"
    )

    db_session.rollback()

    assert len(all_records(db_session)) == 1


def test_valid_replay_relationship(db_session):
    original = create_job(db_session)
    replacement = create_job(
        db_session, status=JobStatus.QUEUED
    )

    record = DeadLetterJob(
        **record_arguments(original),
        replayed_job_id=replacement.id,
        replayed_at=NOW,
    )

    db_session.add(record)
    db_session.commit()
    db_session.refresh(record)

    assert record.job_id == original.id
    assert record.replayed_job_id == replacement.id
    assert record.replayed_at == NOW


@pytest.mark.parametrize(
    "delete_original", [True, False]
)
def test_referenced_jobs_cannot_be_deleted(
    db_session, delete_original
):
    original = create_job(db_session)
    replacement = create_job(
        db_session, status=JobStatus.QUEUED
    )

    db_session.add(
        DeadLetterJob(
            **record_arguments(original),
            replayed_job_id=replacement.id,
            replayed_at=NOW,
        )
    )

    db_session.commit()

    target = original if delete_original else replacement

    db_session.delete(target)

    with pytest.raises(IntegrityError) as exc:
        db_session.flush()

    assert exc.value.orig.sqlstate == "23503"

    db_session.rollback()

    assert len(all_records(db_session)) == 1
    assert db_session.get(Job, original.id) is not None
    assert db_session.get(Job, replacement.id) is not None
