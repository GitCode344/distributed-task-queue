from uuid import uuid4
from unittest.mock import Mock

import pytest
from sqlalchemy import select, func

from app.db.database import SessionLocal
from app.models.job import Job, JobStatus, utc_now
from app.models.outbox import OutboxEvent
from app.models.dead_letter import DeadLetterJob, FailureReason
from worker import executor
from worker.tasks.exceptions import RetryableTaskError

pytestmark = pytest.mark.integration


@pytest.fixture
def create_job(db_session):
    def create(
        task_type="example",
        payload=None,
        status=JobStatus.QUEUED,
        attempts=0,
        max_attempts=3
    ):
        job = Job(
            task_type=task_type,
            payload={"value": 5} if payload is None else payload,
            status=status,
            attempts=attempts,
            max_attempts=max_attempts
        )

        db_session.add(job)
        db_session.flush()

        job_id = job.id

        db_session.add(
            OutboxEvent(job_id=job_id, attempt_number=1)
        )

        db_session.commit()

        return job_id

    return create


def get_job(db_session, job_id):
    db_session.expire_all()
    return db_session.get(Job, job_id)


def get_events(db_session, job_id):
    db_session.expire_all()

    return db_session.scalars(
        select(OutboxEvent)
        .where(OutboxEvent.job_id == job_id)
        .order_by(OutboxEvent.attempt_number)
    ).all()


def get_dead_letters(db_session, job_id):
    db_session.expire_all()

    return db_session.scalars(
        select(DeadLetterJob).where(
            DeadLetterJob.job_id == job_id
        )
    ).all()


@pytest.mark.parametrize(
    "attempt",
    [0, -1, True, False, None, "1", 1.0, 1.5]
)
def test_invalid_expected_attempt(attempt):
    with pytest.raises(
        ValueError,
        match="Expected attempt must be a positive integer"
    ):
        executor.process_job(uuid4(), attempt)


def test_missing_job(db_session, monkeypatch):
    handler = Mock()
    monkeypatch.setattr(executor, "execute_task", handler)

    assert executor.process_job(uuid4(), 1) is False

    handler.assert_not_called()


def test_successful_execution(create_job, db_session):
    job_id = create_job()

    assert executor.process_job(job_id, 1) is True

    job = get_job(db_session, job_id)

    assert job.status == JobStatus.COMPLETED
    assert job.attempts == 1
    assert job.result == {"input": 5, "result": 25}
    assert job.error is None
    assert job.started_at is not None
    assert job.completed_at >= job.started_at
    assert len(get_events(db_session, job_id)) == 1
    assert get_dead_letters(db_session, job_id) == []


def test_duplicate_execution(
    create_job, db_session, monkeypatch
):
    job_id = create_job()

    handler = Mock(return_value={"result": 25})
    monkeypatch.setattr(executor, "execute_task", handler)

    assert executor.process_job(job_id, 1) is True
    assert executor.process_job(job_id, 1) is False
    assert executor.process_job(job_id, 2) is False

    handler.assert_called_once_with(
        "example", {"value": 5}, attempt=1
    )

    job = get_job(db_session, job_id)

    assert job.status == JobStatus.COMPLETED
    assert job.attempts == 1
    assert job.result == {"result": 25}


@pytest.mark.parametrize(
    "status",
    [JobStatus.RUNNING, JobStatus.COMPLETED, JobStatus.FAILED]
)
def test_nonqueued_job_not_claimed(
    create_job, db_session, monkeypatch, status
):
    job_id = create_job(status=status, attempts=1)

    handler = Mock()
    monkeypatch.setattr(executor, "execute_task", handler)

    assert executor.process_job(job_id, 2) is False

    handler.assert_not_called()

    job = get_job(db_session, job_id)

    assert job.status == status
    assert job.attempts == 1


@pytest.mark.parametrize(
    "attempts, expected_attempt, max_attempts",
    [
        (0, 2, 3),
        (1, 1, 3),
        (1, 3, 3),
        (3, 4, 3)
    ]
)
def test_unclaimable_attempt(
    create_job,
    db_session,
    monkeypatch,
    attempts,
    expected_attempt,
    max_attempts
):
    job_id = create_job(
        attempts=attempts,
        max_attempts=max_attempts
    )

    handler = Mock()
    monkeypatch.setattr(executor, "execute_task", handler)

    assert executor.process_job(
        job_id, expected_attempt
    ) is False

    handler.assert_not_called()

    job = get_job(db_session, job_id)

    assert job.status == JobStatus.QUEUED
    assert job.attempts == attempts


@pytest.mark.parametrize(
    "task_type, payload, expected_error",
    [
        (
            "example",
            {"value": "invalid"},
            "Expected a numeric value"
        ),
        (
            "unknown_task",
            {},
            "Unsupported task type"
        )
    ]
)
def test_permanent_failure(
    create_job,
    db_session,
    task_type,
    payload,
    expected_error
):
    job_id = create_job(
        task_type=task_type,
        payload=payload
    )

    assert executor.process_job(job_id, 1) is True

    job = get_job(db_session, job_id)

    assert job.status == JobStatus.FAILED
    assert job.attempts == 1
    assert job.result is None
    assert expected_error in job.error
    assert job.completed_at is not None

    records = get_dead_letters(db_session, job_id)

    assert len(records) == 1

    record = records[0]

    assert record.failure_reason == FailureReason.PERMANENT_FAILURE
    assert record.error == job.error
    assert record.payload == payload
    assert record.task_type == task_type
    assert record.attempts == 1
    assert record.max_attempts == 3
    assert record.failed_at == job.completed_at

    assert len(get_events(db_session, job_id)) == 1
    assert executor.process_job(job_id, 1) is False
    assert len(get_dead_letters(db_session, job_id)) == 1


def test_retry_scheduling(create_job, db_session):
    job_id = create_job(
        task_type="retry_test",
        payload={}
    )

    for attempt, delay in [(1, 2), (2, 4)]:
        assert executor.process_job(job_id, attempt) is True

        job = get_job(db_session, job_id)

        assert job.status == JobStatus.QUEUED
        assert job.attempts == attempt
        assert job.result is None
        assert job.error == "Simulated temporary execution failure"
        assert job.completed_at is None

        events = get_events(db_session, job_id)

        assert len(events) == attempt + 1

        event = events[-1]

        assert event.attempt_number == attempt + 1
        assert event.published_at is None
        assert event.publish_attempts == 0

        assert (
            event.available_at - event.created_at
        ).total_seconds() == delay

        assert get_dead_letters(db_session, job_id) == []

        assert executor.process_job(job_id, attempt) is False


@pytest.mark.parametrize("max_attempts", [1, 3])
def test_retry_exhaustion(
    create_job, db_session, max_attempts
):
    job_id = create_job(
        task_type="retry_test",
        payload={},
        max_attempts=max_attempts
    )

    for attempt in range(1, max_attempts + 1):
        assert executor.process_job(job_id, attempt) is True

    job = get_job(db_session, job_id)

    assert job.status == JobStatus.FAILED
    assert job.attempts == max_attempts
    assert job.completed_at is not None
    assert job.result is None

    records = get_dead_letters(db_session, job_id)

    assert len(records) == 1

    record = records[0]

    assert record.failure_reason == FailureReason.RETRIES_EXHAUSTED
    assert record.attempts == max_attempts
    assert record.max_attempts == max_attempts
    assert record.error == job.error

    assert len(get_events(db_session, job_id)) == max_attempts

    assert executor.process_job(
        job_id, max_attempts + 1
    ) is False


def test_eventual_success_after_retries(
    create_job, db_session
):
    job_id = create_job(
        task_type="recovery_test",
        payload={"failures_before_success": 2}
    )

    for attempt in [1, 2, 3]:
        assert executor.process_job(job_id, attempt) is True

    job = get_job(db_session, job_id)

    assert job.status == JobStatus.COMPLETED
    assert job.attempts == 3
    assert job.error is None

    assert job.result == {
        "recovered": True,
        "successful_attempt": 3,
        "previous_failures": 2
    }

    assert len(get_events(db_session, job_id)) == 3
    assert get_dead_letters(db_session, job_id) == []


@pytest.mark.parametrize(
    "outcome",
    ["success", "retryable_failure", "permanent_failure"]
)
def test_stale_execution_cannot_overwrite_new_attempt(
    create_job, db_session, monkeypatch, outcome
):
    job_id = create_job()

    def simulate_stale_worker(*args, **kwargs):
        with SessionLocal() as session:
            job = session.get(Job, job_id)

            assert job.status == JobStatus.RUNNING
            assert job.attempts == 1

            job.attempts = 2
            job.status = JobStatus.RUNNING
            job.started_at = utc_now()

            session.commit()

        if outcome == "retryable_failure":
            raise RetryableTaskError("Stale retryable failure")

        if outcome == "permanent_failure":
            raise ValueError("Stale permanent failure")

        return {"stale_result": True}

    monkeypatch.setattr(
        executor,
        "execute_task",
        simulate_stale_worker
    )

    assert executor.process_job(job_id, 1) is False

    job = get_job(db_session, job_id)

    assert job.status == JobStatus.RUNNING
    assert job.attempts == 2
    assert job.result is None
    assert job.error is None
    assert job.completed_at is None

    assert len(get_events(db_session, job_id)) == 1
    assert get_dead_letters(db_session, job_id) == []


@pytest.mark.parametrize(
    "failure_target",
    ["outbox", "dead_letter"]
)
def test_finalization_transaction_rollback(
    create_job, db_session, monkeypatch, failure_target
):
    if failure_target == "outbox":
        job_id = create_job(
            task_type="retry_test",
            payload={}
        )
        target = "OutboxEvent"
    else:
        job_id = create_job(
            task_type="example",
            payload={"value": "invalid"}
        )
        target = "record_dead_letter"

    monkeypatch.setattr(
        executor,
        target,
        Mock(
            side_effect=RuntimeError(
                "Simulated finalization failure"
            )
        )
    )

    with pytest.raises(
        RuntimeError,
        match="Simulated finalization failure"
    ):
        executor.process_job(job_id, 1)

    job = get_job(db_session, job_id)

    assert job.status == JobStatus.RUNNING
    assert job.attempts == 1
    assert job.started_at is not None
    assert job.completed_at is None
    assert job.result is None
    assert job.error is None

    assert len(get_events(db_session, job_id)) == 1
    assert get_dead_letters(db_session, job_id) == []
