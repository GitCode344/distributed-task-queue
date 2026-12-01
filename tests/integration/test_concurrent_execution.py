from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier, Event, Lock

import pytest
from sqlalchemy import select, text

from app.db.database import SessionLocal
from app.models.job import Job, JobStatus, utc_now
from app.models.outbox import OutboxEvent
from app.models.dead_letter import DeadLetterJob
from app.services.job_recovery import recover_stale_jobs
from worker import executor
from worker.tasks.exceptions import RetryableTaskError


pytestmark = [
    pytest.mark.integration,
    pytest.mark.concurrency,
]


def create_job(
    db,
    *,
    status=JobStatus.QUEUED,
    attempts=0,
    max_attempts=3,
    started_at=None,
    value=5,
):
    job = Job(
        task_type="example",
        payload={"value": value},
        status=status,
        attempts=attempts,
        max_attempts=max_attempts,
        started_at=started_at,
    )

    db.add(job)
    db.commit()

    return job.id


def rows(db, model):
    return db.scalars(select(model)).all()


@pytest.mark.parametrize("worker_count", [2, 3, 4, 8])
@pytest.mark.parametrize("round_number", [1, 2, 3])
def test_concurrent_claim_single_execution(
    db_session,
    monkeypatch,
    worker_count,
    round_number,
):
    job_id = create_job(db_session)

    barrier = Barrier(worker_count)
    counter_lock = Lock()
    calls = []

    real_execute = executor.execute_task

    def counted_execute(task_type, payload, attempt):
        with counter_lock:
            calls.append(attempt)

        return real_execute(
            task_type, payload, attempt=attempt
        )

    monkeypatch.setattr(
        executor, "execute_task", counted_execute
    )

    def competing_worker():
        barrier.wait(timeout=10)

        return executor.process_job(
            job_id, expected_attempt=1
        )

    with ThreadPoolExecutor(
        max_workers=worker_count
    ) as pool:
        futures = [
            pool.submit(competing_worker)
            for _ in range(worker_count)
        ]

        results = [
            future.result(timeout=20)
            for future in futures
        ]

    assert results.count(True) == 1
    assert results.count(False) == worker_count - 1
    assert calls == [1]

    db_session.expire_all()

    job = db_session.get(Job, job_id)

    assert job.status == JobStatus.COMPLETED
    assert job.attempts == 1
    assert job.result == {"input": 5, "result": 25}
    assert job.error is None
    assert job.completed_at is not None
    assert rows(db_session, OutboxEvent) == []
    assert rows(db_session, DeadLetterJob) == []


@pytest.mark.parametrize("worker_count", [2, 3, 4])
def test_independent_jobs_execute_concurrently(
    db_session, monkeypatch, worker_count
):
    job_ids = [
        create_job(db_session, value=index + 1)
        for index in range(worker_count)
    ]

    barrier = Barrier(worker_count)
    real_execute = executor.execute_task

    def synchronized_execute(
        task_type, payload, attempt
    ):
        barrier.wait(timeout=10)

        return real_execute(
            task_type, payload, attempt=attempt
        )

    monkeypatch.setattr(
        executor,
        "execute_task",
        synchronized_execute,
    )

    with ThreadPoolExecutor(
        max_workers=worker_count
    ) as pool:
        futures = [
            pool.submit(
                executor.process_job, job_id, 1
            )
            for job_id in job_ids
        ]

        results = [
            future.result(timeout=20)
            for future in futures
        ]

    assert results == [True] * worker_count

    db_session.expire_all()

    for index, job_id in enumerate(job_ids):
        job = db_session.get(Job, job_id)

        assert job.status == JobStatus.COMPLETED
        assert job.attempts == 1

        assert job.result == {
            "input": index + 1,
            "result": (index + 1) ** 2,
        }

    assert rows(db_session, OutboxEvent) == []
    assert rows(db_session, DeadLetterJob) == []


@pytest.mark.parametrize(
    "failure_mode",
    ["retry", "permanent", "exhausted"],
)
def test_concurrent_failure_processed_once(
    db_session, monkeypatch, failure_mode
):
    max_attempts = (
        1 if failure_mode == "exhausted" else 3
    )

    job_id = create_job(
        db_session, max_attempts=max_attempts
    )

    barrier = Barrier(4)
    counter_lock = Lock()
    calls = []

    def failing_execute(task_type, payload, attempt):
        with counter_lock:
            calls.append(attempt)

        if failure_mode == "permanent":
            raise ValueError("Permanent failure")

        raise RetryableTaskError("Temporary failure")

    monkeypatch.setattr(
        executor, "execute_task", failing_execute
    )

    def competing_worker():
        barrier.wait(timeout=10)
        return executor.process_job(job_id, 1)

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [
            pool.submit(competing_worker)
            for _ in range(4)
        ]

        results = [
            future.result(timeout=20)
            for future in futures
        ]

    assert results.count(True) == 1
    assert results.count(False) == 3
    assert calls == [1]

    db_session.expire_all()

    job = db_session.get(Job, job_id)

    assert job.attempts == 1
    assert job.result is None

    events = rows(db_session, OutboxEvent)
    dead_letters = rows(db_session, DeadLetterJob)

    if failure_mode == "retry":
        assert job.status == JobStatus.QUEUED
        assert job.completed_at is None
        assert job.error == "Temporary failure"

        assert len(events) == 1
        assert events[0].job_id == job_id
        assert events[0].attempt_number == 2

        assert (
            events[0].available_at
            - events[0].created_at
        ).total_seconds() == 2

        assert dead_letters == []

    else:
        assert job.status == JobStatus.FAILED
        assert job.completed_at is not None
        assert events == []
        assert len(dead_letters) == 1

        record = dead_letters[0]

        assert record.job_id == job_id
        assert record.attempts == 1

        expected_reason = (
            "PERMANENT_FAILURE"
            if failure_mode == "permanent"
            else "RETRIES_EXHAUSTED"
        )

        assert record.failure_reason.value == (
            expected_reason
        )


@pytest.mark.parametrize(
    "stale_outcome",
    ["success", "retry", "permanent"],
)
def test_stale_worker_cannot_overwrite_new_attempt(
    db_session, monkeypatch, stale_outcome
):
    job_id = create_job(db_session)

    first_started = Event()
    release_first = Event()

    def controlled_execute(
        task_type, payload, attempt
    ):
        if attempt == 1:
            first_started.set()

            if not release_first.wait(timeout=20):
                raise RuntimeError("Test synchronization timeout")

            if stale_outcome == "retry":
                raise RetryableTaskError(
                    "Stale temporary failure"
                )

            if stale_outcome == "permanent":
                raise ValueError(
                    "Stale permanent failure"
                )

            return {"stale": True}

        return {"current": True, "attempt": attempt}

    monkeypatch.setattr(
        executor, "execute_task", controlled_execute
    )

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(
            executor.process_job, job_id, 1
        )

        try:
            assert first_started.wait(timeout=10)

            with SessionLocal() as recovery_db:
                job = recovery_db.get(Job, job_id)

                assert job.status == JobStatus.RUNNING
                assert job.attempts == 1

                job.started_at = (
                    utc_now() - timedelta(seconds=120)
                )

                recovery_db.commit()

                assert recover_stale_jobs(
                    recovery_db
                ) == (1, 0)

                recovery_db.commit()

            second = pool.submit(
                executor.process_job, job_id, 2
            )

            assert second.result(timeout=10) is True

        finally:
            release_first.set()

        assert first.result(timeout=10) is False

    db_session.expire_all()

    job = db_session.get(Job, job_id)

    assert job.status == JobStatus.COMPLETED
    assert job.attempts == 2

    assert job.result == {
        "current": True,
        "attempt": 2,
    }

    assert job.error is None

    events = rows(db_session, OutboxEvent)

    assert len(events) == 1
    assert events[0].job_id == job_id
    assert events[0].attempt_number == 2

    assert rows(db_session, DeadLetterJob) == []


def test_recovery_skips_locked_job(db_session):
    stale_time = utc_now() - timedelta(seconds=120)

    locked_id = create_job(
        db_session,
        status=JobStatus.RUNNING,
        attempts=1,
        started_at=stale_time,
    )

    available_id = create_job(
        db_session,
        status=JobStatus.RUNNING,
        attempts=1,
        started_at=stale_time + timedelta(seconds=1),
    )

    with SessionLocal() as locker:
        locked = locker.scalars(
            select(Job)
            .where(Job.id == locked_id)
            .with_for_update()
        ).one()

        assert locked.status == JobStatus.RUNNING

        with SessionLocal() as recovery_db:
            recovery_db.execute(
                text("SET LOCAL lock_timeout = '2000ms'")
            )

            assert recover_stale_jobs(
                recovery_db
            ) == (1, 0)

            recovery_db.commit()

        with SessionLocal() as observer:
            assert observer.get(
                Job, locked_id
            ).status == JobStatus.RUNNING

            assert observer.get(
                Job, available_id
            ).status == JobStatus.QUEUED

        locker.rollback()

    with SessionLocal() as recovery_db:
        assert recover_stale_jobs(
            recovery_db
        ) == (1, 0)

        recovery_db.commit()

    db_session.expire_all()

    assert db_session.get(
        Job, locked_id
    ).status == JobStatus.QUEUED

    assert db_session.get(
        Job, available_id
    ).status == JobStatus.QUEUED

    events = rows(db_session, OutboxEvent)

    assert len(events) == 2

    assert {
        event.job_id for event in events
    } == {locked_id, available_id}

    assert all(
        event.attempt_number == 2
        for event in events
    )


@pytest.mark.parametrize("max_attempts", [1, 3])
def test_concurrent_recovery_processed_once(
    db_session, max_attempts
):
    job_id = create_job(
        db_session,
        status=JobStatus.RUNNING,
        attempts=1,
        max_attempts=max_attempts,
        started_at=(
            utc_now() - timedelta(seconds=120)
        ),
    )

    barrier = Barrier(4)

    def competing_recovery():
        with SessionLocal() as db:
            barrier.wait(timeout=10)

            result = recover_stale_jobs(db)

            db.commit()

            return result

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [
            pool.submit(competing_recovery)
            for _ in range(4)
        ]

        results = [
            future.result(timeout=20)
            for future in futures
        ]

    total_requeued = sum(
        result[0] for result in results
    )

    total_failed = sum(
        result[1] for result in results
    )

    db_session.expire_all()

    job = db_session.get(Job, job_id)

    events = rows(db_session, OutboxEvent)
    dead_letters = rows(db_session, DeadLetterJob)

    if max_attempts == 1:
        assert (total_requeued, total_failed) == (0, 1)
        assert job.status == JobStatus.FAILED
        assert events == []
        assert len(dead_letters) == 1

        assert dead_letters[0].job_id == job_id

        assert (
            dead_letters[0].failure_reason.value
            == "RECOVERY_EXHAUSTED"
        )

    else:
        assert (total_requeued, total_failed) == (1, 0)
        assert job.status == JobStatus.QUEUED
        assert len(events) == 1
        assert events[0].job_id == job_id
        assert events[0].attempt_number == 2
        assert dead_letters == []

    assert job.attempts == 1
