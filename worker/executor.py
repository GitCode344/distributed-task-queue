import logging
from datetime import timedelta
from uuid import UUID

from sqlalchemy import update

from app.db.database import SessionLocal
from app.models.job import Job, JobStatus, utc_now
from app.models.outbox import OutboxEvent
from app.models.dead_letter import FailureReason
from app.services.dead_letter import record_dead_letter
from app.services.retry_policy import calculate_retry_delay
from worker.tasks.registry import execute_task
from worker.tasks.exceptions import RetryableTaskError


logger = logging.getLogger(__name__)


def process_job(
    job_id: UUID,
    expected_attempt: int
) -> bool:
    if type(expected_attempt) is not int or expected_attempt < 1:
        raise ValueError(
            "Expected attempt must be a positive integer"
        )

    with SessionLocal() as db:
        statement = (
            update(Job)
            .where(
                Job.id == job_id,
                Job.status == JobStatus.QUEUED,
                Job.attempts < Job.max_attempts,
                Job.attempts == expected_attempt - 1
            )
            .values(
                status=JobStatus.RUNNING,
                attempts=Job.attempts + 1,
                started_at=utc_now(),
                completed_at=None,
                error=None,
                result=None
            )
            .returning(
                Job.task_type,
                Job.payload,
                Job.attempts,
                Job.max_attempts
            )
        )

        claimed = db.execute(statement).first()

        if claimed is None:
            db.rollback()
            logger.info("Job %s is not claimable", job_id)
            return False

        task_type, payload, attempt, max_attempts = claimed

        db.commit()

    logger.info(
        "Executing job %s, task=%s, attempt=%s/%s",
        job_id,
        task_type,
        attempt,
        max_attempts
    )

    retry = False
    failure_reason = None

    try:
        result = execute_task(task_type, payload, attempt=attempt)
        final_status = JobStatus.COMPLETED
        error = None

    except RetryableTaskError as exc:
        result = None
        error = str(exc)

        retry = attempt < max_attempts

        final_status = (
            JobStatus.QUEUED
            if retry
            else JobStatus.FAILED
        )

        if not retry:
            failure_reason = FailureReason.RETRIES_EXHAUSTED

        logger.warning(
            "Retryable failure for job %s: %s",
            job_id,
            error
        )

    except Exception as exc:
        result = None
        error = str(exc)
        final_status = JobStatus.FAILED
        failure_reason = FailureReason.PERMANENT_FAILURE

        logger.exception("Job %s execution failed", job_id)

    completed_at = None if retry else utc_now()

    with SessionLocal() as db:
        statement = (
            update(Job)
            .where(
                Job.id == job_id,
                Job.status == JobStatus.RUNNING,
                Job.attempts == attempt
            )
            .values(
                status=final_status,
                result=result,
                error=error,
                completed_at=completed_at
            )
            .returning(Job.id)
        )

        updated_id = db.execute(
            statement
        ).scalar_one_or_none()

        if updated_id is None:
            db.rollback()

            logger.warning(
                "Job %s execution state changed",
                job_id
            )

            return False

        if retry:
            retry_delay = calculate_retry_delay(attempt)
            scheduled_at = utc_now()

            db.add(
                OutboxEvent(
                    job_id=job_id,
                    attempt_number=attempt + 1,
                    created_at=scheduled_at,
                    available_at=scheduled_at + timedelta(
                        seconds=retry_delay
                    )
                )
            )

        elif final_status == JobStatus.FAILED:
            record_dead_letter(
                db,
                job_id=job_id,
                task_type=task_type,
                payload=payload,
                failure_reason=failure_reason,
                error=error,
                attempts=attempt,
                max_attempts=max_attempts,
                failed_at=completed_at
            )

        db.commit()

    if retry:
        logger.info(
            "Job %s scheduled for retry %s/%s in %s seconds",
            job_id,
            attempt + 1,
            max_attempts,
            retry_delay
        )

    else:
        logger.info(
            "Job %s finished with status %s",
            job_id,
            final_status.value
        )

        if final_status == JobStatus.FAILED:
            logger.info(
                "Job %s recorded in dead-letter queue: %s",
                job_id,
                failure_reason.value
            )

    return True
