import logging
from datetime import timedelta

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.job import Job, JobStatus, utc_now
from app.models.outbox import OutboxEvent
from app.models.dead_letter import FailureReason
from app.services.dead_letter import record_dead_letter
from app.services.retry_policy import calculate_retry_delay


logger = logging.getLogger(__name__)

RECOVERY_TIMEOUT_SECONDS = 60
RECOVERY_BATCH_SIZE = 100


def recover_stale_jobs(
    db: Session,
    timeout_seconds: int = RECOVERY_TIMEOUT_SECONDS,
    batch_size: int = RECOVERY_BATCH_SIZE
) -> tuple[int, int]:

    if timeout_seconds < 1:
        raise ValueError("Recovery timeout must be positive")

    if batch_size < 1:
        raise ValueError("Recovery batch size must be positive")

    now = utc_now()
    cutoff = now - timedelta(seconds=timeout_seconds)

    statement = (
        select(Job)
        .where(
            Job.status == JobStatus.RUNNING,
            Job.started_at <= cutoff
        )
        .order_by(Job.started_at, Job.id)
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )

    jobs = db.scalars(statement).all()

    requeued = 0
    failed = 0

    for job in jobs:

        job.result = None
        job.error = "Execution interrupted or timed out"

        if job.attempts < job.max_attempts:

            job.status = JobStatus.QUEUED
            job.started_at = None
            job.completed_at = None

            retry_delay = calculate_retry_delay(job.attempts)
            scheduled_at = utc_now()

            db.add(
                OutboxEvent(
                    job_id=job.id,
                    attempt_number=job.attempts + 1,
                    created_at=scheduled_at,
                    available_at=scheduled_at + timedelta(
                        seconds=retry_delay
                    )
                )
            )

            logger.info(
                "Recovered job %s scheduled for retry %s/%s in %s seconds",
                job.id,
                job.attempts + 1,
                job.max_attempts,
                retry_delay
            )

            requeued += 1

        else:

            job.status = JobStatus.FAILED
            job.completed_at = now

            db.flush()

            record_dead_letter(
                db,
                job_id=job.id,
                task_type=job.task_type,
                payload=job.payload,
                failure_reason=FailureReason.RECOVERY_EXHAUSTED,
                error=job.error,
                attempts=job.attempts,
                max_attempts=job.max_attempts,
                failed_at=job.completed_at
            )

            failed += 1

    db.flush()

    return requeued, failed
