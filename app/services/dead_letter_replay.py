from copy import deepcopy
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.dead_letter import DeadLetterJob
from app.models.job import Job, JobStatus, utc_now
from app.models.outbox import OutboxEvent


class DeadLetterNotFoundError(Exception):
    pass


class DeadLetterAlreadyReplayedError(Exception):
    pass


class DeadLetterInvalidStateError(Exception):
    pass


def replay_dead_letter(
    db: Session,
    dead_letter_id: UUID,
    *,
    payload: dict | None = None,
    max_attempts: int | None = None
) -> Job:

    if payload is not None and not isinstance(payload, dict):
        raise ValueError("Payload must be a dictionary")

    if max_attempts is not None:
        if (
            type(max_attempts) is not int
            or not 1 <= max_attempts <= 10
        ):
            raise ValueError(
                "Maximum attempts must be between 1 and 10"
            )

    statement = (
        select(DeadLetterJob)
        .where(DeadLetterJob.id == dead_letter_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )

    record = db.scalars(statement).one_or_none()

    if record is None:
        raise DeadLetterNotFoundError(
            "Dead-letter record not found"
        )

    if record.replayed_job_id is not None:
        raise DeadLetterAlreadyReplayedError(
            "Dead-letter record has already been replayed"
        )

    original_job = db.get(Job, record.job_id)

    if (
        original_job is None
        or original_job.status != JobStatus.FAILED
    ):
        raise DeadLetterInvalidStateError(
            "Original job is not in a failed state"
        )

    replay_payload = deepcopy(
        record.payload if payload is None else payload
    )

    replay_max_attempts = (
        record.max_attempts
        if max_attempts is None
        else max_attempts
    )

    now = utc_now()

    new_job = Job(
        task_type=record.task_type,
        payload=replay_payload,
        status=JobStatus.QUEUED,
        attempts=0,
        max_attempts=replay_max_attempts,
        result=None,
        error=None,
        created_at=now,
        updated_at=now,
        started_at=None,
        completed_at=None
    )

    db.add(new_job)
    db.flush()

    db.add(
        OutboxEvent(
            job_id=new_job.id,
            attempt_number=1,
            created_at=now,
            available_at=now
        )
    )

    record.replayed_job_id = new_job.id
    record.replayed_at = now

    db.flush()

    return new_job
