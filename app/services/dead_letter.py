from datetime import datetime
from uuid import UUID

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from app.models.dead_letter import DeadLetterJob, FailureReason


def record_dead_letter(
    db: Session,
    *,
    job_id: UUID,
    task_type: str,
    payload: dict,
    failure_reason: FailureReason,
    error: str,
    attempts: int,
    max_attempts: int,
    failed_at: datetime
) -> UUID | None:

    if not isinstance(failure_reason, FailureReason):
        raise ValueError("Invalid failure reason")

    if type(attempts) is not int or type(max_attempts) is not int:
        raise ValueError("Attempt counts must be integers")

    if not 1 <= attempts <= max_attempts:
        raise ValueError("Invalid attempt counts")

    if not isinstance(error, str):
        raise ValueError("Error must be a string")

    if not isinstance(failed_at, datetime):
        raise ValueError("Invalid failure timestamp")

    if failed_at.tzinfo is None or failed_at.utcoffset() is None:
        raise ValueError("Failure timestamp must be timezone-aware")

    statement = (
        insert(DeadLetterJob)
        .values(
            job_id=job_id,
            task_type=task_type,
            payload=payload,
            failure_reason=failure_reason,
            error=error,
            attempts=attempts,
            max_attempts=max_attempts,
            failed_at=failed_at
        )
        .on_conflict_do_nothing(
            index_elements=["job_id"]
        )
        .returning(DeadLetterJob.id)
    )

    return db.execute(statement).scalar_one_or_none()
