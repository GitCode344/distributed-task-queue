from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.db.database import get_db
from app.models.dead_letter import DeadLetterJob, FailureReason
from app.schemas.dead_letter import DeadLetterResponse


router = APIRouter(
    prefix="/dead-letters",
    tags=["Dead Letters"]
)


@router.get("", response_model=list[DeadLetterResponse])
def list_dead_letters(
    failure_reason: FailureReason | None = None,
    replayed: bool | None = None,
    task_type: str | None = Query(
        default=None,
        min_length=1,
        max_length=100
    ),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db)
):
    statement = select(DeadLetterJob)

    if failure_reason is not None:
        statement = statement.where(
            DeadLetterJob.failure_reason == failure_reason
        )

    if replayed is not None:
        if replayed:
            statement = statement.where(
                DeadLetterJob.replayed_job_id.is_not(None)
            )
        else:
            statement = statement.where(
                DeadLetterJob.replayed_job_id.is_(None)
            )

    if task_type is not None:
        statement = statement.where(
            DeadLetterJob.task_type == task_type
        )

    statement = (
        statement
        .order_by(
            DeadLetterJob.failed_at.desc(),
            DeadLetterJob.id.desc()
        )
        .offset(offset)
        .limit(limit)
    )

    return db.scalars(statement).all()


@router.get(
    "/{dead_letter_id}",
    response_model=DeadLetterResponse
)
def get_dead_letter(
    dead_letter_id: UUID,
    db: Session = Depends(get_db)
):
    record = db.get(DeadLetterJob, dead_letter_id)

    if record is None:
        raise HTTPException(
            status_code=404,
            detail="Dead-letter record not found"
        )

    return record


from app.schemas.dead_letter import DeadLetterReplayRequest
from app.schemas.job import JobResponse
from app.services.dead_letter_replay import (
    replay_dead_letter,
    DeadLetterNotFoundError,
    DeadLetterAlreadyReplayedError,
    DeadLetterInvalidStateError
)


@router.post(
    "/{dead_letter_id}/replay",
    response_model=JobResponse,
    status_code=201
)
def replay_failed_job(
    dead_letter_id: UUID,
    request: DeadLetterReplayRequest,
    db: Session = Depends(get_db)
):
    try:
        job = replay_dead_letter(
            db,
            dead_letter_id,
            payload=request.payload,
            max_attempts=request.max_attempts
        )

        response = JobResponse.model_validate(job)

        db.commit()

        return response

    except DeadLetterNotFoundError as exc:
        db.rollback()

        raise HTTPException(
            status_code=404,
            detail=str(exc)
        ) from exc

    except (
        DeadLetterAlreadyReplayedError,
        DeadLetterInvalidStateError
    ) as exc:
        db.rollback()

        raise HTTPException(
            status_code=409,
            detail=str(exc)
        ) from exc

    except Exception:
        db.rollback()
        raise
