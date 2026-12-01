from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.db.database import get_db
from app.models.job import Job, JobStatus
from app.models.outbox import OutboxEvent
from app.schemas.job import JobCreate, JobResponse


router = APIRouter(
    prefix="/jobs",
    tags=["Jobs"]
)


@router.post(
    "",
    response_model=JobResponse,
    status_code=status.HTTP_201_CREATED
)
def create_job(
    data: JobCreate,
    db: Session = Depends(get_db)
):
    job = Job(
        task_type=data.task_type,
        payload=data.payload,
        max_attempts=data.max_attempts
    )

    try:
        db.add(job)
        db.flush()

        event = OutboxEvent(
            job_id=job.id,
            attempt_number=1
        )

        db.add(event)
        db.commit()

    except Exception:
        db.rollback()
        raise

    db.refresh(job)

    return job


@router.get("", response_model=list[JobResponse])
def list_jobs(
    job_status: JobStatus | None = None,
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db)
):
    statement = select(Job)

    if job_status is not None:
        statement = statement.where(Job.status == job_status)

    statement = (
        statement
        .order_by(Job.created_at.desc(), Job.id.desc())
        .offset(offset)
        .limit(limit)
    )

    return db.scalars(statement).all()


@router.get("/{job_id}", response_model=JobResponse)
def get_job(
    job_id: UUID,
    db: Session = Depends(get_db)
):
    job = db.get(Job, job_id)

    if job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Job not found"
        )

    return job
