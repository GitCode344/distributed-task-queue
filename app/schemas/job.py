from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from app.models.job import JobStatus


class JobCreate(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        str_strip_whitespace=True
    )

    task_type: str = Field(
        min_length=1,
        max_length=100
    )

    payload: dict

    max_attempts: int = Field(
        default=3,
        ge=1,
        le=10
    )


class JobResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    task_type: str
    payload: dict
    status: JobStatus
    attempts: int
    max_attempts: int
    result: dict | None
    error: str | None
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None
    completed_at: datetime | None
