from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from app.models.dead_letter import FailureReason


class DeadLetterResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    job_id: UUID
    task_type: str
    payload: dict
    failure_reason: FailureReason
    error: str
    attempts: int
    max_attempts: int
    failed_at: datetime
    created_at: datetime
    replayed_job_id: UUID | None
    replayed_at: datetime | None


from pydantic import Field


class DeadLetterReplayRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    payload: dict | None = None
    max_attempts: int | None = Field(
        default=None,
        ge=1,
        le=10,
        strict=True
    )
