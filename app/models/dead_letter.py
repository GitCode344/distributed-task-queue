import enum
import uuid
from datetime import datetime

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    Enum,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db.database import Base
from app.models.job import utc_now


class FailureReason(str, enum.Enum):
    PERMANENT_FAILURE = "PERMANENT_FAILURE"
    RETRIES_EXHAUSTED = "RETRIES_EXHAUSTED"
    RECOVERY_EXHAUSTED = "RECOVERY_EXHAUSTED"
    LEGACY_FAILURE = "LEGACY_FAILURE"


class DeadLetterJob(Base):
    __tablename__ = "dead_letter_jobs"

    id: Mapped[uuid.UUID] = mapped_column(
        primary_key=True,
        default=uuid.uuid4
    )

    job_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("jobs.id", ondelete="RESTRICT"),
        nullable=False
    )

    task_type: Mapped[str] = mapped_column(
        String(100),
        nullable=False
    )

    payload: Mapped[dict] = mapped_column(
        JSONB,
        nullable=False
    )

    failure_reason: Mapped[FailureReason] = mapped_column(
        Enum(FailureReason),
        nullable=False,
        index=True
    )

    error: Mapped[str] = mapped_column(
        Text,
        nullable=False
    )

    attempts: Mapped[int] = mapped_column(
        Integer,
        nullable=False
    )

    max_attempts: Mapped[int] = mapped_column(
        Integer,
        nullable=False
    )

    failed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=utc_now,
        nullable=False
    )

    replayed_job_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("jobs.id", ondelete="RESTRICT"),
        nullable=True
    )

    replayed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True
    )

    __table_args__ = (
        UniqueConstraint(
            "job_id",
            name="uq_dead_letter_job"
        ),

        UniqueConstraint(
            "replayed_job_id",
            name="uq_dead_letter_replayed_job"
        ),

        CheckConstraint(
            "attempts >= 1 AND attempts <= max_attempts",
            name="ck_dead_letter_attempts"
        ),

        CheckConstraint(
            "max_attempts >= 1",
            name="ck_dead_letter_max_attempts"
        ),

        CheckConstraint(
            "(replayed_job_id IS NULL AND replayed_at IS NULL)"
            " OR "
            "(replayed_job_id IS NOT NULL AND replayed_at IS NOT NULL)",
            name="ck_dead_letter_replay_consistency"
        ),

        CheckConstraint(
            "replayed_job_id IS NULL OR replayed_job_id <> job_id",
            name="ck_dead_letter_distinct_replay"
        ),
    )
