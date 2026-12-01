import logging

from redis.exceptions import RedisError
from sqlalchemy import select

from app.db.database import SessionLocal
from app.models.job import utc_now
from app.models.outbox import OutboxEvent
from app.services.task_queue import enqueue_job


logger = logging.getLogger(__name__)


def dispatch_pending_events(batch_size: int = 100) -> int:
    if batch_size < 1:
        raise ValueError("Batch size must be positive")

    published_count = 0

    for _ in range(batch_size):
        with SessionLocal() as db:
            statement = (
                select(OutboxEvent)
                .where(
                    OutboxEvent.published_at.is_(None),
                    OutboxEvent.available_at <= utc_now()
                )
                .order_by(
                    OutboxEvent.available_at,
                    OutboxEvent.created_at,
                    OutboxEvent.id
                )
                .limit(1)
                .with_for_update(skip_locked=True)
            )

            event = db.scalars(statement).first()

            if event is None:
                break

            event.publish_attempts += 1

            try:
                message_id = enqueue_job(
                    event.job_id,
                    event.attempt_number
                )

            except RedisError as exc:
                event.last_error = str(exc)
                db.commit()

                logger.warning(
                    "Failed to publish event %s: %s",
                    event.id,
                    exc
                )

                break

            event.published_at = utc_now()
            event.last_error = None

            db.commit()

            published_count += 1

            logger.info(
                "Published job %s attempt %s to Redis message %s",
                event.job_id,
                event.attempt_number,
                message_id
            )

    return published_count
