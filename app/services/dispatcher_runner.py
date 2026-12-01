import logging
import signal
from threading import Event

from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError

from app.db.database import SessionLocal
from app.services.job_recovery import recover_stale_jobs
from app.services.outbox_dispatcher import dispatch_pending_events
from app.services.task_queue import initialize_queue


logger = logging.getLogger(__name__)
shutdown_event = Event()

POLL_INTERVAL = 1
ERROR_RETRY_INTERVAL = 5
BATCH_SIZE = 100


def handle_shutdown(signum, frame):
    shutdown_event.set()


def run_dispatcher():
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    logger.info("Outbox dispatcher started")

    while not shutdown_event.is_set():
        try:
            with SessionLocal() as db:
                requeued, failed = recover_stale_jobs(db)
                db.commit()

            if requeued or failed:
                logger.info(
                    "Stale job recovery: requeued=%s, failed=%s",
                    requeued,
                    failed
                )

            initialize_queue()

            published = dispatch_pending_events(
                batch_size=BATCH_SIZE
            )

            if published > 0:
                logger.info(
                    "Published %s pending events",
                    published
                )

            shutdown_event.wait(POLL_INTERVAL)

        except (RedisError, SQLAlchemyError):
            logger.exception("Dispatcher dependency unavailable")

            shutdown_event.wait(ERROR_RETRY_INTERVAL)

    logger.info("Outbox dispatcher stopped")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    run_dispatcher()
