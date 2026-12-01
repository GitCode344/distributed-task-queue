import logging
import os
import signal
import socket
from threading import Event
from uuid import UUID

from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError

from app.core.redis_client import redis_client
from app.db.database import SessionLocal
from app.models.job import Job, JobStatus
from app.services.task_queue import (
    STREAM_NAME,
    CONSUMER_GROUP,
    initialize_queue
)
from app.services.pending_recovery import reclaim_pending_messages
from worker.executor import process_job


logger = logging.getLogger(__name__)
shutdown_event = Event()

CONSUMER_NAME = f"{socket.gethostname()}-{os.getpid()}"
BLOCK_TIMEOUT = 2000
ERROR_RETRY_INTERVAL = 5


def handle_shutdown(signum, frame):
    shutdown_event.set()


def acknowledge_message(message_id: str):
    redis_client.xack(
        STREAM_NAME,
        CONSUMER_GROUP,
        message_id
    )

    logger.info("Acknowledged message %s", message_id)


def handle_message(message_id: str, fields: dict):
    try:
        job_id = UUID(fields["job_id"])
    except (KeyError, ValueError, TypeError, AttributeError):
        logger.warning("Invalid job ID in message %s", message_id)
        acknowledge_message(message_id)
        return

    try:
        raw_attempt = fields["attempt_number"]

        if not isinstance(raw_attempt, str):
            raise ValueError("Invalid attempt type")

        attempt_number = int(raw_attempt)

        if not 1 <= attempt_number <= 2147483647:
            raise ValueError("Invalid attempt number")

    except (KeyError, ValueError, TypeError):
        with SessionLocal() as db:
            job = db.get(Job, job_id)

            acknowledge = (
                job is None
                or job.status in (
                    JobStatus.COMPLETED,
                    JobStatus.FAILED
                )
            )

        if acknowledge:
            acknowledge_message(message_id)
        else:
            logger.warning(
                "Message %s has missing or invalid attempt number; retained",
                message_id
            )

        return

    if process_job(job_id, attempt_number):
        acknowledge_message(message_id)
        return

    with SessionLocal() as db:
        job = db.get(Job, job_id)

        acknowledge = (
            job is None
            or job.status in (
                JobStatus.COMPLETED,
                JobStatus.FAILED
            )
            or job.attempts > attempt_number
            or (
                job.attempts == attempt_number
                and job.status == JobStatus.QUEUED
            )
        )

    if acknowledge:
        acknowledge_message(message_id)
    else:
        logger.warning(
            "Job %s attempt %s remains unresolved; message retained",
            job_id,
            attempt_number
        )


def run_worker():
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    logger.info("Worker started: %s", CONSUMER_NAME)

    recovery_cursor = "0-0"

    while not shutdown_event.is_set():
        try:
            initialize_queue()

            recovery_cursor, reclaimed, deleted_ids = (
                reclaim_pending_messages(
                    consumer_name=CONSUMER_NAME,
                    start_id=recovery_cursor
                )
            )

            if deleted_ids:
                logger.warning(
                    "Deleted pending messages detected: %s",
                    deleted_ids
                )

            for message_id, fields in reclaimed:
                logger.info(
                    "Reclaimed pending message %s",
                    message_id
                )

                handle_message(message_id, fields)

            if shutdown_event.is_set():
                break

            messages = redis_client.xreadgroup(
                groupname=CONSUMER_GROUP,
                consumername=CONSUMER_NAME,
                streams={STREAM_NAME: ">"},
                count=1,
                block=BLOCK_TIMEOUT
            )

            for _, entries in messages:
                for message_id, fields in entries:
                    handle_message(message_id, fields)

        except (RedisError, SQLAlchemyError):
            logger.exception("Worker dependency unavailable")

            shutdown_event.wait(ERROR_RETRY_INTERVAL)

    logger.info("Worker stopped: %s", CONSUMER_NAME)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    run_worker()
