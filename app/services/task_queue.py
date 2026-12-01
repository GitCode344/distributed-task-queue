from uuid import UUID

from redis.exceptions import ResponseError

from app.core.redis_client import redis_client


STREAM_NAME = "taskqueue:jobs"
CONSUMER_GROUP = "taskqueue:workers"


def initialize_queue() -> None:
    try:
        redis_client.xgroup_create(
            name=STREAM_NAME,
            groupname=CONSUMER_GROUP,
            id="0",
            mkstream=True
        )
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def enqueue_job(
    job_id: UUID,
    attempt_number: int
) -> str:
    if type(attempt_number) is not int or attempt_number < 1:
        raise ValueError(
            "Attempt number must be a positive integer"
        )

    return redis_client.xadd(
        STREAM_NAME,
        {
            "job_id": str(job_id),
            "attempt_number": str(attempt_number)
        }
    )


def get_queue_length() -> int:
    return redis_client.xlen(STREAM_NAME)
