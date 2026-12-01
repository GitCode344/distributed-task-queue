from app.core.redis_client import redis_client
from app.services.task_queue import (
    STREAM_NAME,
    CONSUMER_GROUP
)


MIN_IDLE_TIME_MS = 60000
RECLAIM_BATCH_SIZE = 1


def reclaim_pending_messages(
    consumer_name: str,
    start_id: str = "0-0",
    min_idle_time: int = MIN_IDLE_TIME_MS,
    count: int = RECLAIM_BATCH_SIZE,
    stream_name: str = STREAM_NAME,
    group_name: str = CONSUMER_GROUP
) -> tuple[str, list, list]:

    if min_idle_time < 1:
        raise ValueError("Minimum idle time must be positive")

    if count < 1:
        raise ValueError("Batch size must be positive")

    next_id, messages, deleted_ids = redis_client.xautoclaim(
        name=stream_name,
        groupname=group_name,
        consumername=consumer_name,
        min_idle_time=min_idle_time,
        start_id=start_id,
        count=count
    )

    return next_id, messages, deleted_ids
