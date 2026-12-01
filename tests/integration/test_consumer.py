from uuid import uuid4
from unittest.mock import Mock

import pytest

from app.models.job import Job, JobStatus
from app.core.redis_client import redis_client
from app.services.task_queue import (
    STREAM_NAME,
    CONSUMER_GROUP,
    enqueue_job
)
from app.services.pending_recovery import reclaim_pending_messages
from worker import consumer

pytestmark = pytest.mark.integration


@pytest.fixture
def create_job(db_session):
    def create(
        status=JobStatus.QUEUED,
        attempts=0,
        task_type="example",
        payload=None
    ):
        job = Job(
            task_type=task_type,
            payload={"value": 5} if payload is None else payload,
            status=status,
            attempts=attempts,
            max_attempts=3
        )

        db_session.add(job)
        db_session.flush()

        job_id = job.id

        db_session.commit()

        return job_id

    return create


def deliver_message(fields):
    message_id = redis_client.xadd(
        STREAM_NAME, fields
    )

    messages = redis_client.xreadgroup(
        groupname=CONSUMER_GROUP,
        consumername="pytest-original",
        streams={STREAM_NAME: ">"},
        count=1
    )

    delivered_id, delivered_fields = messages[0][1][0]

    assert delivered_id == message_id

    return delivered_id, delivered_fields


def pending_count():
    return redis_client.xpending(
        STREAM_NAME, CONSUMER_GROUP
    )["pending"]


def test_successful_message_processing(
    create_job, db_session
):
    job_id = create_job()

    message_id, fields = deliver_message({
        "job_id": str(job_id),
        "attempt_number": "1"
    })

    assert pending_count() == 1

    consumer.handle_message(message_id, fields)

    assert pending_count() == 0

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job.status == JobStatus.COMPLETED
    assert job.attempts == 1
    assert job.result == {"input": 5, "result": 25}


def test_duplicate_message_acknowledged(
    create_job, db_session
):
    job_id = create_job()

    for _ in range(2):
        message_id, fields = deliver_message({
            "job_id": str(job_id),
            "attempt_number": "1"
        })

        consumer.handle_message(message_id, fields)

        assert pending_count() == 0

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job.status == JobStatus.COMPLETED
    assert job.attempts == 1


@pytest.mark.parametrize(
    "fields",
    [
        {"attempt_number": "1"},
        {"job_id": "invalid", "attempt_number": "1"},
        {"job_id": "", "attempt_number": "1"}
    ]
)
def test_invalid_job_id_acknowledged(
    clean_test_state, monkeypatch, fields
):
    processor = Mock()
    monkeypatch.setattr(consumer, "process_job", processor)

    message_id, delivered = deliver_message(fields)

    consumer.handle_message(message_id, delivered)

    assert pending_count() == 0
    processor.assert_not_called()


@pytest.mark.parametrize("invalid_id", [None, 123])
def test_nonstring_job_id_acknowledged(
    monkeypatch, invalid_id
):
    acknowledge = Mock()
    processor = Mock()

    monkeypatch.setattr(
        consumer, "acknowledge_message", acknowledge
    )

    monkeypatch.setattr(
        consumer, "process_job", processor
    )

    consumer.handle_message(
        "1-0",
        {
            "job_id": invalid_id,
            "attempt_number": "1"
        }
    )

    acknowledge.assert_called_once_with("1-0")
    processor.assert_not_called()


@pytest.mark.parametrize(
    "attempt",
    [None, "", "invalid", "0", "-1", "1.5", "2147483648"]
)
def test_invalid_attempt_retained_for_active_job(
    create_job, monkeypatch, attempt
):
    job_id = create_job()

    processor = Mock()
    monkeypatch.setattr(consumer, "process_job", processor)

    fields = {"job_id": str(job_id)}

    if attempt is not None:
        fields["attempt_number"] = attempt

    message_id, delivered = deliver_message(fields)

    consumer.handle_message(message_id, delivered)

    assert pending_count() == 1
    processor.assert_not_called()


def test_nonstring_attempt_retained(
    create_job, monkeypatch
):
    job_id = create_job()

    acknowledge = Mock()
    processor = Mock()

    monkeypatch.setattr(
        consumer, "acknowledge_message", acknowledge
    )

    monkeypatch.setattr(
        consumer, "process_job", processor
    )

    consumer.handle_message(
        "1-0",
        {
            "job_id": str(job_id),
            "attempt_number": 1
        }
    )

    acknowledge.assert_not_called()
    processor.assert_not_called()


@pytest.mark.parametrize(
    "status",
    [JobStatus.COMPLETED, JobStatus.FAILED]
)
def test_invalid_attempt_acknowledged_for_terminal_job(
    create_job, status
):
    job_id = create_job(status=status, attempts=1)

    message_id, fields = deliver_message({
        "job_id": str(job_id),
        "attempt_number": "invalid"
    })

    consumer.handle_message(message_id, fields)

    assert pending_count() == 0


def test_invalid_attempt_acknowledged_for_missing_job(
    clean_test_state
):
    message_id, fields = deliver_message({
        "job_id": str(uuid4()),
        "attempt_number": "invalid"
    })

    consumer.handle_message(message_id, fields)

    assert pending_count() == 0


def test_valid_message_for_missing_job(
    clean_test_state
):
    message_id, fields = deliver_message({
        "job_id": str(uuid4()),
        "attempt_number": "1"
    })

    consumer.handle_message(message_id, fields)

    assert pending_count() == 0


@pytest.mark.parametrize(
    "status, attempts, message_attempt, expected_pending",
    [
        (JobStatus.COMPLETED, 1, 1, 0),
        (JobStatus.FAILED, 1, 1, 0),
        (JobStatus.RUNNING, 2, 1, 0),
        (JobStatus.QUEUED, 1, 1, 0),
        (JobStatus.RUNNING, 1, 1, 1),
        (JobStatus.RUNNING, 1, 2, 1),
        (JobStatus.QUEUED, 0, 2, 1)
    ]
)
def test_unclaimable_message_handling(
    create_job,
    status,
    attempts,
    message_attempt,
    expected_pending
):
    job_id = create_job(
        status=status,
        attempts=attempts
    )

    message_id, fields = deliver_message({
        "job_id": str(job_id),
        "attempt_number": str(message_attempt)
    })

    consumer.handle_message(message_id, fields)

    assert pending_count() == expected_pending


def test_retryable_failure_acknowledges_current_message(
    create_job, db_session
):
    job_id = create_job(
        task_type="retry_test",
        payload={}
    )

    message_id, fields = deliver_message({
        "job_id": str(job_id),
        "attempt_number": "1"
    })

    consumer.handle_message(message_id, fields)

    assert pending_count() == 0

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job.status == JobStatus.QUEUED
    assert job.attempts == 1
    assert job.error == "Simulated temporary execution failure"


def test_permanent_failure_acknowledges_message(
    create_job, db_session
):
    job_id = create_job(
        payload={"value": "invalid"}
    )

    message_id, fields = deliver_message({
        "job_id": str(job_id),
        "attempt_number": "1"
    })

    consumer.handle_message(message_id, fields)

    assert pending_count() == 0

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job.status == JobStatus.FAILED
    assert job.attempts == 1


@pytest.mark.parametrize("idle_time", [0, -1, -100])
def test_invalid_recovery_idle_time(idle_time):
    with pytest.raises(
        ValueError,
        match="Minimum idle time must be positive"
    ):
        reclaim_pending_messages(
            "pytest-recovery",
            min_idle_time=idle_time
        )


@pytest.mark.parametrize("count", [0, -1, -100])
def test_invalid_recovery_batch_size(count):
    with pytest.raises(
        ValueError,
        match="Batch size must be positive"
    ):
        reclaim_pending_messages(
            "pytest-recovery",
            count=count
        )


def test_recovery_empty_pending_list(clean_test_state):
    cursor, messages, deleted = reclaim_pending_messages(
        "pytest-recovery"
    )

    assert cursor == "0-0"
    assert messages == []
    assert deleted == []


def test_recent_message_not_reclaimed(clean_test_state):
    message_id, _ = deliver_message({
        "job_id": str(uuid4()),
        "attempt_number": "1"
    })

    _, messages, deleted = reclaim_pending_messages(
        "pytest-recovery",
        min_idle_time=60000
    )

    assert messages == []
    assert deleted == []
    assert pending_count() == 1

    pending = redis_client.xpending_range(
        STREAM_NAME, CONSUMER_GROUP, "-", "+", 10
    )

    assert pending[0]["message_id"] == message_id
    assert pending[0]["consumer"] == "pytest-original"


def test_reclaim_and_process_pending_message(
    create_job, db_session
):
    job_id = create_job()

    message_id, fields = deliver_message({
        "job_id": str(job_id),
        "attempt_number": "1"
    })

    redis_client.xclaim(
        STREAM_NAME,
        CONSUMER_GROUP,
        "pytest-original",
        min_idle_time=0,
        message_ids=[message_id],
        idle=120000
    )

    _, messages, deleted = reclaim_pending_messages(
        "pytest-recovery"
    )

    assert messages == [(message_id, fields)]
    assert deleted == []

    pending = redis_client.xpending_range(
        STREAM_NAME, CONSUMER_GROUP, "-", "+", 10
    )

    assert pending[0]["consumer"] == "pytest-recovery"

    for recovered_id, recovered_fields in messages:
        consumer.handle_message(
            recovered_id, recovered_fields
        )

    assert pending_count() == 0

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job.status == JobStatus.COMPLETED
    assert job.attempts == 1
    assert job.result == {"input": 5, "result": 25}


def test_deleted_pending_message_detection(
    clean_test_state
):
    message_id, _ = deliver_message({
        "job_id": str(uuid4()),
        "attempt_number": "1"
    })

    assert pending_count() == 1

    assert redis_client.xdel(
        STREAM_NAME, message_id
    ) == 1

    _, messages, deleted = reclaim_pending_messages(
        "pytest-recovery",
        min_idle_time=1
    )

    assert messages == []
    assert deleted == [message_id]
    assert pending_count() == 0


def test_recovery_batch_size_limit(clean_test_state):
    message_ids = []

    for _ in range(3):
        message_id, _ = deliver_message({
            "job_id": str(uuid4()),
            "attempt_number": "1"
        })

        message_ids.append(message_id)

    redis_client.xclaim(
        STREAM_NAME,
        CONSUMER_GROUP,
        "pytest-original",
        min_idle_time=0,
        message_ids=message_ids,
        idle=120000
    )

    cursor, first, deleted = reclaim_pending_messages(
        "pytest-recovery",
        count=2
    )

    assert len(first) == 2
    assert deleted == []

    _, second, deleted = reclaim_pending_messages(
        "pytest-recovery",
        start_id=cursor,
        count=2
    )

    assert len(second) == 1
    assert deleted == []

    assert {
        message_id
        for message_id, _ in first + second
    } == set(message_ids)

    assert pending_count() == 3
