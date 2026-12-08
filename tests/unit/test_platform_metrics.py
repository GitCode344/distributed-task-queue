from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from sqlalchemy.exc import SQLAlchemyError
from redis.exceptions import RedisError

from app.core import platform_metrics
from app.core.platform_metrics import (
    DatabaseMetricsCollector,
    RedisMetricsCollector,
    STREAM_NAME,
    CONSUMER_GROUP,
)
from app.models.job import JobStatus
from app.models.dead_letter import FailureReason


pytestmark = pytest.mark.unit


def collect_samples(collector):
    return {
        (sample.name, tuple(sorted(sample.labels.items()))):
            sample.value
        for family in collector.collect()
        for sample in family.samples
    }


def metric(samples, name, **labels):
    return samples[(name, tuple(sorted(labels.items())))]


def mock_database(
    monkeypatch,
    statuses,
    attempts,
    retries,
    durations,
    unpublished,
    reasons,
    unreplayed,
):
    engine = MagicMock()
    connection = engine.connect.return_value.__enter__.return_value

    results = [MagicMock() for _ in range(7)]

    results[1].all.return_value = statuses
    results[2].one.return_value = (attempts, retries)
    results[3].all.return_value = durations
    results[4].scalar_one.return_value = unpublished
    results[5].all.return_value = reasons
    results[6].scalar_one.return_value = unreplayed

    connection.execute.side_effect = results

    monkeypatch.setattr(platform_metrics, "engine", engine)

    return engine, connection


def test_database_metrics_populated(monkeypatch):
    engine, connection = mock_database(
        monkeypatch,
        statuses=[
            ("QUEUED", 2),
            ("RUNNING", 1),
            ("COMPLETED", 10),
            ("FAILED", 3),
        ],
        attempts=20,
        retries=5,
        durations=[
            ("COMPLETED", Decimal("2.5")),
            ("FAILED", Decimal("4.75")),
        ],
        unpublished=2,
        reasons=[("RETRIES_EXHAUSTED", 3)],
        unreplayed=2,
    )

    samples = collect_samples(DatabaseMetricsCollector())

    assert metric(samples, "taskqueue_database_up") == 1

    expected = {
        "QUEUED": 2,
        "RUNNING": 1,
        "COMPLETED": 10,
        "FAILED": 3,
    }

    for status, count in expected.items():
        assert metric(
            samples,
            "taskqueue_jobs",
            status=status,
        ) == count

    assert metric(samples, "taskqueue_job_attempts") == 20
    assert metric(samples, "taskqueue_job_retries") == 5

    assert metric(
        samples,
        "taskqueue_job_final_attempt_duration_seconds",
        status="COMPLETED",
    ) == 2.5

    assert metric(
        samples,
        "taskqueue_job_final_attempt_duration_seconds",
        status="FAILED",
    ) == 4.75

    assert metric(samples, "taskqueue_outbox_unpublished") == 2
    assert metric(samples, "taskqueue_dead_letter_unreplayed") == 2

    for reason in FailureReason:
        assert metric(
            samples,
            "taskqueue_dead_letter_jobs",
            reason=reason.value,
        ) == (3 if reason.value == "RETRIES_EXHAUSTED" else 0)

    engine.connect.assert_called_once()
    assert connection.execute.call_count == 7

    first_query = str(connection.execute.call_args_list[0].args[0])

    assert "REPEATABLE READ READ ONLY" in first_query

    engine.connect.return_value.__exit__.assert_called_once()


def test_database_metrics_empty(monkeypatch):
    mock_database(
        monkeypatch,
        statuses=[],
        attempts=0,
        retries=0,
        durations=[],
        unpublished=0,
        reasons=[],
        unreplayed=0,
    )

    samples = collect_samples(DatabaseMetricsCollector())

    assert metric(samples, "taskqueue_database_up") == 1

    for status in JobStatus:
        assert metric(
            samples,
            "taskqueue_jobs",
            status=status.value,
        ) == 0

    for reason in FailureReason:
        assert metric(
            samples,
            "taskqueue_dead_letter_jobs",
            reason=reason.value,
        ) == 0

    for name in (
        "taskqueue_job_attempts",
        "taskqueue_job_retries",
        "taskqueue_outbox_unpublished",
        "taskqueue_dead_letter_unreplayed",
    ):
        assert metric(samples, name) == 0

    assert not any(
        name == "taskqueue_job_final_attempt_duration_seconds"
        for name, labels in samples
    )


def test_database_connection_failure(monkeypatch):
    engine = MagicMock()
    engine.connect.side_effect = SQLAlchemyError(
        "simulated connection failure"
    )

    monkeypatch.setattr(platform_metrics, "engine", engine)

    assert collect_samples(DatabaseMetricsCollector()) == {
        ("taskqueue_database_up", ()): 0,
    }


def test_database_query_failure(monkeypatch):
    engine = MagicMock()
    connection = engine.connect.return_value.__enter__.return_value

    connection.execute.side_effect = SQLAlchemyError(
        "simulated query failure"
    )

    monkeypatch.setattr(platform_metrics, "engine", engine)

    assert collect_samples(DatabaseMetricsCollector()) == {
        ("taskqueue_database_up", ()): 0,
    }

    engine.connect.return_value.__exit__.assert_called_once()


def mock_redis(monkeypatch, length, exists, groups):
    client = MagicMock()

    client.xlen.return_value = length
    client.exists.return_value = exists
    client.xinfo_groups.return_value = groups

    monkeypatch.setattr(platform_metrics, "redis_client", client)

    return client


def test_redis_metrics_populated(monkeypatch):
    client = mock_redis(
        monkeypatch,
        length=25,
        exists=1,
        groups=[
            {"name": "unrelated-group"},
            {
                "name": CONSUMER_GROUP,
                "pending": 4,
                "consumers": 3,
                "lag": 7,
            },
        ],
    )

    samples = collect_samples(RedisMetricsCollector())

    expected = {
        "taskqueue_redis_up": 1,
        "taskqueue_redis_stream_length": 25,
        "taskqueue_redis_consumer_group_up": 1,
        "taskqueue_redis_pending_messages": 4,
        "taskqueue_redis_consumers": 3,
        "taskqueue_redis_consumer_lag": 7,
    }

    assert samples == {
        (name, ()): value
        for name, value in expected.items()
    }

    client.xlen.assert_called_once_with(STREAM_NAME)
    client.exists.assert_called_once_with(STREAM_NAME)
    client.xinfo_groups.assert_called_once_with(STREAM_NAME)


def test_redis_stream_missing(monkeypatch):
    client = mock_redis(monkeypatch, 0, 0, [])

    samples = collect_samples(RedisMetricsCollector())

    assert samples == {
        ("taskqueue_redis_up", ()): 1,
        ("taskqueue_redis_stream_length", ()): 0,
        ("taskqueue_redis_consumer_group_up", ()): 0,
    }

    client.xinfo_groups.assert_not_called()


@pytest.mark.parametrize(
    "groups",
    [[], [{"name": "unrelated-group"}]],
)
def test_redis_consumer_group_missing(monkeypatch, groups):
    mock_redis(monkeypatch, 5, 1, groups)

    samples = collect_samples(RedisMetricsCollector())

    assert samples == {
        ("taskqueue_redis_up", ()): 1,
        ("taskqueue_redis_stream_length", ()): 5,
        ("taskqueue_redis_consumer_group_up", ()): 0,
    }


@pytest.mark.parametrize("include_lag", [True, False])
def test_redis_unknown_lag(monkeypatch, include_lag):
    group = {
        "name": CONSUMER_GROUP,
        "pending": 0,
        "consumers": 2,
    }

    if include_lag:
        group["lag"] = None

    mock_redis(monkeypatch, 10, 1, [group])

    samples = collect_samples(RedisMetricsCollector())

    assert samples == {
        ("taskqueue_redis_up", ()): 1,
        ("taskqueue_redis_stream_length", ()): 10,
        ("taskqueue_redis_consumer_group_up", ()): 1,
        ("taskqueue_redis_pending_messages", ()): 0,
        ("taskqueue_redis_consumers", ()): 2,
    }


@pytest.mark.parametrize(
    "operation",
    ["xlen", "exists", "xinfo_groups"],
)
def test_redis_collection_failure(monkeypatch, operation):
    client = mock_redis(monkeypatch, 5, 1, [])

    getattr(client, operation).side_effect = RedisError(
        "simulated Redis failure"
    )

    assert collect_samples(RedisMetricsCollector()) == {
        ("taskqueue_redis_up", ()): 0,
    }
