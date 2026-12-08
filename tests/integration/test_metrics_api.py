import pytest

from prometheus_client.parser import text_string_to_metric_families
from sqlalchemy.engine import make_url

from app.core import platform_metrics
from app.core.metrics import REGISTRY
from app.models.job import JobStatus
from app.models.dead_letter import FailureReason
from app.services.task_queue import STREAM_NAME, CONSUMER_GROUP


pytestmark = pytest.mark.integration


@pytest.fixture
def metrics_client(client, test_infrastructure, monkeypatch):
    engine, redis_client = test_infrastructure

    assert make_url(str(engine.url)).database == "taskqueue_test"

    monkeypatch.setattr(platform_metrics, "engine", engine)
    monkeypatch.setattr(
        platform_metrics,
        "redis_client",
        redis_client,
    )

    return client


def scrape(client):
    response = client.get("/metrics")

    assert response.status_code == 200
    assert "text/plain" in response.headers["content-type"]

    return {
        (sample.name, tuple(sorted(sample.labels.items()))):
            sample.value
        for family in text_string_to_metric_families(response.text)
        for sample in family.samples
    }


def metric(samples, name, **labels):
    return samples[(name, tuple(sorted(labels.items())))]


def test_metrics_endpoint_format(metrics_client):
    samples = scrape(metrics_client)

    assert metric(
        samples,
        "taskqueue_build_info",
        version="0.1.0",
    ) == 1

    assert metric(samples, "taskqueue_database_up") == 1
    assert metric(samples, "taskqueue_redis_up") == 1
    assert metric(
        samples,
        "taskqueue_http_requests_in_progress",
    ) == 0


def test_empty_database_metrics(metrics_client):
    samples = scrape(metrics_client)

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


def test_submitted_jobs_metrics(metrics_client):
    for number in (4, 9, 16):
        response = metrics_client.post(
            "/jobs",
            json={
                "task_type": "square",
                "payload": {"number": number},
            },
        )

        assert response.status_code == 201

    samples = scrape(metrics_client)

    assert metric(
        samples,
        "taskqueue_jobs",
        status="QUEUED",
    ) == 3

    assert metric(
        samples,
        "taskqueue_jobs",
        status="RUNNING",
    ) == 0

    assert metric(samples, "taskqueue_job_attempts") == 0
    assert metric(samples, "taskqueue_job_retries") == 0
    assert metric(samples, "taskqueue_outbox_unpublished") == 3


def test_redis_stream_metrics(
    metrics_client,
    test_infrastructure,
):
    _, redis_client = test_infrastructure

    redis_client.xadd(
        STREAM_NAME,
        {
            "job_id": "metrics-test",
            "attempt_number": "1",
        },
    )

    redis_client.xreadgroup(
        CONSUMER_GROUP,
        "metrics-test-consumer",
        {STREAM_NAME: ">"},
        count=1,
    )

    samples = scrape(metrics_client)

    assert metric(
        samples,
        "taskqueue_redis_stream_length",
    ) == 1

    assert metric(
        samples,
        "taskqueue_redis_consumer_group_up",
    ) == 1

    assert metric(
        samples,
        "taskqueue_redis_pending_messages",
    ) == 1

    assert metric(
        samples,
        "taskqueue_redis_consumers",
    ) == 1

    assert metric(
        samples,
        "taskqueue_redis_consumer_lag",
    ) == 0


def test_http_request_metrics(metrics_client):
    labels = {
        "method": "GET",
        "route": "/",
        "status": "200",
    }

    before = REGISTRY.get_sample_value(
        "taskqueue_http_requests_total",
        labels,
    ) or 0

    for _ in range(3):
        assert metrics_client.get("/").status_code == 200

    samples = scrape(metrics_client)

    assert metric(
        samples,
        "taskqueue_http_requests_total",
        **labels,
    ) == before + 3


def test_metrics_scrapes_not_counted(metrics_client):
    labels = {
        "method": "GET",
        "route": "/metrics",
        "status": "200",
    }

    before = REGISTRY.get_sample_value(
        "taskqueue_http_requests_total",
        labels,
    )

    for _ in range(3):
        scrape(metrics_client)

    after = REGISTRY.get_sample_value(
        "taskqueue_http_requests_total",
        labels,
    )

    assert after == before


def test_metrics_endpoint_excluded_from_openapi(metrics_client):
    response = metrics_client.get("/openapi.json")

    assert response.status_code == 200
    assert "/metrics" not in response.json()["paths"]
