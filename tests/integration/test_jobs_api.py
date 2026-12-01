from datetime import timedelta
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, func

from app.models.job import Job, JobStatus, utc_now
from app.models.outbox import OutboxEvent
from app.core.redis_client import redis_client
from app.services.task_queue import STREAM_NAME

pytestmark = pytest.mark.integration


def test_root_endpoint(client):
    response = client.get("/")

    assert response.status_code == 200
    assert response.json()["service"] == "distributed-task-queue"
    assert response.json()["status"] == "running"
    assert response.json()["version"] == "0.1.0"


def test_create_job_default_values(client, db_session):
    response = client.post(
        "/jobs",
        json={
            "task_type": "example",
            "payload": {"value": 5}
        }
    )

    assert response.status_code == 201

    data = response.json()
    job_id = UUID(data["id"])

    assert data["task_type"] == "example"
    assert data["payload"] == {"value": 5}
    assert data["status"] == "QUEUED"
    assert data["attempts"] == 0
    assert data["max_attempts"] == 3
    assert data["result"] is None
    assert data["error"] is None
    assert data["started_at"] is None
    assert data["completed_at"] is None
    assert data["created_at"] is not None
    assert data["updated_at"] is not None

    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.QUEUED
    assert job.payload == {"value": 5}
    assert job.max_attempts == 3

    event = db_session.scalars(
        select(OutboxEvent).where(
            OutboxEvent.job_id == job_id
        )
    ).one()

    assert event.attempt_number == 1
    assert event.published_at is None
    assert event.publish_attempts == 0
    assert event.last_error is None
    assert event.available_at >= event.created_at

    assert redis_client.xlen(STREAM_NAME) == 0


@pytest.mark.parametrize("max_attempts", [1, 5, 10])
def test_create_job_custom_attempt_limit(
    client, db_session, max_attempts
):
    response = client.post(
        "/jobs",
        json={
            "task_type": "example",
            "payload": {"value": 10},
            "max_attempts": max_attempts
        }
    )

    assert response.status_code == 201
    assert response.json()["max_attempts"] == max_attempts

    job = db_session.get(
        Job, UUID(response.json()["id"])
    )

    assert job.max_attempts == max_attempts


def test_create_job_strips_task_type_whitespace(client):
    response = client.post(
        "/jobs",
        json={
            "task_type": "  example  ",
            "payload": {"value": 5}
        }
    )

    assert response.status_code == 201
    assert response.json()["task_type"] == "example"


def test_create_job_empty_payload(client):
    response = client.post(
        "/jobs",
        json={
            "task_type": "retry_test",
            "payload": {}
        }
    )

    assert response.status_code == 201
    assert response.json()["payload"] == {}


def test_unknown_task_is_accepted_for_worker_validation(client):
    response = client.post(
        "/jobs",
        json={
            "task_type": "unknown_task",
            "payload": {}
        }
    )

    assert response.status_code == 201
    assert response.json()["status"] == "QUEUED"


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"task_type": "example"},
        {"payload": {}},
        {"task_type": "", "payload": {}},
        {"task_type": "   ", "payload": {}},
        {"task_type": "x" * 101, "payload": {}},
        {"task_type": None, "payload": {}},
        {"task_type": 123, "payload": {}},
        {"task_type": "example", "payload": None},
        {"task_type": "example", "payload": []},
        {"task_type": "example", "payload": "invalid"},
        {
            "task_type": "example",
            "payload": {},
            "max_attempts": 0
        },
        {
            "task_type": "example",
            "payload": {},
            "max_attempts": 11
        },
        {
            "task_type": "example",
            "payload": {},
            "max_attempts": -1
        },
        {
            "task_type": "example",
            "payload": {},
            "max_attempts": 1.5
        },
        {
            "task_type": "example",
            "payload": {},
            "max_attempts": "invalid"
        },
        {
            "task_type": "example",
            "payload": {},
            "max_attempts": None
        },
        {
            "task_type": "example",
            "payload": {},
            "unexpected_field": True
        }
    ]
)
def test_invalid_job_request(client, db_session, payload):
    response = client.post("/jobs", json=payload)

    assert response.status_code == 422

    assert db_session.scalar(
        select(func.count()).select_from(Job)
    ) == 0

    assert db_session.scalar(
        select(func.count()).select_from(OutboxEvent)
    ) == 0

    assert redis_client.xlen(STREAM_NAME) == 0


def test_get_existing_job(client):
    created = client.post(
        "/jobs",
        json={
            "task_type": "example",
            "payload": {"value": 8}
        }
    )

    assert created.status_code == 201

    job_id = created.json()["id"]

    response = client.get(f"/jobs/{job_id}")

    assert response.status_code == 200
    assert response.json() == created.json()


def test_get_unknown_job(client):
    response = client.get(f"/jobs/{uuid4()}")

    assert response.status_code == 404
    assert response.json()["detail"] == "Job not found"


@pytest.mark.parametrize(
    "job_id",
    ["invalid", "123", "not-a-uuid"]
)
def test_get_invalid_job_id(client, job_id):
    response = client.get(f"/jobs/{job_id}")

    assert response.status_code == 422


def test_list_jobs_empty(client):
    response = client.get("/jobs")

    assert response.status_code == 200
    assert response.json() == []


@pytest.fixture
def seeded_jobs(db_session):
    now = utc_now()

    statuses = [
        JobStatus.QUEUED,
        JobStatus.RUNNING,
        JobStatus.COMPLETED,
        JobStatus.FAILED,
        JobStatus.QUEUED
    ]

    jobs = []

    for index, status in enumerate(statuses):
        job = Job(
            task_type="example",
            payload={"value": index},
            status=status,
            attempts=0 if status == JobStatus.QUEUED else 1,
            max_attempts=3,
            created_at=now + timedelta(seconds=index)
        )

        jobs.append(job)
        db_session.add(job)

    db_session.commit()

    return [
        {
            "id": str(job.id),
            "status": job.status.value
        }
        for job in reversed(jobs)
    ]


def test_list_jobs_ordering(client, seeded_jobs):
    response = client.get("/jobs")

    assert response.status_code == 200

    assert [
        item["id"] for item in response.json()
    ] == [
        item["id"] for item in seeded_jobs
    ]


@pytest.mark.parametrize(
    "status",
    ["QUEUED", "RUNNING", "COMPLETED", "FAILED"]
)
def test_list_jobs_status_filter(
    client, seeded_jobs, status
):
    response = client.get(
        "/jobs",
        params={"job_status": status}
    )

    assert response.status_code == 200

    expected = [
        item["id"]
        for item in seeded_jobs
        if item["status"] == status
    ]

    assert [
        item["id"] for item in response.json()
    ] == expected


@pytest.mark.parametrize(
    "limit, offset",
    [(1, 0), (2, 0), (2, 2), (3, 1), (100, 0), (2, 10)]
)
def test_list_jobs_pagination(
    client, seeded_jobs, limit, offset
):
    response = client.get(
        "/jobs",
        params={"limit": limit, "offset": offset}
    )

    assert response.status_code == 200

    expected = seeded_jobs[offset:offset + limit]

    assert [
        item["id"] for item in response.json()
    ] == [
        item["id"] for item in expected
    ]


def test_list_jobs_filter_and_pagination(client, seeded_jobs):
    response = client.get(
        "/jobs",
        params={
            "job_status": "QUEUED",
            "limit": 1,
            "offset": 1
        }
    )

    assert response.status_code == 200

    expected = [
        item["id"]
        for item in seeded_jobs
        if item["status"] == "QUEUED"
    ][1:2]

    assert [
        item["id"] for item in response.json()
    ] == expected


@pytest.mark.parametrize(
    "params",
    [
        {"limit": 0},
        {"limit": 101},
        {"limit": -1},
        {"limit": "invalid"},
        {"offset": -1},
        {"offset": "invalid"},
        {"job_status": "INVALID"},
        {"job_status": "queued"}
    ]
)
def test_invalid_list_parameters(client, params):
    response = client.get("/jobs", params=params)

    assert response.status_code == 422


def test_create_job_transaction_rollback(
    client, db_session, monkeypatch
):
    import app.api.jobs as jobs_api

    def fail_outbox_creation(*args, **kwargs):
        raise RuntimeError("Simulated outbox creation failure")

    with monkeypatch.context() as patch:
        patch.setattr(
            jobs_api,
            "OutboxEvent",
            fail_outbox_creation
        )

        with pytest.raises(
            RuntimeError,
            match="Simulated outbox creation failure"
        ):
            client.post(
                "/jobs",
                json={
                    "task_type": "example",
                    "payload": {"value": 5}
                }
            )

    assert db_session.scalar(
        select(func.count()).select_from(Job)
    ) == 0

    assert db_session.scalar(
        select(func.count()).select_from(OutboxEvent)
    ) == 0

    assert redis_client.xlen(STREAM_NAME) == 0

    response = client.post(
        "/jobs",
        json={
            "task_type": "example",
            "payload": {"value": 5}
        }
    )

    assert response.status_code == 201

    assert db_session.scalar(
        select(func.count()).select_from(Job)
    ) == 1

    assert db_session.scalar(
        select(func.count()).select_from(OutboxEvent)
    ) == 1
