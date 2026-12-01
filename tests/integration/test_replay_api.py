from copy import deepcopy
from datetime import datetime, timezone
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from app.main import app
from app.api import dead_letters as api_module
from app.core.redis_client import redis_client
from app.models.job import Job, JobStatus
from app.models.dead_letter import DeadLetterJob, FailureReason
from app.models.outbox import OutboxEvent
from app.services.task_queue import STREAM_NAME


pytestmark = pytest.mark.integration

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)


def create_failure(
    db,
    *,
    reason=FailureReason.PERMANENT_FAILURE,
    status=JobStatus.FAILED,
):
    job = Job(
        task_type="example",
        payload={"value": "invalid"},
        status=status,
        attempts=1,
        max_attempts=3,
        error="Original failure",
        completed_at=NOW,
    )

    db.add(job)
    db.flush()

    record = DeadLetterJob(
        job_id=job.id,
        task_type=job.task_type,
        payload=deepcopy(job.payload),
        failure_reason=reason,
        error=job.error,
        attempts=job.attempts,
        max_attempts=job.max_attempts,
        failed_at=NOW,
        created_at=NOW,
    )

    db.add(record)
    db.commit()

    return job, record


def replay_url(record_id):
    return f"/dead-letters/{record_id}/replay"


def rows(db, model):
    return db.scalars(select(model)).all()


def snapshot(record):
    return {
        column.name: deepcopy(getattr(record, column.name))
        for column in record.__table__.columns
    }


def assert_no_replay(db, record):
    db.expire_all()

    assert record.replayed_job_id is None
    assert record.replayed_at is None
    assert len(rows(db, Job)) == 1
    assert len(rows(db, DeadLetterJob)) == 1
    assert rows(db, OutboxEvent) == []
    assert redis_client.xlen(STREAM_NAME) == 0


@pytest.mark.parametrize("reason", list(FailureReason))
def test_default_replay(client, db_session, reason):
    original, record = create_failure(
        db_session, reason=reason
    )

    original_before = snapshot(original)
    record_before = snapshot(record)

    response = client.post(
        replay_url(record.id), json={}
    )

    assert response.status_code == 201

    data = response.json()
    replacement_id = UUID(data["id"])

    assert replacement_id != original.id
    assert data["task_type"] == "example"
    assert data["payload"] == {"value": "invalid"}
    assert data["status"] == "QUEUED"
    assert data["attempts"] == 0
    assert data["max_attempts"] == 3
    assert data["result"] is None
    assert data["error"] is None
    assert data["started_at"] is None
    assert data["completed_at"] is None
    assert data["created_at"] == data["updated_at"]

    db_session.expire_all()

    replacement = db_session.get(Job, replacement_id)

    assert replacement is not None
    assert replacement.status == JobStatus.QUEUED
    assert replacement.payload == data["payload"]

    assert snapshot(original) == original_before

    record_before["replayed_job_id"] = replacement_id
    record_before["replayed_at"] = replacement.created_at

    assert snapshot(record) == record_before

    events = rows(db_session, OutboxEvent)

    assert len(events) == 1

    event = events[0]

    assert event.job_id == replacement_id
    assert event.attempt_number == 1
    assert event.created_at == replacement.created_at
    assert event.available_at == replacement.created_at
    assert event.published_at is None
    assert event.publish_attempts == 0
    assert event.last_error is None

    assert len(rows(db_session, Job)) == 2
    assert len(rows(db_session, DeadLetterJob)) == 1
    assert redis_client.xlen(STREAM_NAME) == 0


@pytest.mark.parametrize(
    "body,expected_payload,expected_attempts",
    [
        ({"payload": {}}, {}, 3),
        ({"payload": {"value": 25}}, {"value": 25}, 3),
        ({"max_attempts": 1}, {"value": "invalid"}, 1),
        ({"max_attempts": 10}, {"value": "invalid"}, 10),
        (
            {"payload": {"value": 25}, "max_attempts": 5},
            {"value": 25},
            5,
        ),
        (
            {"payload": None, "max_attempts": None},
            {"value": "invalid"},
            3,
        ),
    ],
)
def test_replay_overrides(
    client,
    db_session,
    body,
    expected_payload,
    expected_attempts,
):
    original, record = create_failure(db_session)

    response = client.post(
        replay_url(record.id), json=body
    )

    assert response.status_code == 201

    data = response.json()

    assert data["payload"] == expected_payload
    assert data["max_attempts"] == expected_attempts
    assert data["status"] == "QUEUED"
    assert data["attempts"] == 0

    db_session.expire_all()

    replacement = db_session.get(
        Job, UUID(data["id"])
    )

    assert replacement.payload == expected_payload
    assert replacement.max_attempts == expected_attempts
    assert original.payload == {"value": "invalid"}
    assert original.max_attempts == 3
    assert record.payload == {"value": "invalid"}
    assert record.max_attempts == 3


def test_unknown_dead_letter(client, db_session):
    response = client.post(
        replay_url(uuid4()), json={}
    )

    assert response.status_code == 404
    assert response.json() == {
        "detail": "Dead-letter record not found"
    }

    assert rows(db_session, Job) == []
    assert rows(db_session, DeadLetterJob) == []
    assert rows(db_session, OutboxEvent) == []


@pytest.mark.parametrize(
    "invalid_id",
    ["invalid", "123", "not-a-uuid"],
)
def test_invalid_dead_letter_id(client, invalid_id):
    response = client.post(
        replay_url(invalid_id), json={}
    )

    assert response.status_code == 422


@pytest.mark.parametrize(
    "status",
    [
        JobStatus.QUEUED,
        JobStatus.RUNNING,
        JobStatus.COMPLETED,
    ],
)
def test_invalid_original_state(
    client, db_session, status
):
    original, record = create_failure(
        db_session, status=status
    )

    before = snapshot(original)

    response = client.post(
        replay_url(record.id), json={}
    )

    assert response.status_code == 409
    assert response.json() == {
        "detail": "Original job is not in a failed state"
    }

    assert_no_replay(db_session, record)
    assert snapshot(original) == before


def test_duplicate_replay(client, db_session):
    original, record = create_failure(db_session)

    url = replay_url(record.id)

    first = client.post(url, json={})

    assert first.status_code == 201

    db_session.expire_all()

    before = snapshot(record)
    original_before = snapshot(original)

    second = client.post(
        url,
        json={
            "payload": {"value": 99},
            "max_attempts": 10,
        },
    )

    assert second.status_code == 409
    assert second.json() == {
        "detail": "Dead-letter record has already been replayed"
    }

    db_session.expire_all()

    assert snapshot(record) == before
    assert snapshot(original) == original_before
    assert len(rows(db_session, Job)) == 2
    assert len(rows(db_session, OutboxEvent)) == 1
    assert len(rows(db_session, DeadLetterJob)) == 1
    assert redis_client.xlen(STREAM_NAME) == 0


@pytest.mark.parametrize(
    "body",
    [
        {"payload": []},
        {"payload": "invalid"},
        {"payload": 123},
        {"payload": True},
        {"payload": 1.5},
        {"max_attempts": 0},
        {"max_attempts": -1},
        {"max_attempts": 11},
        {"max_attempts": 100},
        {"max_attempts": True},
        {"max_attempts": False},
        {"max_attempts": 1.0},
        {"max_attempts": 2.5},
        {"max_attempts": "3"},
        {"max_attempts": []},
        {"max_attempts": {}},
        {"unknown_field": True},
        {"payload": {}, "unexpected": 1},
        [],
        "invalid",
        123,
        True,
    ],
)
def test_invalid_request_body(
    client, db_session, body
):
    _, record = create_failure(db_session)

    response = client.post(
        replay_url(record.id), json=body
    )

    assert response.status_code == 422
    assert "detail" in response.json()

    assert_no_replay(db_session, record)


def test_missing_request_body(client, db_session):
    _, record = create_failure(db_session)

    response = client.post(replay_url(record.id))

    assert response.status_code == 422

    assert_no_replay(db_session, record)


def test_null_request_body(client, db_session):
    _, record = create_failure(db_session)

    response = client.post(
        replay_url(record.id),
        content="null",
        headers={"Content-Type": "application/json"},
    )

    assert response.status_code == 422

    assert_no_replay(db_session, record)


def test_malformed_json(client, db_session):
    _, record = create_failure(db_session)

    response = client.post(
        replay_url(record.id),
        content='{"payload":',
        headers={"Content-Type": "application/json"},
    )

    assert response.status_code == 422

    assert_no_replay(db_session, record)


def test_replay_visible_through_read_endpoints(
    client, db_session
):
    original, record = create_failure(db_session)

    record_id = record.id
    original_id = original.id

    response = client.post(
        replay_url(record_id),
        json={"payload": {"value": 25}},
    )

    assert response.status_code == 201

    replacement_id = response.json()["id"]

    original_response = client.get(
        f"/jobs/{original_id}"
    )

    replacement_response = client.get(
        f"/jobs/{replacement_id}"
    )

    record_response = client.get(
        f"/dead-letters/{record_id}"
    )

    assert original_response.status_code == 200
    assert replacement_response.status_code == 200
    assert record_response.status_code == 200

    assert original_response.json()["status"] == "FAILED"
    assert replacement_response.json()["status"] == "QUEUED"

    assert (
        record_response.json()["replayed_job_id"]
        == replacement_id
    )

    assert record_response.json()["replayed_at"] is not None

    replayed = client.get(
        "/dead-letters", params={"replayed": "true"}
    )

    unreplayed = client.get(
        "/dead-letters", params={"replayed": "false"}
    )

    assert replayed.status_code == 200
    assert unreplayed.status_code == 200

    assert [item["id"] for item in replayed.json()] == [
        str(record_id)
    ]

    assert unreplayed.json() == []


def test_unexpected_failure_rolls_back(
    clean_test_state, db_session, monkeypatch
):
    original, record = create_failure(db_session)

    original_before = snapshot(original)
    record_before = snapshot(record)

    real_replay = api_module.replay_dead_letter

    def replay_then_fail(*args, **kwargs):
        real_replay(*args, **kwargs)
        raise RuntimeError("Simulated API replay failure")

    with monkeypatch.context() as patch:
        patch.setattr(
            api_module,
            "replay_dead_letter",
            replay_then_fail,
        )

        with TestClient(
            app, raise_server_exceptions=False
        ) as failing_client:
            response = failing_client.post(
                replay_url(record.id), json={}
            )

        assert response.status_code == 500

    assert_no_replay(db_session, record)

    assert snapshot(original) == original_before
    assert snapshot(record) == record_before

    with TestClient(app) as recovery_client:
        response = recovery_client.post(
            replay_url(record.id), json={}
        )

    assert response.status_code == 201

    db_session.expire_all()

    assert record.replayed_job_id == UUID(
        response.json()["id"]
    )

    assert len(rows(db_session, Job)) == 2
    assert len(rows(db_session, OutboxEvent)) == 1


def test_replay_openapi_documentation(client):
    response = client.get("/openapi.json")

    assert response.status_code == 200

    document = response.json()

    operation = document["paths"][
        "/dead-letters/{dead_letter_id}/replay"
    ]["post"]

    assert "201" in operation["responses"]
    assert "422" in operation["responses"]
    assert operation["requestBody"]["required"] is True

    schema = document["components"]["schemas"][
        "DeadLetterReplayRequest"
    ]

    assert set(schema["properties"]) == {
        "payload",
        "max_attempts",
    }

    assert schema["additionalProperties"] is False
