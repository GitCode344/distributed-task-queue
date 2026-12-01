from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select

from app.models.job import Job, JobStatus
from app.models.dead_letter import DeadLetterJob, FailureReason
from app.models.outbox import OutboxEvent


pytestmark = pytest.mark.integration

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)


def create_record(
    db,
    *,
    reason=FailureReason.PERMANENT_FAILURE,
    task_type="example",
    replayed=False,
    failed_at=NOW,
    record_id=None,
):
    job = Job(
        task_type=task_type,
        payload={"value": "invalid"},
        status=JobStatus.FAILED,
        attempts=1,
        max_attempts=3,
        error="Test failure",
        completed_at=failed_at,
    )

    db.add(job)
    db.flush()

    replacement_id = None

    if replayed:
        replacement = Job(
            task_type=task_type,
            payload={"value": 5},
            status=JobStatus.QUEUED,
            attempts=0,
            max_attempts=3,
        )

        db.add(replacement)
        db.flush()

        replacement_id = replacement.id

    record = DeadLetterJob(
        job_id=job.id,
        task_type=task_type,
        payload=job.payload,
        failure_reason=reason,
        error=job.error,
        attempts=job.attempts,
        max_attempts=job.max_attempts,
        failed_at=failed_at,
        created_at=failed_at,
        replayed_job_id=replacement_id,
        replayed_at=(
            failed_at + timedelta(seconds=10)
            if replayed else None
        ),
    )

    if record_id is not None:
        record.id = record_id

    db.add(record)
    db.commit()
    db.refresh(record)

    return record


def response_ids(response):
    assert response.status_code == 200

    return [
        item["id"]
        for item in response.json()
    ]


def parse_timestamp(value):
    return datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )


def test_empty_dead_letter_list(client):
    response = client.get("/dead-letters")

    assert response.status_code == 200
    assert response.json() == []


@pytest.mark.parametrize("reason", list(FailureReason))
@pytest.mark.parametrize("replayed", [True, False])
def test_get_dead_letter_serialization(
    client, db_session, reason, replayed
):
    record = create_record(
        db_session,
        reason=reason,
        replayed=replayed,
    )

    response = client.get(
        f"/dead-letters/{record.id}"
    )

    assert response.status_code == 200

    data = response.json()

    assert set(data) == {
        "id",
        "job_id",
        "task_type",
        "payload",
        "failure_reason",
        "error",
        "attempts",
        "max_attempts",
        "failed_at",
        "created_at",
        "replayed_job_id",
        "replayed_at",
    }

    assert data["id"] == str(record.id)
    assert data["job_id"] == str(record.job_id)
    assert data["task_type"] == "example"
    assert data["payload"] == {"value": "invalid"}
    assert data["failure_reason"] == reason.value
    assert data["error"] == "Test failure"
    assert data["attempts"] == 1
    assert data["max_attempts"] == 3
    assert parse_timestamp(data["failed_at"]) == NOW
    assert parse_timestamp(data["created_at"]) == NOW

    if replayed:
        assert data["replayed_job_id"] == str(
            record.replayed_job_id
        )

        assert parse_timestamp(
            data["replayed_at"]
        ) == record.replayed_at
    else:
        assert data["replayed_job_id"] is None
        assert data["replayed_at"] is None


def test_unknown_dead_letter(client):
    response = client.get(
        f"/dead-letters/{uuid4()}"
    )

    assert response.status_code == 404
    assert response.json() == {
        "detail": "Dead-letter record not found"
    }


@pytest.mark.parametrize(
    "invalid_id",
    ["invalid", "123", "not-a-uuid"],
)
def test_invalid_dead_letter_id(client, invalid_id):
    response = client.get(
        f"/dead-letters/{invalid_id}"
    )

    assert response.status_code == 422


def test_list_orders_by_failure_timestamp(
    client, db_session
):
    oldest = create_record(
        db_session,
        failed_at=NOW - timedelta(seconds=20),
    )

    newest = create_record(
        db_session,
        failed_at=NOW,
    )

    middle = create_record(
        db_session,
        failed_at=NOW - timedelta(seconds=10),
    )

    assert response_ids(
        client.get("/dead-letters")
    ) == [
        str(newest.id),
        str(middle.id),
        str(oldest.id),
    ]


def test_equal_timestamp_ordering(client, db_session):
    lower = create_record(
        db_session, record_id=UUID(int=1)
    )

    higher = create_record(
        db_session, record_id=UUID(int=2)
    )

    assert response_ids(
        client.get("/dead-letters")
    ) == [
        str(higher.id),
        str(lower.id),
    ]


@pytest.mark.parametrize("reason", list(FailureReason))
def test_filter_failure_reason(
    client, db_session, reason
):
    records = {
        item: create_record(
            db_session, reason=item
        )
        for item in FailureReason
    }

    response = client.get(
        "/dead-letters",
        params={"failure_reason": reason.value},
    )

    assert response_ids(response) == [
        str(records[reason].id)
    ]


@pytest.mark.parametrize("replayed", [True, False])
def test_filter_replay_status(
    client, db_session, replayed
):
    replayed_record = create_record(
        db_session, replayed=True
    )

    unreplayed_record = create_record(
        db_session, replayed=False
    )

    expected = (
        replayed_record
        if replayed
        else unreplayed_record
    )

    response = client.get(
        "/dead-letters",
        params={"replayed": str(replayed).lower()},
    )

    assert response_ids(response) == [
        str(expected.id)
    ]


@pytest.mark.parametrize(
    "task_type",
    ["example", "sum", "text_analysis", "unknown"],
)
def test_filter_task_type(
    client, db_session, task_type
):
    records = {
        name: create_record(
            db_session, task_type=name
        )
        for name in [
            "example", "sum", "text_analysis"
        ]
    }

    response = client.get(
        "/dead-letters",
        params={"task_type": task_type},
    )

    expected = (
        [str(records[task_type].id)]
        if task_type in records
        else []
    )

    assert response_ids(response) == expected


def test_combined_filters(client, db_session):
    target = create_record(
        db_session,
        reason=FailureReason.RETRIES_EXHAUSTED,
        task_type="example",
        replayed=True,
    )

    create_record(
        db_session,
        reason=FailureReason.RETRIES_EXHAUSTED,
        task_type="example",
        replayed=False,
    )

    create_record(
        db_session,
        reason=FailureReason.PERMANENT_FAILURE,
        task_type="example",
        replayed=True,
    )

    create_record(
        db_session,
        reason=FailureReason.RETRIES_EXHAUSTED,
        task_type="sum",
        replayed=True,
    )

    response = client.get(
        "/dead-letters",
        params={
            "failure_reason": "RETRIES_EXHAUSTED",
            "task_type": "example",
            "replayed": "true",
        },
    )

    assert response_ids(response) == [
        str(target.id)
    ]


def test_combined_filters_no_matches(
    client, db_session
):
    create_record(
        db_session,
        reason=FailureReason.PERMANENT_FAILURE,
        replayed=False,
    )

    response = client.get(
        "/dead-letters",
        params={
            "failure_reason": "RETRIES_EXHAUSTED",
            "replayed": "true",
        },
    )

    assert response_ids(response) == []


@pytest.mark.parametrize(
    "limit,offset",
    [
        (1, 0),
        (2, 0),
        (2, 1),
        (2, 3),
        (5, 0),
        (100, 0),
        (1, 5),
        (1, 100),
    ],
)
def test_pagination(
    client, db_session, limit, offset
):
    records = [
        create_record(
            db_session,
            failed_at=NOW + timedelta(seconds=index),
        )
        for index in range(5)
    ]

    ordered_ids = [
        str(record.id)
        for record in reversed(records)
    ]

    response = client.get(
        "/dead-letters",
        params={
            "limit": limit,
            "offset": offset,
        },
    )

    assert response_ids(response) == (
        ordered_ids[offset:offset + limit]
    )


def test_default_pagination_limit(
    client, db_session
):
    records = [
        create_record(
            db_session,
            failed_at=NOW + timedelta(seconds=index),
        )
        for index in range(25)
    ]

    expected = [
        str(record.id)
        for record in reversed(records)
    ][:20]

    assert response_ids(
        client.get("/dead-letters")
    ) == expected


def test_filtered_pagination(client, db_session):
    matching = []

    for index in range(6):
        record = create_record(
            db_session,
            reason=(
                FailureReason.PERMANENT_FAILURE
                if index % 2 == 0
                else FailureReason.RETRIES_EXHAUSTED
            ),
            failed_at=NOW + timedelta(seconds=index),
        )

        if index % 2 == 0:
            matching.append(str(record.id))

    response = client.get(
        "/dead-letters",
        params={
            "failure_reason": "PERMANENT_FAILURE",
            "limit": 1,
            "offset": 1,
        },
    )

    assert response_ids(response) == [
        list(reversed(matching))[1]
    ]


@pytest.mark.parametrize(
    "params",
    [
        {"failure_reason": "UNKNOWN"},
        {"failure_reason": "permanent_failure"},
        {"failure_reason": ""},
        {"replayed": "invalid"},
        {"replayed": "2"},
        {"replayed": ""},
        {"task_type": ""},
        {"task_type": "x" * 101},
        {"limit": 0},
        {"limit": -1},
        {"limit": 101},
        {"limit": "invalid"},
        {"limit": "1.5"},
        {"offset": -1},
        {"offset": "invalid"},
        {"offset": "1.5"},
    ],
)
def test_invalid_query_parameters(client, params):
    response = client.get(
        "/dead-letters", params=params
    )

    assert response.status_code == 422
    assert "detail" in response.json()


def test_maximum_task_type_length(
    client, db_session
):
    task_type = "x" * 100

    record = create_record(
        db_session, task_type=task_type
    )

    response = client.get(
        "/dead-letters",
        params={"task_type": task_type},
    )

    assert response_ids(response) == [
        str(record.id)
    ]


def test_read_endpoints_do_not_modify_state(
    client, db_session
):
    record = create_record(
        db_session, replayed=True
    )

    record_id = record.id
    job_id = record.job_id

    def snapshot(model):
        rows = db_session.scalars(
            select(model).order_by(model.id)
        ).all()

        return [
            {
                column.name: getattr(row, column.name)
                for column in model.__table__.columns
            }
            for row in rows
        ]

    models = [Job, DeadLetterJob, OutboxEvent]

    before = [
        snapshot(model)
        for model in models
    ]

    assert client.get(
        "/dead-letters"
    ).status_code == 200

    assert client.get(
        f"/dead-letters/{record_id}"
    ).status_code == 200

    assert client.get(
        "/dead-letters",
        params={"replayed": "true"},
    ).status_code == 200

    db_session.expire_all()

    after = [
        snapshot(model)
        for model in models
    ]

    assert before == after
    assert db_session.get(Job, job_id).status == (
        JobStatus.FAILED
    )


def test_dead_letter_openapi_documentation(client):
    response = client.get("/openapi.json")

    assert response.status_code == 200

    paths = response.json()["paths"]

    assert "get" in paths["/dead-letters"]

    assert "get" in paths[
        "/dead-letters/{dead_letter_id}"
    ]

    parameters = paths[
        "/dead-letters"
    ]["get"]["parameters"]

    parameter_names = {
        parameter["name"]
        for parameter in parameters
    }

    assert {
        "failure_reason",
        "replayed",
        "task_type",
        "limit",
        "offset",
    }.issubset(parameter_names)
