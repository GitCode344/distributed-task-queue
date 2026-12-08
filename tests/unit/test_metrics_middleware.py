import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.core.metrics import (
    REGISTRY,
    HTTP_REQUESTS,
    HTTP_REQUEST_DURATION,
    HTTP_REQUESTS_IN_PROGRESS,
)
from app.core.metrics_middleware import MetricsMiddleware


pytestmark = pytest.mark.unit


def make_scope(path="/test", method="GET", route=None):
    scope = {
        "type": "http",
        "path": path,
        "method": method,
    }

    if route is not None:
        scope["route"] = SimpleNamespace(path=route)

    return scope


def request_count(method, route, status):
    return HTTP_REQUESTS.labels(
        method=method,
        route=route,
        status=str(status),
    )._value.get()


def duration_count(method, route):
    HTTP_REQUEST_DURATION.labels(
        method=method,
        route=route,
    )

    return REGISTRY.get_sample_value(
        "taskqueue_http_request_duration_seconds_count",
        {
            "method": method,
            "route": route,
        },
    )


def in_progress():
    return HTTP_REQUESTS_IN_PROGRESS._value.get()


def test_build_information():
    assert REGISTRY.get_sample_value(
        "taskqueue_build_info",
        {"version": "0.1.0"},
    ) == 1


@pytest.mark.parametrize("status", [200, 201, 400, 404, 503])
def test_records_http_response(status):
    route = "/monitoring-test-response"

    before_count = request_count("GET", route, status)
    before_duration = duration_count("GET", route)
    before_active = in_progress()

    async def application(scope, receive, send):
        assert in_progress() == before_active + 1

        await send({
            "type": "http.response.start",
            "status": status,
            "headers": [],
        })

        await send({
            "type": "http.response.body",
            "body": b"response",
        })

    send = AsyncMock()

    asyncio.run(
        MetricsMiddleware(application)(
            make_scope(route=route),
            AsyncMock(),
            send,
        )
    )

    assert request_count("GET", route, status) == before_count + 1
    assert duration_count("GET", route) == before_duration + 1
    assert in_progress() == before_active
    assert send.await_count == 2


def test_normalizes_dynamic_route():
    route = "/monitoring-test-jobs/{job_id}"

    before = request_count("GET", route, 200)

    async def application(scope, receive, send):
        scope["route"] = SimpleNamespace(path=route)

        await send({
            "type": "http.response.start",
            "status": 200,
        })

    middleware = MetricsMiddleware(application)

    for job_id in ("123", "456", "789"):
        asyncio.run(
            middleware(
                make_scope(
                    path=f"/monitoring-test-jobs/{job_id}"
                ),
                AsyncMock(),
                AsyncMock(),
            )
        )

    assert request_count("GET", route, 200) == before + 3

    for job_id in ("123", "456", "789"):
        assert REGISTRY.get_sample_value(
            "taskqueue_http_requests_total",
            {
                "method": "GET",
                "route": f"/monitoring-test-jobs/{job_id}",
                "status": "200",
            },
        ) is None


def test_unmatched_route():
    before = request_count("GET", "unmatched", 404)

    async def application(scope, receive, send):
        await send({
            "type": "http.response.start",
            "status": 404,
        })

    asyncio.run(
        MetricsMiddleware(application)(
            make_scope(path="/unknown-monitoring-test"),
            AsyncMock(),
            AsyncMock(),
        )
    )

    assert request_count("GET", "unmatched", 404) == before + 1


def test_application_exception_records_500():
    route = "/monitoring-test-exception"

    before_count = request_count("GET", route, 500)
    before_duration = duration_count("GET", route)
    before_active = in_progress()

    async def application(scope, receive, send):
        raise RuntimeError("simulated application failure")

    with pytest.raises(
        RuntimeError,
        match="simulated application failure",
    ):
        asyncio.run(
            MetricsMiddleware(application)(
                make_scope(route=route),
                AsyncMock(),
                AsyncMock(),
            )
        )

    assert request_count("GET", route, 500) == before_count + 1
    assert duration_count("GET", route) == before_duration + 1
    assert in_progress() == before_active


def test_metrics_endpoint_excluded():
    before_count = request_count("GET", "/metrics", 200)
    before_duration = duration_count("GET", "/metrics")
    before_active = in_progress()

    async def application(scope, receive, send):
        assert in_progress() == before_active

        await send({
            "type": "http.response.start",
            "status": 200,
        })

    send = AsyncMock()

    asyncio.run(
        MetricsMiddleware(application)(
            make_scope(path="/metrics", route="/metrics"),
            AsyncMock(),
            send,
        )
    )

    assert send.await_count == 1
    assert request_count("GET", "/metrics", 200) == before_count
    assert duration_count("GET", "/metrics") == before_duration
    assert in_progress() == before_active


@pytest.mark.parametrize("scope_type", ["lifespan", "websocket"])
def test_non_http_scope_bypasses_metrics(scope_type):
    application = AsyncMock()
    receive = AsyncMock()
    send = AsyncMock()

    scope = {"type": scope_type}

    before_active = in_progress()

    asyncio.run(
        MetricsMiddleware(application)(
            scope,
            receive,
            send,
        )
    )

    application.assert_awaited_once_with(
        scope,
        receive,
        send,
    )

    assert in_progress() == before_active


def test_concurrent_requests():
    route = "/monitoring-test-concurrent"

    before_active = in_progress()
    before_count = request_count("GET", route, 200)

    async def scenario():
        release = asyncio.Event()
        both_started = asyncio.Event()

        started = 0

        async def application(scope, receive, send):
            nonlocal started

            started += 1

            if started == 2:
                both_started.set()

            await release.wait()

            await send({
                "type": "http.response.start",
                "status": 200,
            })

        middleware = MetricsMiddleware(application)

        tasks = [
            asyncio.create_task(
                middleware(
                    make_scope(route=route),
                    AsyncMock(),
                    AsyncMock(),
                )
            )
            for _ in range(2)
        ]

        try:
            await asyncio.wait_for(
                both_started.wait(),
                timeout=5,
            )

            assert in_progress() == before_active + 2

        finally:
            release.set()
            await asyncio.gather(*tasks)

    asyncio.run(scenario())

    assert in_progress() == before_active
    assert request_count("GET", route, 200) == before_count + 2
