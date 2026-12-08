from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    Info,
)

REGISTRY = CollectorRegistry()

HTTP_REQUESTS = Counter(
    "taskqueue_http_requests_total",
    "Total HTTP requests",
    ["method", "route", "status"],
    registry=REGISTRY,
)

HTTP_REQUEST_DURATION = Histogram(
    "taskqueue_http_request_duration_seconds",
    "HTTP request duration in seconds",
    ["method", "route"],
    registry=REGISTRY,
)

HTTP_REQUESTS_IN_PROGRESS = Gauge(
    "taskqueue_http_requests_in_progress",
    "HTTP requests currently being processed",
    registry=REGISTRY,
)

BUILD_INFO = Info(
    "taskqueue_build",
    "Application build information",
    registry=REGISTRY,
)

BUILD_INFO.info({"version": "0.1.0"})
