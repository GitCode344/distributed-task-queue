from time import perf_counter

from app.core.metrics import (
    HTTP_REQUESTS,
    HTTP_REQUEST_DURATION,
    HTTP_REQUESTS_IN_PROGRESS,
)


class MetricsMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] == "/metrics":
            await self.app(scope, receive, send)
            return

        started = perf_counter()
        status = 500
        method = scope["method"]

        HTTP_REQUESTS_IN_PROGRESS.inc()

        async def send_wrapper(message):
            nonlocal status

            if message["type"] == "http.response.start":
                status = message["status"]

            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            HTTP_REQUESTS_IN_PROGRESS.dec()

            route = getattr(
                scope.get("route"),
                "path",
                "unmatched",
            )

            HTTP_REQUESTS.labels(
                method=method,
                route=route,
                status=str(status),
            ).inc()

            HTTP_REQUEST_DURATION.labels(
                method=method,
                route=route,
            ).observe(perf_counter() - started)
