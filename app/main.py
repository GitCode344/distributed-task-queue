import logging

import redis
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app.core.config import settings
from app.db.database import engine


logger = logging.getLogger(__name__)

from app.api.dead_letters import router as dead_letters_router


app = FastAPI(
    title="Distributed Task Queue",
    description="Distributed background job processing platform",
    version="0.1.0"
)


@app.get("/")
def root():
    return {
        "service": "distributed-task-queue",
        "status": "running",
        "version": "0.1.0"
    }


@app.get("/health")
def health():
    database_ok = False
    redis_ok = False

    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
        database_ok = True
    except SQLAlchemyError:
        logger.exception("Database health check failed")

    try:
        with redis.Redis.from_url(
            settings.redis_url,
            socket_connect_timeout=2,
            socket_timeout=2
        ) as client:
            redis_ok = bool(client.ping())
    except redis.RedisError:
        logger.exception("Redis health check failed")

    healthy = database_ok and redis_ok

    return JSONResponse(
        status_code=200 if healthy else 503,
        content={
            "status": "healthy" if healthy else "unhealthy",
            "database": database_ok,
            "redis": redis_ok
        }
    )


from app.api.jobs import router as jobs_router

app.include_router(jobs_router)

app.include_router(dead_letters_router)


from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app.core.metrics import REGISTRY
from app.core.metrics_middleware import MetricsMiddleware


from app.core.platform_metrics import (
    DatabaseMetricsCollector,
    RedisMetricsCollector,
)


REGISTRY.register(DatabaseMetricsCollector())
REGISTRY.register(RedisMetricsCollector())

app.add_middleware(MetricsMiddleware)


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(
        content=generate_latest(REGISTRY),
        headers={"Content-Type": CONTENT_TYPE_LATEST},
    )
