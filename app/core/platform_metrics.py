import logging

from prometheus_client.core import GaugeMetricFamily
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app.db.database import engine
from app.models.job import JobStatus
from app.models.dead_letter import FailureReason


logger = logging.getLogger(__name__)


class DatabaseMetricsCollector:
    def collect(self):
        availability = GaugeMetricFamily(
            "taskqueue_database_up",
            "Database metrics collection availability",
        )

        try:
            with engine.connect() as connection:
                connection.execute(text(
                    "SET TRANSACTION ISOLATION LEVEL "
                    "REPEATABLE READ READ ONLY"
                ))

                statuses = dict(connection.execute(text(
                    "SELECT status::text, COUNT(*) "
                    "FROM jobs GROUP BY status"
                )).all())

                attempts, retries = connection.execute(text(
                    "SELECT COALESCE(SUM(attempts), 0), "
                    "COALESCE(SUM(GREATEST(attempts - 1, 0)), 0) "
                    "FROM jobs"
                )).one()

                durations = connection.execute(text(
                    "SELECT status::text, "
                    "AVG(EXTRACT(EPOCH FROM "
                    "(completed_at - started_at))) "
                    "FROM jobs "
                    "WHERE status IN ('COMPLETED', 'FAILED') "
                    "AND started_at IS NOT NULL "
                    "AND completed_at >= started_at "
                    "GROUP BY status"
                )).all()

                unpublished = connection.execute(text(
                    "SELECT COUNT(*) FROM outbox_events "
                    "WHERE published_at IS NULL"
                )).scalar_one()

                reasons = dict(connection.execute(text(
                    "SELECT failure_reason::text, COUNT(*) "
                    "FROM dead_letter_jobs "
                    "GROUP BY failure_reason"
                )).all())

                unreplayed = connection.execute(text(
                    "SELECT COUNT(*) FROM dead_letter_jobs "
                    "WHERE replayed_job_id IS NULL"
                )).scalar_one()

        except SQLAlchemyError:
            logger.exception("Database metrics collection failed")
            availability.add_metric([], 0)
            yield availability
            return

        availability.add_metric([], 1)
        yield availability

        jobs = GaugeMetricFamily(
            "taskqueue_jobs",
            "Current stored jobs by status",
            labels=["status"],
        )

        for status in JobStatus:
            jobs.add_metric(
                [status.value],
                statuses.get(status.value, 0),
            )

        yield jobs

        yield GaugeMetricFamily(
            "taskqueue_job_attempts",
            "Execution attempts recorded in stored jobs",
            value=attempts,
        )

        yield GaugeMetricFamily(
            "taskqueue_job_retries",
            "Recorded execution attempts beyond initial attempts",
            value=retries,
        )

        duration = GaugeMetricFamily(
            "taskqueue_job_final_attempt_duration_seconds",
            "Average recorded final attempt duration",
            labels=["status"],
        )

        for status, seconds in durations:
            duration.add_metric([status], float(seconds))

        yield duration

        yield GaugeMetricFamily(
            "taskqueue_outbox_unpublished",
            "Unpublished outbox events",
            value=unpublished,
        )

        dead_letters = GaugeMetricFamily(
            "taskqueue_dead_letter_jobs",
            "Stored dead-letter jobs by failure reason",
            labels=["reason"],
        )

        for reason in FailureReason:
            dead_letters.add_metric(
                [reason.value],
                reasons.get(reason.value, 0),
            )

        yield dead_letters

        yield GaugeMetricFamily(
            "taskqueue_dead_letter_unreplayed",
            "Dead-letter jobs not yet replayed",
            value=unreplayed,
        )


from redis.exceptions import RedisError

from app.core.redis_client import redis_client
from app.services.task_queue import STREAM_NAME, CONSUMER_GROUP


class RedisMetricsCollector:
    def collect(self):
        availability = GaugeMetricFamily(
            "taskqueue_redis_up",
            "Redis metrics collection availability",
        )

        try:
            stream_length = redis_client.xlen(STREAM_NAME)

            groups = (
                redis_client.xinfo_groups(STREAM_NAME)
                if redis_client.exists(STREAM_NAME)
                else []
            )

        except RedisError:
            logger.exception("Redis metrics collection failed")
            availability.add_metric([], 0)
            yield availability
            return

        availability.add_metric([], 1)
        yield availability

        yield GaugeMetricFamily(
            "taskqueue_redis_stream_length",
            "Stored Redis stream messages",
            value=stream_length,
        )

        group = next(
            (
                item for item in groups
                if item["name"] == CONSUMER_GROUP
            ),
            None,
        )

        yield GaugeMetricFamily(
            "taskqueue_redis_consumer_group_up",
            "Expected Redis consumer group exists",
            value=int(group is not None),
        )

        if group is None:
            return

        yield GaugeMetricFamily(
            "taskqueue_redis_pending_messages",
            "Delivered but unacknowledged messages",
            value=group["pending"],
        )

        yield GaugeMetricFamily(
            "taskqueue_redis_consumers",
            "Registered Redis consumer group members",
            value=group["consumers"],
        )

        if group.get("lag") is not None:
            yield GaugeMetricFamily(
                "taskqueue_redis_consumer_lag",
                "Messages awaiting consumer group delivery",
                value=group["lag"],
            )
