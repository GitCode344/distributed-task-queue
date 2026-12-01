import signal
from threading import Event
from unittest.mock import Mock, MagicMock, call

import pytest
from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError

from worker import consumer
from app.services import dispatcher_runner as dispatcher

pytestmark = pytest.mark.unit


@pytest.fixture
def worker_environment(monkeypatch):
    shutdown = Event()
    signals = Mock()
    initialize = Mock()
    reclaim = Mock(return_value=("0-0", [], []))
    handle = Mock()
    redis = Mock()

    monkeypatch.setattr(consumer, "shutdown_event", shutdown)
    monkeypatch.setattr(consumer.signal, "signal", signals)
    monkeypatch.setattr(consumer, "initialize_queue", initialize)
    monkeypatch.setattr(consumer, "reclaim_pending_messages", reclaim)
    monkeypatch.setattr(consumer, "handle_message", handle)
    monkeypatch.setattr(consumer, "redis_client", redis)

    return shutdown, signals, initialize, reclaim, handle, redis


@pytest.fixture
def dispatcher_environment(monkeypatch):
    shutdown = Event()
    signals = Mock()
    initialize = Mock()
    recover = Mock(return_value=(0, 0))
    publish = Mock(return_value=0)
    sessions = MagicMock()

    monkeypatch.setattr(dispatcher, "shutdown_event", shutdown)
    monkeypatch.setattr(dispatcher.signal, "signal", signals)
    monkeypatch.setattr(dispatcher, "initialize_queue", initialize)
    monkeypatch.setattr(dispatcher, "recover_stale_jobs", recover)
    monkeypatch.setattr(dispatcher, "dispatch_pending_events", publish)
    monkeypatch.setattr(dispatcher, "SessionLocal", sessions)

    return shutdown, signals, initialize, recover, publish, sessions


@pytest.mark.parametrize("module", [consumer, dispatcher])
@pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM])
def test_shutdown_handler(monkeypatch, module, signum):
    shutdown = Event()

    monkeypatch.setattr(module, "shutdown_event", shutdown)

    assert not shutdown.is_set()

    module.handle_shutdown(signum, None)

    assert shutdown.is_set()


def test_worker_already_shutdown(worker_environment):
    shutdown, signals, initialize, reclaim, handle, redis = (
        worker_environment
    )

    shutdown.set()

    consumer.run_worker()

    signals.assert_has_calls([
        call(signal.SIGINT, consumer.handle_shutdown),
        call(signal.SIGTERM, consumer.handle_shutdown)
    ])

    initialize.assert_not_called()
    reclaim.assert_not_called()
    redis.xreadgroup.assert_not_called()


@pytest.mark.parametrize("has_message", [False, True])
def test_worker_reads_new_messages(
    worker_environment, has_message
):
    shutdown, signals, initialize, reclaim, handle, redis = (
        worker_environment
    )

    fields = {
        "job_id": "example-job",
        "attempt_number": "1"
    }

    def read_messages(**kwargs):
        shutdown.set()

        if has_message:
            return [
                (consumer.STREAM_NAME, [("1-0", fields)])
            ]

        return []

    redis.xreadgroup.side_effect = read_messages

    consumer.run_worker()

    initialize.assert_called_once()

    reclaim.assert_called_once_with(
        consumer_name=consumer.CONSUMER_NAME,
        start_id="0-0"
    )

    redis.xreadgroup.assert_called_once_with(
        groupname=consumer.CONSUMER_GROUP,
        consumername=consumer.CONSUMER_NAME,
        streams={consumer.STREAM_NAME: ">"},
        count=1,
        block=consumer.BLOCK_TIMEOUT
    )

    if has_message:
        handle.assert_called_once_with("1-0", fields)
    else:
        handle.assert_not_called()


def test_worker_reclaims_messages_and_advances_cursor(
    worker_environment
):
    shutdown, signals, initialize, reclaim, handle, redis = (
        worker_environment
    )

    recovered_fields = {"job_id": "recovered-job"}
    new_fields = {"job_id": "new-job"}

    reclaim.side_effect = [
        (
            "5-0",
            [("1-0", recovered_fields)],
            ["2-0"]
        ),
        ("0-0", [], [])
    ]

    def read_messages(**kwargs):
        if redis.xreadgroup.call_count == 2:
            shutdown.set()

        return [
            (consumer.STREAM_NAME, [("3-0", new_fields)])
        ]

    redis.xreadgroup.side_effect = read_messages

    consumer.run_worker()

    assert initialize.call_count == 2

    assert reclaim.call_args_list == [
        call(
            consumer_name=consumer.CONSUMER_NAME,
            start_id="0-0"
        ),
        call(
            consumer_name=consumer.CONSUMER_NAME,
            start_id="5-0"
        )
    ]

    assert handle.call_args_list == [
        call("1-0", recovered_fields),
        call("3-0", new_fields),
        call("3-0", new_fields)
    ]


def test_worker_shutdown_during_recovery(worker_environment):
    shutdown, signals, initialize, reclaim, handle, redis = (
        worker_environment
    )

    fields = {"job_id": "recovered-job"}

    reclaim.return_value = (
        "0-0",
        [("1-0", fields)],
        []
    )

    handle.side_effect = lambda *args: shutdown.set()

    consumer.run_worker()

    handle.assert_called_once_with("1-0", fields)
    redis.xreadgroup.assert_not_called()


@pytest.mark.parametrize(
    "error_type",
    [RedisError, SQLAlchemyError]
)
def test_worker_dependency_failure_and_recovery(
    worker_environment, monkeypatch, error_type
):
    shutdown, signals, initialize, reclaim, handle, redis = (
        worker_environment
    )

    initialize.side_effect = [
        error_type("Simulated dependency failure"),
        None
    ]

    wait = Mock()
    monkeypatch.setattr(shutdown, "wait", wait)

    def read_messages(**kwargs):
        shutdown.set()
        return []

    redis.xreadgroup.side_effect = read_messages

    consumer.run_worker()

    assert initialize.call_count == 2

    wait.assert_called_once_with(
        consumer.ERROR_RETRY_INTERVAL
    )

    reclaim.assert_called_once()
    redis.xreadgroup.assert_called_once()


def test_dispatcher_already_shutdown(dispatcher_environment):
    shutdown, signals, initialize, recover, publish, sessions = (
        dispatcher_environment
    )

    shutdown.set()

    dispatcher.run_dispatcher()

    signals.assert_has_calls([
        call(signal.SIGINT, dispatcher.handle_shutdown),
        call(signal.SIGTERM, dispatcher.handle_shutdown)
    ])

    sessions.assert_not_called()
    initialize.assert_not_called()
    recover.assert_not_called()
    publish.assert_not_called()


@pytest.mark.parametrize(
    "requeued, failed, published",
    [
        (0, 0, 0),
        (1, 0, 2),
        (0, 1, 0),
        (2, 3, 5)
    ]
)
def test_dispatcher_polling_cycle(
    dispatcher_environment,
    monkeypatch,
    requeued,
    failed,
    published
):
    shutdown, signals, initialize, recover, publish, sessions = (
        dispatcher_environment
    )

    recover.return_value = (requeued, failed)
    publish.return_value = published

    wait = Mock(side_effect=lambda seconds: shutdown.set())

    monkeypatch.setattr(shutdown, "wait", wait)

    dispatcher.run_dispatcher()

    session = sessions.return_value.__enter__.return_value

    recover.assert_called_once_with(session)
    session.commit.assert_called_once()

    initialize.assert_called_once()

    publish.assert_called_once_with(
        batch_size=dispatcher.BATCH_SIZE
    )

    wait.assert_called_once_with(
        dispatcher.POLL_INTERVAL
    )


@pytest.mark.parametrize(
    "error_type",
    [RedisError, SQLAlchemyError]
)
def test_dispatcher_dependency_failure_and_recovery(
    dispatcher_environment, monkeypatch, error_type
):
    shutdown, signals, initialize, recover, publish, sessions = (
        dispatcher_environment
    )

    initialize.side_effect = [
        error_type("Simulated dependency failure"),
        None
    ]

    def wait_and_shutdown(seconds):
        if seconds == dispatcher.POLL_INTERVAL:
            shutdown.set()

    wait = Mock(side_effect=wait_and_shutdown)

    monkeypatch.setattr(shutdown, "wait", wait)

    dispatcher.run_dispatcher()

    assert initialize.call_count == 2
    assert recover.call_count == 2

    publish.assert_called_once_with(
        batch_size=dispatcher.BATCH_SIZE
    )

    assert wait.call_args_list == [
        call(dispatcher.ERROR_RETRY_INTERVAL),
        call(dispatcher.POLL_INTERVAL)
    ]


def test_dispatcher_database_recovery_failure(
    dispatcher_environment, monkeypatch
):
    shutdown, signals, initialize, recover, publish, sessions = (
        dispatcher_environment
    )

    recover.side_effect = SQLAlchemyError(
        "Simulated database failure"
    )

    wait = Mock(side_effect=lambda seconds: shutdown.set())

    monkeypatch.setattr(shutdown, "wait", wait)

    dispatcher.run_dispatcher()

    session = sessions.return_value.__enter__.return_value

    session.commit.assert_not_called()
    initialize.assert_not_called()
    publish.assert_not_called()

    wait.assert_called_once_with(
        dispatcher.ERROR_RETRY_INTERVAL
    )
