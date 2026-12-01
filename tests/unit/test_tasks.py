from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from worker.tasks import handlers
from worker.tasks.exceptions import RetryableTaskError
from worker.tasks.registry import execute_task, get_supported_tasks

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("value", [0, 1, -10, 2.5, -3.75])
def test_validate_number_valid(value):
    assert handlers.validate_number(value) == value


@pytest.mark.parametrize(
    "value",
    [True, False, None, "10", [], {}]
)
def test_validate_number_invalid_type(value):
    with pytest.raises(ValueError, match="Expected a numeric value"):
        handlers.validate_number(value)


@pytest.mark.parametrize(
    "value",
    [float("nan"), float("inf"), float("-inf")]
)
def test_validate_number_nonfinite(value):
    with pytest.raises(ValueError, match="Number must be finite"):
        handlers.validate_number(value)


@pytest.mark.parametrize(
    "value, expected",
    [
        (5, 25),
        (-5, 25),
        (0, 0),
        (2.5, 6.25),
        (1000000, 1000000000000)
    ]
)
def test_example_task(value, expected):
    assert handlers.example_task({"value": value}) == {
        "input": value,
        "result": expected
    }


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"value": None},
        {"value": "invalid"},
        {"value": True},
        {"value": float("inf")}
    ]
)
def test_example_task_invalid(payload):
    with pytest.raises(ValueError):
        handlers.example_task(payload)


def test_example_task_overflow():
    with pytest.raises((OverflowError, ValueError)):
        handlers.example_task({"value": 1e308})


@pytest.mark.parametrize(
    "numbers, expected",
    [
        ([1, 2, 3], 6),
        ([], 0),
        ([-5, 2, 3], 0),
        ([1.5, 2.5], 4.0),
        ([10], 10)
    ]
)
def test_sum_task(numbers, expected):
    assert handlers.sum_task({"numbers": numbers}) == {
        "count": len(numbers),
        "sum": expected
    }


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"numbers": None},
        {"numbers": "123"},
        {"numbers": 10},
        {"numbers": {}},
        {"numbers": [1, "2"]},
        {"numbers": [True]},
        {"numbers": [float("nan")]}
    ]
)
def test_sum_task_invalid(payload):
    with pytest.raises(ValueError):
        handlers.sum_task(payload)


def test_sum_task_nonfinite_result():
    with pytest.raises(ValueError, match="Number must be finite"):
        handlers.sum_task({"numbers": [1e308, 1e308]})


@pytest.mark.parametrize(
    "text, characters, words, lines",
    [
        ("", 0, 0, 0),
        ("hello", 5, 1, 1),
        ("hello world", 11, 2, 1),
        ("hello\nworld", 11, 2, 2),
        ("  hello  world  ", 16, 2, 1),
        ("a\nb\nc", 5, 3, 3),
        ("a\n", 2, 1, 1),
        ("   ", 3, 0, 1)
    ]
)
def test_text_analysis_task(text, characters, words, lines):
    assert handlers.text_analysis_task({"text": text}) == {
        "characters": characters,
        "words": words,
        "lines": lines
    }


@pytest.mark.parametrize(
    "payload",
    [{}, {"text": None}, {"text": 123}, {"text": []}]
)
def test_text_analysis_task_invalid(payload):
    with pytest.raises(ValueError, match="text must be a string"):
        handlers.text_analysis_task(payload)


@pytest.mark.parametrize(
    "payload, expected",
    [
        ({}, 1),
        ({"seconds": 0}, 0),
        ({"seconds": 1}, 1),
        ({"seconds": 2.5}, 2.5),
        ({"seconds": 30}, 30)
    ]
)
def test_sleep_task(payload, expected, monkeypatch):
    fake_sleep = Mock()
    fake_clock = Mock(side_effect=[100, 100 + expected])

    monkeypatch.setattr(
        handlers,
        "time",
        SimpleNamespace(
            sleep=fake_sleep,
            monotonic=fake_clock
        )
    )

    assert handlers.sleep_task(payload) == {
        "requested_seconds": expected,
        "elapsed_seconds": expected
    }

    fake_sleep.assert_called_once_with(expected)
    assert fake_clock.call_count == 2


@pytest.mark.parametrize(
    "seconds",
    [-1, 31, 30.1, True, None, "5", float("inf"), float("nan")]
)
def test_sleep_task_invalid(seconds, monkeypatch):
    fake_sleep = Mock()

    monkeypatch.setattr(
        handlers,
        "time",
        SimpleNamespace(sleep=fake_sleep, monotonic=Mock())
    )

    with pytest.raises(ValueError):
        handlers.sleep_task({"seconds": seconds})

    fake_sleep.assert_not_called()


def test_retry_test_task():
    with pytest.raises(
        RetryableTaskError,
        match="Simulated temporary execution failure"
    ):
        handlers.retry_test_task({})


@pytest.mark.parametrize(
    "payload, attempt",
    [
        ({}, 1),
        ({}, 2),
        ({"failures_before_success": 1}, 1),
        ({"failures_before_success": 9}, 9)
    ]
)
def test_recovery_task_temporary_failure(payload, attempt):
    with pytest.raises(
        RetryableTaskError,
        match=f"Simulated temporary failure on attempt {attempt}"
    ):
        handlers.recovery_test_task(payload, attempt)


@pytest.mark.parametrize(
    "payload, attempt",
    [
        ({}, 3),
        ({"failures_before_success": 0}, 1),
        ({"failures_before_success": 1}, 2),
        ({"failures_before_success": 9}, 10)
    ]
)
def test_recovery_task_success(payload, attempt):
    assert handlers.recovery_test_task(payload, attempt) == {
        "recovered": True,
        "successful_attempt": attempt,
        "previous_failures": attempt - 1
    }


@pytest.mark.parametrize(
    "value",
    [-1, 10, True, False, 1.5, "2", None]
)
def test_recovery_task_invalid(value):
    with pytest.raises(
        ValueError,
        match="failures_before_success must be an integer"
    ):
        handlers.recovery_test_task(
            {"failures_before_success": value},
            1
        )


@pytest.mark.parametrize(
    "task_type, payload, expected",
    [
        ("example", {"value": 4}, {"input": 4, "result": 16}),
        ("sum", {"numbers": [1, 2]}, {"count": 2, "sum": 3}),
        (
            "text_analysis",
            {"text": "hello"},
            {"characters": 5, "words": 1, "lines": 1}
        )
    ]
)
def test_registry_standard_tasks(task_type, payload, expected):
    assert execute_task(task_type, payload) == expected


def test_registry_sleep_task(monkeypatch):
    fake_sleep = Mock()

    monkeypatch.setattr(
        handlers,
        "time",
        SimpleNamespace(
            sleep=fake_sleep,
            monotonic=Mock(side_effect=[100, 101])
        )
    )

    assert execute_task("sleep", {"seconds": 1}) == {
        "requested_seconds": 1,
        "elapsed_seconds": 1
    }

    fake_sleep.assert_called_once_with(1)


def test_registry_retryable_failure():
    with pytest.raises(RetryableTaskError):
        execute_task("retry_test", {})


def test_registry_default_attempt():
    with pytest.raises(RetryableTaskError, match="attempt 1"):
        execute_task("recovery_test", {})


def test_registry_attempt_aware_task():
    assert execute_task("recovery_test", {}, attempt=3) == {
        "recovered": True,
        "successful_attempt": 3,
        "previous_failures": 2
    }


@pytest.mark.parametrize(
    "task_type",
    ["unknown", "", "EXAMPLE"]
)
def test_registry_unsupported_task(task_type):
    with pytest.raises(ValueError, match="Unsupported task type"):
        execute_task(task_type, {})


def test_registry_supported_tasks():
    assert get_supported_tasks() == [
        "example",
        "recovery_test",
        "retry_test",
        "sleep",
        "sum",
        "text_analysis"
    ]
