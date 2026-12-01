import pytest

from app.services.retry_policy import (
    BASE_RETRY_DELAY_SECONDS,
    MAX_RETRY_DELAY_SECONDS,
    calculate_retry_delay
)

pytestmark = pytest.mark.unit


def test_retry_policy_constants():
    assert BASE_RETRY_DELAY_SECONDS == 2
    assert MAX_RETRY_DELAY_SECONDS == 60


@pytest.mark.parametrize(
    "attempt, expected",
    [
        (1, 2),
        (2, 4),
        (3, 8),
        (4, 16),
        (5, 32),
        (6, 60),
        (7, 60),
        (8, 60),
        (9, 60),
        (10, 60)
    ]
)
def test_retry_delay(attempt, expected):
    delay = calculate_retry_delay(attempt)

    assert delay == expected
    assert type(delay) is int


@pytest.mark.parametrize(
    "attempt",
    [
        0,
        -1,
        -100,
        True,
        False,
        None,
        "1",
        1.0,
        2.5,
        [],
        {},
        float("nan"),
        float("inf"),
        float("-inf")
    ]
)
def test_invalid_attempt(attempt):
    with pytest.raises(
        ValueError,
        match="Attempt must be a positive integer"
    ):
        calculate_retry_delay(attempt)


@pytest.mark.parametrize(
    "attempt",
    [100, 1000, 1000000, 10**100]
)
def test_large_attempt_is_capped(attempt):
    assert calculate_retry_delay(attempt) == 60


def test_exponential_growth_before_cap():
    for attempt in range(1, 5):
        assert (
            calculate_retry_delay(attempt + 1)
            == 2 * calculate_retry_delay(attempt)
        )


def test_retry_delay_is_nondecreasing():
    delays = [
        calculate_retry_delay(attempt)
        for attempt in range(1, 101)
    ]

    assert delays == sorted(delays)


def test_retry_delay_bounds():
    for attempt in range(1, 101):
        delay = calculate_retry_delay(attempt)

        assert 2 <= delay <= 60


def test_retry_delay_is_deterministic():
    for attempt in range(1, 11):
        results = {
            calculate_retry_delay(attempt)
            for _ in range(10)
        }

        assert len(results) == 1
