import math
import time


def validate_number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("Expected a numeric value")

    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("Number must be finite")

    return value


def example_task(payload: dict) -> dict:
    value = validate_number(payload.get("value"))
    result = validate_number(value ** 2)

    return {
        "input": value,
        "result": result
    }


def sum_task(payload: dict) -> dict:
    numbers = payload.get("numbers")

    if not isinstance(numbers, list):
        raise ValueError("numbers must be a list")

    values = [validate_number(number) for number in numbers]
    result = validate_number(sum(values))

    return {
        "count": len(values),
        "sum": result
    }


def text_analysis_task(payload: dict) -> dict:
    text = payload.get("text")

    if not isinstance(text, str):
        raise ValueError("text must be a string")

    return {
        "characters": len(text),
        "words": len(text.split()),
        "lines": len(text.splitlines())
    }


def sleep_task(payload: dict) -> dict:
    seconds = validate_number(payload.get("seconds", 1))

    if not 0 <= seconds <= 30:
        raise ValueError("seconds must be between 0 and 30")

    start = time.monotonic()

    time.sleep(seconds)

    return {
        "requested_seconds": seconds,
        "elapsed_seconds": round(time.monotonic() - start, 3)
    }


def retry_test_task(payload: dict) -> dict:
    from worker.tasks.exceptions import RetryableTaskError

    raise RetryableTaskError(
        "Simulated temporary execution failure"
    )


def recovery_test_task(payload: dict, attempt: int) -> dict:
    from worker.tasks.exceptions import RetryableTaskError

    failures_before_success = payload.get(
        "failures_before_success", 2
    )

    if (
        type(failures_before_success) is not int
        or not 0 <= failures_before_success <= 9
    ):
        raise ValueError(
            "failures_before_success must be an integer between 0 and 9"
        )

    if attempt <= failures_before_success:
        raise RetryableTaskError(
            f"Simulated temporary failure on attempt {attempt}"
        )

    return {
        "recovered": True,
        "successful_attempt": attempt,
        "previous_failures": attempt - 1
    }
