from collections.abc import Callable

from worker.tasks.handlers import (
    example_task,
    sum_task,
    text_analysis_task,
    sleep_task,
    retry_test_task,
    recovery_test_task
)


TASK_REGISTRY: dict[str, Callable[[dict], dict]] = {
    "example": example_task,
    "sum": sum_task,
    "text_analysis": text_analysis_task,
    "sleep": sleep_task,
    "retry_test": retry_test_task
}

ATTEMPT_AWARE_TASKS: dict[str, Callable[[dict, int], dict]] = {
    "recovery_test": recovery_test_task
}


def execute_task(
    task_type: str,
    payload: dict,
    attempt: int = 1
) -> dict:
    attempt_handler = ATTEMPT_AWARE_TASKS.get(task_type)

    if attempt_handler is not None:
        return attempt_handler(payload, attempt)

    handler = TASK_REGISTRY.get(task_type)

    if handler is None:
        raise ValueError(f"Unsupported task type: {task_type}")

    return handler(payload)


def get_supported_tasks() -> list[str]:
    return sorted(
        set(TASK_REGISTRY) | set(ATTEMPT_AWARE_TASKS)
    )
