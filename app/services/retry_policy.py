BASE_RETRY_DELAY_SECONDS = 2
MAX_RETRY_DELAY_SECONDS = 60


def calculate_retry_delay(attempt: int) -> int:
    if type(attempt) is not int or attempt < 1:
        raise ValueError(
            "Attempt must be a positive integer"
        )

    if attempt >= 6:
        return MAX_RETRY_DELAY_SECONDS

    return min(
        BASE_RETRY_DELAY_SECONDS * (2 ** (attempt - 1)),
        MAX_RETRY_DELAY_SECONDS
    )
