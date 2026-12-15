import asyncio

import pytest

from packages.nexus_core.messaging.consumer import (
    InvalidTaskMessage,
    UnknownTaskError,
)
from packages.nexus_core.workflows.errors import (
    FailureInfo,
    NonRetryableError,
    ResultNotSerializableError,
    classify_exception,
)


@pytest.mark.parametrize(
    ("error", "retryable"),
    [
        (RuntimeError("database temporarily unavailable"), True),
        (NonRetryableError("unsupported operation"), False),
        (InvalidTaskMessage("malformed message"), False),
        (UnknownTaskError("task does not exist"), False),
        (ResultNotSerializableError("invalid result"), False),
    ],
)
def test_classify_exception(error: Exception, retryable: bool) -> None:
    failure = classify_exception(error)

    assert failure == FailureInfo(
        str(error),
        error_type=type(error).__name__,
        retryable=retryable,
    )


def test_classify_exception_bounds_error_message() -> None:
    failure = classify_exception(RuntimeError("x" * 3_000))

    assert len(failure.error_message) == 2_000
    assert failure.retryable


def test_classify_exception_reraises_cancellation() -> None:
    cancellation = asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError) as error:
        classify_exception(cancellation)

    assert error.value is cancellation
