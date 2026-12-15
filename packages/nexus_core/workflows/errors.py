import asyncio
from dataclasses import dataclass

from packages.nexus_core.messaging.consumer import (
    InvalidTaskMessage,
    UnknownTaskError,
)

MAX_ERROR_MESSAGE_LENGTH = 2_000


class NonRetryableError(Exception):
    """A task failure that should not be retried."""


class ResultNotSerializableError(NonRetryableError):
    """Raised when a task result cannot be represented as PostgreSQL JSONB."""


@dataclass(frozen=True, slots=True)
class FailureInfo:
    error_message: str
    error_type: str
    retryable: bool = True


def classify_exception(error: BaseException) -> FailureInfo:
    if isinstance(error, asyncio.CancelledError):
        raise error
    message = str(error).strip() or type(error).__name__
    return FailureInfo(
        error_message=message[:MAX_ERROR_MESSAGE_LENGTH],
        error_type=type(error).__name__,
        retryable=not isinstance(
            error,
            (NonRetryableError, InvalidTaskMessage, UnknownTaskError),
        ),
    )
