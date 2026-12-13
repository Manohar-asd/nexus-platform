import asyncio
import hashlib
import json
import logging
import math
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol

from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError
from sqlalchemy.exc import DBAPIError

logger = logging.getLogger(__name__)


class InvalidTaskMessage(ValueError):
    """Raised when a Redis message is not a valid task.queued event."""


@dataclass(frozen=True, slots=True)
class TaskQueuedMessage:
    """Validated task dispatch data from a Redis Stream message."""

    event_id: uuid.UUID
    task_id: uuid.UUID
    workflow_run_id: uuid.UUID
    task_key: str
    task_type: str
    input_data: dict[str, Any]
    created_at: datetime


def _required_string(fields: Mapping[str, str], field: str) -> str:
    value = fields.get(field)
    if not isinstance(value, str) or not value.strip():
        raise InvalidTaskMessage(f"Missing or empty {field}.")
    return value


def _required_uuid(fields: Mapping[str, str], field: str) -> uuid.UUID:
    value = _required_string(fields, field)
    try:
        return uuid.UUID(value)
    except ValueError as exc:
        raise InvalidTaskMessage(f"Invalid {field}.") from exc


def _reject_nonstandard_json_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON constant {value}.")


def parse_task_queued_message(fields: Mapping[str, str]) -> TaskQueuedMessage:
    """Validate and parse a task.queued Redis Stream entry."""
    if _required_string(fields, "aggregate_type") != "task":
        raise InvalidTaskMessage("Unsupported aggregate type.")
    if _required_string(fields, "event_type") != "task.queued":
        raise InvalidTaskMessage("Unsupported event type.")

    event_id = _required_uuid(fields, "event_id")
    aggregate_id = _required_uuid(fields, "aggregate_id")
    created_at_value = _required_string(fields, "created_at")
    try:
        created_at = datetime.fromisoformat(created_at_value)
    except ValueError as exc:
        raise InvalidTaskMessage("Invalid created_at.") from exc
    if created_at.tzinfo is None or created_at.utcoffset() is None:
        raise InvalidTaskMessage("created_at must include a timezone.")

    try:
        payload = json.loads(
            _required_string(fields, "payload"),
            parse_constant=_reject_nonstandard_json_constant,
        )
    except ValueError as exc:
        raise InvalidTaskMessage("Invalid payload JSON.") from exc
    if not isinstance(payload, dict):
        raise InvalidTaskMessage("Payload must be a JSON object.")

    payload_event_id = payload.get("event_id")
    if payload_event_id != str(event_id):
        raise InvalidTaskMessage("Payload event_id does not match the message.")

    task_id_value = _required_payload_string(payload, "task_id")
    workflow_run_id_value = _required_payload_string(payload, "workflow_run_id")
    try:
        task_id = uuid.UUID(task_id_value)
        workflow_run_id = uuid.UUID(workflow_run_id_value)
    except ValueError as exc:
        raise InvalidTaskMessage("Invalid task or workflow run ID.") from exc

    if task_id != aggregate_id:
        raise InvalidTaskMessage("Task ID does not match aggregate_id.")

    return TaskQueuedMessage(
        event_id=event_id,
        task_id=task_id,
        workflow_run_id=workflow_run_id,
        task_key=_required_payload_string(payload, "task_key"),
        task_type=_required_payload_string(payload, "task_type"),
        input_data=_required_payload_object(payload, "input_data"),
        created_at=created_at,
    )


def _required_payload_string(payload: dict[str, Any], field: str) -> str:
    value = payload.get(field)
    if not isinstance(value, str) or not value.strip():
        raise InvalidTaskMessage(f"Missing or empty payload {field}.")
    return value


def _required_payload_object(payload: dict[str, Any], field: str) -> dict[str, Any]:
    value = payload.get(field)
    if not isinstance(value, dict):
        raise InvalidTaskMessage(f"Missing or invalid payload {field}.")
    return value


class UnknownTaskError(Exception):
    """Raised only after durable lookup confirms that a task ID is unknown."""


class TransientTaskProcessingError(Exception):
    """Raised when a valid task message cannot be processed temporarily."""


class TaskMessageProcessor(Protocol):
    """Durably and idempotently decide whether a task message requires processing.

    Implementations must use database state/constraints so redelivery of the
    same task cannot create duplicate attempts.
    """

    async def __call__(self, message: TaskQueuedMessage) -> None:
        """Return only after the durable database decision commits.

        A task that is no longer QUEUED should be a successful no-op. Raise
        UnknownTaskError only after a committed lookup confirms it is missing.
        """
        ...


@dataclass(frozen=True, slots=True)
class TaskStreamConsumerConfig:
    """Redis Streams settings for one task consumer."""

    consumer_name: str
    stream_name: str = "nexus:tasks"
    group_name: str = "nexus:task-workers"
    batch_size: int = 10
    block_ms: int = 1_000
    recovery_min_idle_ms: int = 30_000
    max_delivery_count: int = 5
    dead_letter_stream: str = "nexus:tasks:dead"
    dead_letter_maxlen: int = 100_000
    retry_interval: float = 1.0

    def __post_init__(self) -> None:
        for field in (
            "consumer_name",
            "stream_name",
            "group_name",
            "dead_letter_stream",
        ):
            if not getattr(self, field).strip():
                raise ValueError(
                    f"{field.replace('_', ' ').capitalize()} cannot be empty."
                )
        if self.stream_name == self.dead_letter_stream:
            raise ValueError("Dead-letter stream must differ from the task stream.")
        if self.batch_size < 1:
            raise ValueError("Batch size must be at least 1.")
        if self.block_ms < 1:
            raise ValueError("Block duration must be at least 1 millisecond.")
        if self.recovery_min_idle_ms < 0:
            raise ValueError("Recovery minimum idle time cannot be negative.")
        if self.max_delivery_count < 1:
            raise ValueError("Maximum delivery count must be at least 1.")
        if self.dead_letter_maxlen < 1:
            raise ValueError("Dead-letter maximum length must be at least 1.")
        if not math.isfinite(self.retry_interval) or self.retry_interval <= 0:
            raise ValueError("Retry interval must be positive and finite.")


class TaskStreamConsumer:
    """Consume task dispatches while preserving durable processing boundaries."""

    def __init__(
        self,
        redis: Redis,
        processor: TaskMessageProcessor,
        config: TaskStreamConsumerConfig,
    ) -> None:
        self._redis = redis
        self._processor = processor
        self._config = config
        self._claim_cursor = "0-0"

    async def ensure_consumer_group(self) -> bool:
        """Create the stream and group, returning False when it already exists."""
        try:
            await self._redis.xgroup_create(
                name=self._config.stream_name,
                groupname=self._config.group_name,
                id="0-0",
                mkstream=True,
            )
        except ResponseError as exc:
            if "BUSYGROUP" in str(exc):
                return False
            raise
        return True

    async def recover_pending_once(self) -> int:
        """Claim and process one page of abandoned pending messages."""
        response = await self._redis.xautoclaim(
            name=self._config.stream_name,
            groupname=self._config.group_name,
            consumername=self._config.consumer_name,
            min_idle_time=self._config.recovery_min_idle_ms,
            start_id=self._claim_cursor,
            count=self._config.batch_size,
        )
        if not isinstance(response, (list, tuple)) or len(response) < 2:
            raise RuntimeError("Unexpected XAUTOCLAIM response.")

        self._claim_cursor = _redis_text(response[0])
        entries = _normalise_entries(response[1])
        deleted_ids = (
            [_redis_text(message_id) for message_id in response[2]]
            if len(response) > 2
            else []
        )
        if deleted_ids:
            logger.warning(
                "XAUTOCLAIM found deleted pending stream entries",
                extra={
                    "stream": self._config.stream_name,
                    "group": self._config.group_name,
                    "deleted_entry_ids": deleted_ids,
                },
            )
            # Redis 7+ removes these IDs from the PEL itself. XACK is a safe
            # cleanup for implementations that still retain a deleted ID.
            await self._redis.xack(
                self._config.stream_name,
                self._config.group_name,
                *deleted_ids,
            )

        for message_id, fields in entries:
            await self._process_entry(message_id, fields)
        return len(entries)

    async def run(self, stop_event: asyncio.Event) -> None:
        """Consume new and abandoned messages until shutdown is requested."""
        logger.info(
            "Task stream consumer started",
            extra={
                "stream": self._config.stream_name,
                "group": self._config.group_name,
                "consumer": self._config.consumer_name,
            },
        )
        while not stop_event.is_set():
            try:
                await self.ensure_consumer_group()
                await self.recover_pending_once()
                if stop_event.is_set():
                    continue
                entries = await self._read_new_entries()
                for message_id, fields in entries:
                    await self._process_entry(message_id, fields)
            except RedisError:
                logger.exception(
                    "Redis Streams operation failed",
                    extra={
                        "stream": self._config.stream_name,
                        "group": self._config.group_name,
                        "consumer": self._config.consumer_name,
                    },
                )
                await self._wait_for_stop(stop_event)
            except Exception:
                logger.exception(
                    "Task stream consumer cycle failed",
                    extra={
                        "stream": self._config.stream_name,
                        "group": self._config.group_name,
                        "consumer": self._config.consumer_name,
                    },
                )
                await self._wait_for_stop(stop_event)

        logger.info(
            "Task stream consumer stopped",
            extra={
                "stream": self._config.stream_name,
                "group": self._config.group_name,
                "consumer": self._config.consumer_name,
            },
        )

    async def _read_new_entries(self) -> list[tuple[str, dict[str, str]]]:
        response = await self._redis.xreadgroup(
            groupname=self._config.group_name,
            consumername=self._config.consumer_name,
            streams={self._config.stream_name: ">"},
            count=self._config.batch_size,
            block=self._config.block_ms,
        )
        if response is None:
            return []
        if not isinstance(response, (list, tuple)):
            raise TypeError("Unexpected XREADGROUP response.")

        entries = []
        for stream_result in response:
            if not isinstance(stream_result, (list, tuple)) or len(stream_result) != 2:
                raise RuntimeError("Unexpected XREADGROUP stream response.")
            _stream_name, stream_entries = stream_result
            entries.extend(_normalise_entries(stream_entries))
        return entries

    async def _process_entry(self, message_id: str, fields: dict[str, str]) -> None:
        delivery_count = await self._get_delivery_count(message_id)
        try:
            message = parse_task_queued_message(fields)
        except InvalidTaskMessage as exc:
            await self._dead_letter(message_id, fields, delivery_count, str(exc))
            return

        try:
            await self._processor(message)
        except UnknownTaskError as exc:
            await self._dead_letter(
                message_id,
                fields,
                delivery_count,
                str(exc) or exc.__class__.__name__,
            )
        except (
            DBAPIError,
            TransientTaskProcessingError,
            TimeoutError,
            ConnectionError,
        ):
            logger.exception(
                "Task message processing failed transiently; leaving it pending",
                extra={
                    "stream": self._config.stream_name,
                    "message_id": message_id,
                    "task_id": str(message.task_id),
                    "delivery_count": delivery_count,
                },
            )
        except Exception as exc:
            if delivery_count >= self._config.max_delivery_count:
                await self._dead_letter(
                    message_id,
                    fields,
                    delivery_count,
                    str(exc) or exc.__class__.__name__,
                )
            else:
                logger.exception(
                    "Task message processing failed; leaving it pending",
                    extra={
                        "stream": self._config.stream_name,
                        "message_id": message_id,
                        "task_id": str(message.task_id),
                        "delivery_count": delivery_count,
                        "max_delivery_count": self._config.max_delivery_count,
                    },
                )
        else:
            await self._acknowledge(message_id)
            logger.info(
                "Task stream message processed",
                extra={
                    "stream": self._config.stream_name,
                    "message_id": message_id,
                    "task_id": str(message.task_id),
                    "delivery_count": delivery_count,
                },
            )

    async def _get_delivery_count(self, message_id: str) -> int:
        pending = await self._redis.xpending_range(
            name=self._config.stream_name,
            groupname=self._config.group_name,
            min=message_id,
            max=message_id,
            count=1,
        )
        if not pending:
            return 1
        record = pending[0]
        delivery_count = record.get("times_delivered", 1)
        return int(delivery_count)

    async def _dead_letter(
        self,
        message_id: str,
        fields: dict[str, str],
        delivery_count: int,
        failure_reason: str,
    ) -> None:
        dead_letter_id = hashlib.sha256(
            f"{self._config.stream_name}\0{message_id}".encode()
        ).hexdigest()
        await self._redis.xadd(
            self._config.dead_letter_stream,
            {
                "dead_letter_id": dead_letter_id,
                "original_stream": self._config.stream_name,
                "original_message_id": message_id,
                "delivery_count": str(delivery_count),
                "failure_reason": failure_reason[:2_000],
                "original_fields": json.dumps(fields, sort_keys=True),
            },
            maxlen=self._config.dead_letter_maxlen,
            approximate=True,
        )
        logger.warning(
            "Task stream message dead-lettered",
            extra={
                "stream": self._config.stream_name,
                "dead_letter_stream": self._config.dead_letter_stream,
                "message_id": message_id,
                "delivery_count": delivery_count,
                "failure_reason": failure_reason[:2_000],
                "dead_letter_id": dead_letter_id,
            },
        )
        await self._acknowledge(message_id)

    async def _acknowledge(self, message_id: str) -> None:
        acknowledged = await self._redis.xack(
            self._config.stream_name,
            self._config.group_name,
            message_id,
        )
        if acknowledged != 1:
            logger.warning(
                "Redis Stream message acknowledgement did not remove one entry",
                extra={
                    "stream": self._config.stream_name,
                    "group": self._config.group_name,
                    "message_id": message_id,
                    "acknowledged": acknowledged,
                },
            )

    async def _wait_for_stop(self, stop_event: asyncio.Event) -> None:
        try:
            await asyncio.wait_for(
                stop_event.wait(),
                timeout=self._config.retry_interval,
            )
        except TimeoutError:
            pass


def _redis_text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode()
    if isinstance(value, str):
        return value
    raise TypeError(f"Expected Redis text, got {type(value).__name__}.")


def _normalise_entries(
    entries: Any,
) -> list[tuple[str, dict[str, str]]]:
    if not isinstance(entries, (list, tuple)):
        raise TypeError("Expected Redis stream entries.")

    normalised = []
    for entry in entries:
        if not isinstance(entry, (list, tuple)) or len(entry) != 2:
            raise TypeError("Expected a Redis stream entry.")
        message_id, fields = entry
        if not isinstance(fields, Mapping):
            raise TypeError("Expected Redis stream fields.")
        normalised.append(
            (
                _redis_text(message_id),
                {
                    _redis_text(field): _redis_text(value)
                    for field, value in fields.items()
                },
            )
        )
    return normalised
