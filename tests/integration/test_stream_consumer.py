import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime

import pytest
import pytest_asyncio
from redis.asyncio import Redis, from_url
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import delete, func, select
from sqlalchemy.exc import DBAPIError

from packages.nexus_core.config import get_settings
from packages.nexus_core.database.engine import AsyncSessionFactory, engine
from packages.nexus_core.database.models import (
    ExecutionEvent,
    Task,
    Workflow,
    WorkflowRun,
    WorkflowVersion,
)
from packages.nexus_core.messaging import (
    TaskQueuedMessage,
    TaskStreamConsumer,
    TaskStreamConsumerConfig,
    TransientTaskProcessingError,
    UnknownTaskError,
)


@pytest_asyncio.fixture
async def stream_redis() -> AsyncIterator[Redis]:
    redis = from_url(
        get_settings().redis_url,
        encoding="utf-8",
        decode_responses=True,
    )
    try:
        yield redis
    finally:
        await redis.aclose()


@pytest_asyncio.fixture
async def durable_task() -> AsyncIterator[tuple[uuid.UUID, uuid.UUID]]:
    workflow_id = uuid.uuid4()
    version_id = uuid.uuid4()
    run_id = uuid.uuid4()
    task_id = uuid.uuid4()
    try:
        async with AsyncSessionFactory() as session:
            session.add(Workflow(id=workflow_id, name=f"consumer-test-{workflow_id}"))
            await session.flush()
            session.add(
                WorkflowVersion(
                    id=version_id,
                    workflow_id=workflow_id,
                    version_number=1,
                    definition={"schema_version": 1, "tasks": []},
                )
            )
            await session.flush()
            session.add(
                WorkflowRun(
                    id=run_id,
                    workflow_version_id=version_id,
                    status="running",
                    input_data={},
                )
            )
            await session.flush()
            queued_at = await session.scalar(select(func.clock_timestamp()))
            assert queued_at is not None
            session.add(
                Task(
                    id=task_id,
                    workflow_run_id=run_id,
                    task_key="consumer-test",
                    task_type="test",
                    status="queued",
                    queued_at=queued_at,
                    input_data={},
                )
            )
            await session.commit()
        yield task_id, run_id
    finally:
        try:
            async with AsyncSessionFactory() as session:
                await session.execute(
                    delete(WorkflowRun).where(WorkflowRun.id == run_id)
                )
                await session.execute(
                    delete(WorkflowVersion).where(WorkflowVersion.id == version_id)
                )
                await session.execute(
                    delete(Workflow).where(Workflow.id == workflow_id)
                )
                await session.commit()
        finally:
            await engine.dispose()


def _config(
    *,
    consumer_name: str | None = None,
    stream_name: str | None = None,
    group_name: str | None = None,
    batch_size: int = 10,
    block_ms: int = 20,
    recovery_min_idle_ms: int = 0,
    max_delivery_count: int = 5,
    dead_letter_stream: str | None = None,
    dead_letter_maxlen: int = 100_000,
    retry_interval: float = 0.001,
) -> TaskStreamConsumerConfig:
    suffix = uuid.uuid4().hex
    return TaskStreamConsumerConfig(
        consumer_name=consumer_name or f"consumer-{suffix}",
        stream_name=stream_name or f"nexus:test:tasks:{suffix}",
        group_name=group_name or f"test-group-{suffix}",
        batch_size=batch_size,
        block_ms=block_ms,
        recovery_min_idle_ms=recovery_min_idle_ms,
        max_delivery_count=max_delivery_count,
        dead_letter_stream=dead_letter_stream or f"nexus:test:dead:{suffix}",
        dead_letter_maxlen=dead_letter_maxlen,
        retry_interval=retry_interval,
    )


def _message_fields(
    *,
    task_id: uuid.UUID | None = None,
    workflow_run_id: uuid.UUID | None = None,
    event_id: uuid.UUID | None = None,
) -> dict[str, str]:
    event_id = event_id or uuid.uuid4()
    task_id = task_id or uuid.uuid4()
    workflow_run_id = workflow_run_id or uuid.uuid4()
    return {
        "event_id": str(event_id),
        "aggregate_type": "task",
        "aggregate_id": str(task_id),
        "event_type": "task.queued",
        "payload": json.dumps(
            {
                "event_id": str(event_id),
                "task_id": str(task_id),
                "workflow_run_id": str(workflow_run_id),
                "task_key": "test-task",
                "task_type": "test",
                "input_data": {"value": 1},
            }
        ),
        "created_at": datetime.now(UTC).isoformat(),
    }


async def _read_as_pending(
    redis: Redis,
    config: TaskStreamConsumerConfig,
    fields: dict[str, str],
    *,
    consumer_name: str = "abandoned-consumer",
) -> str:
    await redis.xadd(config.stream_name, fields)
    response = await redis.xreadgroup(
        groupname=config.group_name,
        consumername=consumer_name,
        streams={config.stream_name: ">"},
        count=1,
        block=1,
    )
    assert response
    return response[0][1][0][0]


async def _pending_count(
    redis: Redis,
    config: TaskStreamConsumerConfig,
) -> int:
    pending = await redis.xpending(config.stream_name, config.group_name)
    return pending["pending"]


async def _cleanup_streams(
    redis: Redis,
    config: TaskStreamConsumerConfig,
) -> None:
    await redis.delete(config.stream_name, config.dead_letter_stream)


@pytest.mark.asyncio
async def test_consumer_group_creation_handles_existing_group(
    stream_redis: Redis,
) -> None:
    config = _config()
    consumer = TaskStreamConsumer(stream_redis, _noop_processor, config)
    try:
        assert await consumer.ensure_consumer_group() is True
        assert await stream_redis.exists(config.stream_name) == 1
        assert await consumer.ensure_consumer_group() is False
        groups = await stream_redis.xinfo_groups(config.stream_name)
        assert len(groups) == 1
        assert groups[0]["name"] == config.group_name
    finally:
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_consumer_processes_new_message_and_acknowledges_it(
    stream_redis: Redis,
) -> None:
    config = _config()
    fields = _message_fields()
    await stream_redis.xadd(config.stream_name, fields)
    stop_event = asyncio.Event()
    received: list[TaskQueuedMessage] = []

    async def processor(message: TaskQueuedMessage) -> None:
        received.append(message)
        stop_event.set()

    consumer = TaskStreamConsumer(stream_redis, processor, config)
    try:
        await asyncio.wait_for(consumer.run(stop_event), timeout=1.0)

        assert len(received) == 1
        assert received[0].task_id == uuid.UUID(fields["aggregate_id"])
        assert await _pending_count(stream_redis, config) == 0
    finally:
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_consumer_group_distributes_message_to_one_concurrent_consumer(
    stream_redis: Redis,
) -> None:
    config = _config(recovery_min_idle_ms=60_000)
    config_a = replace(config, consumer_name="consumer-a")
    config_b = replace(config, consumer_name="consumer-b")
    await stream_redis.xadd(config.stream_name, _message_fields())
    stop_a = asyncio.Event()
    stop_b = asyncio.Event()
    received: list[TaskQueuedMessage] = []

    async def processor(message: TaskQueuedMessage) -> None:
        received.append(message)
        stop_a.set()
        stop_b.set()

    consumer_a = TaskStreamConsumer(stream_redis, processor, config_a)
    consumer_b = TaskStreamConsumer(stream_redis, processor, config_b)
    try:
        await asyncio.wait_for(
            asyncio.gather(
                consumer_a.run(stop_a),
                consumer_b.run(stop_b),
            ),
            timeout=1.0,
        )

        assert len(received) == 1
        assert await _pending_count(stream_redis, config) == 0
    finally:
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_malformed_message_is_dead_lettered_before_acknowledgement(
    stream_redis: Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _config()
    fields = _message_fields()
    fields["payload"] = "{malformed"
    await stream_redis.xadd(config.stream_name, fields)
    stop_event = asyncio.Event()
    consumer = TaskStreamConsumer(stream_redis, _noop_processor, config)
    original_acknowledge = consumer._acknowledge
    dead_letter_existed_before_ack = False

    async def acknowledge_after_dead_letter(message_id: str) -> None:
        nonlocal dead_letter_existed_before_ack
        dead_letters = await stream_redis.xrange(
            config.dead_letter_stream,
            min="-",
            max="+",
        )
        dead_letter_existed_before_ack = bool(dead_letters)
        await original_acknowledge(message_id)
        stop_event.set()

    monkeypatch.setattr(consumer, "_acknowledge", acknowledge_after_dead_letter)
    try:
        await asyncio.wait_for(consumer.run(stop_event), timeout=1.0)

        dead_letters = await stream_redis.xrange(
            config.dead_letter_stream,
            min="-",
            max="+",
        )
        assert dead_letter_existed_before_ack is True
        assert len(dead_letters) == 1
        dead_fields = dead_letters[0][1]
        assert dead_fields["original_stream"] == config.stream_name
        assert dead_fields["delivery_count"] == "1"
        assert json.loads(dead_fields["original_fields"]) == fields
        assert await _pending_count(stream_redis, config) == 0
    finally:
        monkeypatch.undo()
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_dead_letter_write_failure_leaves_message_pending(
    stream_redis: Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _config()
    consumer = TaskStreamConsumer(stream_redis, _noop_processor, config)
    fields = _message_fields()
    fields["payload"] = "not-json"
    try:
        await consumer.ensure_consumer_group()
        message_id = await _read_as_pending(stream_redis, config, fields)
        original_xadd = stream_redis.xadd

        async def fail_dead_letter_write(
            name: str,
            values: dict[str, str],
            **kwargs: object,
        ) -> str:
            raise RedisConnectionError("dead-letter store unavailable")

        monkeypatch.setattr(stream_redis, "xadd", fail_dead_letter_write)
        with pytest.raises(RedisConnectionError):
            await consumer._process_entry(message_id, fields)
        assert await _pending_count(stream_redis, config) == 1

        monkeypatch.setattr(stream_redis, "xadd", original_xadd)
        await consumer._process_entry(message_id, fields)
        assert await _pending_count(stream_redis, config) == 0
        assert (
            len(await stream_redis.xrange(config.dead_letter_stream, min="-", max="+"))
            == 1
        )
    finally:
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_duplicate_delivery_reuses_durable_processor_decision(
    stream_redis: Redis,
    durable_task: tuple[uuid.UUID, uuid.UUID],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id, run_id = durable_task
    config = _config()
    event_id = uuid.uuid4()
    fields = _message_fields(
        task_id=task_id,
        workflow_run_id=run_id,
        event_id=event_id,
    )
    await stream_redis.xadd(config.stream_name, fields)
    stop_event = asyncio.Event()
    processor_calls = 0
    ack_calls = 0
    original_ack = stream_redis.xack

    async def idempotent_processor(message: TaskQueuedMessage) -> None:
        nonlocal processor_calls
        processor_calls += 1
        async with AsyncSessionFactory() as session:
            events = await session.scalars(
                select(ExecutionEvent).where(
                    ExecutionEvent.task_id == message.task_id,
                    ExecutionEvent.event_type == "day10_consumer_decision",
                )
            )
            if not any(
                event.event_data.get("event_id") == str(message.event_id)
                for event in events
            ):
                session.add(
                    ExecutionEvent(
                        workflow_run_id=message.workflow_run_id,
                        task_id=message.task_id,
                        event_type="day10_consumer_decision",
                        event_data={"event_id": str(message.event_id)},
                    )
                )
                await session.commit()
        if processor_calls == 2:
            stop_event.set()

    async def fail_first_ack(
        name: str,
        groupname: str,
        *message_ids: str,
    ) -> int:
        nonlocal ack_calls
        ack_calls += 1
        if ack_calls == 1:
            raise RedisConnectionError("ack response lost")
        return await original_ack(name, groupname, *message_ids)

    monkeypatch.setattr(stream_redis, "xack", fail_first_ack)
    consumer = TaskStreamConsumer(
        stream_redis,
        idempotent_processor,
        config,
    )
    try:
        await asyncio.wait_for(consumer.run(stop_event), timeout=1.0)

        assert processor_calls == 2
        assert ack_calls == 2
        assert await _pending_count(stream_redis, config) == 0
        async with AsyncSessionFactory() as session:
            events = await session.scalars(
                select(ExecutionEvent).where(
                    ExecutionEvent.task_id == task_id,
                    ExecutionEvent.event_type == "day10_consumer_decision",
                )
            )
            assert len(list(events)) == 1
    finally:
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_transient_database_failure_leaves_message_pending(
    stream_redis: Redis,
) -> None:
    config = _config(max_delivery_count=1)
    fields = _message_fields()
    transient_fields = _message_fields()

    async def unavailable_processor(message: TaskQueuedMessage) -> None:
        if message.task_id == uuid.UUID(fields["aggregate_id"]):
            raise DBAPIError(
                "SELECT 1",
                {},
                ConnectionError("database unavailable"),
            )
        raise TransientTaskProcessingError("temporary processing failure")

    consumer = TaskStreamConsumer(stream_redis, unavailable_processor, config)
    try:
        await consumer.ensure_consumer_group()
        database_failure_id = await _read_as_pending(stream_redis, config, fields)
        transient_failure_id = await _read_as_pending(
            stream_redis,
            config,
            transient_fields,
        )

        await consumer._process_entry(database_failure_id, fields)
        await consumer._process_entry(transient_failure_id, transient_fields)

        assert await _pending_count(stream_redis, config) == 2
        assert await stream_redis.xlen(config.dead_letter_stream) == 0
    finally:
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_confirmed_unknown_task_is_dead_lettered(
    stream_redis: Redis,
) -> None:
    config = _config()
    fields = _message_fields()

    async def reject_unknown_task(message: TaskQueuedMessage) -> None:
        async with AsyncSessionFactory() as session:
            task = await session.get(Task, message.task_id)
            await session.commit()
        if task is None:
            raise UnknownTaskError("Task ID does not exist.")

    consumer = TaskStreamConsumer(stream_redis, reject_unknown_task, config)
    try:
        await consumer.ensure_consumer_group()
        message_id = await _read_as_pending(stream_redis, config, fields)

        await consumer._process_entry(message_id, fields)

        assert await _pending_count(stream_redis, config) == 0
        dead_letters = await stream_redis.xrange(
            config.dead_letter_stream,
            min="-",
            max="+",
        )
        assert len(dead_letters) == 1
        assert dead_letters[0][1]["failure_reason"] == "Task ID does not exist."
    finally:
        try:
            await _cleanup_streams(stream_redis, config)
        finally:
            await engine.dispose()


@pytest.mark.asyncio
async def test_pending_message_is_reclaimed_and_processed(
    stream_redis: Redis,
) -> None:
    config = _config(recovery_min_idle_ms=0)
    fields = _message_fields()
    received: list[TaskQueuedMessage] = []

    async def processor(message: TaskQueuedMessage) -> None:
        received.append(message)

    consumer = TaskStreamConsumer(stream_redis, processor, config)
    try:
        await consumer.ensure_consumer_group()
        await _read_as_pending(stream_redis, config, fields)

        processed = await consumer.recover_pending_once()

        assert processed == 1
        assert len(received) == 1
        assert received[0].task_id == uuid.UUID(fields["aggregate_id"])
        assert await _pending_count(stream_redis, config) == 0
    finally:
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_pending_message_owned_by_active_consumer_is_not_reclaimed(
    stream_redis: Redis,
) -> None:
    config = _config(recovery_min_idle_ms=60_000)
    consumer = TaskStreamConsumer(stream_redis, _noop_processor, config)
    try:
        await consumer.ensure_consumer_group()
        message_id = await _read_as_pending(
            stream_redis,
            config,
            _message_fields(),
            consumer_name="active-consumer",
        )

        assert await consumer.recover_pending_once() == 0
        pending = await stream_redis.xpending_range(
            config.stream_name,
            config.group_name,
            min=message_id,
            max=message_id,
            count=1,
        )
        assert pending[0]["consumer"] == "active-consumer"
    finally:
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_deleted_pending_ids_are_removed_and_logged(
    stream_redis: Redis,
    caplog: pytest.LogCaptureFixture,
) -> None:
    config = _config(recovery_min_idle_ms=0)
    consumer = TaskStreamConsumer(stream_redis, _noop_processor, config)
    try:
        await consumer.ensure_consumer_group()
        message_id = await _read_as_pending(
            stream_redis,
            config,
            _message_fields(),
        )
        await stream_redis.xdel(config.stream_name, message_id)

        await consumer.recover_pending_once()

        assert await _pending_count(stream_redis, config) == 0
        assert "deleted pending stream entries" in caplog.text
    finally:
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_delivery_threshold_dead_letters_repeated_processing_failure(
    stream_redis: Redis,
) -> None:
    config = _config(recovery_min_idle_ms=0, max_delivery_count=2)
    fields = _message_fields()

    async def crashing_processor(message: TaskQueuedMessage) -> None:
        raise RuntimeError("repeated processing crash")

    consumer = TaskStreamConsumer(stream_redis, crashing_processor, config)
    try:
        await consumer.ensure_consumer_group()
        await _read_as_pending(stream_redis, config, fields)

        assert await consumer.recover_pending_once() == 1

        dead_letters = await stream_redis.xrange(
            config.dead_letter_stream,
            min="-",
            max="+",
        )
        assert len(dead_letters) == 1
        dead_fields = dead_letters[0][1]
        assert dead_fields["delivery_count"] == "2"
        assert dead_fields["failure_reason"] == "repeated processing crash"
        assert dead_fields["dead_letter_id"]
        assert await _pending_count(stream_redis, config) == 0
    finally:
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_duplicate_dead_letter_writes_use_stable_identity(
    stream_redis: Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _config()
    fields = _message_fields()
    fields["payload"] = "malformed"
    consumer = TaskStreamConsumer(stream_redis, _noop_processor, config)
    original_acknowledge = consumer._acknowledge
    acknowledge_calls = 0

    async def fail_first_acknowledgement(message_id: str) -> None:
        nonlocal acknowledge_calls
        acknowledge_calls += 1
        if acknowledge_calls == 1:
            raise RedisConnectionError("acknowledgement response lost")
        await original_acknowledge(message_id)

    monkeypatch.setattr(
        consumer,
        "_acknowledge",
        fail_first_acknowledgement,
    )
    try:
        await consumer.ensure_consumer_group()
        message_id = await _read_as_pending(stream_redis, config, fields)

        with pytest.raises(RedisConnectionError):
            await consumer._process_entry(message_id, fields)
        assert await _pending_count(stream_redis, config) == 1
        assert await stream_redis.xlen(config.dead_letter_stream) == 1

        await consumer._process_entry(message_id, fields)

        dead_letters = await stream_redis.xrange(
            config.dead_letter_stream,
            min="-",
            max="+",
        )
        assert len(dead_letters) == 2
        assert (
            dead_letters[0][1]["dead_letter_id"] == dead_letters[1][1]["dead_letter_id"]
        )
        assert await _pending_count(stream_redis, config) == 0
    finally:
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_consumer_shutdown_interrupts_idle_poll(
    stream_redis: Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _config(block_ms=50)
    stop_event = asyncio.Event()
    consumer = TaskStreamConsumer(stream_redis, _noop_processor, config)
    original_read = stream_redis.xreadgroup

    async def stop_after_empty_read(*args: object, **kwargs: object) -> object:
        response = await original_read(*args, **kwargs)
        stop_event.set()
        return response

    monkeypatch.setattr(stream_redis, "xreadgroup", stop_after_empty_read)
    try:
        await asyncio.wait_for(consumer.run(stop_event), timeout=1.0)
        assert stop_event.is_set()
    finally:
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_consumer_cancellation_leaves_active_message_pending(
    stream_redis: Redis,
) -> None:
    config = _config()
    fields = _message_fields()
    await stream_redis.xadd(config.stream_name, fields)
    processor_started = asyncio.Event()

    async def blocking_processor(message: TaskQueuedMessage) -> None:
        processor_started.set()
        await asyncio.Future()

    consumer = TaskStreamConsumer(stream_redis, blocking_processor, config)
    run_task = asyncio.create_task(consumer.run(asyncio.Event()))
    try:
        await asyncio.wait_for(processor_started.wait(), timeout=1.0)
        run_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run_task

        assert await _pending_count(stream_redis, config) == 1
        assert await stream_redis.xlen(config.dead_letter_stream) == 0
    finally:
        if not run_task.done():
            run_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await run_task
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_consumer_recovers_after_redis_disconnection(
    stream_redis: Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _config(retry_interval=0.001)
    await stream_redis.xadd(config.stream_name, _message_fields())
    stop_event = asyncio.Event()
    calls = 0
    received: list[TaskQueuedMessage] = []
    original_read = stream_redis.xreadgroup

    async def fail_once(*args: object, **kwargs: object) -> object:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RedisConnectionError("simulated disconnect")
        return await original_read(*args, **kwargs)

    async def processor(message: TaskQueuedMessage) -> None:
        received.append(message)
        stop_event.set()

    monkeypatch.setattr(stream_redis, "xreadgroup", fail_once)
    consumer = TaskStreamConsumer(stream_redis, processor, config)
    try:
        await asyncio.wait_for(consumer.run(stop_event), timeout=1.0)

        assert calls == 2
        assert len(received) == 1
        assert await _pending_count(stream_redis, config) == 0
    finally:
        await _cleanup_streams(stream_redis, config)


@pytest.mark.asyncio
async def test_processor_commits_before_consumer_acknowledges(
    stream_redis: Redis,
    durable_task: tuple[uuid.UUID, uuid.UUID],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id, run_id = durable_task
    config = _config()
    fields = _message_fields(task_id=task_id, workflow_run_id=run_id)
    await stream_redis.xadd(config.stream_name, fields)
    stop_event = asyncio.Event()
    original_ack = stream_redis.xack
    durable_state_present_at_ack = False

    async def processor(message: TaskQueuedMessage) -> None:
        async with AsyncSessionFactory() as session:
            session.add(
                ExecutionEvent(
                    workflow_run_id=message.workflow_run_id,
                    task_id=message.task_id,
                    event_type="day10_ack_order",
                    event_data={"event_id": str(message.event_id)},
                )
            )
            await session.commit()
        stop_event.set()

    async def verify_durable_state_then_ack(
        name: str,
        groupname: str,
        *message_ids: str,
    ) -> int:
        nonlocal durable_state_present_at_ack
        async with AsyncSessionFactory() as session:
            event = await session.scalar(
                select(ExecutionEvent.id).where(
                    ExecutionEvent.task_id == task_id,
                    ExecutionEvent.event_type == "day10_ack_order",
                )
            )
            durable_state_present_at_ack = event is not None
        return await original_ack(name, groupname, *message_ids)

    monkeypatch.setattr(stream_redis, "xack", verify_durable_state_then_ack)
    consumer = TaskStreamConsumer(stream_redis, processor, config)
    try:
        await asyncio.wait_for(consumer.run(stop_event), timeout=1.0)

        assert durable_state_present_at_ack is True
        assert await _pending_count(stream_redis, config) == 0
    finally:
        await _cleanup_streams(stream_redis, config)


async def _noop_processor(message: TaskQueuedMessage) -> None:
    return None
