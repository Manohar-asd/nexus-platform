import asyncio
import json
import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from redis.asyncio import from_url
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from packages.nexus_core.config import get_settings
from packages.nexus_core.database.engine import AsyncSessionFactory, engine
from packages.nexus_core.database.models import OutboxEvent
from packages.nexus_core.messaging import outbox_publisher
from packages.nexus_core.messaging.outbox_publisher import (
    claim_outbox_events,
    get_stream_name,
    mark_outbox_failed,
    mark_outbox_published,
    publish_batch,
    publish_outbox_event,
)
from packages.nexus_core.redis_client import redis_client


@pytest.mark.asyncio
async def test_claim_outbox_events_claims_unpublished_events(
    db_session: AsyncSession,
) -> None:
    event = OutboxEvent(
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.queued",
        payload={"task_id": str(uuid.uuid4())},
    )
    db_session.add(event)
    await db_session.flush()

    claimed = await claim_outbox_events(
        db_session,
        publisher_id="publisher-1",
    )

    assert len(claimed) == 1
    assert claimed[0].id == event.id
    assert claimed[0].claimed_by == "publisher-1"
    assert claimed[0].lease_token is not None
    assert claimed[0].lease_expires_at is not None
    assert claimed[0].publish_attempts == 1


@pytest.mark.asyncio
async def test_claim_outbox_events_respects_batch_size(
    db_session: AsyncSession,
) -> None:
    events = [
        OutboxEvent(
            aggregate_type="task",
            aggregate_id=uuid.uuid4(),
            event_type="task.queued",
            payload={"index": index},
        )
        for index in range(3)
    ]
    db_session.add_all(events)
    await db_session.flush()

    claimed = await claim_outbox_events(
        db_session,
        publisher_id="publisher-1",
        batch_size=2,
    )

    assert len(claimed) == 2


@pytest.mark.asyncio
async def test_claim_outbox_events_skips_active_leases(
    db_session: AsyncSession,
) -> None:
    event = OutboxEvent(
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.queued",
        payload={},
        claimed_by="publisher-1",
        lease_token=uuid.uuid4(),
        lease_expires_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    db_session.add(event)
    await db_session.flush()

    claimed = await claim_outbox_events(
        db_session,
        publisher_id="publisher-2",
    )

    assert claimed == []


@pytest.mark.asyncio
async def test_claim_outbox_events_reclaims_expired_leases(
    db_session: AsyncSession,
) -> None:
    old_token = uuid.uuid4()
    event = OutboxEvent(
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.queued",
        payload={},
        claimed_by="publisher-1",
        lease_token=old_token,
        lease_expires_at=datetime.now(UTC) - timedelta(minutes=1),
    )
    db_session.add(event)
    await db_session.flush()

    claimed = await claim_outbox_events(
        db_session,
        publisher_id="publisher-2",
    )

    assert len(claimed) == 1
    assert claimed[0].claimed_by == "publisher-2"
    assert claimed[0].lease_token != old_token
    assert claimed[0].publish_attempts == 1


@pytest.mark.asyncio
async def test_claim_outbox_events_skips_future_retries(
    db_session: AsyncSession,
) -> None:
    event = OutboxEvent(
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.queued",
        payload={},
        next_attempt_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    db_session.add(event)
    await db_session.flush()

    claimed = await claim_outbox_events(
        db_session,
        publisher_id="publisher-1",
    )

    assert claimed == []


@pytest.mark.asyncio
async def test_claim_outbox_events_claims_due_retries(
    db_session: AsyncSession,
) -> None:
    event = OutboxEvent(
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.queued",
        payload={},
        next_attempt_at=datetime.now(UTC) - timedelta(minutes=1),
    )
    db_session.add(event)
    await db_session.flush()

    claimed = await claim_outbox_events(
        db_session,
        publisher_id="publisher-1",
    )

    assert len(claimed) == 1
    assert claimed[0].id == event.id


@pytest.mark.asyncio
async def test_concurrent_publishers_skip_locked_events() -> None:
    first_event_id = uuid.uuid4()
    second_event_id = uuid.uuid4()
    first_locked = asyncio.Event()
    second_publisher_finished = asyncio.Event()
    publisher_b_task: asyncio.Task[uuid.UUID | None] | None = None

    async def publisher_b() -> uuid.UUID | None:
        await first_locked.wait()
        try:
            async with (
                engine.connect() as connection,
                AsyncSession(bind=connection, expire_on_commit=False) as session,
            ):
                claimed = await claim_outbox_events(
                    session,
                    publisher_id="publisher-b",
                    batch_size=1,
                )
                return claimed[0].id if claimed else None
        finally:
            second_publisher_finished.set()

    try:
        async with (
            engine.connect() as connection,
            AsyncSession(bind=connection, expire_on_commit=False) as session,
        ):
            session.add_all(
                [
                    OutboxEvent(
                        id=first_event_id,
                        aggregate_type="task",
                        aggregate_id=uuid.uuid4(),
                        event_type="task.queued",
                        payload={"event": "first"},
                        created_at=datetime.now(UTC) - timedelta(minutes=2),
                    ),
                    OutboxEvent(
                        id=second_event_id,
                        aggregate_type="task",
                        aggregate_id=uuid.uuid4(),
                        event_type="task.queued",
                        payload={"event": "second"},
                        created_at=datetime.now(UTC) - timedelta(minutes=1),
                    ),
                ]
            )
            await session.commit()

            locked_event = await session.scalar(
                select(OutboxEvent)
                .where(OutboxEvent.id == first_event_id)
                .with_for_update()
            )
            assert locked_event is not None
            first_locked.set()

            publisher_b_task = asyncio.create_task(publisher_b())
            await second_publisher_finished.wait()
            claimed_event_id = await publisher_b_task
            await session.rollback()

        assert claimed_event_id == second_event_id
    finally:
        first_locked.set()
        second_publisher_finished.set()
        try:
            if publisher_b_task is not None:
                await publisher_b_task
        finally:
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        delete(OutboxEvent).where(
                            OutboxEvent.id.in_([first_event_id, second_event_id])
                        )
                    )
            finally:
                await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kwargs", "error_message"),
    [
        ({"publisher_id": "   "}, "Publisher ID cannot be empty."),
        (
            {"publisher_id": "p" * 101},
            "Publisher ID cannot exceed 100 characters.",
        ),
        (
            {"publisher_id": "publisher-a", "batch_size": 0},
            "Batch size must be at least 1.",
        ),
        (
            {"publisher_id": "publisher-a", "lease_duration": timedelta(0)},
            "Lease duration must be positive.",
        ),
    ],
)
async def test_claim_outbox_events_rejects_invalid_arguments(
    db_session: AsyncSession,
    kwargs: dict,
    error_message: str,
) -> None:
    with pytest.raises(ValueError, match=error_message):
        await claim_outbox_events(db_session, **kwargs)


@pytest.mark.parametrize(
    ("event_type", "expected_stream"),
    [
        ("task.queued", "nexus:tasks"),
        ("task.ready", "nexus:events"),
        ("workflow.started", "nexus:events"),
        ("workflow.completed", "nexus:events"),
    ],
)
def test_get_stream_name(
    event_type: str,
    expected_stream: str,
) -> None:
    assert get_stream_name(event_type) == expected_stream


@pytest.mark.asyncio
async def test_publish_outbox_event_to_redis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    event = OutboxEvent(
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.queued",
        payload={"task_id": str(uuid.uuid4())},
        created_at=datetime.now(UTC),
    )
    stream_name = f"nexus:test:outbox:{uuid.uuid4()}"
    monkeypatch.setattr(
        outbox_publisher,
        "get_stream_name",
        lambda _event_type: stream_name,
    )
    redis_entry_id = None
    try:
        redis_entry_id = await publish_outbox_event(redis_client, event)
        messages = await redis_client.xrange(
            stream_name,
            min=redis_entry_id,
            max=redis_entry_id,
        )
        assert len(messages) == 1
        message_id, fields = messages[0]
        assert message_id == redis_entry_id
        assert fields["event_id"] == str(event.id)
        assert fields["aggregate_type"] == "task"
        assert fields["aggregate_id"] == str(event.aggregate_id)
        assert fields["event_type"] == "task.queued"
        assert fields["payload"] == json.dumps(event.payload)
    finally:
        try:
            if redis_entry_id is not None:
                await redis_client.xdel(stream_name, redis_entry_id)
            await redis_client.delete(stream_name)
        finally:
            await redis_client.aclose()


@pytest.mark.asyncio
async def test_publish_outbox_event_applies_approximate_stream_retention(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    redis = from_url(
        get_settings().redis_url,
        encoding="utf-8",
        decode_responses=False,
    )
    stream_name = f"nexus:test:retention:{uuid.uuid4()}"
    monkeypatch.setattr(
        outbox_publisher,
        "get_stream_name",
        lambda event_type: stream_name,
    )
    try:
        for index in range(250):
            event = OutboxEvent(
                aggregate_type="task",
                aggregate_id=uuid.uuid4(),
                event_type="task.queued",
                payload={"index": index},
                created_at=datetime.now(UTC),
            )
            entry_id = await publish_outbox_event(redis, event, maxlen=1)
            if index == 0:
                assert isinstance(entry_id, str)

        assert 0 < await redis.xlen(stream_name) < 250
    finally:
        await redis.delete(stream_name)
        await redis.aclose()


@pytest.mark.asyncio
async def test_mark_outbox_published_acknowledges_owned_event(
    db_session: AsyncSession,
) -> None:
    event = OutboxEvent(
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.queued",
        payload={},
    )
    db_session.add(event)
    await db_session.flush()

    claimed = await claim_outbox_events(
        db_session,
        publisher_id="publisher-1",
    )
    lease_token = claimed[0].lease_token
    assert lease_token is not None

    acknowledged = await mark_outbox_published(
        db_session,
        event_id=event.id,
        lease_token=lease_token,
    )

    assert acknowledged is True
    await db_session.refresh(event)
    assert event.published_at is not None
    assert event.claimed_by is None
    assert event.lease_token is None
    assert event.lease_expires_at is None
    assert event.next_attempt_at is None
    assert event.last_error is None


@pytest.mark.asyncio
async def test_mark_outbox_published_rejects_stale_lease(
    db_session: AsyncSession,
) -> None:
    event = OutboxEvent(
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.queued",
        payload={},
    )
    db_session.add(event)
    await db_session.flush()

    first_claim = await claim_outbox_events(
        db_session,
        publisher_id="publisher-1",
    )
    stale_lease_token = first_claim[0].lease_token
    assert stale_lease_token is not None

    event.lease_expires_at = datetime.now(UTC) - timedelta(minutes=1)
    await db_session.flush()

    second_claim = await claim_outbox_events(
        db_session,
        publisher_id="publisher-2",
    )
    assert len(second_claim) == 1
    current_lease_token = second_claim[0].lease_token
    current_lease_expires_at = second_claim[0].lease_expires_at
    assert current_lease_token is not None
    assert current_lease_expires_at is not None

    acknowledged = await mark_outbox_published(
        db_session,
        event_id=event.id,
        lease_token=stale_lease_token,
    )

    assert acknowledged is False
    await db_session.refresh(event)
    assert event.published_at is None
    assert event.claimed_by == "publisher-2"
    assert event.lease_token == current_lease_token
    assert event.lease_expires_at == current_lease_expires_at


@pytest.mark.asyncio
async def test_mark_outbox_published_rejects_repeated_acknowledgement(
    db_session: AsyncSession,
) -> None:
    event = OutboxEvent(
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.queued",
        payload={},
    )
    db_session.add(event)
    await db_session.flush()

    claimed = await claim_outbox_events(
        db_session,
        publisher_id="publisher-1",
    )
    lease_token = claimed[0].lease_token
    assert lease_token is not None

    first_acknowledgement = await mark_outbox_published(
        db_session,
        event_id=event.id,
        lease_token=lease_token,
    )
    second_acknowledgement = await mark_outbox_published(
        db_session,
        event_id=event.id,
        lease_token=lease_token,
    )

    assert first_acknowledgement is True
    assert second_acknowledgement is False


@pytest.mark.asyncio
async def test_mark_outbox_failed_records_error_and_schedules_retry(
    db_session: AsyncSession,
) -> None:
    event = OutboxEvent(
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.queued",
        payload={},
    )
    db_session.add(event)
    await db_session.flush()

    claimed = await claim_outbox_events(
        db_session,
        publisher_id="publisher-1",
    )
    lease_token = claimed[0].lease_token
    assert lease_token is not None

    failed = await mark_outbox_failed(
        db_session,
        event_id=event.id,
        lease_token=lease_token,
        error="Redis connection failed",
    )

    assert failed is True
    await db_session.refresh(event)
    assert event.published_at is None
    assert event.last_error == "Redis connection failed"
    assert event.next_attempt_at is not None
    assert event.claimed_by is None
    assert event.lease_token is None
    assert event.lease_expires_at is None


@pytest.mark.asyncio
async def test_mark_outbox_failed_uses_exponential_backoff(
    db_session: AsyncSession,
) -> None:
    event = OutboxEvent(
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.queued",
        payload={},
        publish_attempts=2,
    )
    db_session.add(event)
    await db_session.flush()

    claimed = await claim_outbox_events(
        db_session,
        publisher_id="publisher-1",
    )
    lease_token = claimed[0].lease_token
    assert lease_token is not None

    failed = await mark_outbox_failed(
        db_session,
        event_id=event.id,
        lease_token=lease_token,
        error="Temporary Redis failure",
    )

    assert failed is True
    await db_session.refresh(event)
    assert event.next_attempt_at is not None
    retry_delay = (event.next_attempt_at - datetime.now(UTC)).total_seconds()
    assert 15 <= retry_delay <= 20


@pytest.mark.asyncio
async def test_mark_outbox_failed_caps_retry_delay(
    db_session: AsyncSession,
) -> None:
    event = OutboxEvent(
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.queued",
        payload={},
        publish_attempts=10,
    )
    db_session.add(event)
    await db_session.flush()

    claimed = await claim_outbox_events(
        db_session,
        publisher_id="publisher-1",
    )
    lease_token = claimed[0].lease_token
    assert lease_token is not None

    failed = await mark_outbox_failed(
        db_session,
        event_id=event.id,
        lease_token=lease_token,
        error="Repeated Redis failure",
    )

    assert failed is True
    await db_session.refresh(event)
    assert event.next_attempt_at is not None
    retry_delay = (event.next_attempt_at - datetime.now(UTC)).total_seconds()
    assert 299 < retry_delay <= 300


@pytest.mark.asyncio
async def test_mark_outbox_failed_rejects_stale_lease(
    db_session: AsyncSession,
) -> None:
    event = OutboxEvent(
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.queued",
        payload={},
    )
    db_session.add(event)
    await db_session.flush()

    claimed = await claim_outbox_events(
        db_session,
        publisher_id="publisher-1",
    )
    current_token = claimed[0].lease_token
    assert current_token is not None

    failed = await mark_outbox_failed(
        db_session,
        event_id=event.id,
        lease_token=uuid.uuid4(),
        error="Stale publisher error",
    )

    assert failed is False
    await db_session.refresh(event)
    assert event.published_at is None
    assert event.claimed_by == "publisher-1"
    assert event.lease_token == current_token
    assert event.next_attempt_at is None
    assert event.last_error is None


@pytest.mark.asyncio
async def test_publish_batch_publishes_all_claimed_events(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events = [
        OutboxEvent(
            id=uuid.uuid4(),
            aggregate_type="task",
            aggregate_id=uuid.uuid4(),
            event_type="task.queued",
            payload={"index": index},
        )
        for index in range(3)
    ]
    event_ids = [event.id for event in events]
    try:
        async with AsyncSessionFactory() as session:
            session.add_all(events)
            await session.commit()

        mock_publish = AsyncMock(return_value="1234567890-0")
        monkeypatch.setattr(
            outbox_publisher,
            "publish_outbox_event",
            mock_publish,
        )
        result = await publish_batch(
            AsyncSessionFactory,
            redis_client,
            publisher_id="batch-publisher-1",
            batch_size=10,
            stream_maxlen=1_234,
        )
        assert result.claimed == 3
        assert result.published == 3
        assert all(
            call.kwargs["maxlen"] == 1_234 for call in mock_publish.await_args_list
        )
    finally:
        try:
            async with engine.begin() as connection:
                await connection.execute(
                    delete(OutboxEvent).where(OutboxEvent.id.in_(event_ids))
                )
        finally:
            await engine.dispose()


@pytest.mark.asyncio
async def test_publish_batch_counts_lost_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    event = OutboxEvent(
        id=uuid.uuid4(),
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.queued",
        payload={"test": "lease-loss"},
    )
    event_id = event.id
    try:
        async with AsyncSessionFactory() as session:
            session.add(event)
            await session.commit()

        async def simulate_lost_lease(
            session: AsyncSession,
            *,
            event_id: uuid.UUID,
            lease_token: uuid.UUID,
        ) -> bool:
            return False

        monkeypatch.setattr(
            outbox_publisher,
            "mark_outbox_published",
            simulate_lost_lease,
        )
        mock_publish = AsyncMock(return_value="1234567890-0")
        monkeypatch.setattr(
            outbox_publisher,
            "publish_outbox_event",
            mock_publish,
        )

        result = await publish_batch(
            AsyncSessionFactory,
            redis_client,
            publisher_id="lease-loss-publisher",
            batch_size=10,
        )

        assert result.claimed == 1
        assert result.published == 0
        assert result.failed == 0
        assert result.lease_lost == 1
        mock_publish.assert_awaited_once()
    finally:
        try:
            async with engine.begin() as connection:
                await connection.execute(
                    delete(OutboxEvent).where(OutboxEvent.id == event_id)
                )
        finally:
            await engine.dispose()


@pytest.mark.asyncio
async def test_publish_batch_handles_empty_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mock_publish = AsyncMock()
    monkeypatch.setattr(
        outbox_publisher,
        "publish_outbox_event",
        mock_publish,
    )
    try:
        result = await publish_batch(
            AsyncSessionFactory,
            redis_client,
            publisher_id="empty-batch-publisher",
            batch_size=10,
        )
        assert result.claimed == 0
        assert result.published == 0
        assert result.failed == 0
        assert result.lease_lost == 0
        mock_publish.assert_not_awaited()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_publish_batch_isolates_publication_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events = [
        OutboxEvent(
            id=uuid.uuid4(),
            aggregate_type="task",
            aggregate_id=uuid.uuid4(),
            event_type="task.queued",
            payload={"index": index},
        )
        for index in range(3)
    ]
    event_ids = [event.id for event in events]
    try:
        async with AsyncSessionFactory() as session:
            session.add_all(events)
            await session.commit()

        mock_publish = AsyncMock(
            side_effect=[
                "1234567890-0",
                RuntimeError("Simulated Redis failure"),
                "1234567891-0",
            ]
        )
        monkeypatch.setattr(
            outbox_publisher,
            "publish_outbox_event",
            mock_publish,
        )
        result = await publish_batch(
            AsyncSessionFactory,
            redis_client,
            publisher_id="batch-publisher-1",
            batch_size=10,
        )

        assert result.claimed == 3
        assert result.published == 2
        assert result.failed == 1
        assert result.lease_lost == 0
    finally:
        try:
            async with engine.begin() as connection:
                await connection.execute(
                    delete(OutboxEvent).where(OutboxEvent.id.in_(event_ids))
                )
        finally:
            await engine.dispose()
