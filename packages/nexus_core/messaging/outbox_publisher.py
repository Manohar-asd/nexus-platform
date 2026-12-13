import json
import uuid
from dataclasses import dataclass
from datetime import timedelta

from redis.asyncio import Redis
from redis.typing import FieldT
from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from packages.nexus_core.database.models import OutboxEvent

DEFAULT_STREAM_MAXLEN = 100_000


@dataclass(frozen=True, slots=True)
class PublishBatchResult:
    """Summary of one outbox publishing batch."""

    claimed: int = 0
    published: int = 0
    failed: int = 0
    lease_lost: int = 0


async def claim_outbox_events(
    session: AsyncSession,
    *,
    publisher_id: str,
    batch_size: int = 10,
    lease_duration: timedelta = timedelta(seconds=60),
) -> list[OutboxEvent]:
    """Claim eligible outbox events for publication.

    The caller owns the transaction. Claimed events are protected by
    publisher-specific lease tokens until acknowledged or released.
    """
    publisher_id = publisher_id.strip()

    if not publisher_id:
        raise ValueError("Publisher ID cannot be empty.")

    if len(publisher_id) > 100:
        raise ValueError("Publisher ID cannot exceed 100 characters.")

    if batch_size < 1:
        raise ValueError("Batch size must be at least 1.")

    if lease_duration.total_seconds() <= 0:
        raise ValueError("Lease duration must be positive.")

    database_now = await session.scalar(select(func.now()))

    if database_now is None:
        raise RuntimeError("Could not retrieve database time.")

    eligible_lease = or_(
        OutboxEvent.lease_expires_at.is_(None),
        OutboxEvent.lease_expires_at <= database_now,
    )

    eligible_retry = or_(
        OutboxEvent.next_attempt_at.is_(None),
        OutboxEvent.next_attempt_at <= database_now,
    )

    statement = (
        select(OutboxEvent)
        .where(
            OutboxEvent.published_at.is_(None),
            eligible_lease,
            eligible_retry,
        )
        .order_by(
            OutboxEvent.created_at.asc(),
            OutboxEvent.id.asc(),
        )
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )

    result = await session.scalars(statement)
    events = list(result.all())

    lease_expiry = database_now + lease_duration

    for event in events:
        event.claimed_by = publisher_id
        event.lease_token = uuid.uuid4()
        event.lease_expires_at = lease_expiry
        event.publish_attempts += 1

    await session.flush()

    return events


def get_stream_name(event_type: str) -> str:
    """Route an outbox event to its Redis Stream."""
    if event_type == "task.queued":
        return "nexus:tasks"
    return "nexus:events"


async def publish_outbox_event(
    redis: Redis,
    event: OutboxEvent,
    *,
    maxlen: int = DEFAULT_STREAM_MAXLEN,
) -> str:
    """Publish an outbox event to its designated Redis Stream."""
    if maxlen < 1:
        raise ValueError("Stream maximum length must be at least 1.")

    stream_name = get_stream_name(event.event_type)
    message: dict[FieldT, FieldT] = {
        "event_id": str(event.id),
        "aggregate_type": event.aggregate_type,
        "aggregate_id": str(event.aggregate_id),
        "event_type": event.event_type,
        "payload": json.dumps(event.payload),
        "created_at": event.created_at.isoformat(),
    }
    entry_id = await redis.xadd(
        stream_name,
        message,
        maxlen=maxlen,
        approximate=True,
    )
    return entry_id.decode() if isinstance(entry_id, bytes) else entry_id


async def mark_outbox_published(
    session: AsyncSession,
    *,
    event_id: uuid.UUID,
    lease_token: uuid.UUID,
) -> bool:
    """Acknowledge publication if the publisher still owns the lease."""
    statement = (
        update(OutboxEvent)
        .where(
            OutboxEvent.id == event_id,
            OutboxEvent.lease_token == lease_token,
            OutboxEvent.published_at.is_(None),
        )
        .values(
            published_at=func.now(),
            claimed_by=None,
            lease_token=None,
            lease_expires_at=None,
            next_attempt_at=None,
            last_error=None,
        )
    )
    result = await session.execute(statement)
    return result.rowcount == 1


async def mark_outbox_failed(
    session: AsyncSession,
    *,
    event_id: uuid.UUID,
    lease_token: uuid.UUID,
    error: str,
    base_retry_delay: timedelta = timedelta(seconds=5),
    max_retry_delay: timedelta = timedelta(minutes=5),
) -> bool:
    """Record a publication failure and schedule a retry."""
    if base_retry_delay.total_seconds() <= 0:
        raise ValueError("Base retry delay must be positive.")

    if max_retry_delay < base_retry_delay:
        raise ValueError("Maximum retry delay cannot be less than base delay.")

    if not error.strip():
        raise ValueError("Error message cannot be empty.")

    event = await session.scalar(
        select(OutboxEvent)
        .where(
            OutboxEvent.id == event_id,
            OutboxEvent.lease_token == lease_token,
            OutboxEvent.published_at.is_(None),
        )
        .with_for_update()
    )

    if event is None:
        return False

    database_now = await session.scalar(select(func.now()))
    if database_now is None:
        raise RuntimeError("Could not retrieve database time.")

    exponent = min(max(event.publish_attempts - 1, 0), 30)
    retry_seconds = min(
        base_retry_delay.total_seconds() * (2**exponent),
        max_retry_delay.total_seconds(),
    )

    event.last_error = error[:2000]
    event.next_attempt_at = database_now + timedelta(seconds=retry_seconds)
    event.claimed_by = None
    event.lease_token = None
    event.lease_expires_at = None

    await session.flush()
    return True


async def publish_batch(
    session_factory: async_sessionmaker[AsyncSession],
    redis: Redis,
    *,
    publisher_id: str,
    batch_size: int = 10,
    stream_maxlen: int = DEFAULT_STREAM_MAXLEN,
) -> PublishBatchResult:
    """Claim and publish one batch of outbox events."""
    if stream_maxlen < 1:
        raise ValueError("Stream maximum length must be at least 1.")

    async with session_factory() as session, session.begin():
        events = await claim_outbox_events(
            session,
            publisher_id=publisher_id,
            batch_size=batch_size,
        )

    published = 0
    failed = 0
    lease_lost = 0

    for event in events:
        lease_token = event.lease_token
        if lease_token is None:
            lease_lost += 1
            continue

        try:
            await publish_outbox_event(redis, event, maxlen=stream_maxlen)
        except Exception as exc:  # noqa: BLE001
            async with session_factory() as session, session.begin():
                recorded = await mark_outbox_failed(
                    session,
                    event_id=event.id,
                    lease_token=lease_token,
                    error=str(exc) or exc.__class__.__name__,
                )

            if recorded:
                failed += 1
            else:
                lease_lost += 1
        else:
            async with session_factory() as session, session.begin():
                acknowledged = await mark_outbox_published(
                    session,
                    event_id=event.id,
                    lease_token=lease_token,
                )

            if acknowledged:
                published += 1
            else:
                lease_lost += 1

    return PublishBatchResult(
        claimed=len(events),
        published=published,
        failed=failed,
        lease_lost=lease_lost,
    )
