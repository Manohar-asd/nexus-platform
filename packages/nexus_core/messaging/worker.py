import asyncio
import logging
import math
from dataclasses import dataclass

from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from packages.nexus_core.messaging.outbox_publisher import (
    DEFAULT_STREAM_MAXLEN,
    publish_batch,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class PublisherWorkerConfig:
    """Configuration for the persistent outbox publisher worker."""

    publisher_id: str
    batch_size: int = 10
    polling_interval: float = 1.0
    stream_maxlen: int = DEFAULT_STREAM_MAXLEN

    def __post_init__(self) -> None:
        if not self.publisher_id.strip():
            raise ValueError("Publisher ID cannot be empty.")
        if len(self.publisher_id) > 100:
            raise ValueError("Publisher ID cannot exceed 100 characters.")
        if self.batch_size < 1:
            raise ValueError("Batch size must be at least 1.")
        if not math.isfinite(self.polling_interval) or self.polling_interval <= 0:
            raise ValueError("Polling interval must be positive and finite.")
        if self.stream_maxlen < 1:
            raise ValueError("Stream maximum length must be at least 1.")


class OutboxPublisherWorker:
    """Continuously publishes pending outbox events."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        redis: Redis,
        config: PublisherWorkerConfig,
    ) -> None:
        self._session_factory = session_factory
        self._redis = redis
        self._config = config

    async def run(self, stop_event: asyncio.Event) -> None:
        """Continuously publish outbox events until shutdown is requested."""
        logger.info(
            "Outbox publisher worker started",
            extra={"publisher_id": self._config.publisher_id},
        )
        while not stop_event.is_set():
            try:
                result = await publish_batch(
                    self._session_factory,
                    self._redis,
                    publisher_id=self._config.publisher_id,
                    batch_size=self._config.batch_size,
                    stream_maxlen=self._config.stream_maxlen,
                )
                logger.info(
                    "Outbox publishing batch completed",
                    extra={
                        "publisher_id": self._config.publisher_id,
                        "claimed": result.claimed,
                        "published": result.published,
                        "failed": result.failed,
                        "lease_lost": result.lease_lost,
                    },
                )
                if result.claimed > 0:
                    continue
            except Exception:
                logger.exception(
                    "Outbox publisher batch failed",
                    extra={"publisher_id": self._config.publisher_id},
                )

            try:
                await asyncio.wait_for(
                    stop_event.wait(),
                    timeout=self._config.polling_interval,
                )
            except TimeoutError:
                pass
