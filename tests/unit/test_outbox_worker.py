import asyncio
import logging
from unittest.mock import AsyncMock

import pytest

from packages.nexus_core.messaging import worker as worker_module
from packages.nexus_core.messaging.outbox_publisher import PublishBatchResult
from packages.nexus_core.messaging.worker import (
    OutboxPublisherWorker,
    PublisherWorkerConfig,
)


@pytest.mark.parametrize(
    (
        "publisher_id",
        "batch_size",
        "polling_interval",
        "stream_maxlen",
        "error_message",
    ),
    [
        (" ", 10, 1.0, 100_000, "Publisher ID cannot be empty."),
        (
            "p" * 101,
            10,
            1.0,
            100_000,
            "Publisher ID cannot exceed 100 characters.",
        ),
        ("publisher-1", 0, 1.0, 100_000, "Batch size must be at least 1."),
        ("publisher-1", 10, 0.0, 100_000, "Polling interval must be positive."),
        (
            "publisher-1",
            10,
            float("nan"),
            100_000,
            "Polling interval must be positive",
        ),
        (
            "publisher-1",
            10,
            float("inf"),
            100_000,
            "Polling interval must be positive",
        ),
        ("publisher-1", 10, 1.0, 0, "Stream maximum length must be at least 1."),
    ],
)
def test_publisher_worker_config_rejects_invalid_values(
    publisher_id: str,
    batch_size: int,
    polling_interval: float,
    stream_maxlen: int,
    error_message: str,
) -> None:
    with pytest.raises(ValueError, match=error_message):
        PublisherWorkerConfig(
            publisher_id=publisher_id,
            batch_size=batch_size,
            polling_interval=polling_interval,
            stream_maxlen=stream_maxlen,
        )


@pytest.mark.asyncio
async def test_worker_stops_during_idle_polling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stop_event = asyncio.Event()
    calls = 0

    async def publish_empty_batch(
        *args: object, **kwargs: object
    ) -> PublishBatchResult:
        nonlocal calls
        calls += 1
        asyncio.get_running_loop().call_soon(stop_event.set)
        return PublishBatchResult()

    mock_session_factory = AsyncMock()
    mock_redis = AsyncMock()
    worker = OutboxPublisherWorker(
        mock_session_factory,
        mock_redis,
        PublisherWorkerConfig("publisher-1", polling_interval=30.0),
    )
    monkeypatch.setattr(worker_module, "publish_batch", publish_empty_batch)

    await asyncio.wait_for(worker.run(stop_event), timeout=1.0)

    assert calls == 1


@pytest.mark.asyncio
async def test_worker_immediately_polls_after_a_full_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stop_event = asyncio.Event()
    calls = 0
    batch_options: list[dict[str, object]] = []

    async def publish_batches(*args: object, **kwargs: object) -> PublishBatchResult:
        nonlocal calls
        calls += 1
        batch_options.append(kwargs)
        if calls == 2:
            stop_event.set()
            return PublishBatchResult()
        return PublishBatchResult(claimed=1, published=1)

    worker = OutboxPublisherWorker(
        AsyncMock(),
        AsyncMock(),
        PublisherWorkerConfig("publisher-1", stream_maxlen=1_234),
    )
    monkeypatch.setattr(worker_module, "publish_batch", publish_batches)

    await asyncio.wait_for(worker.run(stop_event), timeout=1.0)

    assert calls == 2
    assert all(options["stream_maxlen"] == 1_234 for options in batch_options)


@pytest.mark.asyncio
async def test_worker_logs_batch_errors_and_recovers(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    stop_event = asyncio.Event()
    calls = 0

    async def fail_then_succeed(*args: object, **kwargs: object) -> PublishBatchResult:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("temporary database failure")
        stop_event.set()
        return PublishBatchResult()

    worker = OutboxPublisherWorker(
        AsyncMock(),
        AsyncMock(),
        PublisherWorkerConfig("publisher-1", polling_interval=0.001),
    )
    monkeypatch.setattr(worker_module, "publish_batch", fail_then_succeed)

    with caplog.at_level(logging.ERROR):
        await asyncio.wait_for(worker.run(stop_event), timeout=1.0)

    assert calls == 2
    assert "Outbox publisher batch failed" in caplog.text
