from __future__ import annotations

import logging
import uuid
from datetime import datetime
from enum import StrEnum

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from packages.nexus_core.database.models.execution_event import ExecutionEvent
from packages.nexus_core.database.models.worker import Worker

logger = logging.getLogger(__name__)


class WorkerStatus(StrEnum):
    ACTIVE = "active"
    DRAINING = "draining"
    OFFLINE = "offline"


_WORKER_STATUS_TRANSITIONS: dict[WorkerStatus, frozenset[WorkerStatus]] = {
    WorkerStatus.ACTIVE: frozenset({WorkerStatus.DRAINING, WorkerStatus.OFFLINE}),
    WorkerStatus.DRAINING: frozenset({WorkerStatus.OFFLINE}),
    WorkerStatus.OFFLINE: frozenset(),
}


class WorkerNotFoundError(LookupError):
    """Raised when a worker ID does not identify a registered worker."""


class WorkerNotReadyError(RuntimeError):
    """Raised when a worker cannot accept a heartbeat or task claim."""


async def register_worker(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    name: str,
    hostname: str,
) -> uuid.UUID:
    normalized_name = name.strip()
    normalized_hostname = hostname.strip()
    if not normalized_name:
        raise ValueError("Worker name cannot be empty.")
    if not normalized_hostname:
        raise ValueError("Worker hostname cannot be empty.")

    worker_id = uuid.uuid4()
    async with session_factory.begin() as session:
        session.add(
            Worker(
                id=worker_id,
                name=normalized_name,
                hostname=normalized_hostname,
                status=WorkerStatus.ACTIVE.value,
                last_heartbeat_at=func.clock_timestamp(),
            )
        )
        await session.flush()
        session.add(
            ExecutionEvent(
                workflow_run_id=None,
                task_id=None,
                worker_id=worker_id,
                event_type="worker.registered",
                event_data={
                    "worker_id": str(worker_id),
                    "name": normalized_name,
                    "hostname": normalized_hostname,
                    "status": WorkerStatus.ACTIVE.value,
                },
            )
        )
        await session.flush()
    logger.info(
        "Worker registered",
        extra={
            "worker_id": str(worker_id),
            "worker_name": normalized_name,
            "hostname": normalized_hostname,
        },
    )
    return worker_id


async def transition_worker_status(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    worker_id: uuid.UUID,
    status: WorkerStatus,
) -> None:
    if not isinstance(status, WorkerStatus):
        raise TypeError("Worker status must be a WorkerStatus value.")

    async with session_factory.begin() as session:
        worker = await session.scalar(
            select(Worker)
            .where(Worker.id == worker_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        if worker is None:
            raise WorkerNotFoundError(f"Worker {worker_id} is not registered.")
        current_status = WorkerStatus(worker.status)
        if status not in _WORKER_STATUS_TRANSITIONS[current_status]:
            raise WorkerNotReadyError(
                f"Worker {worker_id} cannot transition from "
                f"{current_status.value} to {status.value}."
            )
        worker.status = status.value
        await session.flush()
    logger.info(
        "Worker status changed",
        extra={"worker_id": str(worker_id), "status": status.value},
    )


async def heartbeat_worker(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    worker_id: uuid.UUID,
) -> datetime:
    async with session_factory.begin() as session:
        result = await session.execute(
            update(Worker)
            .where(
                Worker.id == worker_id,
                Worker.status == WorkerStatus.ACTIVE.value,
            )
            .values(last_heartbeat_at=func.clock_timestamp())
            .returning(Worker.last_heartbeat_at)
        )
        heartbeat_at = result.scalar_one_or_none()
        if heartbeat_at is not None:
            return heartbeat_at

        worker_status = await session.scalar(
            select(Worker.status).where(Worker.id == worker_id)
        )
        if worker_status is None:
            raise WorkerNotFoundError(f"Worker {worker_id} is not registered.")
        raise WorkerNotReadyError(
            f"Worker {worker_id} cannot heartbeat while {worker_status}."
        )
