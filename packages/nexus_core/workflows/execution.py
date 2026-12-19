from __future__ import annotations

import json
import logging
import math
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any

from sqlalchemy import exists, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql.elements import ColumnElement

from packages.nexus_core.database.models.execution_event import ExecutionEvent
from packages.nexus_core.database.models.task import Task
from packages.nexus_core.database.models.task_attempt import TaskAttempt
from packages.nexus_core.database.models.worker import Worker
from packages.nexus_core.database.models.workflow_run import WorkflowRun
from packages.nexus_core.workers.service import WorkerStatus
from packages.nexus_core.workflows.errors import (
    MAX_ERROR_MESSAGE_LENGTH,
    FailureInfo,
    ResultNotSerializableError,
)
from packages.nexus_core.workflows.lifecycle import (
    cancel_descendants,
    finalize_run_if_complete,
    release_dependents,
)
from packages.nexus_core.workflows.retry import RetryPolicy

logger = logging.getLogger(__name__)
_DEFAULT_RETRY_POLICY = RetryPolicy()


@dataclass(frozen=True, slots=True)
class TaskClaimed:
    task_id: uuid.UUID
    attempt_id: uuid.UUID
    attempt_number: int
    lease_token: uuid.UUID
    lease_expires_at: datetime


@dataclass(frozen=True, slots=True)
class TaskNotClaimed:
    task_id: uuid.UUID
    reason: ClaimRejectionReason


class ClaimRejectionReason(StrEnum):
    WORKER_NOT_ACTIVE = "worker_not_active"
    TASK_NOT_FOUND = "task_not_found"
    WORKFLOW_RUN_NOT_FOUND = "workflow_run_not_found"
    WORKFLOW_RUN_TERMINAL = "workflow_run_terminal"
    NOT_QUEUED = "not_queued"


TaskClaimResult = TaskClaimed | TaskNotClaimed


class TaskFailureStatus(StrEnum):
    RETRY_WAIT = "retry_wait"
    FAILED = "failed"


async def claim_task(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    task_id: uuid.UUID,
    worker_id: uuid.UUID,
    lease_duration: timedelta,
) -> TaskClaimResult:
    lease_seconds = lease_duration.total_seconds()
    if not math.isfinite(lease_seconds) or lease_seconds <= 0:
        raise ValueError("Lease duration must be positive and finite.")

    attempt_id = uuid.uuid4()
    lease_token = uuid.uuid4()
    async with session_factory.begin() as session:
        initial_worker_status = await session.scalar(
            select(Worker.status).where(Worker.id == worker_id)
        )
        if initial_worker_status is None:
            return TaskNotClaimed(
                task_id=task_id,
                reason=ClaimRejectionReason.WORKER_NOT_ACTIVE,
            )
        if initial_worker_status != WorkerStatus.ACTIVE.value:
            return TaskNotClaimed(
                task_id=task_id,
                reason=ClaimRejectionReason.WORKER_NOT_ACTIVE,
            )

        task_run_id = await session.scalar(
            select(Task.workflow_run_id).where(Task.id == task_id)
        )
        if task_run_id is None:
            return TaskNotClaimed(
                task_id=task_id,
                reason=ClaimRejectionReason.TASK_NOT_FOUND,
            )

        run = await session.scalar(
            select(WorkflowRun)
            .where(WorkflowRun.id == task_run_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        if run is None:
            return TaskNotClaimed(
                task_id=task_id,
                reason=ClaimRejectionReason.WORKFLOW_RUN_NOT_FOUND,
            )
        if run.status not in {"pending", "running"}:
            return TaskNotClaimed(
                task_id=task_id,
                reason=ClaimRejectionReason.WORKFLOW_RUN_TERMINAL,
            )

        task = await session.scalar(
            select(Task)
            .where(
                Task.id == task_id,
                Task.workflow_run_id == task_run_id,
                Task.status == "queued",
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        if task is None:
            return TaskNotClaimed(
                task_id=task_id,
                reason=ClaimRejectionReason.NOT_QUEUED,
            )

        attempt_number = task.attempt_count + 1
        session.add(
            TaskAttempt(
                id=attempt_id,
                task_id=task_id,
                attempt_number=attempt_number,
                status="running",
                worker_id=worker_id,
                lease_token=lease_token,
                started_at=func.clock_timestamp(),
            )
        )
        await session.flush()

        if run.status == "pending":
            run.status = "running"
            run.started_at = func.clock_timestamp()

        lease_expires_at = await session.scalar(
            update(Task)
            .where(Task.id == task_id, Task.status == "queued")
            .values(
                status="running",
                queued_at=None,
                attempt_count=attempt_number,
                worker_id=worker_id,
                lease_expires_at=_lease_expiration(lease_seconds),
                started_at=func.coalesce(
                    Task.started_at,
                    func.clock_timestamp(),
                ),
                finished_at=None,
                error=None,
            )
            .returning(Task.lease_expires_at)
        )
        if lease_expires_at is None:
            raise RuntimeError("Claimed task disappeared during its transaction.")

        session.add(
            ExecutionEvent(
                workflow_run_id=run.id,
                task_id=task_id,
                worker_id=worker_id,
                event_type="task.claimed",
                event_data={
                    "task_id": str(task_id),
                    "worker_id": str(worker_id),
                    "attempt_id": str(attempt_id),
                    "attempt_number": attempt_number,
                    "lease_token": str(lease_token),
                    "lease_expires_at": lease_expires_at.isoformat(),
                },
            )
        )
        await session.flush()

    logger.info(
        "Task claimed",
        extra={
            "task_id": str(task_id),
            "worker_id": str(worker_id),
            "attempt_id": str(attempt_id),
            "attempt_number": attempt_number,
        },
    )
    return TaskClaimed(
        task_id=task_id,
        attempt_id=attempt_id,
        attempt_number=attempt_number,
        lease_token=lease_token,
        lease_expires_at=lease_expires_at,
    )


async def renew_task_lease(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    task_id: uuid.UUID,
    attempt_id: uuid.UUID,
    lease_token: uuid.UUID,
    lease_duration: timedelta,
) -> datetime | None:
    lease_seconds = lease_duration.total_seconds()
    if not math.isfinite(lease_seconds) or lease_seconds <= 0:
        raise ValueError("Lease duration must be positive and finite.")

    async with session_factory.begin() as session:
        result = await session.execute(
            update(Task)
            .where(
                Task.id == task_id,
                Task.status == "running",
                Task.lease_expires_at > func.clock_timestamp(),
                _attempt_is_current(task_id, attempt_id, lease_token),
            )
            .values(lease_expires_at=_lease_expiration(lease_seconds))
            .returning(Task.lease_expires_at)
        )
        return result.scalar_one_or_none()


async def complete_task(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    task_id: uuid.UUID,
    attempt_id: uuid.UUID,
    lease_token: uuid.UUID,
    result: Any,
) -> bool:
    normalized_result = _normalize_json_result(result)
    async with session_factory.begin() as session:
        ownership = await _lock_attempt_owner(
            session,
            task_id=task_id,
            attempt_id=attempt_id,
            lease_token=lease_token,
        )
        if ownership is None:
            return False
        run, task, attempt = ownership

        changed = await session.scalar(
            update(Task)
            .where(
                Task.id == task_id,
                Task.status == "running",
                Task.worker_id == attempt.worker_id,
                Task.lease_expires_at > func.clock_timestamp(),
                _attempt_is_current(task_id, attempt_id, lease_token),
            )
            .values(
                status="succeeded",
                output_data=normalized_result,
                finished_at=func.clock_timestamp(),
                worker_id=None,
                lease_expires_at=None,
                error=None,
            )
            .returning(Task.id)
        )
        if changed is None:
            return False

        attempt_update = await session.execute(
            update(TaskAttempt)
            .where(
                TaskAttempt.id == attempt_id,
                TaskAttempt.task_id == task_id,
                TaskAttempt.lease_token == lease_token,
                TaskAttempt.status == "running",
            )
            .values(
                status="succeeded",
                result_data=normalized_result,
                finished_at=func.clock_timestamp(),
                error=None,
            )
            .returning(TaskAttempt.id)
        )
        if attempt_update.scalar_one_or_none() is None:
            raise RuntimeError("Task attempt ownership changed during completion.")

        session.add(
            ExecutionEvent(
                workflow_run_id=run.id,
                task_id=task_id,
                worker_id=attempt.worker_id,
                event_type="task.succeeded",
                event_data={
                    "task_id": str(task_id),
                    "attempt_id": str(attempt_id),
                    "attempt_number": attempt.attempt_number,
                    "worker_id": str(attempt.worker_id),
                    "result": normalized_result,
                },
            )
        )
        await release_dependents(session, run.id, task.id)
        await finalize_run_if_complete(session, run.id)
    logger.info(
        "Task attempt completed",
        extra={
            "task_id": str(task_id),
            "attempt_id": str(attempt_id),
            "worker_id": str(attempt.worker_id),
        },
    )
    return True


async def record_task_failure(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    task_id: uuid.UUID,
    attempt_id: uuid.UUID,
    lease_token: uuid.UUID,
    failure: FailureInfo,
    retry_policy: RetryPolicy = _DEFAULT_RETRY_POLICY,
) -> TaskFailureStatus | None:
    error_message = failure.error_message.replace("\x00", "\\x00")[
        :MAX_ERROR_MESSAGE_LENGTH
    ]
    async with session_factory.begin() as session:
        ownership = await _lock_attempt_owner(
            session,
            task_id=task_id,
            attempt_id=attempt_id,
            lease_token=lease_token,
        )
        if ownership is None:
            return None
        run, task, attempt = ownership

        current_lease = await session.scalar(
            select(Task.lease_expires_at).where(
                Task.id == task_id,
                Task.status == "running",
                Task.worker_id == attempt.worker_id,
                Task.lease_expires_at > func.clock_timestamp(),
            )
        )
        if current_lease is None:
            return None

        retry = failure.retryable and attempt.attempt_number < task.max_attempts
        next_status = (
            TaskFailureStatus.RETRY_WAIT if retry else TaskFailureStatus.FAILED
        )
        task_values: dict[str, Any] = {
            "status": next_status,
            "error": error_message,
            "worker_id": None,
            "lease_expires_at": None,
            "finished_at": None if retry else func.clock_timestamp(),
        }
        if retry:
            task_values["available_at"] = func.clock_timestamp() + func.make_interval(
                0,
                0,
                0,
                0,
                0,
                0,
                retry_policy.delay_seconds(attempt.attempt_number),
            )

        task_update = await session.execute(
            update(Task)
            .where(
                Task.id == task_id,
                Task.status == "running",
                Task.worker_id == attempt.worker_id,
                Task.lease_expires_at > func.clock_timestamp(),
                _attempt_is_current(task_id, attempt_id, lease_token),
            )
            .values(**task_values)
            .returning(Task.id, Task.available_at)
        )
        updated_task = task_update.one_or_none()
        if updated_task is None:
            return None
        _, persisted_available_at = updated_task
        if retry and persisted_available_at is None:
            raise RuntimeError("Retry task update returned no available_at.")

        attempt_update = await session.execute(
            update(TaskAttempt)
            .where(
                TaskAttempt.id == attempt_id,
                TaskAttempt.task_id == task_id,
                TaskAttempt.lease_token == lease_token,
                TaskAttempt.status == "running",
            )
            .values(
                status="failed",
                error=error_message,
                finished_at=func.clock_timestamp(),
            )
            .returning(TaskAttempt.id)
        )
        if attempt_update.scalar_one_or_none() is None:
            raise RuntimeError("Task attempt ownership changed during failure.")

        event_data: dict[str, Any] = {
            "task_id": str(task_id),
            "workflow_run_id": str(run.id),
            "attempt_id": str(attempt_id),
            "attempt_number": attempt.attempt_number,
            "worker_id": str(attempt.worker_id),
            "error_type": failure.error_type,
            "error": error_message,
            "retryable": failure.retryable,
            "next_status": next_status,
        }
        if retry:
            event_data["available_at"] = persisted_available_at.isoformat()
        session.add(
            ExecutionEvent(
                workflow_run_id=run.id,
                task_id=task_id,
                worker_id=attempt.worker_id,
                event_type="task.retry_scheduled" if retry else "task.failed",
                event_data=event_data,
            )
        )
        if retry:
            task.available_at = persisted_available_at
        else:
            await cancel_descendants(session, run.id, task.id)
            await finalize_run_if_complete(session, run.id)
    logger.info(
        "Task attempt failure recorded",
        extra={
            "task_id": str(task_id),
            "attempt_id": str(attempt_id),
            "worker_id": str(attempt.worker_id),
            "status": next_status.value,
            "retryable": failure.retryable,
        },
    )
    return next_status


def _lease_expiration(seconds: float) -> ColumnElement[datetime]:
    return func.clock_timestamp() + func.make_interval(0, 0, 0, 0, 0, 0, seconds)


def _attempt_is_current(
    task_id: uuid.UUID,
    attempt_id: uuid.UUID,
    lease_token: uuid.UUID,
) -> ColumnElement[bool]:
    return exists(
        select(TaskAttempt.id).where(
            TaskAttempt.id == attempt_id,
            TaskAttempt.task_id == task_id,
            TaskAttempt.lease_token == lease_token,
            TaskAttempt.status == "running",
            TaskAttempt.worker_id == Task.worker_id,
        )
    )


async def _lock_attempt_owner(
    session: AsyncSession,
    *,
    task_id: uuid.UUID,
    attempt_id: uuid.UUID,
    lease_token: uuid.UUID,
) -> tuple[WorkflowRun, Task, TaskAttempt] | None:
    run_id = await session.scalar(
        select(Task.workflow_run_id).where(Task.id == task_id)
    )
    if run_id is None:
        return None

    run = await session.scalar(
        select(WorkflowRun)
        .where(WorkflowRun.id == run_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if run is None:
        return None

    task = await session.scalar(
        select(Task)
        .where(Task.id == task_id, Task.workflow_run_id == run_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if task is None or task.status != "running":
        return None

    attempt = await session.scalar(
        select(TaskAttempt)
        .where(
            TaskAttempt.id == attempt_id,
            TaskAttempt.task_id == task_id,
            TaskAttempt.lease_token == lease_token,
            TaskAttempt.status == "running",
            TaskAttempt.worker_id == task.worker_id,
        )
        .execution_options(populate_existing=True)
    )
    if attempt is None:
        return None
    return run, task, attempt


def _normalize_json_result(result: Any) -> Any:
    try:
        if _contains_nul(result):
            raise ResultNotSerializableError("Task result contains a NUL character.")
        serialized = json.dumps(result, allow_nan=False, ensure_ascii=False)
        serialized = serialized.encode("utf-8").decode("utf-8")
        return json.loads(serialized)
    except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
        raise ResultNotSerializableError(
            f"Task result is not valid JSON: {exc}"
        ) from exc


def _contains_nul(value: Any) -> bool:
    if isinstance(value, str):
        return "\x00" in value
    if isinstance(value, Mapping):
        return any(
            _contains_nul(key) or _contains_nul(item) for key, item in value.items()
        )
    if isinstance(value, (list, tuple)):
        return any(_contains_nul(item) for item in value)
    return False
