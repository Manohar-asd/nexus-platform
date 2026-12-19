import asyncio
import uuid
from datetime import datetime, timedelta

import pytest
from sqlalchemy import delete, func, or_, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from packages.nexus_core.config import get_settings
from packages.nexus_core.database.engine import AsyncSessionFactory, engine
from packages.nexus_core.database.models import (
    ExecutionEvent,
    OutboxEvent,
    Task,
    TaskAttempt,
    TaskDependency,
    Worker,
    Workflow,
    WorkflowRun,
    WorkflowVersion,
)
from packages.nexus_core.workers import (
    WorkerNotFoundError,
    WorkerNotReadyError,
    WorkerStatus,
    heartbeat_worker,
    register_worker,
    transition_worker_status,
)
from packages.nexus_core.workflows import (
    ClaimRejectionReason,
    NonRetryableError,
    TaskClaimed,
    TaskFailureStatus,
    TaskNotClaimed,
    claim_task,
    classify_exception,
    complete_task,
    record_task_failure,
    renew_task_lease,
)
from packages.nexus_core.workflows import execution as workflow_execution
from packages.nexus_core.workflows.scheduler import claim_ready_tasks


def _session_factory(db_session: AsyncSession) -> async_sessionmaker[AsyncSession]:
    assert db_session.bind is not None
    return async_sessionmaker(
        bind=db_session.bind,
        expire_on_commit=False,
        join_transaction_mode="create_savepoint",
    )


async def _seed_task(
    session: AsyncSession,
    *,
    task_status: str = "queued",
    run_status: str = "pending",
    worker_status: str = "active",
    attempt_count: int = 0,
    max_attempts: int = 3,
    available_at: datetime | None = None,
) -> tuple[Workflow, WorkflowVersion, WorkflowRun, Task, Worker]:
    workflow = Workflow(name=f"day11a-{uuid.uuid4()}")
    session.add(workflow)
    await session.flush()

    version = WorkflowVersion(
        workflow_id=workflow.id,
        version_number=1,
        definition={"tasks": []},
    )
    session.add(version)
    await session.flush()
    run = WorkflowRun(
        workflow_version_id=version.id,
        input_data={},
        status=run_status,
    )
    session.add(run)
    await session.flush()

    task_kwargs: dict[str, object] = {
        "workflow_run_id": run.id,
        "task_key": f"task-{uuid.uuid4()}",
        "task_type": "integration_test",
        "input_data": {},
        "status": task_status,
        "attempt_count": attempt_count,
        "max_attempts": max_attempts,
    }
    if available_at is not None:
        task_kwargs["available_at"] = available_at
    if task_status == "queued":
        queued_at = await session.scalar(select(func.clock_timestamp()))
        assert queued_at is not None
        task_kwargs["queued_at"] = queued_at
    task = Task(**task_kwargs)
    worker = Worker(
        name=f"worker-{uuid.uuid4()}",
        hostname="integration-test",
        status=worker_status,
    )
    session.add_all([task, worker])
    await session.flush()
    return workflow, version, run, task, worker


@pytest.mark.asyncio
async def test_worker_registration_heartbeat_and_lifecycle(
    db_session: AsyncSession,
) -> None:
    factory = _session_factory(db_session)

    worker_id = await register_worker(
        factory,
        name="  Test worker  ",
        hostname="  test-host  ",
    )
    worker = await db_session.get(Worker, worker_id)
    assert worker is not None
    assert worker.name == "Test worker"
    assert worker.hostname == "test-host"
    assert worker.status == WorkerStatus.ACTIVE.value
    assert worker.last_heartbeat_at is not None

    registered_event = await db_session.scalar(
        select(ExecutionEvent).where(
            ExecutionEvent.worker_id == worker_id,
            ExecutionEvent.event_type == "worker.registered",
        )
    )
    assert registered_event is not None
    assert registered_event.workflow_run_id is None
    assert registered_event.task_id is None
    assert {"worker_id"} <= registered_event.event_data.keys()
    assert set(registered_event.event_data) == {
        "worker_id",
        "name",
        "hostname",
        "status",
    }
    assert registered_event.event_data == {
        "worker_id": str(worker_id),
        "name": "Test worker",
        "hostname": "test-host",
        "status": "active",
    }

    first_heartbeat = worker.last_heartbeat_at
    heartbeat_at = await heartbeat_worker(factory, worker_id=worker_id)
    assert heartbeat_at >= first_heartbeat

    await transition_worker_status(
        factory,
        worker_id=worker_id,
        status=WorkerStatus.DRAINING,
    )
    with pytest.raises(WorkerNotReadyError):
        await heartbeat_worker(factory, worker_id=worker_id)

    await transition_worker_status(
        factory,
        worker_id=worker_id,
        status=WorkerStatus.OFFLINE,
    )
    await db_session.refresh(worker)
    offline_heartbeat = worker.last_heartbeat_at
    with pytest.raises(WorkerNotReadyError):
        await heartbeat_worker(factory, worker_id=worker_id)
    await db_session.refresh(worker)
    assert worker.status == WorkerStatus.OFFLINE.value
    assert worker.last_heartbeat_at == offline_heartbeat

    replacement_id = await register_worker(
        factory,
        name="Replacement worker",
        hostname="replacement-host",
    )
    assert replacement_id != worker_id
    await db_session.refresh(worker)
    assert worker.status == WorkerStatus.OFFLINE.value

    with pytest.raises(WorkerNotFoundError):
        await transition_worker_status(
            factory,
            worker_id=uuid.uuid4(),
            status=WorkerStatus.ACTIVE,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("initial_status", "target_status", "allowed"),
    [
        (WorkerStatus.ACTIVE, WorkerStatus.ACTIVE, False),
        (WorkerStatus.ACTIVE, WorkerStatus.DRAINING, True),
        (WorkerStatus.ACTIVE, WorkerStatus.OFFLINE, True),
        (WorkerStatus.DRAINING, WorkerStatus.ACTIVE, False),
        (WorkerStatus.DRAINING, WorkerStatus.DRAINING, False),
        (WorkerStatus.DRAINING, WorkerStatus.OFFLINE, True),
        (WorkerStatus.OFFLINE, WorkerStatus.ACTIVE, False),
        (WorkerStatus.OFFLINE, WorkerStatus.DRAINING, False),
        (WorkerStatus.OFFLINE, WorkerStatus.OFFLINE, False),
    ],
)
async def test_worker_status_transition_matrix(
    db_session: AsyncSession,
    initial_status: WorkerStatus,
    target_status: WorkerStatus,
    allowed: bool,
) -> None:
    factory = _session_factory(db_session)
    worker = Worker(
        name=f"transition-{uuid.uuid4()}",
        hostname="integration-test",
        status=initial_status.value,
    )
    db_session.add(worker)
    await db_session.flush()

    if allowed:
        await transition_worker_status(
            factory,
            worker_id=worker.id,
            status=target_status,
        )
        await db_session.refresh(worker)
        assert worker.status == target_status.value
    else:
        with pytest.raises(WorkerNotReadyError):
            await transition_worker_status(
                factory,
                worker_id=worker.id,
                status=target_status,
            )
        await db_session.refresh(worker)
        assert worker.status == initial_status.value


@pytest.mark.asyncio
async def test_claim_task_creates_one_attempt_and_is_idempotent(
    db_session: AsyncSession,
) -> None:
    factory = _session_factory(db_session)
    _, _, run, task, worker = await _seed_task(db_session)

    claim = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(claim, TaskClaimed)
    assert claim.attempt_number == 1
    assert claim.lease_token is not None
    assert claim.lease_expires_at is not None

    await db_session.refresh(task)
    await db_session.refresh(run)
    attempt = await db_session.get(TaskAttempt, claim.attempt_id)
    assert attempt is not None
    assert task.status == "running"
    assert task.queued_at is None
    assert task.attempt_count == 1
    assert task.worker_id == worker.id
    assert task.lease_expires_at == claim.lease_expires_at
    assert attempt.status == "running"
    assert attempt.worker_id == worker.id
    assert attempt.lease_token == claim.lease_token
    assert run.status == "running"
    assert run.started_at is not None
    claimed_event = await db_session.scalar(
        select(ExecutionEvent).where(
            ExecutionEvent.task_id == task.id,
            ExecutionEvent.event_type == "task.claimed",
        )
    )
    assert claimed_event is not None
    assert {
        "task_id",
        "attempt_id",
        "attempt_number",
        "worker_id",
    } <= claimed_event.event_data.keys()
    assert set(claimed_event.event_data) == {
        "task_id",
        "worker_id",
        "attempt_id",
        "attempt_number",
        "lease_token",
        "lease_expires_at",
    }
    assert claimed_event.event_data["task_id"] == str(task.id)
    assert claimed_event.event_data["worker_id"] == str(worker.id)
    assert claimed_event.event_data["attempt_id"] == str(attempt.id)
    assert claimed_event.event_data["attempt_number"] == attempt.attempt_number

    duplicate = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(duplicate, TaskNotClaimed)
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(TaskAttempt)
            .where(TaskAttempt.task_id == task.id)
        )
        == 1
    )
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.task_id == task.id,
                ExecutionEvent.event_type == "task.claimed",
            )
        )
        == 1
    )


@pytest.mark.asyncio
async def test_claim_task_rejects_inactive_worker_and_non_queued_task(
    db_session: AsyncSession,
) -> None:
    factory = _session_factory(db_session)
    _, _, _, inactive_task, inactive_worker = await _seed_task(
        db_session,
        worker_status="draining",
    )
    inactive_result = await claim_task(
        factory,
        task_id=inactive_task.id,
        worker_id=inactive_worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(inactive_result, TaskNotClaimed)
    assert inactive_result.reason == "worker_not_active"

    _, _, _, ready_task, ready_worker = await _seed_task(
        db_session,
        task_status="ready",
    )
    not_queued_result = await claim_task(
        factory,
        task_id=ready_task.id,
        worker_id=ready_worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(not_queued_result, TaskNotClaimed)
    assert not_queued_result.reason == "not_queued"

    _, _, _, terminal_task, terminal_worker = await _seed_task(
        db_session,
        run_status="succeeded",
    )
    terminal_result = await claim_task(
        factory,
        task_id=terminal_task.id,
        worker_id=terminal_worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(terminal_result, TaskNotClaimed)
    assert terminal_result.reason == ClaimRejectionReason.WORKFLOW_RUN_TERMINAL

    missing_task_result = await claim_task(
        factory,
        task_id=uuid.uuid4(),
        worker_id=ready_worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(missing_task_result, TaskNotClaimed)
    assert missing_task_result.reason == "task_not_found"

    assert await db_session.scalar(select(func.count()).select_from(TaskAttempt)) == 0


@pytest.mark.asyncio
async def test_unknown_worker_rejects_before_task_lookup(
    db_session: AsyncSession,
) -> None:
    factory = _session_factory(db_session)
    _, _, _, task, _ = await _seed_task(db_session)
    unknown_worker_id = uuid.uuid4()

    unknown_worker = await claim_task(
        factory,
        task_id=task.id,
        worker_id=unknown_worker_id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(unknown_worker, TaskNotClaimed)
    assert unknown_worker.reason == "worker_not_active"

    unknown_worker_and_task = await claim_task(
        factory,
        task_id=uuid.uuid4(),
        worker_id=unknown_worker_id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(unknown_worker_and_task, TaskNotClaimed)
    assert unknown_worker_and_task.reason == "worker_not_active"


@pytest.mark.asyncio
async def test_claims_future_dated_queued_task_in_invariant_violation_scenario(
    db_session: AsyncSession,
) -> None:
    """Pin claim semantics; production must not queue a future-dated task."""
    factory = _session_factory(db_session)
    _, _, _, task, worker = await _seed_task(db_session)
    future_at = await db_session.scalar(
        select(func.clock_timestamp() + func.make_interval(0, 0, 0, 0, 0, 0, 60))
    )
    assert future_at is not None
    await db_session.execute(
        update(Task).where(Task.id == task.id).values(available_at=future_at)
    )
    await db_session.flush()

    result = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )

    assert isinstance(result, TaskClaimed)
    await db_session.refresh(task)
    assert task.status == "running"
    assert task.queued_at is None


@pytest.mark.asyncio
async def test_claim_task_rolls_back_task_attempt_and_event_together(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _session_factory(db_session)
    _, _, _, task, worker = await _seed_task(db_session)
    original_event = workflow_execution.ExecutionEvent

    def too_long_event_type(**kwargs: object) -> ExecutionEvent:
        kwargs["event_type"] = "x" * 101
        return original_event(**kwargs)

    monkeypatch.setattr(
        workflow_execution,
        "ExecutionEvent",
        too_long_event_type,
    )

    with pytest.raises(DBAPIError):
        await claim_task(
            factory,
            task_id=task.id,
            worker_id=worker.id,
            lease_duration=timedelta(seconds=30),
        )

    await db_session.refresh(task)
    assert task.status == "queued"
    assert task.attempt_count == 0
    assert await db_session.scalar(select(func.count()).select_from(TaskAttempt)) == 0
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(ExecutionEvent.task_id == task.id)
        )
        == 0
    )


@pytest.mark.asyncio
async def test_renew_task_lease_requires_current_attempt_and_token(
    db_session: AsyncSession,
) -> None:
    factory = _session_factory(db_session)
    _, _, _, task, worker = await _seed_task(db_session)
    claim = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(claim, TaskClaimed)

    wrong_token = await renew_task_lease(
        factory,
        task_id=task.id,
        attempt_id=claim.attempt_id,
        lease_token=uuid.uuid4(),
        lease_duration=timedelta(seconds=60),
    )
    assert wrong_token is None

    renewed_expiry = await renew_task_lease(
        factory,
        task_id=task.id,
        attempt_id=claim.attempt_id,
        lease_token=claim.lease_token,
        lease_duration=timedelta(seconds=60),
    )
    assert renewed_expiry is not None
    assert renewed_expiry > claim.lease_expires_at
    await db_session.refresh(task)
    assert task.lease_expires_at == renewed_expiry


@pytest.mark.asyncio
async def test_expired_lease_rejects_renew_complete_and_failure(
    db_session: AsyncSession,
) -> None:
    factory = _session_factory(db_session)
    _, _, _, task, worker = await _seed_task(db_session)
    claim = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(claim, TaskClaimed)

    await db_session.execute(
        update(Task)
        .where(Task.id == task.id)
        .values(
            lease_expires_at=func.clock_timestamp()
            - func.make_interval(0, 0, 0, 0, 0, 0, 1)
        )
    )
    await db_session.flush()

    assert (
        await renew_task_lease(
            factory,
            task_id=task.id,
            attempt_id=claim.attempt_id,
            lease_token=claim.lease_token,
            lease_duration=timedelta(seconds=30),
        )
        is None
    )
    assert not await complete_task(
        factory,
        task_id=task.id,
        attempt_id=claim.attempt_id,
        lease_token=claim.lease_token,
        result={"ok": True},
    )
    assert (
        await record_task_failure(
            factory,
            task_id=task.id,
            attempt_id=claim.attempt_id,
            lease_token=claim.lease_token,
            failure=classify_exception(RuntimeError("expired")),
        )
        is None
    )
    await db_session.refresh(task)
    assert task.status == "running"
    assert (
        await db_session.scalar(
            select(TaskAttempt.status).where(TaskAttempt.id == claim.attempt_id)
        )
        == "running"
    )


@pytest.mark.asyncio
async def test_complete_task_persists_result_and_rejects_duplicate(
    db_session: AsyncSession,
) -> None:
    factory = _session_factory(db_session)
    _, _, _, task, worker = await _seed_task(db_session)
    claim = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(claim, TaskClaimed)
    result = {"items": [1, "two"], "ok": True}

    assert await complete_task(
        factory,
        task_id=task.id,
        attempt_id=claim.attempt_id,
        lease_token=claim.lease_token,
        result=result,
    )
    assert not await complete_task(
        factory,
        task_id=task.id,
        attempt_id=claim.attempt_id,
        lease_token=claim.lease_token,
        result=result,
    )

    await db_session.refresh(task)
    attempt = await db_session.get(TaskAttempt, claim.attempt_id)
    assert attempt is not None
    assert task.status == "succeeded"
    assert task.output_data == result
    assert task.worker_id is None
    assert task.lease_expires_at is None
    assert task.finished_at is not None
    assert attempt.status == "succeeded"
    assert attempt.result_data == result
    assert attempt.finished_at is not None
    succeeded_event = await db_session.scalar(
        select(ExecutionEvent).where(
            ExecutionEvent.task_id == task.id,
            ExecutionEvent.event_type == "task.succeeded",
        )
    )
    assert succeeded_event is not None
    assert {
        "task_id",
        "attempt_id",
        "attempt_number",
        "worker_id",
    } <= succeeded_event.event_data.keys()
    assert set(succeeded_event.event_data) == {
        "task_id",
        "attempt_id",
        "attempt_number",
        "worker_id",
        "result",
    }
    assert succeeded_event.event_data["worker_id"] == str(worker.id)
    assert succeeded_event.event_data["attempt_id"] == str(attempt.id)
    assert succeeded_event.event_data["attempt_number"] == attempt.attempt_number
    assert succeeded_event.event_data["result"] == result
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.task_id == task.id,
                ExecutionEvent.event_type == "task.succeeded",
            )
        )
        == 1
    )
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.task_id == task.id,
                ExecutionEvent.event_type == "task.completed",
            )
        )
        == 0
    )


@pytest.mark.asyncio
async def test_complete_task_rejects_wrong_attempt_id_and_lease_token(
    db_session: AsyncSession,
) -> None:
    factory = _session_factory(db_session)
    _, _, _, task, worker = await _seed_task(db_session)
    claim = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(claim, TaskClaimed)
    await db_session.refresh(task)
    task_state_before = (
        task.status,
        task.attempt_count,
        task.worker_id,
        task.lease_expires_at,
        task.available_at,
        task.finished_at,
        task.error,
        task.output_data,
    )
    event_count_before = await db_session.scalar(
        select(func.count())
        .select_from(ExecutionEvent)
        .where(ExecutionEvent.task_id == task.id)
    )

    for attempt_id, lease_token in (
        (claim.attempt_id, uuid.uuid4()),
        (uuid.uuid4(), claim.lease_token),
    ):
        assert not await complete_task(
            factory,
            task_id=task.id,
            attempt_id=attempt_id,
            lease_token=lease_token,
            result={"should_not_complete": True},
        )
        await db_session.refresh(task)
        assert (
            task.status,
            task.attempt_count,
            task.worker_id,
            task.lease_expires_at,
            task.available_at,
            task.finished_at,
            task.error,
            task.output_data,
        ) == task_state_before
        assert (
            await db_session.scalar(
                select(TaskAttempt.status).where(TaskAttempt.id == claim.attempt_id)
            )
            == "running"
        )

    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.task_id == task.id,
                ExecutionEvent.event_type == "task.succeeded",
            )
        )
        == 0
    )
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(ExecutionEvent.task_id == task.id)
        )
        == event_count_before
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid_result",
    [
        {"number": float("nan")},
        {"nested": ["has\x00nul"]},
        {"unpaired_surrogate": "\ud800"},
    ],
)
async def test_complete_task_rejects_jsonb_invalid_result_before_writing(
    db_session: AsyncSession,
    invalid_result: object,
) -> None:
    factory = _session_factory(db_session)
    _, _, _, task, worker = await _seed_task(db_session)
    claim = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(claim, TaskClaimed)

    with pytest.raises(workflow_execution.ResultNotSerializableError):
        await complete_task(
            factory,
            task_id=task.id,
            attempt_id=claim.attempt_id,
            lease_token=claim.lease_token,
            result=invalid_result,
        )

    await db_session.refresh(task)
    assert task.status == "running"
    assert task.output_data is None
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.task_id == task.id,
                ExecutionEvent.event_type == "task.succeeded",
            )
        )
        == 0
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("retryable", "attempt_count", "expected_status", "expected_event"),
    [
        (True, 0, TaskFailureStatus.RETRY_WAIT, "task.retry_scheduled"),
        (False, 0, TaskFailureStatus.FAILED, "task.failed"),
        (True, 2, TaskFailureStatus.FAILED, "task.failed"),
    ],
)
async def test_record_task_failure_applies_retry_policy_atomically(
    db_session: AsyncSession,
    retryable: bool,
    attempt_count: int,
    expected_status: TaskFailureStatus,
    expected_event: str,
) -> None:
    factory = _session_factory(db_session)
    _, _, run, task, worker = await _seed_task(
        db_session,
        attempt_count=attempt_count,
        max_attempts=3,
    )
    dependent_task: Task | None = None
    if retryable and attempt_count == 0:
        dependent_task = Task(
            workflow_run_id=run.id,
            task_key=f"dependent-{uuid.uuid4()}",
            task_type="integration_test",
            input_data={},
            status="pending",
        )
        db_session.add(dependent_task)
        await db_session.flush()
        db_session.add(
            TaskDependency(
                task_id=dependent_task.id,
                depends_on_task_id=task.id,
            )
        )
        await db_session.flush()

    claim = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(claim, TaskClaimed)
    failure_exception = (
        RuntimeError("failure\x00" + "x" * 3_000)
        if retryable
        else NonRetryableError("failure\x00" + "x" * 3_000)
    )
    failure = classify_exception(failure_exception)
    assert failure.retryable is retryable

    timestamp_before = await db_session.scalar(text("SELECT clock_timestamp()"))
    assert timestamp_before is not None
    status = await record_task_failure(
        factory,
        task_id=task.id,
        attempt_id=claim.attempt_id,
        lease_token=claim.lease_token,
        failure=failure,
    )
    timestamp_after = await db_session.scalar(text("SELECT clock_timestamp()"))
    assert timestamp_after is not None
    assert status == expected_status

    await db_session.refresh(task)
    if expected_status == TaskFailureStatus.RETRY_WAIT:
        assert (task.available_at - timestamp_before).total_seconds() == pytest.approx(
            5.0,
            abs=1.0,
        )
        assert task.available_at > timestamp_after
        await db_session.refresh(run)
        assert run.status == "running"
        assert dependent_task is not None
        await db_session.refresh(dependent_task)
        assert dependent_task.status == "pending"
    attempt = await db_session.get(TaskAttempt, claim.attempt_id)
    assert attempt is not None
    assert task.status == expected_status
    assert task.worker_id is None
    assert task.lease_expires_at is None
    assert task.error is not None
    assert len(task.error) == 2_000
    assert "\\x00" in task.error
    assert attempt.status == "failed"
    assert attempt.error == task.error
    assert attempt.finished_at is not None
    assert (task.finished_at is None) is (expected_status == "retry_wait")
    failure_event = await db_session.scalar(
        select(ExecutionEvent).where(
            ExecutionEvent.task_id == task.id,
            ExecutionEvent.event_type == expected_event,
        )
    )
    assert failure_event is not None
    assert {
        "task_id",
        "attempt_id",
        "attempt_number",
        "worker_id",
        "error_type",
        "retryable",
    } <= failure_event.event_data.keys()
    expected_event_keys = {
        "task_id",
        "workflow_run_id",
        "attempt_id",
        "attempt_number",
        "worker_id",
        "error_type",
        "error",
        "retryable",
        "next_status",
    }
    if expected_status == TaskFailureStatus.RETRY_WAIT:
        expected_event_keys.add("available_at")
    assert set(failure_event.event_data) == expected_event_keys
    assert failure_event.event_data["task_id"] == str(task.id)
    assert failure_event.event_data["workflow_run_id"] == str(run.id)
    assert failure_event.event_data["attempt_id"] == str(attempt.id)
    assert failure_event.event_data["attempt_number"] == attempt.attempt_number
    assert failure_event.event_data["worker_id"] == str(worker.id)
    assert failure_event.event_data["error_type"] == type(failure_exception).__name__
    assert failure_event.event_data["retryable"] is failure.retryable
    assert failure_event.event_data["error"] == task.error
    assert failure_event.event_data["next_status"] == expected_status.value
    if expected_status == TaskFailureStatus.RETRY_WAIT:
        assert failure_event.event_data["available_at"] == task.available_at.isoformat()
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.task_id == task.id,
                ExecutionEvent.event_type == expected_event,
            )
        )
        == 1
    )


@pytest.mark.asyncio
async def test_second_retry_attempt_uses_ten_second_backoff(
    db_session: AsyncSession,
) -> None:
    factory = _session_factory(db_session)
    _, _, run, task, worker = await _seed_task(
        db_session,
        attempt_count=1,
        max_attempts=3,
    )
    dependent_task = Task(
        workflow_run_id=run.id,
        task_key=f"retry-dependent-{uuid.uuid4()}",
        task_type="integration_test",
        input_data={},
        status="pending",
    )
    db_session.add(dependent_task)
    await db_session.flush()
    db_session.add(
        TaskDependency(
            task_id=dependent_task.id,
            depends_on_task_id=task.id,
        )
    )
    await db_session.flush()

    claim = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(claim, TaskClaimed)
    assert claim.attempt_number == 2
    timestamp_before = await db_session.scalar(text("SELECT clock_timestamp()"))
    assert timestamp_before is not None

    status = await record_task_failure(
        factory,
        task_id=task.id,
        attempt_id=claim.attempt_id,
        lease_token=claim.lease_token,
        failure=classify_exception(RuntimeError("retry attempt two")),
    )

    timestamp_after = await db_session.scalar(text("SELECT clock_timestamp()"))
    assert timestamp_after is not None
    await db_session.refresh(task)
    await db_session.refresh(run)
    await db_session.refresh(dependent_task)
    attempt = await db_session.get(TaskAttempt, claim.attempt_id)
    assert attempt is not None
    assert status == TaskFailureStatus.RETRY_WAIT
    assert task.status == "retry_wait"
    assert attempt.status == "failed"
    assert (task.available_at - timestamp_before).total_seconds() == pytest.approx(
        10.0,
        abs=1.0,
    )
    assert task.available_at > timestamp_after
    assert run.status == "running"
    assert dependent_task.status == "pending"


@pytest.mark.asyncio
async def test_terminal_failure_cancels_descendants_and_finalizes_run(
    db_session: AsyncSession,
) -> None:
    factory = _session_factory(db_session)
    _, _, run, task, worker = await _seed_task(db_session)
    dependent_task = Task(
        workflow_run_id=run.id,
        task_key=f"failure-dependent-{uuid.uuid4()}",
        task_type="integration_test",
        input_data={},
        status="pending",
    )
    db_session.add(dependent_task)
    await db_session.flush()
    db_session.add(
        TaskDependency(
            task_id=dependent_task.id,
            depends_on_task_id=task.id,
        )
    )
    await db_session.flush()

    claim = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(claim, TaskClaimed)
    status = await record_task_failure(
        factory,
        task_id=task.id,
        attempt_id=claim.attempt_id,
        lease_token=claim.lease_token,
        failure=classify_exception(NonRetryableError("terminal failure")),
    )

    assert status == TaskFailureStatus.FAILED
    await db_session.refresh(task)
    await db_session.refresh(dependent_task)
    await db_session.refresh(run)
    assert task.status == "failed"
    assert dependent_task.status == "cancelled"
    assert dependent_task.finished_at is not None
    assert dependent_task.worker_id is None
    assert dependent_task.lease_expires_at is None
    assert run.status == "failed"
    failed_event = await db_session.scalar(
        select(ExecutionEvent).where(
            ExecutionEvent.task_id == task.id,
            ExecutionEvent.event_type == "task.failed",
        )
    )
    cancelled_event = await db_session.scalar(
        select(ExecutionEvent).where(
            ExecutionEvent.task_id == dependent_task.id,
            ExecutionEvent.event_type == "task.cancelled",
        )
    )
    assert failed_event is not None
    assert set(failed_event.event_data) == {
        "task_id",
        "workflow_run_id",
        "attempt_id",
        "attempt_number",
        "worker_id",
        "error_type",
        "error",
        "retryable",
        "next_status",
    }
    assert cancelled_event is not None
    assert cancelled_event.event_data == {
        "task_id": str(dependent_task.id),
        "workflow_run_id": str(run.id),
        "reason": "upstream_failed",
        "upstream_task_id": str(task.id),
    }
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(OutboxEvent)
            .where(OutboxEvent.aggregate_id == dependent_task.id)
        )
        == 0
    )


@pytest.mark.asyncio
async def test_complete_task_releases_dependency_and_finalizes_after_last_task(
    db_session: AsyncSession,
) -> None:
    factory = _session_factory(db_session)
    _, _, run, task, worker = await _seed_task(db_session)
    dependent_task = Task(
        workflow_run_id=run.id,
        task_key=f"completion-dependent-{uuid.uuid4()}",
        task_type="integration_test",
        input_data={"child": True},
        status="pending",
    )
    db_session.add(dependent_task)
    await db_session.flush()
    db_session.add(
        TaskDependency(
            task_id=dependent_task.id,
            depends_on_task_id=task.id,
        )
    )
    await db_session.flush()

    claim = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(claim, TaskClaimed)
    assert await complete_task(
        factory,
        task_id=task.id,
        attempt_id=claim.attempt_id,
        lease_token=claim.lease_token,
        result={"complete": True},
    )
    await db_session.refresh(dependent_task)
    await db_session.refresh(run)
    assert dependent_task.status == "ready"
    assert run.status == "running"
    ready_event = await db_session.scalar(
        select(ExecutionEvent).where(
            ExecutionEvent.task_id == dependent_task.id,
            ExecutionEvent.event_type == "task.ready",
        )
    )
    ready_outbox = await db_session.scalar(
        select(OutboxEvent).where(
            OutboxEvent.aggregate_id == dependent_task.id,
            OutboxEvent.event_type == "task.ready",
        )
    )
    expected_ready_payload = {
        "task_id": str(dependent_task.id),
        "workflow_run_id": str(run.id),
        "task_key": dependent_task.task_key,
        "task_type": dependent_task.task_type,
        "input_data": dependent_task.input_data,
    }
    assert ready_event is not None
    assert ready_event.event_data == expected_ready_payload
    assert ready_outbox is not None
    assert ready_outbox.payload == expected_ready_payload

    queued = await claim_ready_tasks(db_session)
    assert [queued_task.id for queued_task in queued] == [dependent_task.id]
    child_claim = await claim_task(
        factory,
        task_id=dependent_task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(child_claim, TaskClaimed)
    assert await complete_task(
        factory,
        task_id=dependent_task.id,
        attempt_id=child_claim.attempt_id,
        lease_token=child_claim.lease_token,
        result={"child_complete": True},
    )
    await db_session.refresh(run)
    assert run.status == "succeeded"
    assert run.finished_at is not None


@pytest.mark.asyncio
async def test_complete_task_rolls_back_lifecycle_failure_atomically(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _session_factory(db_session)
    _, _, _, task, worker = await _seed_task(db_session)
    claim = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(claim, TaskClaimed)

    def fail_release(*_args: object, **_kwargs: object) -> list[uuid.UUID]:
        raise RuntimeError("injected dependency release failure")

    monkeypatch.setattr(workflow_execution, "release_dependents", fail_release)
    with pytest.raises(RuntimeError, match="injected dependency release failure"):
        await complete_task(
            factory,
            task_id=task.id,
            attempt_id=claim.attempt_id,
            lease_token=claim.lease_token,
            result={"must_rollback": True},
        )

    await db_session.refresh(task)
    attempt = await db_session.get(TaskAttempt, claim.attempt_id)
    assert attempt is not None
    assert task.status == "running"
    assert task.output_data is None
    assert attempt.status == "running"
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.task_id == task.id,
                ExecutionEvent.event_type == "task.succeeded",
            )
        )
        == 0
    )


@pytest.mark.asyncio
async def test_record_failure_rolls_back_lifecycle_failure_atomically(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _session_factory(db_session)
    _, _, run, task, worker = await _seed_task(db_session)
    dependent_task = Task(
        workflow_run_id=run.id,
        task_key=f"atomicity-dependent-{uuid.uuid4()}",
        task_type="integration_test",
        input_data={},
        status="pending",
    )
    db_session.add(dependent_task)
    await db_session.flush()
    db_session.add(
        TaskDependency(
            task_id=dependent_task.id,
            depends_on_task_id=task.id,
        )
    )
    await db_session.flush()

    claim = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(claim, TaskClaimed)

    def fail_cancellation(*_args: object, **_kwargs: object) -> list[uuid.UUID]:
        raise RuntimeError("injected descendant cancellation failure")

    monkeypatch.setattr(workflow_execution, "cancel_descendants", fail_cancellation)
    with pytest.raises(RuntimeError, match="injected descendant cancellation failure"):
        await record_task_failure(
            factory,
            task_id=task.id,
            attempt_id=claim.attempt_id,
            lease_token=claim.lease_token,
            failure=classify_exception(NonRetryableError("must rollback")),
        )

    await db_session.refresh(task)
    await db_session.refresh(dependent_task)
    await db_session.refresh(run)
    attempt = await db_session.get(TaskAttempt, claim.attempt_id)
    assert attempt is not None
    assert task.status == "running"
    assert dependent_task.status == "pending"
    assert run.status == "running"
    assert attempt.status == "running"
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.task_id.in_([task.id, dependent_task.id]),
                ExecutionEvent.event_type.in_(("task.failed", "task.cancelled")),
            )
        )
        == 0
    )


@pytest.mark.asyncio
async def test_failure_rejects_wrong_attempt_id_and_lease_token(
    db_session: AsyncSession,
) -> None:
    factory = _session_factory(db_session)
    _, _, _, task, worker = await _seed_task(db_session)
    claim = await claim_task(
        factory,
        task_id=task.id,
        worker_id=worker.id,
        lease_duration=timedelta(seconds=30),
    )
    assert isinstance(claim, TaskClaimed)
    failure = classify_exception(RuntimeError("invalid ownership"))
    await db_session.refresh(task)
    task_state_before = (
        task.status,
        task.attempt_count,
        task.worker_id,
        task.lease_expires_at,
        task.available_at,
        task.finished_at,
        task.error,
        task.output_data,
    )
    event_count_before = await db_session.scalar(
        select(func.count())
        .select_from(ExecutionEvent)
        .where(ExecutionEvent.task_id == task.id)
    )

    for attempt_id, lease_token in (
        (claim.attempt_id, uuid.uuid4()),
        (uuid.uuid4(), claim.lease_token),
    ):
        assert (
            await record_task_failure(
                factory,
                task_id=task.id,
                attempt_id=attempt_id,
                lease_token=lease_token,
                failure=failure,
            )
            is None
        )
        await db_session.refresh(task)
        assert (
            task.status,
            task.attempt_count,
            task.worker_id,
            task.lease_expires_at,
            task.available_at,
            task.finished_at,
            task.error,
            task.output_data,
        ) == task_state_before
        assert (
            await db_session.scalar(
                select(TaskAttempt.status).where(TaskAttempt.id == claim.attempt_id)
            )
            == "running"
        )

    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.task_id == task.id,
                ExecutionEvent.event_type.in_(("task.retry_scheduled", "task.failed")),
            )
        )
        == 0
    )
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(ExecutionEvent.task_id == task.id)
        )
        == event_count_before
    )


async def _set_application_name(connection: AsyncConnection, name: str) -> None:
    await connection.execute(
        text("SELECT set_config('application_name', :app_name, false)"),
        {"app_name": name},
    )


async def _blocking_pair(
    connection: AsyncConnection,
    *,
    waiting_app: str,
    blocking_app: str,
) -> tuple[int, int] | None:
    result = await connection.execute(
        text(
            """
            SELECT waiting.pid, blocker.pid
            FROM pg_stat_activity AS waiting
            JOIN LATERAL unnest(pg_blocking_pids(waiting.pid))
                AS blocked(blocker_pid) ON TRUE
            JOIN pg_stat_activity AS blocker
                ON blocker.pid = blocked.blocker_pid
            WHERE waiting.application_name = :waiting_app
              AND blocker.application_name = :blocking_app
            """
        ),
        {"waiting_app": waiting_app, "blocking_app": blocking_app},
    )
    row = result.one_or_none()
    return None if row is None else (row[0], row[1])


async def _wait_until_blocked(
    observer: AsyncConnection,
    *,
    waiting_apps: tuple[str, ...],
    blocking_app: str,
) -> dict[str, tuple[int, int]]:
    deadline = asyncio.get_running_loop().time() + 8
    blocked: dict[str, tuple[int, int]] = {}
    while asyncio.get_running_loop().time() < deadline:
        for waiting_app in waiting_apps:
            pair = await _blocking_pair(
                observer,
                waiting_app=waiting_app,
                blocking_app=blocking_app,
            )
            if pair is not None:
                blocked[waiting_app] = pair
        if len(blocked) == len(waiting_apps):
            return blocked
        await asyncio.sleep(0.02)
    raise AssertionError(f"Expected sessions to block; observed {blocked}.")


async def _wait_until_blocked_by_any_session(
    observer: AsyncConnection,
    *,
    waiting_apps: tuple[str, ...],
) -> dict[str, tuple[int, int, str]]:
    deadline = asyncio.get_running_loop().time() + 8
    blocked: dict[str, tuple[int, int, str]] = {}
    while asyncio.get_running_loop().time() < deadline:
        for waiting_app in waiting_apps:
            result = await observer.execute(
                text(
                    """
                    SELECT waiting.pid, blocker.pid, blocker.application_name
                    FROM pg_stat_activity AS waiting
                    JOIN LATERAL unnest(pg_blocking_pids(waiting.pid))
                        AS blocked(blocker_pid) ON TRUE
                    JOIN pg_stat_activity AS blocker
                        ON blocker.pid = blocked.blocker_pid
                    WHERE waiting.application_name = :waiting_app
                    LIMIT 1
                    """
                ),
                {"waiting_app": waiting_app},
            )
            row = result.one_or_none()
            if row is not None:
                blocked[waiting_app] = (row[0], row[1], row[2])
        if len(blocked) == len(waiting_apps):
            return blocked
        await asyncio.sleep(0.02)
    raise AssertionError(f"Expected sessions to block; observed {blocked}.")


async def _cleanup_committed_task(
    *,
    workflow_id: uuid.UUID,
    version_id: uuid.UUID,
    run_id: uuid.UUID,
    task_id: uuid.UUID,
    worker_id: uuid.UUID,
    additional_task_ids: tuple[uuid.UUID, ...] = (),
) -> None:
    task_ids = (task_id, *additional_task_ids)
    async with AsyncSessionFactory.begin() as session:
        await session.execute(
            delete(ExecutionEvent).where(
                or_(
                    ExecutionEvent.task_id.in_(task_ids),
                    ExecutionEvent.worker_id == worker_id,
                    ExecutionEvent.event_data["worker_id"].as_string()
                    == str(worker_id),
                )
            )
        )
        await session.execute(
            delete(TaskAttempt).where(TaskAttempt.task_id.in_(task_ids))
        )
        await session.execute(
            delete(TaskDependency).where(
                or_(
                    TaskDependency.task_id.in_(task_ids),
                    TaskDependency.depends_on_task_id.in_(task_ids),
                )
            )
        )
        await session.execute(
            delete(OutboxEvent).where(OutboxEvent.aggregate_id.in_(task_ids))
        )
        await session.execute(delete(Task).where(Task.id.in_(task_ids)))
        await session.execute(delete(WorkflowRun).where(WorkflowRun.id == run_id))
        await session.execute(
            delete(WorkflowVersion).where(WorkflowVersion.id == version_id)
        )
        await session.execute(delete(Workflow).where(Workflow.id == workflow_id))
        await session.execute(delete(Worker).where(Worker.id == worker_id))


@pytest.mark.asyncio
async def test_completion_waits_for_run_lock_before_task_lock(
    db_session: AsyncSession,
) -> None:
    assert db_session.bind is not None
    workflow_id: uuid.UUID | None = None
    version_id: uuid.UUID | None = None
    run_id: uuid.UUID | None = None
    task_id: uuid.UUID | None = None
    child_task_id: uuid.UUID | None = None
    worker_id: uuid.UUID | None = None
    try:
        async with AsyncSessionFactory.begin() as setup_session:
            workflow, version, run, task, worker = await _seed_task(setup_session)
            workflow_id, version_id, run_id = workflow.id, version.id, run.id
            task_id, worker_id = task.id, worker.id
        assert run_id is not None and task_id is not None and worker_id is not None

        claim = await claim_task(
            AsyncSessionFactory,
            task_id=task_id,
            worker_id=worker_id,
            lease_duration=timedelta(seconds=30),
        )
        assert isinstance(claim, TaskClaimed)
        async with AsyncSessionFactory.begin() as setup_session:
            child = Task(
                workflow_run_id=run_id,
                task_key=f"lock-order-child-{uuid.uuid4()}",
                task_type="integration_test",
                input_data={},
                status="pending",
            )
            setup_session.add(child)
            await setup_session.flush()
            setup_session.add(
                TaskDependency(
                    task_id=child.id,
                    depends_on_task_id=task_id,
                )
            )
            await setup_session.flush()
            child_task_id = child.id

        suffix = uuid.uuid4().hex[:8]
        blocker_app = f"d11b-order-holder-{suffix}"
        completer_app = f"d11b-order-complete-{suffix}"
        holder_locked = asyncio.Event()
        release_holder = asyncio.Event()

        async def hold_run_lock() -> None:
            async with engine.connect() as connection:
                transaction = await connection.begin()
                try:
                    await _set_application_name(connection, blocker_app)
                    await connection.execute(
                        select(WorkflowRun.id)
                        .where(WorkflowRun.id == run_id)
                        .with_for_update()
                    )
                    holder_locked.set()
                    await asyncio.wait_for(release_holder.wait(), timeout=12)
                    await transaction.commit()
                finally:
                    if transaction.is_active:
                        await transaction.rollback()

        async def complete_while_blocked() -> bool:
            async with engine.connect() as connection:
                await _set_application_name(connection, completer_app)
                factory = async_sessionmaker(
                    bind=connection,
                    expire_on_commit=False,
                    join_transaction_mode="create_savepoint",
                )
                result = await complete_task(
                    factory,
                    task_id=task_id,
                    attempt_id=claim.attempt_id,
                    lease_token=claim.lease_token,
                    result={"lock_order": "verified"},
                )
                await connection.commit()
                return result

        holder_task = asyncio.create_task(hold_run_lock())
        completion_task: asyncio.Task[bool] | None = None
        try:
            await asyncio.wait_for(holder_locked.wait(), timeout=5)
            completion_task = asyncio.create_task(complete_while_blocked())
            async with engine.connect() as observer:
                blocked = await _wait_until_blocked(
                    observer,
                    waiting_apps=(completer_app,),
                    blocking_app=blocker_app,
                )
                waiter_pid, blocker_pid = blocked[completer_app]
                assert waiter_pid != blocker_pid

                async with engine.connect() as probe:
                    unlocked_task = await probe.scalar(
                        select(Task)
                        .where(Task.id == child_task_id)
                        .with_for_update(nowait=True)
                    )
                    assert unlocked_task is not None
                    await probe.commit()
        finally:
            release_holder.set()
            await asyncio.wait_for(holder_task, timeout=8)
            if completion_task is not None:
                await asyncio.gather(completion_task, return_exceptions=True)

        assert completion_task is not None
        assert await asyncio.wait_for(completion_task, timeout=8)
        async with AsyncSessionFactory() as verify:
            persisted_task = await verify.get(Task, task_id)
            assert persisted_task is not None
            assert persisted_task.status == "succeeded"
    finally:
        if workflow_id and version_id and run_id and task_id and worker_id:
            await _cleanup_committed_task(
                workflow_id=workflow_id,
                version_id=version_id,
                run_id=run_id,
                task_id=task_id,
                worker_id=worker_id,
                additional_task_ids=(
                    (child_task_id,) if child_task_id is not None else ()
                ),
            )


@pytest.mark.asyncio
async def test_concurrent_claims_lock_run_before_task_and_create_one_attempt(
    db_session: AsyncSession,
) -> None:
    workflow_id: uuid.UUID | None = None
    version_id: uuid.UUID | None = None
    run_id: uuid.UUID | None = None
    task_id: uuid.UUID | None = None
    worker_id: uuid.UUID | None = None
    try:
        async with AsyncSessionFactory.begin() as setup_session:
            workflow, version, run, task, worker = await _seed_task(setup_session)
            workflow_id, version_id, run_id = workflow.id, version.id, run.id
            task_id, worker_id = task.id, worker.id

        assert run_id is not None and task_id is not None and worker_id is not None
        suffix = uuid.uuid4().hex[:8]
        blocker_app = f"d11a-holder-{suffix}"
        claimant_apps = (f"d11a-claim-a-{suffix}", f"d11a-claim-b-{suffix}")
        holder_locked = asyncio.Event()
        release_holder = asyncio.Event()
        holder_pid: int | None = None

        async def hold_run_lock() -> None:
            nonlocal holder_pid
            async with engine.connect() as connection:
                await _set_application_name(connection, blocker_app)
                async with (
                    AsyncSession(
                        bind=connection,
                        expire_on_commit=False,
                        join_transaction_mode="create_savepoint",
                    ) as holder,
                    holder.begin(),
                ):
                    locked_run = await holder.scalar(
                        select(WorkflowRun)
                        .where(WorkflowRun.id == run_id)
                        .with_for_update()
                    )
                    assert locked_run is not None
                    holder_pid = await holder.scalar(select(func.pg_backend_pid()))
                    holder_locked.set()
                    await asyncio.wait_for(release_holder.wait(), timeout=12)
                await connection.commit()

        async def claim_with_application_name(
            application_name: str,
        ) -> TaskClaimed | TaskNotClaimed:
            async with engine.connect() as connection:
                await _set_application_name(connection, application_name)
                factory = async_sessionmaker(
                    bind=connection,
                    expire_on_commit=False,
                    join_transaction_mode="create_savepoint",
                )
                result = await claim_task(
                    factory,
                    task_id=task_id,
                    worker_id=worker_id,
                    lease_duration=timedelta(seconds=30),
                )
                await connection.commit()
                return result

        holder_task = asyncio.create_task(hold_run_lock())
        claim_tasks: list[asyncio.Task[TaskClaimed | TaskNotClaimed]] = []
        try:
            await asyncio.wait_for(holder_locked.wait(), timeout=5)
            claim_tasks = [
                asyncio.create_task(claim_with_application_name(app_name))
                for app_name in claimant_apps
            ]
            async with engine.connect() as observer:
                blocked = await _wait_until_blocked_by_any_session(
                    observer,
                    waiting_apps=claimant_apps,
                )
                assert len({waiter for waiter, _, _ in blocked.values()}) == 2
                assert any(
                    blocking_app == blocker_app
                    for _, _, blocking_app in blocked.values()
                )
                assert all(
                    blocking_app in {blocker_app, *claimant_apps}
                    for _, _, blocking_app in blocked.values()
                )
                assert all(waiter != blocker for waiter, blocker, _ in blocked.values())

            async with engine.connect() as probe:
                await _set_application_name(probe, f"d11a-probe-{suffix}")
                task_not_locked = await probe.scalar(
                    select(Task).where(Task.id == task_id).with_for_update(nowait=True)
                )
                assert task_not_locked is not None
                await probe.commit()
        finally:
            release_holder.set()
            await asyncio.wait_for(holder_task, timeout=8)
            if claim_tasks:
                await asyncio.gather(*claim_tasks, return_exceptions=True)

        claim_results = await asyncio.wait_for(
            asyncio.gather(*claim_tasks),
            timeout=8,
        )
        assert sum(isinstance(result, TaskClaimed) for result in claim_results) == 1
        assert sum(isinstance(result, TaskNotClaimed) for result in claim_results) == 1
        async with AsyncSessionFactory() as verify:
            assert (
                await verify.scalar(
                    select(func.count())
                    .select_from(TaskAttempt)
                    .where(TaskAttempt.task_id == task_id)
                )
                == 1
            )
            assert (
                await verify.scalar(
                    select(func.count())
                    .select_from(ExecutionEvent)
                    .where(
                        ExecutionEvent.task_id == task_id,
                        ExecutionEvent.event_type == "task.claimed",
                    )
                )
                == 1
            )
    finally:
        if workflow_id and version_id and run_id and task_id and worker_id:
            await _cleanup_committed_task(
                workflow_id=workflow_id,
                version_id=version_id,
                run_id=run_id,
                task_id=task_id,
                worker_id=worker_id,
            )


@pytest.mark.asyncio
async def test_claim_does_not_lock_worker_row(
    db_session: AsyncSession,
) -> None:
    workflow_id: uuid.UUID | None = None
    version_id: uuid.UUID | None = None
    run_id: uuid.UUID | None = None
    task_id: uuid.UUID | None = None
    worker_id: uuid.UUID | None = None
    lock_timeout_engine: AsyncEngine | None = None
    try:
        async with AsyncSessionFactory.begin() as setup_session:
            workflow, version, run, task, worker = await _seed_task(setup_session)
            workflow_id, version_id, run_id = workflow.id, version.id, run.id
            task_id, worker_id = task.id, worker.id
        assert run_id is not None and task_id is not None and worker_id is not None

        suffix = uuid.uuid4().hex[:8]
        lock_timeout_engine = create_async_engine(
            get_settings().database_url,
            connect_args={"server_settings": {"lock_timeout": "500"}},
        )
        async with engine.connect() as holder:
            await holder.begin()
            try:
                await holder.execute(
                    text(
                        "SELECT id FROM workers WHERE id = :worker_id FOR NO KEY UPDATE"
                    ),
                    {"worker_id": worker_id},
                )

                async with engine.connect() as positive_control:
                    with pytest.raises(DBAPIError) as lock_error:
                        await positive_control.execute(
                            text(
                                "SELECT id FROM workers "
                                "WHERE id = :worker_id FOR UPDATE NOWAIT"
                            ),
                            {"worker_id": worker_id},
                        )
                    assert getattr(lock_error.value.orig, "sqlstate", None) == "55P03"
                    await positive_control.rollback()

                async with lock_timeout_engine.connect() as claim_connection:
                    await _set_application_name(
                        claim_connection,
                        f"d11a-no-worker-lock-{suffix}",
                    )
                    factory = async_sessionmaker(
                        bind=claim_connection,
                        expire_on_commit=False,
                        join_transaction_mode="create_savepoint",
                    )
                    # The task and attempt foreign keys take compatible KEY SHARE
                    # locks; those implicit locks are expected, not worker locks.
                    result = await claim_task(
                        factory,
                        task_id=task_id,
                        worker_id=worker_id,
                        lease_duration=timedelta(seconds=30),
                    )
                    await claim_connection.commit()
                assert isinstance(result, TaskClaimed)
            finally:
                await holder.rollback()
    finally:
        if lock_timeout_engine is not None:
            await lock_timeout_engine.dispose()
        if workflow_id and version_id and run_id and task_id and worker_id:
            await _cleanup_committed_task(
                workflow_id=workflow_id,
                version_id=version_id,
                run_id=run_id,
                task_id=task_id,
                worker_id=worker_id,
            )


@pytest.mark.asyncio
async def test_scheduler_does_not_lock_workflow_run_rows(
    db_session: AsyncSession,
) -> None:
    workflow_id: uuid.UUID | None = None
    version_id: uuid.UUID | None = None
    run_id: uuid.UUID | None = None
    task_id: uuid.UUID | None = None
    worker_id: uuid.UUID | None = None
    lock_timeout_engine: AsyncEngine | None = None
    try:
        async with AsyncSessionFactory.begin() as setup_session:
            workflow, version, run, task, worker = await _seed_task(
                setup_session,
                task_status="ready",
            )
            workflow_id, version_id, run_id = workflow.id, version.id, run.id
            task_id, worker_id = task.id, worker.id
        assert run_id is not None and task_id is not None and worker_id is not None

        lock_timeout_engine = create_async_engine(
            get_settings().database_url,
            connect_args={"server_settings": {"lock_timeout": "500"}},
        )
        async with engine.connect() as run_lock:
            await run_lock.begin()
            try:
                await run_lock.execute(
                    text("SELECT id FROM workflow_runs WHERE id = :run_id FOR UPDATE"),
                    {"run_id": run_id},
                )

                async with engine.connect() as positive_control:
                    with pytest.raises(DBAPIError) as lock_error:
                        await positive_control.execute(
                            text(
                                "SELECT id FROM workflow_runs "
                                "WHERE id = :run_id FOR UPDATE NOWAIT"
                            ),
                            {"run_id": run_id},
                        )
                    assert getattr(lock_error.value.orig, "sqlstate", None) == "55P03"
                    await positive_control.rollback()

                async with (
                    lock_timeout_engine.connect() as scheduler_connection,
                    # The scheduler only updates Task.status and inserts FK-free
                    # OutboxEvent rows; it does not change Task.workflow_run_id.
                    AsyncSession(
                        bind=scheduler_connection,
                        expire_on_commit=False,
                    ) as scheduler_session,
                ):
                    queued = await claim_ready_tasks(scheduler_session)
                    await scheduler_session.commit()
                assert [queued_task.id for queued_task in queued] == [task_id]
            finally:
                await run_lock.rollback()

        async with AsyncSessionFactory() as verify:
            persisted_task = await verify.get(Task, task_id)
            assert persisted_task is not None
            assert persisted_task.status == "queued"
            assert (
                await verify.scalar(
                    select(func.count())
                    .select_from(OutboxEvent)
                    .where(
                        OutboxEvent.aggregate_id == task_id,
                        OutboxEvent.event_type == "task.queued",
                    )
                )
                == 1
            )
    finally:
        if lock_timeout_engine is not None:
            await lock_timeout_engine.dispose()
        if workflow_id and version_id and run_id and task_id and worker_id:
            await _cleanup_committed_task(
                workflow_id=workflow_id,
                version_id=version_id,
                run_id=run_id,
                task_id=task_id,
                worker_id=worker_id,
            )


@pytest.mark.asyncio
async def test_claim_lease_uses_wall_clock_after_waiting_for_run_lock(
    db_session: AsyncSession,
) -> None:
    workflow_id: uuid.UUID | None = None
    version_id: uuid.UUID | None = None
    run_id: uuid.UUID | None = None
    task_id: uuid.UUID | None = None
    worker_id: uuid.UUID | None = None
    try:
        async with AsyncSessionFactory.begin() as setup_session:
            workflow, version, run, task, worker = await _seed_task(setup_session)
            workflow_id, version_id, run_id = workflow.id, version.id, run.id
            task_id, worker_id = task.id, worker.id
        assert run_id is not None and task_id is not None and worker_id is not None

        suffix = uuid.uuid4().hex[:8]
        blocker_app = f"d11a-clock-holder-{suffix}"
        claimant_app = f"d11a-clock-claim-{suffix}"
        holder_locked = asyncio.Event()
        release_holder = asyncio.Event()

        async def hold_run_lock() -> None:
            async with engine.connect() as connection:
                transaction = await connection.begin()
                try:
                    await _set_application_name(connection, blocker_app)
                    await connection.execute(
                        select(WorkflowRun.id)
                        .where(WorkflowRun.id == run_id)
                        .with_for_update()
                    )
                    holder_locked.set()
                    await asyncio.wait_for(release_holder.wait(), timeout=12)
                    await transaction.commit()
                finally:
                    if transaction.is_active:
                        await transaction.rollback()

        async def claim_after_block() -> TaskClaimed | TaskNotClaimed:
            async with engine.connect() as connection:
                await _set_application_name(connection, claimant_app)
                factory = async_sessionmaker(
                    bind=connection,
                    expire_on_commit=False,
                    join_transaction_mode="create_savepoint",
                )
                result = await claim_task(
                    factory,
                    task_id=task_id,
                    worker_id=worker_id,
                    lease_duration=timedelta(seconds=2),
                )
                await connection.commit()
                return result

        holder_task = asyncio.create_task(hold_run_lock())
        claim_future: asyncio.Task[TaskClaimed | TaskNotClaimed] | None = None
        release_timestamp: datetime | None = None
        try:
            await asyncio.wait_for(holder_locked.wait(), timeout=5)
            claim_future = asyncio.create_task(claim_after_block())
            async with engine.connect() as observer:
                blocked = await _wait_until_blocked(
                    observer,
                    waiting_apps=(claimant_app,),
                    blocking_app=blocker_app,
                )
                assert blocked[claimant_app][0] != blocked[claimant_app][1]
                await asyncio.sleep(1)
                release_timestamp = await observer.scalar(
                    select(func.clock_timestamp())
                )
                assert release_timestamp is not None
        finally:
            release_holder.set()
            await asyncio.wait_for(holder_task, timeout=8)
            if claim_future is not None:
                await asyncio.gather(claim_future, return_exceptions=True)

        assert claim_future is not None
        claim = await asyncio.wait_for(claim_future, timeout=8)
        assert isinstance(claim, TaskClaimed)
        assert claim.lease_expires_at is not None
        assert release_timestamp is not None
        # Allow 100 ms for the observer-to-holder handoff after release_ts.
        minimum_expiry = (
            release_timestamp + timedelta(seconds=2) - timedelta(milliseconds=100)
        )
        assert claim.lease_expires_at >= minimum_expiry
    finally:
        if workflow_id and version_id and run_id and task_id and worker_id:
            await _cleanup_committed_task(
                workflow_id=workflow_id,
                version_id=version_id,
                run_id=run_id,
                task_id=task_id,
                worker_id=worker_id,
            )


@pytest.mark.asyncio
async def test_completion_rejects_lease_expired_while_waiting_for_run_lock(
    db_session: AsyncSession,
) -> None:
    workflow_id: uuid.UUID | None = None
    version_id: uuid.UUID | None = None
    run_id: uuid.UUID | None = None
    task_id: uuid.UUID | None = None
    worker_id: uuid.UUID | None = None
    try:
        async with AsyncSessionFactory.begin() as setup_session:
            workflow, version, run, task, worker = await _seed_task(setup_session)
            workflow_id, version_id, run_id = workflow.id, version.id, run.id
            task_id, worker_id = task.id, worker.id
        assert run_id is not None and task_id is not None and worker_id is not None

        claim = await claim_task(
            AsyncSessionFactory,
            task_id=task_id,
            worker_id=worker_id,
            lease_duration=timedelta(seconds=30),
        )
        assert isinstance(claim, TaskClaimed)
        async with engine.begin() as connection:
            lease_expires_at = await connection.scalar(
                update(Task)
                .where(Task.id == task_id)
                .values(
                    lease_expires_at=func.clock_timestamp()
                    + func.make_interval(0, 0, 0, 0, 0, 0, 1)
                )
                .returning(Task.lease_expires_at)
            )
        assert lease_expires_at is not None
        async with AsyncSessionFactory() as verify:
            task_before = await verify.get(Task, task_id)
            assert task_before is not None
            task_state_before = (
                task_before.status,
                task_before.attempt_count,
                task_before.worker_id,
                task_before.lease_expires_at,
                task_before.available_at,
                task_before.started_at,
                task_before.finished_at,
                task_before.error,
                task_before.output_data,
            )
            attempt_before = await verify.get(TaskAttempt, claim.attempt_id)
            assert attempt_before is not None
            attempt_status_before = attempt_before.status
            event_count_before = await verify.scalar(
                select(func.count())
                .select_from(ExecutionEvent)
                .where(ExecutionEvent.task_id == task_id)
            )

        suffix = uuid.uuid4().hex[:8]
        blocker_app = f"d11a-expiry-holder-{suffix}"
        completer_app = f"d11a-expiry-complete-{suffix}"
        holder_locked = asyncio.Event()
        release_holder = asyncio.Event()

        async def hold_run_lock() -> None:
            async with engine.connect() as connection:
                transaction = await connection.begin()
                try:
                    await _set_application_name(connection, blocker_app)
                    await connection.execute(
                        select(WorkflowRun.id)
                        .where(WorkflowRun.id == run_id)
                        .with_for_update()
                    )
                    holder_locked.set()
                    await asyncio.wait_for(release_holder.wait(), timeout=12)
                    await transaction.commit()
                finally:
                    if transaction.is_active:
                        await transaction.rollback()

        async def complete_after_block() -> bool:
            async with engine.connect() as connection:
                await _set_application_name(connection, completer_app)
                factory = async_sessionmaker(
                    bind=connection,
                    expire_on_commit=False,
                    join_transaction_mode="create_savepoint",
                )
                result = await complete_task(
                    factory,
                    task_id=task_id,
                    attempt_id=claim.attempt_id,
                    lease_token=claim.lease_token,
                    result={"expired": True},
                )
                await connection.commit()
                return result

        holder_task = asyncio.create_task(hold_run_lock())
        completion_future: asyncio.Task[bool] | None = None
        try:
            await asyncio.wait_for(holder_locked.wait(), timeout=5)
            completion_future = asyncio.create_task(complete_after_block())
            async with engine.connect() as observer:
                blocked = await _wait_until_blocked(
                    observer,
                    waiting_apps=(completer_app,),
                    blocking_app=blocker_app,
                )
                waiter_pid, blocker_pid = blocked[completer_app]
                assert waiter_pid != blocker_pid
                transaction_started_at = await observer.scalar(
                    text("SELECT xact_start FROM pg_stat_activity WHERE pid = :pid"),
                    {"pid": waiter_pid},
                )
                assert transaction_started_at is not None
                assert transaction_started_at < lease_expires_at
                await asyncio.sleep(1.5)
                # Bound the wall-clock poll if the database clock pauses or steps.
                deadline = asyncio.get_running_loop().time() + 8
                current_database_time = None
                while asyncio.get_running_loop().time() < deadline:
                    current_database_time = await observer.scalar(
                        select(func.clock_timestamp())
                    )
                    if (
                        current_database_time is not None
                        and current_database_time > lease_expires_at
                    ):
                        break
                    await asyncio.sleep(0.05)
                assert current_database_time is not None
                assert current_database_time > lease_expires_at
        finally:
            release_holder.set()
            await asyncio.wait_for(holder_task, timeout=8)
            if completion_future is not None:
                await asyncio.gather(completion_future, return_exceptions=True)

        assert completion_future is not None
        assert not await asyncio.wait_for(completion_future, timeout=8)
        async with AsyncSessionFactory() as verify:
            persisted_task = await verify.get(Task, task_id)
            assert persisted_task is not None
            assert (
                persisted_task.status,
                persisted_task.attempt_count,
                persisted_task.worker_id,
                persisted_task.lease_expires_at,
                persisted_task.available_at,
                persisted_task.started_at,
                persisted_task.finished_at,
                persisted_task.error,
                persisted_task.output_data,
            ) == task_state_before
            assert (
                await verify.scalar(
                    select(TaskAttempt.status).where(TaskAttempt.id == claim.attempt_id)
                )
                == attempt_status_before
            )
            assert (
                await verify.scalar(
                    select(func.count())
                    .select_from(ExecutionEvent)
                    .where(ExecutionEvent.task_id == task_id)
                )
                == event_count_before
            )
    finally:
        if workflow_id and version_id and run_id and task_id and worker_id:
            await _cleanup_committed_task(
                workflow_id=workflow_id,
                version_id=version_id,
                run_id=run_id,
                task_id=task_id,
                worker_id=worker_id,
            )


@pytest.mark.asyncio
async def test_renewal_waiting_on_completion_observes_expired_ownership(
    db_session: AsyncSession,
) -> None:
    workflow_id: uuid.UUID | None = None
    version_id: uuid.UUID | None = None
    run_id: uuid.UUID | None = None
    task_id: uuid.UUID | None = None
    worker_id: uuid.UUID | None = None
    try:
        async with AsyncSessionFactory.begin() as setup_session:
            workflow, version, run, task, worker = await _seed_task(setup_session)
            workflow_id, version_id, run_id = workflow.id, version.id, run.id
            task_id, worker_id = task.id, worker.id
        assert run_id is not None and task_id is not None and worker_id is not None

        claim = await claim_task(
            AsyncSessionFactory,
            task_id=task_id,
            worker_id=worker_id,
            lease_duration=timedelta(seconds=30),
        )
        assert isinstance(claim, TaskClaimed)
        suffix = uuid.uuid4().hex[:8]
        blocker_app = f"d11a-complete-{suffix}"
        renewal_app = f"d11a-renew-{suffix}"
        holder_locked = asyncio.Event()
        release_holder = asyncio.Event()
        holder_pid: int | None = None

        async def hold_and_complete() -> None:
            nonlocal holder_pid
            async with engine.connect() as connection:
                await _set_application_name(connection, blocker_app)
                async with (
                    AsyncSession(
                        bind=connection,
                        expire_on_commit=False,
                        join_transaction_mode="create_savepoint",
                    ) as holder,
                    holder.begin(),
                ):
                    locked_run = await holder.scalar(
                        select(WorkflowRun)
                        .where(WorkflowRun.id == run_id)
                        .with_for_update()
                    )
                    locked_task = await holder.scalar(
                        select(Task).where(Task.id == task_id).with_for_update()
                    )
                    assert locked_run is not None and locked_task is not None
                    holder_pid = await holder.scalar(select(func.pg_backend_pid()))
                    locked_task.status = "succeeded"
                    locked_task.output_data = {"won": "completion"}
                    locked_task.worker_id = None
                    locked_task.lease_expires_at = None
                    await holder.execute(
                        update(TaskAttempt)
                        .where(TaskAttempt.id == claim.attempt_id)
                        .values(
                            status="succeeded",
                            result_data={"won": "completion"},
                            finished_at=func.clock_timestamp(),
                        )
                    )
                    await holder.flush()
                    holder_locked.set()
                    await asyncio.wait_for(release_holder.wait(), timeout=12)
                await connection.commit()

        async def renew() -> datetime | None:
            async with engine.connect() as connection:
                await _set_application_name(connection, renewal_app)
                factory = async_sessionmaker(
                    bind=connection,
                    expire_on_commit=False,
                    join_transaction_mode="create_savepoint",
                )
                result = await renew_task_lease(
                    factory,
                    task_id=task_id,
                    attempt_id=claim.attempt_id,
                    lease_token=claim.lease_token,
                    lease_duration=timedelta(seconds=30),
                )
                await connection.commit()
                return result

        holder_task = asyncio.create_task(hold_and_complete())
        renewal_task: asyncio.Task[datetime | None] | None = None
        try:
            await asyncio.wait_for(holder_locked.wait(), timeout=5)
            renewal_task = asyncio.create_task(renew())
            async with engine.connect() as observer:
                blocked = await _wait_until_blocked(
                    observer,
                    waiting_apps=(renewal_app,),
                    blocking_app=blocker_app,
                )
                waiter_pid, observed_blocker_pid = blocked[renewal_app]
                assert waiter_pid != observed_blocker_pid
                assert observed_blocker_pid == holder_pid
        finally:
            release_holder.set()
            await asyncio.wait_for(holder_task, timeout=8)
            if renewal_task is not None:
                await asyncio.gather(renewal_task, return_exceptions=True)

        assert renewal_task is not None
        assert await asyncio.wait_for(renewal_task, timeout=8) is None
        async with AsyncSessionFactory() as verify:
            persisted_task = await verify.get(Task, task_id)
            assert persisted_task is not None
            assert persisted_task.status == "succeeded"
            assert persisted_task.lease_expires_at is None
    finally:
        if workflow_id and version_id and run_id and task_id and worker_id:
            await _cleanup_committed_task(
                workflow_id=workflow_id,
                version_id=version_id,
                run_id=run_id,
                task_id=task_id,
                worker_id=worker_id,
            )
