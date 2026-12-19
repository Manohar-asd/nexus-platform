import asyncio
import contextlib
import logging
import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import delete, func, or_, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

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
from packages.nexus_core.workflows import lifecycle
from packages.nexus_core.workflows.execution import complete_task


async def _create_run(
    session: AsyncSession,
    *,
    task_statuses: dict[str, str],
    dependencies: list[tuple[str, str]],
    task_ids: dict[str, uuid.UUID] | None = None,
    run_status: str = "running",
) -> tuple[Workflow, WorkflowVersion, WorkflowRun, dict[str, Task]]:
    workflow = Workflow(name=f"lifecycle-{uuid.uuid4()}")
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
        status=run_status,
        input_data={},
    )
    session.add(run)
    await session.flush()

    tasks = {
        key: Task(
            id=(task_ids or {}).get(key, uuid.uuid4()),
            workflow_run_id=run.id,
            task_key=key,
            task_type="lifecycle_test",
            input_data={"task_key": key},
            status=status,
        )
        for key, status in task_statuses.items()
    }
    session.add_all(tasks.values())
    await session.flush()

    session.add_all(
        [
            TaskDependency(
                task_id=tasks[child_key].id,
                depends_on_task_id=tasks[parent_key].id,
            )
            for parent_key, child_key in dependencies
        ]
    )
    await session.flush()
    return workflow, version, run, tasks


async def _lock_run(session: AsyncSession, run_id: uuid.UUID) -> WorkflowRun:
    run = await session.scalar(
        select(WorkflowRun)
        .where(WorkflowRun.id == run_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    assert run is not None
    return run


async def _execution_events(
    session: AsyncSession,
    *,
    run_id: uuid.UUID,
    event_type: str,
) -> list[ExecutionEvent]:
    return list(
        await session.scalars(
            select(ExecutionEvent)
            .where(
                ExecutionEvent.workflow_run_id == run_id,
                ExecutionEvent.event_type == event_type,
            )
            .order_by(ExecutionEvent.task_id)
        )
    )


@pytest.mark.asyncio
async def test_release_dependents_releases_only_direct_ready_children(
    db_session: AsyncSession,
) -> None:
    _, _, run, tasks = await _create_run(
        db_session,
        task_statuses={"A": "succeeded", "B": "pending", "C": "pending", "X": "ready"},
        dependencies=[("A", "B"), ("B", "C")],
    )
    await _lock_run(db_session, run.id)

    released = await lifecycle.release_dependents(db_session, run.id, tasks["A"].id)

    assert released == [tasks["B"].id]
    assert tasks["B"].status == "ready"
    assert tasks["C"].status == "pending"
    assert tasks["X"].status == "ready"

    event = (
        await _execution_events(db_session, run_id=run.id, event_type="task.ready")
    )[0]
    outbox_event = await db_session.scalar(
        select(OutboxEvent).where(OutboxEvent.aggregate_id == tasks["B"].id)
    )
    expected_payload = {
        "task_id": str(tasks["B"].id),
        "workflow_run_id": str(run.id),
        "task_key": tasks["B"].task_key,
        "task_type": tasks["B"].task_type,
        "input_data": tasks["B"].input_data,
    }
    assert event.event_data == expected_payload
    assert outbox_event is not None
    assert outbox_event.event_type == "task.ready"
    assert outbox_event.payload == expected_payload

    tasks["B"].status = "succeeded"
    await db_session.flush()
    assert await lifecycle.release_dependents(db_session, run.id, tasks["B"].id) == [
        tasks["C"].id
    ]
    assert tasks["C"].status == "ready"


@pytest.mark.asyncio
async def test_release_dependents_waits_for_all_diamond_parents(
    db_session: AsyncSession,
) -> None:
    _, _, run, tasks = await _create_run(
        db_session,
        task_statuses={
            "A": "succeeded",
            "B": "succeeded",
            "C": "pending",
            "D": "pending",
            "independent": "ready",
        },
        dependencies=[("A", "B"), ("A", "C"), ("B", "D"), ("C", "D")],
    )
    await _lock_run(db_session, run.id)

    assert await lifecycle.release_dependents(db_session, run.id, tasks["B"].id) == []
    assert tasks["D"].status == "pending"

    tasks["C"].status = "succeeded"
    await db_session.flush()
    assert await lifecycle.release_dependents(db_session, run.id, tasks["C"].id) == [
        tasks["D"].id
    ]
    assert tasks["D"].status == "ready"
    assert tasks["independent"].status == "ready"
    assert (
        len(
            [
                event
                for event in await _execution_events(
                    db_session,
                    run_id=run.id,
                    event_type="task.ready",
                )
                if event.task_id == tasks["D"].id
            ]
        )
        == 1
    )
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(OutboxEvent)
            .where(
                OutboxEvent.aggregate_id == tasks["D"].id,
                OutboxEvent.event_type == "task.ready",
            )
        )
        == 1
    )


@pytest.mark.asyncio
async def test_release_dependents_rejects_cross_run_prerequisite(
    db_session: AsyncSession,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _, _, run, tasks = await _create_run(
        db_session,
        task_statuses={"completed": "succeeded", "child": "pending"},
        dependencies=[("completed", "child")],
    )
    _, _, other_run, other_tasks = await _create_run(
        db_session,
        task_statuses={"external": "succeeded"},
        dependencies=[],
    )
    db_session.add(
        TaskDependency(
            task_id=tasks["child"].id,
            depends_on_task_id=other_tasks["external"].id,
        )
    )
    await db_session.flush()
    await _lock_run(db_session, run.id)
    caplog.set_level(logging.ERROR, logger=lifecycle.__name__)

    released = await lifecycle.release_dependents(
        db_session, run.id, tasks["completed"].id
    )

    assert released == []
    assert tasks["child"].status == "pending"
    assert any(
        record.levelno == logging.ERROR
        and record.getMessage() == "Task dependency crosses workflow run boundary"
        for record in caplog.records
    )
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(
                ExecutionEvent.workflow_run_id == run.id,
                ExecutionEvent.task_id == tasks["child"].id,
                ExecutionEvent.event_type == "task.ready",
            )
        )
        == 0
    )
    assert other_run.id != run.id


@pytest.mark.asyncio
async def test_cancel_descendants_propagates_upstream_and_clears_leases(
    db_session: AsyncSession,
) -> None:
    _, _, run, tasks = await _create_run(
        db_session,
        task_statuses={"A": "failed", "B": "pending", "C": "pending"},
        dependencies=[("A", "B"), ("B", "C")],
    )
    worker = Worker(
        name=f"lifecycle-worker-{uuid.uuid4()}",
        hostname="integration-test",
    )
    db_session.add(worker)
    await db_session.flush()
    for task in (tasks["B"], tasks["C"]):
        task.worker_id = worker.id
        task.lease_expires_at = func.clock_timestamp() + func.make_interval(
            0, 0, 0, 0, 0, 0, 60
        )
    await db_session.flush()
    await _lock_run(db_session, run.id)

    cancelled = await lifecycle.cancel_descendants(db_session, run.id, tasks["A"].id)

    assert cancelled == sorted([tasks["B"].id, tasks["C"].id])
    for key in ("B", "C"):
        await db_session.refresh(tasks[key])
        assert tasks[key].status == "cancelled"
        assert tasks[key].finished_at is not None
        assert tasks[key].worker_id is None
        assert tasks[key].lease_expires_at is None

    events = await _execution_events(
        db_session,
        run_id=run.id,
        event_type="task.cancelled",
    )
    events_by_task = {event.task_id: event.event_data for event in events}
    assert events_by_task == {
        tasks["B"].id: {
            "task_id": str(tasks["B"].id),
            "workflow_run_id": str(run.id),
            "reason": "upstream_failed",
            "upstream_task_id": str(tasks["A"].id),
        },
        tasks["C"].id: {
            "task_id": str(tasks["C"].id),
            "workflow_run_id": str(run.id),
            "reason": "upstream_failed",
            "upstream_task_id": str(tasks["B"].id),
        },
    }
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(OutboxEvent)
            .where(OutboxEvent.aggregate_id.in_([tasks["B"].id, tasks["C"].id]))
        )
        == 0
    )


@pytest.mark.asyncio
async def test_cancel_descendants_deduplicates_diamond_and_chooses_lowest_uuid(
    db_session: AsyncSession,
) -> None:
    _, _, run, tasks = await _create_run(
        db_session,
        task_statuses={
            "A": "failed",
            "B": "failed",
            "C": "cancelled",
            "D": "pending",
            "independent": "running",
        },
        dependencies=[("A", "B"), ("A", "C"), ("B", "D"), ("C", "D")],
        task_ids={
            "B": uuid.UUID(int=20),
            "C": uuid.UUID(int=10),
        },
    )
    await _lock_run(db_session, run.id)

    cancelled = await lifecycle.cancel_descendants(db_session, run.id, tasks["A"].id)

    assert cancelled == [tasks["D"].id]
    assert tasks["B"].status == "failed"
    assert tasks["C"].status == "cancelled"
    assert tasks["D"].status == "cancelled"
    assert tasks["independent"].status == "running"
    events = await _execution_events(
        db_session,
        run_id=run.id,
        event_type="task.cancelled",
    )
    assert [event.task_id for event in events] == [tasks["D"].id]
    assert events[0].event_data["upstream_task_id"] == str(tasks["C"].id)


@pytest.mark.asyncio
async def test_cancel_descendants_does_not_traverse_outside_run(
    db_session: AsyncSession,
) -> None:
    _, _, run, tasks = await _create_run(
        db_session,
        task_statuses={"A": "failed", "B": "pending", "Y": "pending"},
        dependencies=[("A", "B")],
    )
    _, _, _, other_tasks = await _create_run(
        db_session,
        task_statuses={"X": "pending"},
        dependencies=[],
    )
    db_session.add_all(
        [
            TaskDependency(
                task_id=other_tasks["X"].id,
                depends_on_task_id=tasks["B"].id,
            ),
            TaskDependency(
                task_id=tasks["Y"].id,
                depends_on_task_id=other_tasks["X"].id,
            ),
        ]
    )
    await db_session.flush()
    await _lock_run(db_session, run.id)

    assert await lifecycle.cancel_descendants(db_session, run.id, tasks["A"].id) == [
        tasks["B"].id
    ]
    assert tasks["B"].status == "cancelled"
    assert tasks["Y"].status == "pending"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("task_statuses", "expected_status"),
    [
        (["succeeded", "succeeded"], "succeeded"),
        (["failed", "succeeded"], "failed"),
        (["cancelled", "succeeded"], "failed"),
        (["pending"], None),
        (["retry_wait", "succeeded"], None),
    ],
)
async def test_finalize_run_if_complete(
    db_session: AsyncSession,
    task_statuses: list[str],
    expected_status: str | None,
) -> None:
    _, _, run, _ = await _create_run(
        db_session,
        task_statuses={
            f"task-{index}": status for index, status in enumerate(task_statuses)
        },
        dependencies=[],
    )
    await _lock_run(db_session, run.id)

    result = await lifecycle.finalize_run_if_complete(db_session, run.id)

    assert result == expected_status
    if expected_status is None:
        assert run.status == "running"
        assert run.finished_at is None
    else:
        assert run.status == expected_status
        assert run.finished_at is not None


@pytest.mark.asyncio
async def test_finalize_run_if_complete_does_not_change_terminal_run(
    db_session: AsyncSession,
) -> None:
    _, _, run, _ = await _create_run(
        db_session,
        task_statuses={"A": "succeeded"},
        dependencies=[],
        run_status="succeeded",
    )
    original_finished_at = datetime(2026, 1, 1, tzinfo=UTC)
    run.finished_at = original_finished_at
    await db_session.flush()
    await _lock_run(db_session, run.id)

    assert await lifecycle.finalize_run_if_complete(db_session, run.id) is None
    assert run.status == "succeeded"
    assert run.finished_at == original_finished_at


@pytest.mark.asyncio
async def test_release_dependents_rolls_back_on_event_failure(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, _, run, tasks = await _create_run(
        db_session,
        task_statuses={"A": "succeeded", "B": "pending"},
        dependencies=[("A", "B")],
    )
    await _lock_run(db_session, run.id)
    original_event = lifecycle.ExecutionEvent

    def too_long_event_type(**kwargs: object) -> ExecutionEvent:
        kwargs["event_type"] = "x" * 101
        return original_event(**kwargs)

    monkeypatch.setattr(lifecycle, "ExecutionEvent", too_long_event_type)
    with pytest.raises(DBAPIError):
        async with db_session.begin_nested():
            await lifecycle.release_dependents(db_session, run.id, tasks["A"].id)

    await db_session.refresh(tasks["B"])
    assert tasks["B"].status == "pending"
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(ExecutionEvent.task_id == tasks["B"].id)
        )
        == 0
    )
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(OutboxEvent)
            .where(OutboxEvent.aggregate_id == tasks["B"].id)
        )
        == 0
    )


@pytest.mark.asyncio
async def test_cancel_descendants_rolls_back_on_event_failure(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, _, run, tasks = await _create_run(
        db_session,
        task_statuses={"A": "failed", "B": "pending"},
        dependencies=[("A", "B")],
    )
    await _lock_run(db_session, run.id)
    original_event = lifecycle.ExecutionEvent

    def too_long_event_type(**kwargs: object) -> ExecutionEvent:
        kwargs["event_type"] = "x" * 101
        return original_event(**kwargs)

    monkeypatch.setattr(lifecycle, "ExecutionEvent", too_long_event_type)
    with pytest.raises(DBAPIError):
        async with db_session.begin_nested():
            await lifecycle.cancel_descendants(db_session, run.id, tasks["A"].id)

    await db_session.refresh(tasks["B"])
    assert tasks["B"].status == "pending"
    assert tasks["B"].finished_at is None
    assert (
        await db_session.scalar(
            select(func.count())
            .select_from(ExecutionEvent)
            .where(ExecutionEvent.task_id == tasks["B"].id)
        )
        == 0
    )


async def _wait_for_blocker(
    observer_connection,
    *,
    blocked_pid: int,
    expected_blocker_pid: int,
) -> None:
    deadline = asyncio.get_running_loop().time() + 5
    while asyncio.get_running_loop().time() < deadline:
        blockers = await observer_connection.scalar(
            text("SELECT pg_blocking_pids(:blocked_pid)"),
            {"blocked_pid": blocked_pid},
        )
        if expected_blocker_pid in blockers:
            return
        await asyncio.sleep(0.01)
    raise AssertionError(
        f"Backend {blocked_pid} was not blocked by backend {expected_blocker_pid}."
    )


@pytest.mark.asyncio
async def test_concurrent_diamond_release_serializes_on_run_lock(
    db_session: AsyncSession,
) -> None:
    assert db_session.bind is not None
    workflow_id: uuid.UUID | None = None
    version_id: uuid.UUID | None = None
    run_id: uuid.UUID | None = None
    task_ids: dict[str, uuid.UUID] = {}
    worker_ids: list[uuid.UUID] = []
    attempt_ids: dict[str, uuid.UUID] = {}
    blocker_task: asyncio.Task[None] | None = None
    session_a: AsyncSession | None = None
    try:
        async with AsyncSessionFactory() as setup_session, setup_session.begin():
            workflow, version, run, tasks = await _create_run(
                setup_session,
                task_statuses={
                    "A": "succeeded",
                    "B": "running",
                    "C": "running",
                    "D": "pending",
                },
                dependencies=[
                    ("A", "B"),
                    ("A", "C"),
                    ("B", "D"),
                    ("C", "D"),
                ],
            )
            workers = {
                key: Worker(
                    name=f"lifecycle-concurrent-{key}-{uuid.uuid4()}",
                    hostname="integration-test",
                )
                for key in ("B", "C")
            }
            setup_session.add_all(workers.values())
            await setup_session.flush()
            worker_ids = [worker.id for worker in workers.values()]
            attempts: dict[str, TaskAttempt] = {}
            for key in ("B", "C"):
                task = tasks[key]
                worker = workers[key]
                task.worker_id = worker.id
                task.lease_expires_at = func.clock_timestamp() + func.make_interval(
                    0, 0, 0, 0, 0, 0, 60
                )
                task.started_at = func.clock_timestamp()
                attempts[key] = TaskAttempt(
                    task_id=task.id,
                    attempt_number=1,
                    status="running",
                    worker_id=worker.id,
                    lease_token=uuid.uuid4(),
                    started_at=func.clock_timestamp(),
                )
            setup_session.add_all(attempts.values())
            await setup_session.flush()
            attempt_ids = {key: attempt.id for key, attempt in attempts.items()}
            workflow_id = workflow.id
            version_id = version.id
            run_id = run.id
            task_ids = {key: task.id for key, task in tasks.items()}

        assert run_id is not None
        session_a = AsyncSessionFactory()
        await session_a.begin()
        connection_a = await session_a.connection()
        backend_a = await session_a.scalar(select(func.pg_backend_pid()))
        assert backend_a is not None
        await _lock_run(session_a, run_id)
        factory_a = async_sessionmaker(
            bind=connection_a,
            expire_on_commit=False,
            join_transaction_mode="create_savepoint",
        )
        assert await complete_task(
            factory_a,
            task_id=task_ids["B"],
            attempt_id=attempt_ids["B"],
            lease_token=(
                await session_a.scalar(
                    select(TaskAttempt.lease_token).where(
                        TaskAttempt.id == attempt_ids["B"]
                    )
                )
            ),
            result={"task": "B"},
        )

        backend_b_queue: asyncio.Queue[int] = asyncio.Queue()

        async def complete_c() -> None:
            async with engine.connect() as connection_b:
                await connection_b.begin()
                backend_b = await connection_b.scalar(select(func.pg_backend_pid()))
                assert backend_b is not None
                factory_b = async_sessionmaker(
                    bind=connection_b,
                    expire_on_commit=False,
                    join_transaction_mode="create_savepoint",
                )
                await backend_b_queue.put(backend_b)
                assert await complete_task(
                    factory_b,
                    task_id=task_ids["C"],
                    attempt_id=attempt_ids["C"],
                    lease_token=(
                        await connection_b.scalar(
                            select(TaskAttempt.lease_token).where(
                                TaskAttempt.id == attempt_ids["C"]
                            )
                        )
                    ),
                    result={"task": "C"},
                )
                await connection_b.commit()

        blocker_task = asyncio.create_task(complete_c())
        backend_b = await asyncio.wait_for(backend_b_queue.get(), timeout=5)
        async with engine.connect() as observer_connection:
            await _wait_for_blocker(
                observer_connection,
                blocked_pid=backend_b,
                expected_blocker_pid=backend_a,
            )

        await session_a.commit()
        await asyncio.wait_for(blocker_task, timeout=5)

        async with AsyncSessionFactory() as verify:
            task_d = await verify.get(Task, task_ids["D"])
            assert task_d is not None
            assert task_d.status == "ready"
            assert (
                await verify.scalar(
                    select(func.count())
                    .select_from(ExecutionEvent)
                    .where(
                        ExecutionEvent.task_id == task_ids["D"],
                        ExecutionEvent.event_type == "task.ready",
                    )
                )
                == 1
            )
            assert (
                await verify.scalar(
                    select(func.count())
                    .select_from(OutboxEvent)
                    .where(
                        OutboxEvent.aggregate_id == task_ids["D"],
                        OutboxEvent.event_type == "task.ready",
                    )
                )
                == 1
            )
    finally:
        if session_a is not None and session_a.in_transaction():
            await session_a.rollback()
        if blocker_task is not None and not blocker_task.done():
            blocker_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await blocker_task
        if workflow_id is not None and version_id is not None and run_id is not None:
            task_id_values = list(task_ids.values())
            async with engine.begin() as connection:
                await connection.execute(
                    delete(TaskDependency).where(
                        or_(
                            TaskDependency.task_id.in_(task_id_values),
                            TaskDependency.depends_on_task_id.in_(task_id_values),
                        )
                    )
                )
                await connection.execute(
                    delete(ExecutionEvent).where(
                        ExecutionEvent.workflow_run_id == run_id
                    )
                )
                await connection.execute(
                    delete(OutboxEvent).where(
                        OutboxEvent.aggregate_id.in_(task_id_values)
                    )
                )
                await connection.execute(
                    delete(TaskAttempt).where(TaskAttempt.task_id.in_(task_id_values))
                )
                await connection.execute(
                    delete(Task).where(Task.workflow_run_id == run_id)
                )
                await connection.execute(
                    delete(WorkflowRun).where(WorkflowRun.id == run_id)
                )
                await connection.execute(
                    delete(WorkflowVersion).where(WorkflowVersion.id == version_id)
                )
                await connection.execute(
                    delete(Workflow).where(Workflow.id == workflow_id)
                )
                await connection.execute(
                    delete(Worker).where(Worker.id.in_(worker_ids))
                )
        if session_a is not None:
            await session_a.close()
