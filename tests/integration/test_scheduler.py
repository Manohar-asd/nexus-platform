import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import delete, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from packages.nexus_core.database.engine import engine
from packages.nexus_core.database.models import (
    ExecutionEvent,
    OutboxEvent,
    Task,
    TaskDependency,
    Workflow,
    WorkflowRun,
    WorkflowVersion,
)
from packages.nexus_core.workflows.scheduler import claim_ready_tasks
from packages.nexus_core.workflows.schemas import TaskDefinition, WorkflowDefinition
from packages.nexus_core.workflows.service import submit_workflow


@pytest.mark.asyncio
async def test_claim_ready_tasks_queues_only_eligible_tasks(
    db_session: AsyncSession,
) -> None:
    definition = WorkflowDefinition(
        tasks=[
            TaskDefinition(task_key="first", task_type="test"),
            TaskDefinition(
                task_key="second",
                task_type="test",
                depends_on=["first"],
            ),
            TaskDefinition(task_key="later", task_type="test"),
        ]
    )
    workflow_run = await submit_workflow(
        db_session,
        name="Scheduler test",
        definition=definition,
    )
    tasks = list(
        await db_session.scalars(
            select(Task).where(Task.workflow_run_id == workflow_run.id)
        )
    )
    tasks_by_key = {task.task_key: task for task in tasks}
    tasks_by_key["later"].available_at = datetime.now(UTC) + timedelta(hours=1)
    await db_session.flush()

    t0 = await db_session.scalar(text("SELECT clock_timestamp()"))
    claimed_tasks = await claim_ready_tasks(db_session)
    t1 = await db_session.scalar(text("SELECT clock_timestamp()"))

    assert [task.task_key for task in claimed_tasks] == ["first"]
    assert claimed_tasks[0].status == "queued"
    await db_session.refresh(claimed_tasks[0])
    assert t0 is not None
    assert t1 is not None
    assert claimed_tasks[0].queued_at is not None
    assert t0 <= claimed_tasks[0].queued_at <= t1
    assert tasks_by_key["second"].status == "pending"
    assert tasks_by_key["later"].status == "ready"

    queued_events = list(
        await db_session.scalars(
            select(OutboxEvent).where(OutboxEvent.event_type == "task.queued")
        )
    )
    assert len(queued_events) == 1
    assert queued_events[0].aggregate_id == tasks_by_key["first"].id
    assert queued_events[0].payload["task_id"] == str(tasks_by_key["first"].id)
    assert queued_events[0].payload["task_key"] == "first"


@pytest.mark.asyncio
async def test_claim_ready_tasks_respects_batch_size_and_priority(
    db_session: AsyncSession,
) -> None:
    definition = WorkflowDefinition(
        tasks=[
            TaskDefinition(task_key="low", task_type="test"),
            TaskDefinition(task_key="high", task_type="test"),
            TaskDefinition(task_key="medium", task_type="test"),
        ]
    )
    workflow_run = await submit_workflow(
        db_session,
        name="Scheduler priority test",
        definition=definition,
    )
    tasks = list(
        await db_session.scalars(
            select(Task).where(Task.workflow_run_id == workflow_run.id)
        )
    )
    tasks_by_key = {task.task_key: task for task in tasks}
    tasks_by_key["low"].priority = 1
    tasks_by_key["medium"].priority = 5
    tasks_by_key["high"].priority = 10
    await db_session.flush()

    claimed_tasks = await claim_ready_tasks(db_session, batch_size=2)

    assert [task.task_key for task in claimed_tasks] == ["high", "medium"]
    assert tasks_by_key["low"].status == "ready"
    assert all(task.status == "queued" for task in claimed_tasks)


@pytest.mark.asyncio
async def test_claim_ready_tasks_rejects_invalid_batch_size(
    db_session: AsyncSession,
) -> None:
    with pytest.raises(ValueError, match="Batch size must be at least 1"):
        await claim_ready_tasks(db_session, batch_size=0)


@pytest.mark.asyncio
async def test_concurrent_schedulers_skip_locked_tasks() -> None:
    workflow_name = f"Concurrent scheduler test {uuid.uuid4()}"
    workflow_id: uuid.UUID | None = None
    workflow_run_id: uuid.UUID | None = None
    first_task_id: uuid.UUID | None = None

    try:
        async with (
            engine.connect() as setup_connection,
            AsyncSession(
                bind=setup_connection,
                expire_on_commit=False,
            ) as setup_session,
        ):
            definition = WorkflowDefinition(
                tasks=[
                    TaskDefinition(task_key="task-1", task_type="test"),
                    TaskDefinition(task_key="task-2", task_type="test"),
                ]
            )

            workflow_run = await submit_workflow(
                setup_session,
                name=workflow_name,
                definition=definition,
            )
            workflow_run_id = workflow_run.id

            workflow_id = await setup_session.scalar(
                select(Workflow.id).where(Workflow.name == workflow_name)
            )

            first_task_id = await setup_session.scalar(
                select(Task.id).where(
                    Task.workflow_run_id == workflow_run_id,
                    Task.task_key == "task-1",
                )
            )

            assert workflow_id is not None
            assert first_task_id is not None

            await setup_session.commit()

        first_task_locked = asyncio.Event()
        scheduler_b_finished = asyncio.Event()

        async def run_scheduler_a() -> None:
            try:
                async with (
                    engine.connect() as connection,
                    AsyncSession(
                        bind=connection,
                        expire_on_commit=False,
                    ) as scheduler_a,
                    scheduler_a.begin(),
                ):
                    locked_task = await scheduler_a.scalar(
                        select(Task).where(Task.id == first_task_id).with_for_update()
                    )

                    assert locked_task is not None
                    first_task_locked.set()

                    await asyncio.wait_for(
                        scheduler_b_finished.wait(),
                        timeout=10,
                    )
            finally:
                first_task_locked.set()

        async def run_scheduler_b() -> None:
            await asyncio.wait_for(first_task_locked.wait(), timeout=10)

            try:
                async with (
                    engine.connect() as connection,
                    AsyncSession(
                        bind=connection,
                        expire_on_commit=False,
                    ) as scheduler_b,
                ):
                    claimed_tasks = await claim_ready_tasks(
                        scheduler_b,
                        batch_size=1,
                    )

                    assert [task.task_key for task in claimed_tasks] == ["task-2"]

                    await scheduler_b.commit()
            finally:
                scheduler_b_finished.set()

        await asyncio.gather(
            run_scheduler_a(),
            run_scheduler_b(),
        )

    finally:
        try:
            if workflow_id is not None:
                run_ids = (
                    select(WorkflowRun.id)
                    .join(WorkflowVersion)
                    .where(WorkflowVersion.workflow_id == workflow_id)
                )

                task_ids = select(Task.id).where(Task.workflow_run_id.in_(run_ids))

                async with engine.begin() as cleanup_connection:
                    await cleanup_connection.execute(
                        delete(TaskDependency).where(
                            or_(
                                TaskDependency.task_id.in_(task_ids),
                                TaskDependency.depends_on_task_id.in_(task_ids),
                            )
                        )
                    )

                    await cleanup_connection.execute(
                        delete(ExecutionEvent).where(
                            ExecutionEvent.workflow_run_id.in_(run_ids)
                        )
                    )

                    await cleanup_connection.execute(
                        delete(OutboxEvent).where(
                            OutboxEvent.aggregate_id.in_(task_ids)
                        )
                    )

                    await cleanup_connection.execute(
                        delete(Task).where(Task.workflow_run_id.in_(run_ids))
                    )

                    await cleanup_connection.execute(
                        delete(WorkflowRun).where(WorkflowRun.id.in_(run_ids))
                    )

                    await cleanup_connection.execute(
                        delete(WorkflowVersion).where(
                            WorkflowVersion.workflow_id == workflow_id
                        )
                    )

                    await cleanup_connection.execute(
                        delete(Workflow).where(Workflow.id == workflow_id)
                    )
        finally:
            await engine.dispose()
