import uuid

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from packages.nexus_core.database.models import (
    ExecutionEvent,
    OutboxEvent,
    Task,
    TaskDependency,
    Workflow,
    WorkflowRun,
    WorkflowVersion,
)
from packages.nexus_core.workflows import validate_workflow
from packages.nexus_core.workflows.service import submit_workflow


@pytest.mark.asyncio
async def test_submit_workflow_creates_execution_records(
    db_session: AsyncSession,
) -> None:
    """Verify submission creates the workflow, run, tasks and events."""
    payload = {
        "schema_version": 1,
        "tasks": [
            {
                "task_key": "start",
                "task_type": "data_fetch",
                "input_data": {"source": "example"},
            },
            {
                "task_key": "left",
                "task_type": "transform",
                "depends_on": ["start"],
            },
            {
                "task_key": "right",
                "task_type": "transform",
                "depends_on": ["start"],
            },
            {
                "task_key": "finish",
                "task_type": "aggregate",
                "depends_on": ["left", "right"],
            },
        ],
    }
    definition, execution_order = validate_workflow(payload)

    workflow_run = await submit_workflow(
        db_session,
        name=f"integration-{uuid.uuid4()}",
        definition=definition,
        input_data={"request_id": "submission-test"},
    )

    assert workflow_run.id is not None
    assert workflow_run.status == "pending"
    assert workflow_run.input_data == {"request_id": "submission-test"}

    version = await db_session.scalar(
        select(WorkflowVersion).where(
            WorkflowVersion.id == workflow_run.workflow_version_id
        )
    )
    assert version is not None
    assert version.version_number == 1
    assert version.definition == definition.model_dump(mode="json")

    persisted_tasks = list(
        await db_session.scalars(
            select(Task).where(Task.workflow_run_id == workflow_run.id)
        )
    )
    tasks_by_key = {task.task_key: task for task in persisted_tasks}
    assert list(tasks_by_key) == execution_order
    assert tasks_by_key["start"].status == "ready"
    assert all(
        tasks_by_key[task_key].status == "pending"
        for task_key in ("left", "right", "finish")
    )

    persisted_dependencies = list(await db_session.scalars(select(TaskDependency)))
    task_keys_by_id = {task.id: task.task_key for task in persisted_tasks}
    assert {
        (
            task_keys_by_id[dependency.task_id],
            task_keys_by_id[dependency.depends_on_task_id],
        )
        for dependency in persisted_dependencies
    } == {
        ("left", "start"),
        ("right", "start"),
        ("finish", "left"),
        ("finish", "right"),
    }

    execution_events = list(
        await db_session.scalars(
            select(ExecutionEvent).where(
                ExecutionEvent.workflow_run_id == workflow_run.id
            )
        )
    )
    assert len(execution_events) == 1
    assert execution_events[0].task_id == tasks_by_key["start"].id
    assert execution_events[0].event_type == "task.ready"

    outbox_events = list(
        await db_session.scalars(
            select(OutboxEvent).where(
                OutboxEvent.aggregate_id == tasks_by_key["start"].id
            )
        )
    )
    assert len(outbox_events) == 1
    assert outbox_events[0].aggregate_type == "task"
    assert outbox_events[0].event_type == "task.ready"
    assert outbox_events[0].payload["task_key"] == "start"


@pytest.mark.asyncio
async def test_submit_workflow_rejects_empty_name(db_session: AsyncSession) -> None:
    definition, _ = validate_workflow(
        {"tasks": [{"task_key": "start", "task_type": "data_fetch"}]}
    )

    with pytest.raises(ValueError, match="Workflow name cannot be empty"):
        await submit_workflow(db_session, name="  ", definition=definition)


@pytest.mark.asyncio
async def test_submit_workflow_rolls_back_with_caller_transaction(
    db_session: AsyncSession,
) -> None:
    """Verify submission records disappear when the caller rolls back."""
    workflow_name = f"rollback-{uuid.uuid4()}"
    workflow_run_id: uuid.UUID | None = None
    payload = {
        "schema_version": 1,
        "tasks": [
            {
                "task_key": "fetch",
                "task_type": "data_fetch",
            },
            {
                "task_key": "process",
                "task_type": "data_transform",
                "depends_on": ["fetch"],
            },
        ],
    }
    definition, _ = validate_workflow(payload)

    with pytest.raises(RuntimeError, match="Simulated caller failure"):
        async with db_session.begin_nested():
            workflow_run = await submit_workflow(
                db_session,
                name=workflow_name,
                definition=definition,
            )
            workflow_run_id = workflow_run.id
            raise RuntimeError("Simulated caller failure")

    assert workflow_run_id is not None
    workflow_count = await db_session.scalar(
        select(func.count()).select_from(Workflow).where(Workflow.name == workflow_name)
    )
    run_count = await db_session.scalar(
        select(func.count())
        .select_from(WorkflowRun)
        .where(WorkflowRun.id == workflow_run_id)
    )
    outbox_count = await db_session.scalar(
        select(func.count())
        .select_from(OutboxEvent)
        .where(
            OutboxEvent.payload["workflow_run_id"].as_string() == str(workflow_run_id)
        )
    )

    assert workflow_count == 0
    assert run_count == 0
    assert outbox_count == 0
