import uuid

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from packages.nexus_core.database.models import (
    ExecutionEvent,
    Task,
    TaskDependency,
    Worker,
    Workflow,
    WorkflowRun,
    WorkflowVersion,
)
from packages.nexus_core.workflows import WorkflowDefinition, validate_workflow


@pytest.mark.asyncio
async def test_execution_event_round_trip(db_session: AsyncSession) -> None:
    event_data = {"message": "task started", "attempt": 1}

    workflow = Workflow(name=f"integration-{uuid.uuid4()}")
    db_session.add(workflow)
    await db_session.flush()

    workflow_version = WorkflowVersion(
        workflow_id=workflow.id,
        version_number=1,
        definition={"tasks": []},
    )
    db_session.add(workflow_version)
    await db_session.flush()

    workflow_run = WorkflowRun(
        workflow_version_id=workflow_version.id,
        input_data={},
    )
    worker = Worker(
        name=f"integration-{uuid.uuid4()}",
        hostname="integration-test",
    )
    db_session.add_all([workflow_run, worker])
    await db_session.flush()

    task = Task(
        workflow_run_id=workflow_run.id,
        task_key=f"integration-{uuid.uuid4()}",
        task_type="integration_test",
        input_data={},
        worker_id=worker.id,
    )
    db_session.add(task)
    await db_session.flush()

    event = ExecutionEvent(
        workflow_run_id=workflow_run.id,
        task_id=task.id,
        worker_id=worker.id,
        event_type="task.started",
        event_data=event_data,
    )
    db_session.add(event)
    await db_session.flush()

    persisted_event = await db_session.scalar(
        select(ExecutionEvent).where(ExecutionEvent.id == event.id)
    )

    assert persisted_event is not None
    assert persisted_event.workflow_run_id == workflow_run.id
    assert persisted_event.task_id == task.id
    assert persisted_event.worker_id == worker.id
    assert persisted_event.event_type == "task.started"
    assert persisted_event.event_data == event_data
    assert persisted_event.created_at is not None


@pytest.mark.asyncio
async def test_workflow_version_must_be_unique(db_session: AsyncSession) -> None:
    workflow = Workflow(name=f"integration-{uuid.uuid4()}")
    db_session.add(workflow)
    await db_session.flush()

    first_version = WorkflowVersion(
        workflow_id=workflow.id,
        version_number=1,
        definition={"tasks": []},
    )
    db_session.add(first_version)
    await db_session.flush()

    duplicate_version = WorkflowVersion(
        workflow_id=workflow.id,
        version_number=1,
        definition={"tasks": []},
    )
    db_session.add(duplicate_version)
    with pytest.raises(IntegrityError):
        await db_session.flush()


@pytest.mark.asyncio
async def test_task_rejects_invalid_status(db_session: AsyncSession) -> None:
    workflow = Workflow(name=f"integration-{uuid.uuid4()}")
    db_session.add(workflow)
    await db_session.flush()

    version = WorkflowVersion(
        workflow_id=workflow.id,
        version_number=1,
        definition={"tasks": []},
    )
    db_session.add(version)
    await db_session.flush()

    workflow_run = WorkflowRun(
        workflow_version_id=version.id,
        input_data={},
    )
    db_session.add(workflow_run)
    await db_session.flush()

    invalid_task = Task(
        workflow_run_id=workflow_run.id,
        task_key="invalid-status-task",
        task_type="integration_test",
        input_data={},
        status="teleport",
    )
    db_session.add(invalid_task)
    with pytest.raises(IntegrityError):
        await db_session.flush()


@pytest.mark.asyncio
async def test_queued_task_requires_queued_at(db_session: AsyncSession) -> None:
    workflow = Workflow(name=f"integration-{uuid.uuid4()}")
    db_session.add(workflow)
    await db_session.flush()

    version = WorkflowVersion(
        workflow_id=workflow.id,
        version_number=1,
        definition={"tasks": []},
    )
    db_session.add(version)
    await db_session.flush()

    workflow_run = WorkflowRun(
        workflow_version_id=version.id,
        input_data={},
    )
    db_session.add(workflow_run)
    await db_session.flush()

    queued_task = Task(
        workflow_run_id=workflow_run.id,
        task_key="queued-without-timestamp",
        task_type="integration_test",
        input_data={},
        status="queued",
    )
    db_session.add(queued_task)
    with pytest.raises(IntegrityError):
        await db_session.flush()


@pytest.mark.asyncio
async def test_task_cannot_depend_on_itself(db_session: AsyncSession) -> None:
    workflow = Workflow(name=f"integration-{uuid.uuid4()}")
    db_session.add(workflow)
    await db_session.flush()

    version = WorkflowVersion(
        workflow_id=workflow.id,
        version_number=1,
        definition={"tasks": []},
    )
    db_session.add(version)
    await db_session.flush()

    workflow_run = WorkflowRun(
        workflow_version_id=version.id,
        input_data={},
    )
    db_session.add(workflow_run)
    await db_session.flush()

    task = Task(
        workflow_run_id=workflow_run.id,
        task_key="self-dependent-task",
        task_type="integration_test",
        input_data={},
    )
    db_session.add(task)
    await db_session.flush()

    dependency = TaskDependency(
        task_id=task.id,
        depends_on_task_id=task.id,
    )
    db_session.add(dependency)
    with pytest.raises(IntegrityError):
        await db_session.flush()


@pytest.mark.asyncio
async def test_workflow_definition_jsonb_round_trip(db_session: AsyncSession) -> None:
    """Verify validated workflow definitions survive JSONB persistence."""
    payload = {
        "schema_version": 1,
        "tasks": [
            {
                "task_key": "fetch_document",
                "task_type": "http_request",
                "depends_on": [],
                "input_data": {"url": "https://example.com/document"},
            },
            {
                "task_key": "summarize",
                "task_type": "llm_inference",
                "depends_on": ["fetch_document"],
                "input_data": {"model": "local-model"},
            },
        ],
    }

    definition, execution_order = validate_workflow(payload)
    assert execution_order == ["fetch_document", "summarize"]

    workflow = Workflow(name=f"integration-{uuid.uuid4()}")
    db_session.add(workflow)
    await db_session.flush()

    version = WorkflowVersion(
        workflow_id=workflow.id,
        version_number=1,
        definition=definition.model_dump(mode="json"),
    )
    db_session.add(version)
    await db_session.flush()

    persisted_definition = await db_session.scalar(
        select(WorkflowVersion.definition).where(WorkflowVersion.id == version.id)
    )
    assert persisted_definition is not None

    restored_definition = WorkflowDefinition.model_validate(persisted_definition)
    assert restored_definition == definition
    assert restored_definition.model_dump(mode="json") == payload
