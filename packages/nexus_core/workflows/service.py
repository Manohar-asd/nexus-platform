from typing import Any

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
from packages.nexus_core.workflows.schemas import WorkflowDefinition
from packages.nexus_core.workflows.validation import topological_sort


async def submit_workflow(
    session: AsyncSession,
    *,
    name: str,
    definition: WorkflowDefinition,
    input_data: dict[str, Any] | None = None,
) -> WorkflowRun:
    """Validate and persist a new workflow submission atomically."""
    name = name.strip()
    if not name:
        raise ValueError("Workflow name cannot be empty.")
    if len(name) > 255:
        raise ValueError("Workflow name cannot exceed 255 characters.")

    execution_order = topological_sort(definition)

    workflow = Workflow(name=name)
    session.add(workflow)
    await session.flush()

    version = WorkflowVersion(
        workflow_id=workflow.id,
        version_number=1,
        definition=definition.model_dump(mode="json"),
    )
    session.add(version)
    await session.flush()

    workflow_run = WorkflowRun(
        workflow_version_id=version.id,
        input_data=input_data if input_data is not None else {},
    )
    session.add(workflow_run)
    await session.flush()

    tasks_by_key: dict[str, Task] = {}
    definitions_by_key = {task.task_key: task for task in definition.tasks}
    for task_key in execution_order:
        task_definition = definitions_by_key[task_key]
        task = Task(
            workflow_run_id=workflow_run.id,
            task_key=task_definition.task_key,
            task_type=task_definition.task_type,
            input_data=task_definition.input_data,
            status="ready" if not task_definition.depends_on else "pending",
        )
        session.add(task)
        tasks_by_key[task_key] = task
    await session.flush()

    dependencies = [
        TaskDependency(
            task_id=tasks_by_key[task.task_key].id,
            depends_on_task_id=tasks_by_key[dependency].id,
        )
        for task in definition.tasks
        for dependency in task.depends_on
    ]
    session.add_all(dependencies)

    ready_tasks = [
        tasks_by_key[task_key]
        for task_key in execution_order
        if not definitions_by_key[task_key].depends_on
    ]
    for task in ready_tasks:
        event_payload = {
            "task_id": str(task.id),
            "workflow_run_id": str(workflow_run.id),
            "task_key": task.task_key,
            "task_type": task.task_type,
            "input_data": task.input_data,
        }
        session.add(
            ExecutionEvent(
                workflow_run_id=workflow_run.id,
                task_id=task.id,
                event_type="task.ready",
                event_data=event_payload,
            )
        )
        session.add(
            OutboxEvent(
                aggregate_type="task",
                aggregate_id=task.id,
                event_type="task.ready",
                payload=event_payload,
            )
        )

    await session.flush()
    return workflow_run
