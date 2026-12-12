from collections import deque
from typing import Any

from packages.nexus_core.workflows.schemas import WorkflowDefinition


class WorkflowValidationError(ValueError):
    """Raised when a workflow definition contains an invalid dependency graph."""


def topological_sort(definition: WorkflowDefinition) -> list[str]:
    """Validate a workflow DAG and return its deterministic execution order."""
    tasks_by_key = {}
    for task in definition.tasks:
        if task.task_key in tasks_by_key:
            raise WorkflowValidationError(f"Duplicate task key: '{task.task_key}'.")
        tasks_by_key[task.task_key] = task

    adjacency: dict[str, list[str]] = {task_key: [] for task_key in tasks_by_key}
    in_degree: dict[str, int] = {task_key: 0 for task_key in tasks_by_key}

    for task in definition.tasks:
        for dependency in task.depends_on:
            if dependency == task.task_key:
                raise WorkflowValidationError(
                    f"Task '{task.task_key}' cannot depend on itself."
                )
            if dependency not in tasks_by_key:
                raise WorkflowValidationError(
                    f"Task '{task.task_key}' depends on unknown task '{dependency}'."
                )
            adjacency[dependency].append(task.task_key)
            in_degree[task.task_key] += 1

    ready = deque(task_key for task_key in tasks_by_key if in_degree[task_key] == 0)
    execution_order = []

    while ready:
        task_key = ready.popleft()
        execution_order.append(task_key)

        for dependent in adjacency[task_key]:
            in_degree[dependent] -= 1
            if in_degree[dependent] == 0:
                ready.append(dependent)

    if len(execution_order) != len(tasks_by_key):
        cyclic_tasks = [
            task_key for task_key in tasks_by_key if in_degree[task_key] > 0
        ]
        raise WorkflowValidationError(
            f"Workflow contains a cycle involving: {', '.join(cyclic_tasks)}."
        )

    return execution_order


def validate_workflow(
    payload: dict[str, Any],
) -> tuple[WorkflowDefinition, list[str]]:
    """Validate a raw workflow payload and return its execution order."""
    definition = WorkflowDefinition.model_validate(payload)
    execution_order = topological_sort(definition)
    return definition, execution_order
