import pytest

from packages.nexus_core.workflows.schemas import TaskDefinition, WorkflowDefinition
from packages.nexus_core.workflows.validation import (
    WorkflowValidationError,
    topological_sort,
)


def test_linear_workflow() -> None:
    workflow = WorkflowDefinition(
        tasks=[
            TaskDefinition(task_key="A", task_type="test"),
            TaskDefinition(task_key="B", task_type="test", depends_on=["A"]),
            TaskDefinition(task_key="C", task_type="test", depends_on=["B"]),
        ]
    )

    assert topological_sort(workflow) == ["A", "B", "C"]


def test_independent_tasks() -> None:
    workflow = WorkflowDefinition(
        tasks=[
            TaskDefinition(task_key="A", task_type="test"),
            TaskDefinition(task_key="B", task_type="test"),
            TaskDefinition(task_key="C", task_type="test"),
        ]
    )

    assert topological_sort(workflow) == ["A", "B", "C"]


def test_branching_workflow() -> None:
    workflow = WorkflowDefinition(
        tasks=[
            TaskDefinition(task_key="A", task_type="test"),
            TaskDefinition(task_key="B", task_type="test", depends_on=["A"]),
            TaskDefinition(task_key="C", task_type="test", depends_on=["A"]),
            TaskDefinition(task_key="D", task_type="test", depends_on=["B", "C"]),
        ]
    )

    assert topological_sort(workflow) == ["A", "B", "C", "D"]


def test_duplicate_task_keys_are_rejected() -> None:
    first = TaskDefinition(task_key="A", task_type="test")
    duplicate = TaskDefinition(task_key="A", task_type="test")
    workflow = WorkflowDefinition.model_construct(tasks=[first, duplicate])

    with pytest.raises(WorkflowValidationError, match="Duplicate task key"):
        topological_sort(workflow)


def test_unknown_dependency_is_rejected() -> None:
    workflow = WorkflowDefinition(
        tasks=[TaskDefinition(task_key="A", task_type="test", depends_on=["missing"])]
    )

    with pytest.raises(WorkflowValidationError, match="unknown task"):
        topological_sort(workflow)


def test_self_dependency_is_rejected() -> None:
    workflow = WorkflowDefinition(
        tasks=[TaskDefinition(task_key="A", task_type="test", depends_on=["A"])]
    )

    with pytest.raises(WorkflowValidationError, match="cannot depend on itself"):
        topological_sort(workflow)


def test_cycle_is_rejected() -> None:
    workflow = WorkflowDefinition(
        tasks=[
            TaskDefinition(task_key="A", task_type="test", depends_on=["B"]),
            TaskDefinition(task_key="B", task_type="test", depends_on=["A"]),
        ]
    )

    with pytest.raises(WorkflowValidationError, match="contains a cycle"):
        topological_sort(workflow)
