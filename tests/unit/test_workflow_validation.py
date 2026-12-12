import pytest
from pydantic import ValidationError

from packages.nexus_core.workflows import (
    WorkflowDefinition,
    WorkflowValidationError,
    validate_workflow,
)


def test_valid_workflow_returns_definition_and_execution_order() -> None:
    payload = {
        "tasks": [
            {"task_key": "fetch", "task_type": "http_request"},
            {
                "task_key": "summarize",
                "task_type": "llm_inference",
                "depends_on": ["fetch"],
            },
        ]
    }

    definition, execution_order = validate_workflow(payload)

    assert isinstance(definition, WorkflowDefinition)
    assert [task.task_key for task in definition.tasks] == ["fetch", "summarize"]
    assert execution_order == ["fetch", "summarize"]


def test_unknown_dependency_raises_workflow_validation_error() -> None:
    payload = {
        "tasks": [
            {
                "task_key": "summarize",
                "task_type": "llm_inference",
                "depends_on": ["missing"],
            }
        ]
    }

    with pytest.raises(WorkflowValidationError, match="unknown task"):
        validate_workflow(payload)


def test_invalid_schema_raises_pydantic_validation_error() -> None:
    with pytest.raises(ValidationError):
        validate_workflow({"tasks": []})
