import pytest
from pydantic import ValidationError

from packages.nexus_core.workflows import TaskDefinition, WorkflowDefinition


def test_task_defaults_are_independent() -> None:
    first = TaskDefinition(task_key="first", task_type="http_request")
    second = TaskDefinition(task_key="second", task_type="http_request")

    first.depends_on.append("other")
    first.input_data["key"] = "value"

    assert second.depends_on == []
    assert second.input_data == {}


@pytest.mark.parametrize("dependencies", [[""], ["same", "same"]])
def test_rejects_empty_or_duplicate_dependencies(dependencies: list[str]) -> None:
    with pytest.raises(ValidationError):
        TaskDefinition(
            task_key="task",
            task_type="http_request",
            depends_on=dependencies,
        )


def test_strips_task_strings_and_forbids_extra_fields() -> None:
    task = TaskDefinition(
        task_key=" task ",
        task_type=" http_request ",
        depends_on=[" upstream "],
    )

    assert task.task_key == "task"
    assert task.task_type == "http_request"
    assert task.depends_on == ["upstream"]

    with pytest.raises(ValidationError):
        TaskDefinition(task_key="task", task_type="http_request", unexpected=True)


def test_workflow_requires_at_least_one_task_and_schema_version_one() -> None:
    with pytest.raises(ValidationError):
        WorkflowDefinition(tasks=[])

    with pytest.raises(ValidationError):
        WorkflowDefinition(schema_version=2, tasks=[])


def test_workflow_rejects_duplicate_task_keys() -> None:
    payload = {
        "schema_version": 1,
        "tasks": [
            {"task_key": "fetch", "task_type": "http_request"},
            {"task_key": "fetch", "task_type": "llm_inference"},
        ],
    }

    with pytest.raises(ValidationError):
        WorkflowDefinition.model_validate(payload)
