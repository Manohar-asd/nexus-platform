from typing import Any, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)


class TaskDefinition(BaseModel):
    """Schema describing one task in a workflow."""

    model_config = ConfigDict(
        extra="forbid",
        str_strip_whitespace=True,
    )

    task_key: str = Field(min_length=1, max_length=255)
    task_type: str = Field(min_length=1, max_length=100)
    depends_on: list[str] = Field(default_factory=list)
    input_data: dict[str, Any] = Field(default_factory=dict)

    @field_validator("depends_on")
    @classmethod
    def validate_dependencies(cls, dependencies: list[str]) -> list[str]:
        """Reject empty or duplicate dependency identifiers."""
        if any(not dependency for dependency in dependencies):
            raise ValueError("Dependency identifiers cannot be empty.")
        if len(dependencies) != len(set(dependencies)):
            raise ValueError("Duplicate dependencies are not allowed.")
        return dependencies


class WorkflowDefinition(BaseModel):
    """Schema describing a complete workflow definition."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = 1
    tasks: list[TaskDefinition] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_unique_task_keys(self) -> Self:
        """Ensure every task has a unique identifier."""
        task_keys = [task.task_key for task in self.tasks]
        if len(task_keys) != len(set(task_keys)):
            raise ValueError("Task keys must be unique.")
        return self
