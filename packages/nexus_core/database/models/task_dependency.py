import uuid

from sqlalchemy import CheckConstraint, ForeignKey, Index
from sqlalchemy.orm import Mapped, mapped_column

from packages.nexus_core.database.base import Base


class TaskDependency(Base):
    """Represents a dependency between two tasks in a workflow run."""

    __tablename__ = "task_dependencies"

    __table_args__ = (
        CheckConstraint(
            "task_id != depends_on_task_id",
            name="no_self_dependency",
        ),
        Index(
            "ix_task_dependencies_depends_on_task_id",
            "depends_on_task_id",
        ),
    )

    task_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tasks.id", ondelete="CASCADE"),
        primary_key=True,
    )

    depends_on_task_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tasks.id", ondelete="CASCADE"),
        primary_key=True,
    )
