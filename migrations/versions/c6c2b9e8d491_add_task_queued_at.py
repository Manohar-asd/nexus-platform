"""Track when tasks enter the queue.

Revision ID: c6c2b9e8d491
Revises: ab21db0a9e64
Create Date: 2026-12-19

Existing QUEUED tasks receive the migration-time clock timestamp so they get
a full delivery-timeout grace period before any stale-queue recovery can act.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "c6c2b9e8d491"
down_revision: str | Sequence[str] | None = "ab21db0a9e64"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "tasks",
        sa.Column("queued_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.execute(
        sa.text(
            "UPDATE tasks SET queued_at = clock_timestamp() WHERE status = 'queued'"
        )
    )
    op.create_check_constraint(
        op.f("ck_tasks_queued_at_required_when_queued"),
        "tasks",
        "status <> 'queued' OR queued_at IS NOT NULL",
    )
    op.create_index(
        "ix_tasks_queued_at_queued",
        "tasks",
        ["queued_at"],
        unique=False,
        postgresql_where=sa.text("status = 'queued'"),
    )


def downgrade() -> None:
    op.drop_constraint(
        op.f("ck_tasks_queued_at_required_when_queued"),
        "tasks",
        type_="check",
    )
    op.drop_index("ix_tasks_queued_at_queued", table_name="tasks")
    op.drop_column("tasks", "queued_at")
