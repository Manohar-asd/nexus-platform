import uuid

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from packages.nexus_core.database.models import OutboxEvent, Task


async def claim_ready_tasks(
    session: AsyncSession,
    *,
    batch_size: int = 10,
) -> list[Task]:
    """Claim eligible tasks and create queue events atomically."""
    if batch_size < 1:
        raise ValueError("Batch size must be at least 1.")

    statement = (
        select(Task)
        .where(
            Task.status == "ready",
            Task.available_at <= func.now(),
        )
        .order_by(
            Task.priority.desc(),
            Task.created_at.asc(),
            Task.id.asc(),
        )
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )
    result = await session.scalars(statement)
    tasks = list(result.all())

    outbox_events = []
    for task in tasks:
        task.status = "queued"
        task.queued_at = func.clock_timestamp()
        event_id = uuid.uuid4()
        outbox_events.append(
            OutboxEvent(
                id=event_id,
                aggregate_type="task",
                aggregate_id=task.id,
                event_type="task.queued",
                payload={
                    "event_id": str(event_id),
                    "task_id": str(task.id),
                    "workflow_run_id": str(task.workflow_run_id),
                    "task_key": task.task_key,
                    "task_type": task.task_type,
                    "input_data": task.input_data,
                },
            )
        )

    session.add_all(outbox_events)
    await session.flush()
    return tasks
