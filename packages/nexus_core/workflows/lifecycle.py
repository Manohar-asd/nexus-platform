from __future__ import annotations

import heapq
import logging
import uuid
from collections import defaultdict
from typing import Literal

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from packages.nexus_core.database.models import (
    ExecutionEvent,
    OutboxEvent,
    Task,
    TaskDependency,
    WorkflowRun,
)

logger = logging.getLogger(__name__)

# Callers lock WorkflowRun before task rows to prevent lifecycle lock cycles.


async def release_dependents(
    session: AsyncSession,
    run_id: uuid.UUID,
    completed_task_id: uuid.UUID,
) -> list[uuid.UUID]:
    """Release eligible children; the caller must hold the WorkflowRun row lock."""
    await session.flush()

    parent = aliased(Task)
    child = aliased(Task)
    direct_child_ids = (
        select(child.id)
        .select_from(TaskDependency)
        .join(parent, parent.id == TaskDependency.depends_on_task_id)
        .join(child, child.id == TaskDependency.task_id)
        .where(
            TaskDependency.depends_on_task_id == completed_task_id,
            parent.id == completed_task_id,
            parent.workflow_run_id == run_id,
            parent.status == "succeeded",
            child.workflow_run_id == run_id,
        )
    )
    children = list(
        await session.scalars(
            select(Task)
            .where(Task.id.in_(direct_child_ids), Task.workflow_run_id == run_id)
            .order_by(Task.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    )
    if not children:
        return []

    child_ids = {task.id for task in children}
    child = aliased(Task)
    parent = aliased(Task)
    dependency_rows = await session.execute(
        select(
            child.id,
            parent.id,
            parent.workflow_run_id,
            parent.status,
        )
        .select_from(TaskDependency)
        .join(child, child.id == TaskDependency.task_id)
        .join(parent, parent.id == TaskDependency.depends_on_task_id)
        .where(
            child.id.in_(child_ids),
            child.workflow_run_id == run_id,
        )
    )

    parents_by_child: dict[uuid.UUID, list[tuple[uuid.UUID, str]]] = defaultdict(list)
    cross_run_children: set[uuid.UUID] = set()
    for child_id, parent_id, parent_run_id, parent_status in dependency_rows:
        if parent_run_id != run_id:
            cross_run_children.add(child_id)
            logger.error(
                "Task dependency crosses workflow run boundary",
                extra={
                    "task_id": str(child_id),
                    "parent_task_id": str(parent_id),
                    "workflow_run_id": str(run_id),
                    "parent_workflow_run_id": str(parent_run_id),
                },
            )
            continue
        parents_by_child[child_id].append((parent_id, parent_status))

    released_ids: list[uuid.UUID] = []
    for task in children:
        if task.status != "pending" or task.id in cross_run_children:
            continue

        parents = parents_by_child[task.id]
        if not parents or any(status != "succeeded" for _, status in parents):
            continue

        task.status = "ready"
        event_payload = {
            "task_id": str(task.id),
            "workflow_run_id": str(run_id),
            "task_key": task.task_key,
            "task_type": task.task_type,
            "input_data": task.input_data,
        }
        session.add_all(
            [
                ExecutionEvent(
                    workflow_run_id=run_id,
                    task_id=task.id,
                    event_type="task.ready",
                    event_data=event_payload,
                ),
                OutboxEvent(
                    aggregate_type="task",
                    aggregate_id=task.id,
                    event_type="task.ready",
                    payload=event_payload,
                ),
            ]
        )
        released_ids.append(task.id)

    await session.flush()
    return sorted(released_ids)


async def cancel_descendants(
    session: AsyncSession,
    run_id: uuid.UUID,
    failed_task_id: uuid.UUID,
) -> list[uuid.UUID]:
    """Cancel pending descendants; the caller must hold the WorkflowRun row lock."""
    await session.flush()

    parent = aliased(Task)
    child = aliased(Task)
    descendants = (
        select(child.id.label("task_id"))
        .select_from(TaskDependency)
        .join(parent, parent.id == TaskDependency.depends_on_task_id)
        .join(child, child.id == TaskDependency.task_id)
        .where(
            parent.id == failed_task_id,
            parent.workflow_run_id == run_id,
            child.workflow_run_id == run_id,
        )
        .cte("descendants", recursive=True)
    )

    recursive_parent = aliased(Task)
    recursive_child = aliased(Task)
    recursive_step = (
        select(recursive_child.id.label("task_id"))
        .select_from(descendants)
        .join(
            TaskDependency,
            TaskDependency.depends_on_task_id == descendants.c.task_id,
        )
        .join(
            recursive_parent,
            recursive_parent.id == TaskDependency.depends_on_task_id,
        )
        .join(recursive_child, recursive_child.id == TaskDependency.task_id)
        .where(
            recursive_parent.workflow_run_id == run_id,
            recursive_child.workflow_run_id == run_id,
        )
    )
    descendants = descendants.union(recursive_step)

    locked_tasks = list(
        await session.scalars(
            select(Task)
            .where(
                Task.id.in_(select(descendants.c.task_id)),
                Task.workflow_run_id == run_id,
            )
            .order_by(Task.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    )
    if not locked_tasks:
        return []

    tasks_by_id = {task.id: task for task in locked_tasks}
    parent = aliased(Task)
    child = aliased(Task)
    dependency_rows = await session.execute(
        select(parent.id, parent.status, child.id)
        .select_from(TaskDependency)
        .join(child, child.id == TaskDependency.task_id)
        .join(parent, parent.id == TaskDependency.depends_on_task_id)
        .where(
            child.id.in_(tasks_by_id),
            child.workflow_run_id == run_id,
            parent.workflow_run_id == run_id,
        )
    )

    parents_by_child: dict[uuid.UUID, list[uuid.UUID]] = defaultdict(list)
    statuses: dict[uuid.UUID, str] = {}
    children_by_parent: dict[uuid.UUID, list[uuid.UUID]] = defaultdict(list)
    indegree = {task_id: 0 for task_id in tasks_by_id}
    for parent_id, parent_status, child_id in dependency_rows:
        parents_by_child[child_id].append(parent_id)
        statuses[parent_id] = parent_status
        if parent_id in tasks_by_id:
            children_by_parent[parent_id].append(child_id)
            indegree[child_id] += 1

    topological_ready = [task_id for task_id, degree in indegree.items() if degree == 0]
    heapq.heapify(topological_ready)
    topological_order: list[uuid.UUID] = []
    while topological_ready:
        task_id = heapq.heappop(topological_ready)
        topological_order.append(task_id)
        for child_id in children_by_parent[task_id]:
            indegree[child_id] -= 1
            if indegree[child_id] == 0:
                heapq.heappush(topological_ready, child_id)

    if len(topological_order) != len(tasks_by_id):
        raise RuntimeError(
            "Cycle detected in persisted task dependencies during cancellation."
        )

    cancelled_ids: list[uuid.UUID] = []
    for task_id in topological_order:
        task = tasks_by_id[task_id]
        if task.status != "pending":
            if task.status not in {"succeeded", "failed", "cancelled"}:
                logger.info(
                    "Skipping non-pending descendant during cancellation",
                    extra={
                        "task_id": str(task_id),
                        "workflow_run_id": str(run_id),
                        "status": task.status,
                    },
                )
            continue

        failed_parents = [
            parent_id
            for parent_id in parents_by_child[task_id]
            if statuses.get(parent_id) in {"failed", "cancelled"}
        ]
        if not failed_parents:
            continue

        upstream_task_id = min(failed_parents)
        finished_at = await session.scalar(
            update(Task)
            .where(
                Task.id == task_id,
                Task.workflow_run_id == run_id,
                Task.status == "pending",
            )
            .values(
                status="cancelled",
                finished_at=func.clock_timestamp(),
                worker_id=None,
                lease_expires_at=None,
            )
            .returning(Task.finished_at)
            .execution_options(synchronize_session=False)
        )
        if finished_at is None:
            continue

        task.status = "cancelled"
        task.finished_at = finished_at
        task.worker_id = None
        task.lease_expires_at = None
        statuses[task_id] = "cancelled"
        cancelled_ids.append(task_id)
        session.add(
            ExecutionEvent(
                workflow_run_id=run_id,
                task_id=task_id,
                event_type="task.cancelled",
                event_data={
                    "task_id": str(task_id),
                    "workflow_run_id": str(run_id),
                    "reason": "upstream_failed",
                    "upstream_task_id": str(upstream_task_id),
                },
            )
        )

    await session.flush()
    return sorted(cancelled_ids)


async def finalize_run_if_complete(
    session: AsyncSession,
    run_id: uuid.UUID,
) -> Literal["succeeded", "failed"] | None:
    """Finalize a run; the caller must hold the WorkflowRun row lock."""
    await session.flush()
    run = await session.scalar(
        select(WorkflowRun)
        .where(WorkflowRun.id == run_id)
        .execution_options(populate_existing=True)
    )
    if run is None or run.status != "running":
        return None

    task_statuses = list(
        await session.scalars(select(Task.status).where(Task.workflow_run_id == run_id))
    )
    terminal_statuses = {"succeeded", "failed", "cancelled"}
    if any(status not in terminal_statuses for status in task_statuses):
        return None

    final_status: Literal["succeeded", "failed"] = (
        "succeeded"
        if all(status == "succeeded" for status in task_statuses)
        else "failed"
    )
    finished_at = await session.scalar(
        update(WorkflowRun)
        .where(
            WorkflowRun.id == run_id,
            WorkflowRun.status == "running",
        )
        .values(status=final_status, finished_at=func.clock_timestamp())
        .returning(WorkflowRun.finished_at)
        .execution_options(synchronize_session=False)
    )
    if finished_at is None:
        return None

    run.status = final_status
    run.finished_at = finished_at
    return final_status
