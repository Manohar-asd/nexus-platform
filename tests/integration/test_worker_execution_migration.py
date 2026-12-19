import os
import re
import subprocess
import sys
import uuid
from pathlib import Path

import pytest
from sqlalchemy import func, inspect, select, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from packages.nexus_core.config import get_settings
from packages.nexus_core.database.models import ExecutionEvent, Worker

_PRE_QUEUED_AT_REVISION = "ab21db0a9e64"
_HEAD_REVISION = "c6c2b9e8d491"
_PARENT_REVISION = "7e56dcdcdfd0"
_QUEUED_AT_CONSTRAINT = "ck_tasks_queued_at_required_when_queued"
_QUEUED_AT_INDEX = "ix_tasks_queued_at_queued"
_EXPECTED_TABLES = {
    "execution_events",
    "task_attempts",
    "tasks",
    "workers",
    "workflow_runs",
}


async def _read_revision_state(database_url: str) -> tuple[str, tuple[str, ...]]:
    readonly_engine = create_async_engine(
        database_url,
        connect_args={
            "server_settings": {"default_transaction_read_only": "on"},
        },
    )
    try:
        async with readonly_engine.connect() as connection:
            database_name = await connection.scalar(text("SELECT current_database()"))
            assert isinstance(database_name, str)
            version_table_exists = await connection.scalar(
                text("SELECT to_regclass('public.alembic_version') IS NOT NULL")
            )
            if version_table_exists:
                revisions = tuple(
                    await connection.scalars(
                        text(
                            "SELECT version_num FROM public.alembic_version "
                            "ORDER BY version_num"
                        )
                    )
                )
            else:
                revisions = ()
            return database_name, revisions
    finally:
        await readonly_engine.dispose()


async def _schema_state(engine: AsyncEngine) -> tuple[set[str], set[str], bool]:
    async with engine.connect() as connection:
        return await connection.run_sync(
            lambda sync_connection: (
                set(inspect(sync_connection).get_table_names()),
                {
                    column["name"]
                    for column in inspect(sync_connection).get_columns("task_attempts")
                },
                next(
                    column["nullable"]
                    for column in inspect(sync_connection).get_columns(
                        "execution_events"
                    )
                    if column["name"] == "workflow_run_id"
                ),
            )
        )


async def _queued_at_schema_state(
    engine: AsyncEngine,
) -> tuple[bool, bool, bool]:
    async with engine.connect() as connection:
        return await connection.run_sync(
            lambda sync_connection: (
                any(
                    column["name"] == "queued_at"
                    for column in inspect(sync_connection).get_columns("tasks")
                ),
                any(
                    constraint["name"] == _QUEUED_AT_CONSTRAINT
                    for constraint in inspect(sync_connection).get_check_constraints(
                        "tasks"
                    )
                ),
                any(
                    index["name"] == _QUEUED_AT_INDEX
                    for index in inspect(sync_connection).get_indexes("tasks")
                ),
            )
        )


def _run_alembic(
    *,
    arguments: tuple[str, ...],
    repository_root: Path,
    environment: dict[str, str],
    temporary_url: str,
) -> str:
    result = subprocess.run(
        [sys.executable, "-m", "alembic", *arguments],
        cwd=repository_root,
        env=environment,
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
    )
    output = f"{result.stdout}\n{result.stderr}".replace(
        temporary_url,
        make_url(temporary_url).render_as_string(hide_password=True),
    )
    if result.returncode != 0:
        pytest.fail(
            f"alembic {' '.join(arguments)} failed with exit code "
            f"{result.returncode}:\n{output[-3000:]}"
        )
    print(f"Command: {sys.executable} -m alembic {' '.join(arguments)}; exit 0.")
    return output


@pytest.mark.asyncio
async def test_worker_execution_migration_round_trip_uses_isolated_database() -> None:
    configured_url = get_settings().database_url
    configured_database = make_url(configured_url).database
    assert configured_database is not None
    development_database, development_revision_before = await _read_revision_state(
        configured_url
    )
    assert development_database == configured_database

    temporary_database = f"nexus_migtest_{uuid.uuid4().hex[:12]}"
    assert re.fullmatch(r"nexus_migtest_[0-9a-f]{12}", temporary_database)
    assert temporary_database != development_database
    configured_url_object = make_url(configured_url)
    temporary_url = configured_url_object.set(
        database=temporary_database
    ).render_as_string(hide_password=False)
    admin_url = configured_url_object.set(database="postgres").render_as_string(
        hide_password=False
    )
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    temporary_engine: AsyncEngine | None = None
    database_created = False
    repository_root = Path(__file__).resolve().parents[2]
    alembic_environment = os.environ.copy()
    alembic_environment["DATABASE_URL"] = temporary_url

    try:
        try:
            async with admin_engine.connect() as admin_connection:
                existing_database = await admin_connection.scalar(
                    text(
                        "SELECT EXISTS (SELECT 1 FROM pg_database "
                        "WHERE datname = :database_name)"
                    ),
                    {"database_name": temporary_database},
                )
                assert not existing_database
                await admin_connection.execute(
                    text(f'CREATE DATABASE "{temporary_database}"')
                )
            database_created = True
        except DBAPIError as error:
            sqlstate = getattr(error.orig, "sqlstate", None)
            pytest.fail(
                "Could not create the isolated migration database "
                f"(SQLSTATE {sqlstate}); the PostgreSQL role must have "
                "CREATEDB privilege."
            )

        temporary_engine = create_async_engine(temporary_url)
        async with temporary_engine.connect() as connection:
            actual_database = await connection.scalar(text("SELECT current_database()"))
            print(f"Isolated migration database: {actual_database}")
            assert isinstance(actual_database, str)
            assert actual_database.startswith("nexus_migtest_")
            assert actual_database == temporary_database
            assert actual_database != development_database

        current_output = _run_alembic(
            arguments=("current",),
            repository_root=repository_root,
            environment=alembic_environment,
            temporary_url=temporary_url,
        )
        reported_revisions = re.findall(
            r"(?<![A-Za-z0-9_])[0-9a-f]{12}(?![A-Za-z0-9_])",
            current_output,
        )
        async with temporary_engine.connect() as connection:
            version_table_exists = await connection.scalar(
                text("SELECT to_regclass('public.alembic_version') IS NOT NULL")
            )
            current_revisions = (
                tuple(
                    await connection.scalars(
                        text(
                            "SELECT version_num FROM public.alembic_version "
                            "ORDER BY version_num"
                        )
                    )
                )
                if version_table_exists
                else ()
            )
        assert not reported_revisions
        assert not current_revisions
        print("Alembic current preflight: no revision reported.")

        _run_alembic(
            arguments=("upgrade", _PRE_QUEUED_AT_REVISION),
            repository_root=repository_root,
            environment=alembic_environment,
            temporary_url=temporary_url,
        )
        async with temporary_engine.connect() as connection:
            revisions = tuple(
                await connection.scalars(
                    text(
                        "SELECT version_num FROM public.alembic_version "
                        "ORDER BY version_num"
                    )
                )
            )
        assert revisions == (_PRE_QUEUED_AT_REVISION,)

        workflow_id = uuid.uuid4()
        version_id = uuid.uuid4()
        run_id = uuid.uuid4()
        task_id = uuid.uuid4()
        async with temporary_engine.begin() as connection:
            await connection.execute(
                text("INSERT INTO workflows (id, name) VALUES (:id, :name)"),
                {"id": workflow_id, "name": "queued-at-migration"},
            )
            await connection.execute(
                text(
                    "INSERT INTO workflow_versions "
                    "(id, workflow_id, version_number, definition) "
                    "VALUES (:id, :workflow_id, 1, CAST(:definition AS jsonb))"
                ),
                {
                    "id": version_id,
                    "workflow_id": workflow_id,
                    "definition": '{"tasks": []}',
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO workflow_runs "
                    "(id, workflow_version_id, status, input_data) "
                    "VALUES (:id, :version_id, 'pending', CAST(:input_data AS jsonb))"
                ),
                {
                    "id": run_id,
                    "version_id": version_id,
                    "input_data": "{}",
                },
            )
            await connection.execute(
                text(
                    "INSERT INTO tasks "
                    "(id, workflow_run_id, task_key, task_type, status, input_data) "
                    "VALUES (:id, :run_id, 'migration-queued-task', "
                    "'integration_test', 'queued', CAST(:input_data AS jsonb))"
                ),
                {"id": task_id, "run_id": run_id, "input_data": "{}"},
            )

        _run_alembic(
            arguments=("upgrade", "head"),
            repository_root=repository_root,
            environment=alembic_environment,
            temporary_url=temporary_url,
        )
        tables, attempt_columns, workflow_run_nullable = await _schema_state(
            temporary_engine
        )
        assert _EXPECTED_TABLES <= tables
        assert "result_data" in attempt_columns
        assert workflow_run_nullable
        upgraded_schema = (tables, attempt_columns, workflow_run_nullable)
        assert await _queued_at_schema_state(temporary_engine) == (True, True, True)
        async with temporary_engine.connect() as connection:
            revisions = tuple(
                await connection.scalars(
                    text(
                        "SELECT version_num FROM public.alembic_version "
                        "ORDER BY version_num"
                    )
                )
            )
            backfill_is_valid = await connection.scalar(
                text(
                    "SELECT status = 'queued' AND queued_at IS NOT NULL "
                    "AND queued_at <= clock_timestamp() FROM tasks WHERE id = :task_id"
                ),
                {"task_id": task_id},
            )
        assert revisions == (_HEAD_REVISION,)
        assert backfill_is_valid

        with pytest.raises(IntegrityError):
            async with temporary_engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO tasks "
                        "(id, workflow_run_id, task_key, task_type, status, input_data) "
                        "VALUES (:id, :run_id, 'missing-queued-at', "
                        "'integration_test', 'queued', CAST(:input_data AS jsonb))"
                    ),
                    {
                        "id": uuid.uuid4(),
                        "run_id": run_id,
                        "input_data": "{}",
                    },
                )

        _run_alembic(
            arguments=("downgrade", "-1"),
            repository_root=repository_root,
            environment=alembic_environment,
            temporary_url=temporary_url,
        )
        assert await _queued_at_schema_state(temporary_engine) == (False, False, False)
        async with temporary_engine.connect() as connection:
            revisions = tuple(
                await connection.scalars(
                    text(
                        "SELECT version_num FROM public.alembic_version "
                        "ORDER BY version_num"
                    )
                )
            )
            task_survives_downgrade = await connection.scalar(
                text("SELECT EXISTS (SELECT 1 FROM tasks WHERE id = :task_id)"),
                {"task_id": task_id},
            )
        assert revisions == (_PRE_QUEUED_AT_REVISION,)
        assert task_survives_downgrade

        _run_alembic(
            arguments=("upgrade", "head"),
            repository_root=repository_root,
            environment=alembic_environment,
            temporary_url=temporary_url,
        )
        assert await _queued_at_schema_state(temporary_engine) == (True, True, True)
        async with temporary_engine.connect() as connection:
            revisions = tuple(
                await connection.scalars(
                    text(
                        "SELECT version_num FROM public.alembic_version "
                        "ORDER BY version_num"
                    )
                )
            )
        assert revisions == (_HEAD_REVISION,)

        worker_id = uuid.uuid4()
        event_id = uuid.uuid4()
        async with AsyncSession(temporary_engine) as session, session.begin():
            worker = Worker(
                id=worker_id,
                name="migration-round-trip",
                hostname="isolated-test",
                status="active",
            )
            session.add(worker)
            await session.flush()
            session.add(
                ExecutionEvent(
                    id=event_id,
                    workflow_run_id=None,
                    task_id=None,
                    worker_id=worker_id,
                    event_type="worker.registered",
                    event_data={
                        "worker_id": str(worker_id),
                        "name": worker.name,
                        "hostname": worker.hostname,
                        "status": worker.status,
                    },
                )
            )

        _run_alembic(
            arguments=("downgrade", _PRE_QUEUED_AT_REVISION),
            repository_root=repository_root,
            environment=alembic_environment,
            temporary_url=temporary_url,
        )
        assert await _queued_at_schema_state(temporary_engine) == (False, False, False)
        async with temporary_engine.connect() as connection:
            task_survives_downgrade = await connection.scalar(
                text("SELECT EXISTS (SELECT 1 FROM tasks WHERE id = :task_id)"),
                {"task_id": task_id},
            )
        assert task_survives_downgrade

        _run_alembic(
            arguments=("downgrade", "-1"),
            repository_root=repository_root,
            environment=alembic_environment,
            temporary_url=temporary_url,
        )
        tables, attempt_columns, workflow_run_nullable = await _schema_state(
            temporary_engine
        )
        assert _EXPECTED_TABLES <= tables
        assert "result_data" not in attempt_columns
        assert not workflow_run_nullable
        async with temporary_engine.connect() as connection:
            revisions = tuple(
                await connection.scalars(
                    text(
                        "SELECT version_num FROM public.alembic_version "
                        "ORDER BY version_num"
                    )
                )
            )
            lifecycle_event_count = await connection.scalar(
                select(func.count())
                .select_from(ExecutionEvent)
                .where(ExecutionEvent.id == event_id)
            )
        assert revisions == (_PARENT_REVISION,)
        assert lifecycle_event_count == 0

        _run_alembic(
            arguments=("upgrade", "head"),
            repository_root=repository_root,
            environment=alembic_environment,
            temporary_url=temporary_url,
        )
        tables, attempt_columns, workflow_run_nullable = await _schema_state(
            temporary_engine
        )
        assert _EXPECTED_TABLES <= tables
        assert "result_data" in attempt_columns
        assert workflow_run_nullable
        assert (tables, attempt_columns, workflow_run_nullable) == upgraded_schema
        async with temporary_engine.connect() as connection:
            revisions = tuple(
                await connection.scalars(
                    text(
                        "SELECT version_num FROM public.alembic_version "
                        "ORDER BY version_num"
                    )
                )
            )
        assert revisions == (_HEAD_REVISION,)
        print("Alembic upgrade head, downgrade -1, upgrade head: passed.")
    finally:
        if temporary_engine is not None:
            await temporary_engine.dispose()
        try:
            if database_created:
                async with admin_engine.connect() as admin_connection:
                    await admin_connection.execute(
                        text(
                            f'DROP DATABASE IF EXISTS "{temporary_database}" '
                            "WITH (FORCE)"
                        )
                    )
        finally:
            await admin_engine.dispose()

        if database_created:
            verification_engine = create_async_engine(
                admin_url,
                isolation_level="AUTOCOMMIT",
            )
            try:
                async with verification_engine.connect() as verification_connection:
                    database_exists = await verification_connection.scalar(
                        text(
                            "SELECT EXISTS (SELECT 1 FROM pg_database "
                            "WHERE datname = :database_name)"
                        ),
                        {"database_name": temporary_database},
                    )
                    assert not database_exists
            finally:
                await verification_engine.dispose()
            print("Temporary migration database drop verified.")

        after_database, development_revision_after = await _read_revision_state(
            configured_url
        )
        assert after_database == development_database
        assert development_revision_after == development_revision_before
        print(
            f"Development database: {development_database}; Alembic revisions "
            f"before/after: {development_revision_before} / "
            f"{development_revision_after}."
        )
