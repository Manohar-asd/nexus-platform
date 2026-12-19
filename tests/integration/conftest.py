import asyncio
import os
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.engine.url import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

from packages.nexus_core.database.engine import engine


@pytest.fixture(scope="session", autouse=True)
def integration_database_safety_guard() -> None:
    test_database_url = os.environ["TEST_DATABASE_URL"]
    expected_database = make_url(test_database_url).database
    if (
        expected_database is None
        or expected_database == "nexus"
        or expected_database == "nexus_mutation_test"
        or not expected_database.endswith("_test")
        or engine.url.database != expected_database
    ):
        pytest.exit(
            "Integration tests must use TEST_DATABASE_URL targeting a *_test "
            "database, not nexus or nexus_mutation_test."
        )

    async def verify_database() -> None:
        safety_engine = create_async_engine(test_database_url, poolclass=NullPool)
        try:
            async with safety_engine.connect() as connection:
                actual_database = await connection.scalar(
                    text("SELECT current_database()")
                )
                if (
                    actual_database != expected_database
                    or actual_database == "nexus"
                    or actual_database == "nexus_mutation_test"
                    or not isinstance(actual_database, str)
                    or not actual_database.endswith("_test")
                ):
                    pytest.exit(
                        f"Refusing integration database {actual_database!r}; "
                        "expected a *_test database."
                    )
        finally:
            await safety_engine.dispose()

    asyncio.run(verify_database())


@pytest_asyncio.fixture
async def db_session() -> AsyncIterator[AsyncSession]:
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                async with AsyncSession(
                    bind=connection,
                    expire_on_commit=False,
                    join_transaction_mode="create_savepoint",
                ) as session:
                    yield session
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()
