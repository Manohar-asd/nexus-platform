from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from packages.nexus_core.config import get_settings
from packages.nexus_core.database.engine import close_database, engine
from packages.nexus_core.redis_client import (
    close_redis,
    verify_redis_connection,
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Manage application startup and shutdown."""
    settings = get_settings()

    print(f"Starting {settings.app_name}...")
    print(f"Environment: {settings.environment}")

    # Verify PostgreSQL connection.
    async with engine.connect() as connection:
        await connection.run_sync(lambda conn: None)
    print("PostgreSQL connection established.")

    # Verify Redis connection.
    await verify_redis_connection()
    print("Redis connection established.")

    yield

    # Close infrastructure connections.
    await close_redis()
    await close_database()

    print("Shutting down NEXUS...")


def create_app() -> FastAPI:
    """Create and configure the FastAPI application."""
    settings = get_settings()

    application = FastAPI(
        title=settings.app_name,
        description="Adaptive AI Workflow Orchestration Platform",
        version="0.1.0",
        lifespan=lifespan,
    )

    @application.get("/health", tags=["Health"])
    async def health_check() -> dict[str, str]:
        return {
            "status": "healthy",
            "application": settings.app_name,
            "environment": settings.environment,
        }

    return application


app = create_app()
