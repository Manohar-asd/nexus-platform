from functools import lru_cache
from typing import Literal, Self

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine.url import make_url


class Settings(BaseSettings):
    """Application configuration loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    app_name: str = "NEXUS"
    environment: Literal["development", "testing", "production"] = Field(
        default="development",
        validation_alias="NEXUS_ENV",
    )
    log_level: str = Field(
        default="INFO",
        validation_alias="NEXUS_LOG_LEVEL",
    )

    database_url: str = Field(
        default="postgresql+asyncpg://nexus:nexus@localhost:5432/nexus",
        validation_alias="DATABASE_URL",
    )
    test_database_url: str | None = Field(
        default=None,
        validation_alias="TEST_DATABASE_URL",
    )
    redis_url: str = Field(
        default="redis://localhost:6379/0",
        validation_alias="REDIS_URL",
    )
    retry_base_delay_seconds: float = Field(
        default=5.0,
        gt=0,
        allow_inf_nan=False,
        validation_alias="NEXUS_RETRY_BASE_DELAY_SECONDS",
    )
    retry_max_delay_seconds: float = Field(
        default=300.0,
        gt=0,
        allow_inf_nan=False,
        validation_alias="NEXUS_RETRY_MAX_DELAY_SECONDS",
    )

    @model_validator(mode="after")
    def validate_retry_delay_range(self) -> Self:
        if self.retry_max_delay_seconds < self.retry_base_delay_seconds:
            raise ValueError(
                "retry_max_delay_seconds must be greater than or equal to "
                "retry_base_delay_seconds."
            )
        return self

    @property
    def resolved_test_database_url(self) -> str:
        """Return the test database URL, defaulting to the configured host."""
        if self.test_database_url is not None:
            return self.test_database_url

        database_url = make_url(self.database_url)
        if database_url.database is None:
            raise ValueError(
                "DATABASE_URL must include a database name to derive TEST_DATABASE_URL."
            )
        return database_url.set(database="nexus_test").render_as_string(
            hide_password=False
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the cached application settings."""
    return Settings()
