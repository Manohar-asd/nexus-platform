import pytest
from pydantic import ValidationError

from packages.nexus_core.config import Settings, get_settings


def test_default_settings() -> None:
    settings = Settings()

    assert settings.app_name == "NEXUS"
    assert settings.environment == "development"
    assert settings.log_level == "INFO"
    assert settings.retry_base_delay_seconds == 5.0
    assert settings.retry_max_delay_seconds == 300.0


def test_settings_environment_override(monkeypatch) -> None:
    monkeypatch.setenv("NEXUS_ENV", "testing")
    monkeypatch.setenv("NEXUS_LOG_LEVEL", "DEBUG")

    settings = Settings()

    assert settings.environment == "testing"
    assert settings.log_level == "DEBUG"


def test_get_settings_returns_cached_instance() -> None:
    get_settings.cache_clear()

    first = get_settings()
    second = get_settings()

    assert first is second

    get_settings.cache_clear()


@pytest.mark.parametrize(
    ("environment_name", "value", "expected"),
    [
        ("NEXUS_RETRY_BASE_DELAY_SECONDS", "2.5", 2.5),
        ("NEXUS_RETRY_MAX_DELAY_SECONDS", "120", 120.0),
    ],
)
def test_retry_settings_environment_override(
    monkeypatch: pytest.MonkeyPatch,
    environment_name: str,
    value: str,
    expected: float,
) -> None:
    monkeypatch.setenv(environment_name, value)
    settings = Settings()
    attribute = (
        "retry_base_delay_seconds"
        if environment_name == "NEXUS_RETRY_BASE_DELAY_SECONDS"
        else "retry_max_delay_seconds"
    )
    assert getattr(settings, attribute) == expected


@pytest.mark.parametrize(
    ("field", "environment_name", "value"),
    [
        ("retry_base_delay_seconds", "NEXUS_RETRY_BASE_DELAY_SECONDS", "0"),
        ("retry_base_delay_seconds", "NEXUS_RETRY_BASE_DELAY_SECONDS", "-1"),
        ("retry_base_delay_seconds", "NEXUS_RETRY_BASE_DELAY_SECONDS", "inf"),
        ("retry_base_delay_seconds", "NEXUS_RETRY_BASE_DELAY_SECONDS", "nan"),
        ("retry_max_delay_seconds", "NEXUS_RETRY_MAX_DELAY_SECONDS", "0"),
        ("retry_max_delay_seconds", "NEXUS_RETRY_MAX_DELAY_SECONDS", "-1"),
        ("retry_max_delay_seconds", "NEXUS_RETRY_MAX_DELAY_SECONDS", "inf"),
        ("retry_max_delay_seconds", "NEXUS_RETRY_MAX_DELAY_SECONDS", "nan"),
    ],
)
def test_retry_settings_reject_non_positive_or_non_finite_values(
    monkeypatch: pytest.MonkeyPatch,
    field: str,
    environment_name: str,
    value: str,
) -> None:
    monkeypatch.setenv(environment_name, value)
    with pytest.raises(ValidationError):
        Settings()


def test_retry_settings_reject_maximum_below_base(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("NEXUS_RETRY_BASE_DELAY_SECONDS", "10")
    monkeypatch.setenv("NEXUS_RETRY_MAX_DELAY_SECONDS", "5")
    with pytest.raises(ValidationError):
        Settings()
