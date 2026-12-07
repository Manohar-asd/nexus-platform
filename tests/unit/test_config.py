from packages.nexus_core.config import Settings, get_settings


def test_default_settings() -> None:
    settings = Settings()

    assert settings.app_name == "NEXUS"
    assert settings.environment == "development"
    assert settings.log_level == "INFO"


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
