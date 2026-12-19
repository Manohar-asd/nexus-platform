import pytest

from packages.nexus_core.config import Settings
from packages.nexus_core.workflows.retry import RetryPolicy


@pytest.mark.parametrize(
    ("attempt_number", "expected"),
    [
        (1, 5.0),
        (2, 10.0),
        (3, 20.0),
        (7, 300.0),
        (8, 300.0),
        (1000, 300.0),
        (1100, 300.0),
        (10**6, 300.0),
        (2**31, 300.0),
    ],
)
def test_retry_policy_delay(
    attempt_number: int,
    expected: float,
) -> None:
    policy = RetryPolicy()
    assert policy.delay_seconds(attempt_number) == expected


@pytest.mark.parametrize("attempt_number", [0, -1, -100])
def test_retry_policy_rejects_invalid_attempt_number(
    attempt_number: int,
) -> None:
    policy = RetryPolicy()
    with pytest.raises(ValueError, match="attempt_number"):
        policy.delay_seconds(attempt_number)


def test_retry_policy_from_settings() -> None:
    settings = Settings.model_validate(
        {
            "NEXUS_RETRY_BASE_DELAY_SECONDS": "2.5",
            "NEXUS_RETRY_MAX_DELAY_SECONDS": "20",
        }
    )

    assert RetryPolicy.from_settings(settings) == RetryPolicy(
        base_delay_seconds=2.5,
        max_delay_seconds=20.0,
    )


@pytest.mark.parametrize(
    ("base_delay_seconds", "max_delay_seconds"),
    [
        (0.0, 10.0),
        (-1.0, 10.0),
        (float("inf"), 10.0),
        (float("nan"), 10.0),
        (5.0, 0.0),
        (5.0, -1.0),
        (5.0, float("inf")),
        (5.0, float("nan")),
        (10.0, 5.0),
    ],
)
def test_retry_policy_rejects_invalid_delays(
    base_delay_seconds: float,
    max_delay_seconds: float,
) -> None:
    with pytest.raises(ValueError):
        RetryPolicy(
            base_delay_seconds=base_delay_seconds,
            max_delay_seconds=max_delay_seconds,
        )
