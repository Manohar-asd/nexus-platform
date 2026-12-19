import math
from dataclasses import dataclass

from packages.nexus_core.config import Settings, get_settings


@dataclass(frozen=True)
class RetryPolicy:
    """Deterministic exponential backoff policy for task execution retries."""

    base_delay_seconds: float = 5.0
    max_delay_seconds: float = 300.0

    def __post_init__(self) -> None:
        for name, value in (
            ("base_delay_seconds", self.base_delay_seconds),
            ("max_delay_seconds", self.max_delay_seconds),
        ):
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be a positive finite number.")
        if self.max_delay_seconds < self.base_delay_seconds:
            raise ValueError(
                "max_delay_seconds must be greater than or equal to base_delay_seconds."
            )

    @classmethod
    def from_settings(cls, settings: Settings | None = None) -> "RetryPolicy":
        """Build the retry policy from application settings."""
        configured = settings if settings is not None else get_settings()
        return cls(
            base_delay_seconds=configured.retry_base_delay_seconds,
            max_delay_seconds=configured.retry_max_delay_seconds,
        )

    def delay_seconds(self, attempt_number: int) -> float:
        """Return the capped delay for the specified one-based attempt number."""
        if (
            not isinstance(attempt_number, int)
            or isinstance(attempt_number, bool)
            or attempt_number < 1
        ):
            raise ValueError("attempt_number must be a positive integer.")

        exponent = attempt_number - 1
        cap_exponent = math.ceil(
            math.log2(self.max_delay_seconds) - math.log2(self.base_delay_seconds)
        )
        if exponent >= cap_exponent:
            return self.max_delay_seconds
        return min(
            math.ldexp(self.base_delay_seconds, exponent), self.max_delay_seconds
        )
