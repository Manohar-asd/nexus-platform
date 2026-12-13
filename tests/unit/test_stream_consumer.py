import pytest

from packages.nexus_core.messaging import TaskStreamConsumerConfig


@pytest.mark.parametrize(
    ("config", "message"),
    [
        ({"consumer_name": " "}, "Consumer name cannot be empty"),
        ({"stream_name": " "}, "Stream name cannot be empty"),
        ({"group_name": " "}, "Group name cannot be empty"),
        (
            {"dead_letter_stream": "nexus:tasks"},
            "Dead-letter stream must differ",
        ),
        ({"batch_size": 0}, "Batch size must be at least 1"),
        ({"block_ms": 0}, "Block duration must be at least 1"),
        (
            {"recovery_min_idle_ms": -1},
            "Recovery minimum idle time cannot be negative",
        ),
        ({"max_delivery_count": 0}, "Maximum delivery count must be at least 1"),
        (
            {"dead_letter_maxlen": 0},
            "Dead-letter maximum length must be at least 1",
        ),
        ({"retry_interval": 0}, "Retry interval must be positive"),
        ({"retry_interval": float("nan")}, "Retry interval must be positive"),
        ({"retry_interval": float("inf")}, "Retry interval must be positive"),
    ],
)
def test_task_stream_consumer_config_rejects_invalid_values(
    config: dict[str, object],
    message: str,
) -> None:
    values: dict[str, object] = {"consumer_name": "consumer-1"}
    values.update(config)

    with pytest.raises(ValueError, match=message):
        TaskStreamConsumerConfig(**values)


def test_task_stream_consumer_config_has_bounded_defaults() -> None:
    config = TaskStreamConsumerConfig(consumer_name="consumer-1")

    assert config.stream_name == "nexus:tasks"
    assert config.group_name == "nexus:task-workers"
    assert config.batch_size == 10
    assert config.max_delivery_count == 5
    assert config.dead_letter_stream == "nexus:tasks:dead"
    assert config.dead_letter_maxlen == 100_000
