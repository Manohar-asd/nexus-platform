import json
import uuid

import pytest

from packages.nexus_core.messaging import (
    InvalidTaskMessage,
    parse_task_queued_message,
)


def _valid_fields() -> tuple[dict[str, str], uuid.UUID, uuid.UUID, uuid.UUID]:
    event_id = uuid.uuid4()
    task_id = uuid.uuid4()
    workflow_run_id = uuid.uuid4()
    payload = {
        "event_id": str(event_id),
        "task_id": str(task_id),
        "workflow_run_id": str(workflow_run_id),
        "task_key": "process-data",
        "task_type": "transform",
        "input_data": {"source": "input.csv"},
    }
    return (
        {
            "event_id": str(event_id),
            "aggregate_type": "task",
            "aggregate_id": str(task_id),
            "event_type": "task.queued",
            "payload": json.dumps(payload),
            "created_at": "2026-12-13T19:00:00+00:00",
        },
        event_id,
        task_id,
        workflow_run_id,
    )


def test_parse_task_queued_message() -> None:
    fields, event_id, task_id, workflow_run_id = _valid_fields()

    message = parse_task_queued_message(fields)

    assert message.event_id == event_id
    assert message.task_id == task_id
    assert message.workflow_run_id == workflow_run_id
    assert message.task_key == "process-data"
    assert message.task_type == "transform"
    assert message.input_data == {"source": "input.csv"}


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("aggregate_type", "workflow"),
        ("event_type", "task.ready"),
        ("event_id", "not-a-uuid"),
        ("created_at", "2026-12-13T19:00:00"),
    ],
)
def test_parse_task_queued_message_rejects_invalid_envelope(
    field: str,
    value: str,
) -> None:
    fields, *_ = _valid_fields()
    fields[field] = value

    with pytest.raises(InvalidTaskMessage):
        parse_task_queued_message(fields)


@pytest.mark.parametrize("payload", ["not-json", "[]"])
def test_parse_task_queued_message_rejects_invalid_payload_json(
    payload: str,
) -> None:
    fields, *_ = _valid_fields()
    fields["payload"] = payload

    with pytest.raises(InvalidTaskMessage):
        parse_task_queued_message(fields)


def test_parse_task_queued_message_rejects_nonstandard_json_constants() -> None:
    fields, *_ = _valid_fields()
    payload = json.loads(fields["payload"])
    payload["input_data"] = {"value": float("nan")}
    fields["payload"] = json.dumps(payload)

    with pytest.raises(InvalidTaskMessage, match="Invalid payload JSON"):
        parse_task_queued_message(fields)


def test_parse_task_queued_message_rejects_inconsistent_task_id() -> None:
    fields, *_ = _valid_fields()
    payload = json.loads(fields["payload"])
    payload["task_id"] = str(uuid.uuid4())
    fields["payload"] = json.dumps(payload)

    with pytest.raises(InvalidTaskMessage, match="Task ID does not match"):
        parse_task_queued_message(fields)


def test_parse_task_queued_message_rejects_missing_input_data() -> None:
    fields, *_ = _valid_fields()
    payload = json.loads(fields["payload"])
    del payload["input_data"]
    fields["payload"] = json.dumps(payload)

    with pytest.raises(InvalidTaskMessage, match="input_data"):
        parse_task_queued_message(fields)
