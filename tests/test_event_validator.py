
import pytest

from src.consumer.event_validator import validate_event


@pytest.fixture
def valid_event():
    return {
        "event_id": "550e8400-e29b-41d4-a716-446655440000",
        "event_timestamp": "2026-12-25T10:00:00+00:00",
        "entity_id": "sensor_001",
        "value": 25.5
    }


def test_valid_event(valid_event):
    is_valid, reason = validate_event(valid_event)

    assert is_valid is True
    assert reason is None


def test_invalid_numeric_value(valid_event):
    valid_event["value"] = "INVALID_VALUE"

    is_valid, reason = validate_event(valid_event)

    assert is_valid is False
    assert reason == "Value must be numeric"


def test_missing_event_id(valid_event):
    del valid_event["event_id"]

    is_valid, reason = validate_event(valid_event)

    assert is_valid is False
    assert reason == "Missing required field: event_id"


def test_invalid_uuid(valid_event):
    valid_event["event_id"] = "invalid-id"

    is_valid, reason = validate_event(valid_event)

    assert is_valid is False
    assert reason == "Invalid event_id"


def test_invalid_timestamp(valid_event):
    valid_event["event_timestamp"] = "not-a-date"

    is_valid, reason = validate_event(valid_event)

    assert is_valid is False
    assert reason == "Invalid event_timestamp"


def test_timestamp_without_timezone(valid_event):
    valid_event["event_timestamp"] = "2026-12-25T10:00:00"

    is_valid, reason = validate_event(valid_event)

    assert is_valid is False
    assert reason == "Timestamp must include timezone"


def test_empty_entity_id(valid_event):
    valid_event["entity_id"] = ""

    is_valid, reason = validate_event(valid_event)

    assert is_valid is False
    assert reason == "Invalid entity_id"


def test_non_finite_value(valid_event):
    valid_event["value"] = float("nan")

    is_valid, reason = validate_event(valid_event)

    assert is_valid is False
    assert reason == "Value must be finite"
