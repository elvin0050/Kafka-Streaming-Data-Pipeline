
import math
import uuid

from datetime import datetime


def validate_event(event):
    """
    Validate a sensor event.

    Returns:
        (True, None) if valid
        (False, reason) if invalid
    """

    if not isinstance(event, dict):
        return False, "Event must be a JSON object"

    required_fields = [
        "event_id",
        "event_timestamp",
        "entity_id",
        "value"
    ]

    for field in required_fields:
        if field not in event:
            return False, f"Missing required field: {field}"

    # Validate event ID
    try:
        uuid.UUID(str(event["event_id"]))
    except (ValueError, TypeError, AttributeError):
        return False, "Invalid event_id"

    # Validate timestamp
    try:
        timestamp = datetime.fromisoformat(
            str(event["event_timestamp"]).replace("Z", "+00:00")
        )

        if timestamp.tzinfo is None:
            return False, "Timestamp must include timezone"

    except (ValueError, TypeError):
        return False, "Invalid event_timestamp"

    # Validate entity ID
    if (
        not isinstance(event["entity_id"], str)
        or not event["entity_id"].strip()
    ):
        return False, "Invalid entity_id"

    # Validate numeric value
    value = event["value"]

    if isinstance(value, bool):
        return False, "Value must be numeric"

    try:
        numeric_value = float(value)
    except (ValueError, TypeError):
        return False, "Value must be numeric"

    if not math.isfinite(numeric_value):
        return False, "Value must be finite"

    return True, None
