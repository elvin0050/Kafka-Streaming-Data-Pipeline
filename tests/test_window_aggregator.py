
from src.streaming.window_aggregator import TumblingWindowAggregator


def make_event(entity_id, timestamp, value):
    return {
        "entity_id": entity_id,
        "event_timestamp": timestamp,
        "value": value
    }


def test_same_window_aggregation():
    aggregator = TumblingWindowAggregator(60, 30)

    event1 = make_event(
        "sensor_001", "2026-12-25T10:00:10+00:00", 20
    )
    event2 = make_event(
        "sensor_001", "2026-12-25T10:00:20+00:00", 40
    )

    aggregator.process_event(event1)
    result = aggregator.process_event(event2)

    assert result["status"] == "accepted"
    assert result["aggregate"]["event_count"] == 2
    assert result["aggregate"]["average_value"] == 30.0


def test_different_entities_have_separate_windows():
    aggregator = TumblingWindowAggregator(60, 30)

    event1 = make_event(
        "sensor_001", "2026-12-25T10:00:10+00:00", 20
    )
    event2 = make_event(
        "sensor_002", "2026-12-25T10:00:20+00:00", 40
    )

    aggregator.process_event(event1)
    aggregator.process_event(event2)

    assert len(aggregator.windows) == 2


def test_different_time_windows():
    aggregator = TumblingWindowAggregator(60, 30)

    event1 = make_event(
        "sensor_001", "2026-12-25T10:00:10+00:00", 20
    )
    event2 = make_event(
        "sensor_001", "2026-12-25T10:01:10+00:00", 40
    )

    aggregator.process_event(event1)
    aggregator.process_event(event2)

    assert len(aggregator.windows) == 2


def test_window_closes_after_watermark():
    aggregator = TumblingWindowAggregator(60, 30)

    aggregator.process_event(
        make_event(
            "sensor_001", "2026-12-25T10:00:10+00:00", 20
        )
    )

    result = aggregator.process_event(
        make_event(
            "sensor_001", "2026-12-25T10:02:00+00:00", 40
        )
    )

    assert len(result["closed_windows"]) == 1
    assert result["closed_windows"][0]["event_count"] == 1


def test_event_after_allowed_lateness_is_late():
    aggregator = TumblingWindowAggregator(60, 30)

    aggregator.process_event(
        make_event(
            "sensor_001", "2026-12-25T10:00:10+00:00", 20
        )
    )

    aggregator.process_event(
        make_event(
            "sensor_001", "2026-12-25T10:02:00+00:00", 40
        )
    )

    result = aggregator.process_event(
        make_event(
            "sensor_001", "2026-12-25T10:00:20+00:00", 30
        )
    )

    assert result["status"] == "late"
