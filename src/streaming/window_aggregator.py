
from datetime import datetime, timezone


class TumblingWindowAggregator:

    def __init__(self, window_seconds=60, allowed_lateness_seconds=30):
        self.window_seconds = window_seconds
        self.allowed_lateness_seconds = allowed_lateness_seconds
        self.max_event_timestamp = None
        self.windows = {}

    def process_event(self, event):
        timestamp = datetime.fromisoformat(
            event["event_timestamp"].replace("Z", "+00:00")
        ).astimezone(timezone.utc)

        event_time = timestamp.timestamp()

        if (
            self.max_event_timestamp is None
            or event_time > self.max_event_timestamp
        ):
            self.max_event_timestamp = event_time

        watermark = (
            self.max_event_timestamp
            - self.allowed_lateness_seconds
        )

        window_start = (
            int(event_time // self.window_seconds)
            * self.window_seconds
        )
        window_end = window_start + self.window_seconds

        window_key = (event["entity_id"], window_start)

        # Check whether the event belongs to an already closed window.
        if window_end <= watermark:
            status = "late"
        else:
            status = "accepted"

            if window_key not in self.windows:
                self.windows[window_key] = {
                    "entity_id": event["entity_id"],
                    "window_start": window_start,
                    "window_end": window_end,
                    "event_count": 0,
                    "value_sum": 0.0
                }

            window = self.windows[window_key]
            window["event_count"] += 1
            window["value_sum"] += float(event["value"])

        # Close windows whose end time has passed the watermark.
        closed_windows = []

        for key, window in list(self.windows.items()):
            if window["window_end"] <= watermark:
                closed_windows.append(self._snapshot(window))
                del self.windows[key]

        aggregate = None

        if status == "accepted" and window_key in self.windows:
            aggregate = self._snapshot(self.windows[window_key])

        return {
            "status": status,
            "aggregate": aggregate,
            "closed_windows": closed_windows,
            "watermark": datetime.fromtimestamp(
                watermark, tz=timezone.utc
            ),
            "max_event_timestamp": datetime.fromtimestamp(
                self.max_event_timestamp, tz=timezone.utc
            )
        }

    def _snapshot(self, window):
        return {
            "entity_id": window["entity_id"],
            "window_start": datetime.fromtimestamp(
                window["window_start"], tz=timezone.utc
            ),
            "window_end": datetime.fromtimestamp(
                window["window_end"], tz=timezone.utc
            ),
            "event_count": window["event_count"],
            "value_sum": window["value_sum"],
            "average_value": (
                window["value_sum"] / window["event_count"]
            )
        }

    def export_state(self):
        return {
            "max_event_timestamp": self.max_event_timestamp,
            "windows": {
                f"{entity_id}|{window_start}": window.copy()
                for (entity_id, window_start), window
                in self.windows.items()
            }
        }

    def restore_state(self, state):
        self.max_event_timestamp = state["max_event_timestamp"]
        self.windows = {}

        for key, window in state["windows"].items():
            entity_id, window_start = key.rsplit("|", 1)

            self.windows[(entity_id, int(window_start))] = window.copy()
