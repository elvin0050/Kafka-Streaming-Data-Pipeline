

import json
import random
import uuid

from datetime import datetime, timezone, timedelta
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"


class EventGenerator:

    def __init__(
        self,
        seed=42,
        sensor_count=10,
        late_rate=0.05,
        malformed_rate=0.01
    ):
        self.random = random.Random(seed)
        self.sensor_count = sensor_count
        self.late_rate = late_rate
        self.malformed_rate = malformed_rate

        self.start_time = datetime(
            2026, 12, 25, 10, 0, 0,
            tzinfo=timezone.utc
        )

    def generate_event(self, index):
        entity_id = (
            f"sensor_{self.random.randint(1, self.sensor_count):03d}"
        )

        return {
            "event_id": str(
                uuid.UUID(int=self.random.getrandbits(128))
            ),
            "event_timestamp": (
                self.start_time + timedelta(seconds=index)
            ).isoformat(),
            "entity_id": entity_id,
            "value": round(self.random.uniform(10, 100), 2)
        }

    def generate_events(self, count=1000):

        if count <= 0:
            raise ValueError("Count must be greater than zero")

        events = [
            self.generate_event(i)
            for i in range(count)
        ]

        late_count = int(count * self.late_rate)
        malformed_count = int(count * self.malformed_rate)

        if late_count + malformed_count > count:
            raise ValueError("Fault rates are too high")

        # Select events from the first half to deliver late.
        late_candidates = list(range(max(1, count // 2)))

        late_indices = set(
            self.random.sample(late_candidates, late_count)
        )

        # Select malformed events separately.
        normal_indices = [
            i for i in range(count)
            if i not in late_indices
        ]

        malformed_indices = set(
            self.random.sample(normal_indices, malformed_count)
        )

        # Inject malformed values.
        for index in malformed_indices:
            events[index]["value"] = "INVALID_VALUE"

        # Move late event timestamps backwards.
        for index in late_indices:
            original_time = datetime.fromisoformat(
                events[index]["event_timestamp"]
            )

            delay = self.random.randint(15, 90)

            events[index]["event_timestamp"] = (
                original_time - timedelta(seconds=delay)
            ).isoformat()

        # Deliver normal events first, in chronological order.
        delivery_order = [
            i for i in range(count)
            if i not in late_indices
        ]

        # Deliver delayed events at the end.
        delayed_order = list(late_indices)
        self.random.shuffle(delayed_order)

        delivery_order.extend(delayed_order)

        return [
            events[index]
            for index in delivery_order
        ]

    def save_events(self, events, filename="events.jsonl"):
        DATA_DIR.mkdir(parents=True, exist_ok=True)

        file_path = DATA_DIR / filename

        with file_path.open("w", encoding="utf-8") as file:
            for event in events:
                file.write(json.dumps(event) + "\n")

        return file_path


if __name__ == "__main__":
    generator = EventGenerator(
        seed=42,
        late_rate=0.05,
        malformed_rate=0.01
    )

    events = generator.generate_events(count=1000)

    file_path = generator.save_events(events)

    print(f"Generated events: {len(events)}")
    print(f"Saved to: {file_path}")
    print(f"Late events target: {int(len(events) * 0.05)}")
    print(f"Malformed events target: {int(len(events) * 0.01)}")
