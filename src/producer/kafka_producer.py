
import json
import time
import os

from pathlib import Path
from kafka import KafkaProducer
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")


class EventKafkaProducer:

    def __init__(self):
        self.topic = os.getenv(
            "KAFKA_TOPIC",
            "sensor-events"
        )

        self.producer = KafkaProducer(
            bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS",
                "localhost:9092"
            ),
            key_serializer=lambda key: key.encode("utf-8"),
            value_serializer=lambda value: json.dumps(
                value
            ).encode("utf-8"),
            acks="all",
            retries=5
        )

    def publish_file(
        self,
        filename="events.jsonl",
        events_per_second=None
    ):

        if events_per_second is None:
            events_per_second = float(
                os.getenv("EVENTS_PER_SECOND", "10")
            )

        if events_per_second <= 0:
            raise ValueError(
                "Events per second must be greater than zero"
            )

        file_path = PROJECT_ROOT / "data" / filename

        if not file_path.exists():
            raise FileNotFoundError(
                f"Event file not found: {file_path}"
            )

        interval = 1 / events_per_second
        sent = 0

        print(f"Topic: {self.topic}")
        print(f"Replay speed: {events_per_second} events/second")

        start_time = time.perf_counter()

        with file_path.open("r", encoding="utf-8") as file:

            for line in file:
                event = json.loads(line)

                future = self.producer.send(
                    self.topic,
                    key=event["entity_id"],
                    value=event
                )

                future.get(timeout=10)

                sent += 1

                if sent % 100 == 0:
                    print(f"Published: {sent}")

                time.sleep(interval)

        self.producer.flush()

        elapsed = time.perf_counter() - start_time

        print("--------------------------------")
        print(f"Total published: {sent}")
        print(f"Elapsed time: {elapsed:.2f} seconds")

        if elapsed > 0:
            print(
                f"Actual throughput: {sent / elapsed:.2f} events/sec"
            )

    def close(self):
        self.producer.close()


if __name__ == "__main__":

    producer = EventKafkaProducer()

    try:
        producer.publish_file(
            filename="events.jsonl"
        )

    finally:
        producer.close()
