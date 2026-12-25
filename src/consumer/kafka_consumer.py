
import json
import os

from pathlib import Path

from kafka import KafkaConsumer
from dotenv import load_dotenv

from src.consumer.event_validator import validate_event
from src.database.db_connection import get_connection
from src.database.postgres_sink import (
    process_event_transactionally,
    load_stream_state,
    save_dead_letter
)
from src.streaming.window_aggregator import TumblingWindowAggregator


PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")


class SensorEventConsumer:

    def __init__(self):
        self.topic = os.getenv("KAFKA_TOPIC", "sensor-events")

        self.consumer = KafkaConsumer(
            self.topic,
            bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS",
                "localhost:9092"
            ),
            group_id=os.getenv(
                "KAFKA_GROUP_ID",
                "sensor-consumer"
            ),
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            key_deserializer=lambda key: (
                key.decode("utf-8") if key else None
            ),
            value_deserializer=lambda value: value
        )

        self.aggregator = TumblingWindowAggregator(
            window_seconds=int(
                os.getenv("WINDOW_SIZE_SECONDS", 60)
            ),
            allowed_lateness_seconds=int(
                os.getenv("ALLOWED_LATENESS_SECONDS", 30)
            )
        )

        # Restore previous streaming state from PostgreSQL
        saved_state = load_stream_state()
        self.aggregator.restore_state(saved_state)

        print(
            f"Restored windows: {len(saved_state['windows'])}"
        )

    def process_message(self, raw_message):

        # Step 1: Decode JSON
        try:
            event = json.loads(raw_message.decode("utf-8"))

        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            save_dead_letter(
                raw_message.decode("utf-8", errors="replace"),
                f"Invalid JSON: {error}"
            )
            return "dead_letter"

        # Step 2: Validate event
        is_valid, reason = validate_event(event)

        if not is_valid:
            save_dead_letter(event, reason)
            return "dead_letter"

        # Step 3: Save current aggregator state
        previous_state = self.aggregator.export_state()

        try:
            # Step 4: Process event
            result = self.aggregator.process_event(event)

            # Step 5: Save everything transactionally
            status = process_event_transactionally(
                event,
                result
            )

            # Step 6: Restore state if event was a duplicate
            if status == "duplicate":
                self.aggregator.restore_state(previous_state)
                print(f"Duplicate event skipped: {event['event_id']}")
                return "duplicate"

            print(
                f"Processed event: {event['event_id']} | "
                f"Entity: {event['entity_id']} | "
                f"Status: {result['status']}"
            )

            return status

        except Exception:
            # Roll back in-memory state if database operation fails
            self.aggregator.restore_state(previous_state)
            raise

    def run(self):

        print(f"Consumer listening to topic: {self.topic}")

        try:
            for message in self.consumer:

                try:
                    self.process_message(message.value)

                    # Commit Kafka offset only after DB write succeeds
                    self.consumer.commit()

                except Exception as error:
                    print(f"Processing failed: {error}")
                    raise

        except KeyboardInterrupt:
            print("Consumer stopped by user.")

        finally:
            self.consumer.close()


if __name__ == "__main__":
    consumer = SensorEventConsumer()
    consumer.run()
