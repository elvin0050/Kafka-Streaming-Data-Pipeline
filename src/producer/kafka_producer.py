
import json
import time
import os

from pathlib import Path
from kafka import KafkaProducer
from dotenv import load_dotenv

from src.monitoring.logger import get_logger


PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

logger = get_logger("KAFKA_PRODUCER")


class EventKafkaProducer:

    def __init__(self):
        self.topic = os.getenv(
            "KAFKA_TOPIC",
            "sensor-events"
        )

        try:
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

            logger.info(
                "Kafka producer connected. Topic: %s",
                self.topic
            )

        except Exception:
            logger.exception("Kafka producer connection failed")
            raise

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
            logger.error("Event file not found: %s", file_path)
            raise FileNotFoundError(
                f"Event file not found: {file_path}"
            )

        interval = 1 / events_per_second
        sent = 0

        logger.info("Starting event publishing")
        logger.info("Topic: %s", self.topic)
        logger.info(
            "Replay speed: %s events/second",
            events_per_second
        )

        start_time = time.perf_counter()

        try:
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
                        logger.info(
                            "Published events: %s",
                            sent
                        )

                    time.sleep(interval)

            self.producer.flush()

            elapsed = time.perf_counter() - start_time

            logger.info("--------------------------------")
            logger.info("Total published: %s", sent)
            logger.info("Elapsed time: %.2f seconds", elapsed)

            if elapsed > 0:
                logger.info(
                    "Actual throughput: %.2f events/sec",
                    sent / elapsed
                )

        except Exception:
            logger.exception(
                "Error occurred while publishing events"
            )
            raise

    def close(self):
        self.producer.close()
        logger.info("Kafka producer closed")


if __name__ == "__main__":

    producer = EventKafkaProducer()

    try:
        producer.publish_file(
            filename="events.jsonl"
        )

    finally:
        producer.close()
