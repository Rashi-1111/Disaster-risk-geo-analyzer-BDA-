"""
Kafka producer for streaming NASA EONET disaster events.
"""

import time

from kafka import KafkaProducer

from config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, POLL_INTERVAL_SECONDS
from utils import fetch_or_simulate_events, get_logger, serialize_event


LOGGER = get_logger("producer")


def create_producer() -> KafkaProducer:
    """Create a Kafka producer with JSON serializer support."""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: value.encode("utf-8"),
        retries=3,
    )


def stream_events() -> None:
    """Continuously fetch events and publish them into Kafka."""
    producer = create_producer()
    LOGGER.info("Kafka producer started. Topic=%s", KAFKA_TOPIC)

    try:
        while True:
            events = fetch_or_simulate_events()
            LOGGER.info("Publishing %s events to Kafka", len(events))

            for event in events:
                try:
                    payload = serialize_event(event)
                    producer.send(KAFKA_TOPIC, payload)
                    LOGGER.info(
                        "Published event_id=%s category=%s region=%s severity=%s",
                        event.get("event_id"),
                        event.get("category"),
                        event.get("region"),
                        event.get("severity"),
                    )
                except Exception as exc:  # pragma: no cover - runtime safety
                    LOGGER.exception("Failed to publish event: %s", exc)

            producer.flush()
            time.sleep(POLL_INTERVAL_SECONDS)
    except KeyboardInterrupt:
        LOGGER.info("Producer stopped by user")
    finally:
        producer.close()
        LOGGER.info("Kafka producer connection closed")


if __name__ == "__main__":
    stream_events()
