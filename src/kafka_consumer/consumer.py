"""Kafka consumer service for vehicle dispatch analytics.

Listens to Kafka topics and routes messages to handlers.
Includes error handling, graceful shutdown, and health checks.
"""

import json
import signal
import sys
from confluent_kafka import Consumer, KafkaError

from src.config.settings import settings
from src.db_interface.interface import DBInterface
from src.kafka_consumer.message_handler import route_and_handle
from src.utils.logging import logger


class KafkaConsumerService:
    """Kafka consumer service with message routing and error handling."""

    def __init__(self):
        """Initialize Kafka consumer service."""
        self.config = {
            "bootstrap.servers": settings.kafka.bootstrap_servers,
            "group.id": settings.kafka.consumer_group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
            "max.poll.interval.ms": 300000,
            "session.timeout.ms": 10000,
        }
        self.consumer = Consumer(self.config)
        self.db_interface = DBInterface.from_settings()
        self.running = True
        self.message_count = 0
        self.error_count = 0

    def signal_handler(self, sig, frame):
        """Handle graceful shutdown on signal."""
        logger.info(f"Shutdown signal received (signal={sig})")
        self.running = False
        self.consumer.close()
        self.db_interface.close()
        logger.info(
            "Consumer stopped",
            extra={
                "extra_fields": {
                    "total_messages": self.message_count,
                    "total_errors": self.error_count,
                }
            },
        )
        sys.exit(0)

    def start(self):
        """Start consuming Kafka messages.

        Subscribes to configured topics and processes incoming messages.
        """
        # Register signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)

        # Verify database connection
        if not self.db_interface.health_check():
            logger.error("Database health check failed. Exiting.")
            sys.exit(1)

        # Subscribe to topics
        topics = settings.kafka.topic_list
        self.consumer.subscribe(topics)

        logger.info(
            "Kafka consumer started",
            extra={
                "extra_fields": {
                    "bootstrap_servers": settings.kafka.bootstrap_servers,
                    "consumer_group": settings.kafka.consumer_group,
                    "topics": topics,
                }
            },
        )

        while self.running:
            msg = self.consumer.poll(timeout=1.0)

            if msg is None:
                continue

            kafka_error = msg.error()
            if kafka_error is not None:
                if kafka_error.code() == KafkaError._PARTITION_EOF:
                    # Expected behavior - end of partition
                    continue
                else:
                    logger.error(f"Kafka error: {kafka_error}")
                    self.error_count += 1
                    continue

            try:
                # Parse message
                value = msg.value()
                if value is None:
                    logger.error("Received Kafka message with empty payload")
                    self.error_count += 1
                    continue

                payload = json.loads(value.decode("utf-8"))
                event_type = payload.get("event_type")

                # Route and handle
                success = route_and_handle(event_type, payload, self.db_interface)

                if success:
                    self.message_count += 1
                    # Log every 100 messages
                    if self.message_count % 100 == 0:
                        logger.info(
                            "Progress update",
                            extra={
                                "extra_fields": {
                                    "total_processed": self.message_count,
                                    "total_errors": self.error_count,
                                }
                            },
                        )
                else:
                    self.error_count += 1

            except json.JSONDecodeError:
                logger.error(f"Invalid JSON in message: {msg.value()}")
                self.error_count += 1
            except Exception as e:
                logger.error(f"Unexpected error processing message: {e}", exc_info=True)
                self.error_count += 1


def main():
    """Entry point for Kafka consumer service."""
    service = KafkaConsumerService()
    service.start()


if __name__ == "__main__":
    main()
