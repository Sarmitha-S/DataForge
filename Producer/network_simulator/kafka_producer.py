
"""OrbiNet Kafka producer with Avro and delivery monitoring."""

import argparse
import logging
import os
import time

from collections import Counter
from pathlib import Path

from dotenv import load_dotenv
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import (
    SerializationContext,
    MessageField,
)

from generator import NetworkSimulator


BASE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = BASE_DIR.parents[2]

load_dotenv(PROJECT_ROOT / ".env")


REQUIRED_VARS = [
    "KAFKA_BOOTSTRAP_SERVERS",
    "KAFKA_API_KEY",
    "KAFKA_API_SECRET",
    "SCHEMA_REGISTRY_URL",
    "SCHEMA_REGISTRY_API_KEY",
    "SCHEMA_REGISTRY_API_SECRET",
    "KAFKA_USAGE_TOPIC",
    "KAFKA_CONNECTIVITY_TOPIC",
]

missing = [name for name in REQUIRED_VARS if not os.getenv(name)]

if missing:
    raise RuntimeError(
        f"Missing environment variables: {', '.join(missing)}"
    )


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("orbinet-producer")


TOPICS = {
    "usage": os.environ["KAFKA_USAGE_TOPIC"],
    "connectivity": os.environ["KAFKA_CONNECTIVITY_TOPIC"],
}


producer_config = {
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": os.environ["KAFKA_API_KEY"],
    "sasl.password": os.environ["KAFKA_API_SECRET"],
    "client.id": "edp-network-producer-dev",
    "acks": "all",
    "enable.idempotence": True,
    "retries": 5,
    "queue.buffering.max.messages": 10000,
    "queue.buffering.max.kbytes": 10240,
    "linger.ms": 20,
    "message.timeout.ms": 30000,
}


schema_registry_client = SchemaRegistryClient({
    "url": os.environ["SCHEMA_REGISTRY_URL"],
    "basic.auth.user.info": (
        f"{os.environ['SCHEMA_REGISTRY_API_KEY']}:"
        f"{os.environ['SCHEMA_REGISTRY_API_SECRET']}"
    ),
})


def create_serializer(schema_filename):
    schema_path = BASE_DIR / "schemas" / schema_filename
    schema_str = schema_path.read_text(encoding="utf-8")

    return AvroSerializer(
        schema_registry_client,
        schema_str,
        conf={"auto.register.schemas": False},
    )


SERIALIZERS = {
    "usage": create_serializer("usage.avsc"),
    "connectivity": create_serializer("connectivity.avsc"),
}


class OrbiNetProducer:
    def __init__(self):
        self.producer = Producer(producer_config)
        self.metrics = Counter()
        self.last_metrics_time = time.monotonic()

        self.delivery_latency_total_ms = 0.0
        self.delivery_latency_count = 0

        # Diagnostic sample, not a durable retry store.
        self.failed_event_ids = []
        self.max_failure_samples = 20

    def record_failure(self, event_id):
        if len(self.failed_event_ids) < self.max_failure_samples:
            self.failed_event_ids.append(event_id)

    def delivery_report(self, err, msg, event_id, queued_at):
        elapsed_ms = (time.monotonic() - queued_at) * 1000

        if err is not None:
            self.metrics["failed"] += 1
            self.record_failure(event_id)

            logger.error(
                "DELIVERY_FAILED | EventID=%s | Topic=%s | Error=%s",
                event_id,
                msg.topic(),
                err,
            )
        else:
            self.metrics["delivered"] += 1

            self.delivery_latency_total_ms += elapsed_ms
            self.delivery_latency_count += 1

            logger.info(
                "DELIVERED | EventID=%s | Topic=%s | "
                "Partition=%s | Offset=%s | LatencyMs=%.2f",
                event_id,
                msg.topic(),
                msg.partition(),
                msg.offset(),
                elapsed_ms,
            )

    def publish(self, event_type, event):
        topic = TOPICS[event_type]
        context = SerializationContext(topic, MessageField.VALUE)

        try:
            serialized_value = SERIALIZERS[event_type](
                event,
                context,
            )
        except Exception:
            self.metrics["serialization_failed"] += 1
            self.record_failure(event["EventID"])

            logger.exception(
                "SERIALIZATION_FAILED | EventID=%s",
                event["EventID"],
            )
            return False

        key = event["DeviceID"].encode("utf-8")

        # Do not wait forever if the producer queue remains full.
        queue_wait_deadline = time.monotonic() + 30

        while True:
            try:
                queued_at = time.monotonic()

                self.producer.produce(
                    topic=topic,
                    key=key,
                    value=serialized_value,
                    on_delivery=(
                        lambda err, msg,
                        eid=event["EventID"],
                        started=queued_at:
                        self.delivery_report(err, msg, eid, started)
                    ),
                )

                self.metrics["queued"] += 1
                break

            except BufferError:
                self.metrics["queue_full"] += 1

                if time.monotonic() >= queue_wait_deadline:
                    self.metrics["enqueue_failed"] += 1
                    self.record_failure(event["EventID"])

                    logger.error(
                        "ENQUEUE_FAILED | EventID=%s | "
                        "Producer queue remained full for 30 seconds",
                        event["EventID"],
                    )
                    return False

                logger.warning(
                    "QUEUE_FULL | EventID=%s | Waiting",
                    event["EventID"],
                )

                self.producer.poll(1)

        self.producer.poll(0)
        return True

    def log_metrics(self, force=False):
        now = time.monotonic()

        if force or now - self.last_metrics_time >= 30:
            average_latency = (
                self.delivery_latency_total_ms
                / self.delivery_latency_count
                if self.delivery_latency_count
                else 0.0
            )

            logger.info(
                "METRICS | Queued=%s | Delivered=%s | "
                "Failed=%s | SerializationFailed=%s | "
                "EnqueueFailed=%s | QueueFull=%s | "
                "Outstanding=%s | AvgDeliveryLatencyMs=%.2f",
                self.metrics["queued"],
                self.metrics["delivered"],
                self.metrics["failed"],
                self.metrics["serialization_failed"],
                self.metrics["enqueue_failed"],
                self.metrics["queue_full"],
                len(self.producer),
                average_latency,
            )

            self.last_metrics_time = now

    def close(self):
        logger.info("Flushing outstanding Kafka messages...")

        remaining = self.producer.flush(timeout=30)

        self.log_metrics(force=True)

        logger.info(
            "SHUTDOWN | Outstanding=%s | Delivered=%s | "
            "Failed=%s | SerializationFailed=%s | EnqueueFailed=%s",
            remaining,
            self.metrics["delivered"],
            self.metrics["failed"],
            self.metrics["serialization_failed"],
            self.metrics["enqueue_failed"],
        )

        if self.failed_event_ids:
            logger.warning(
                "FAILED_EVENT_ID_SAMPLES | %s",
                ", ".join(self.failed_event_ids),
            )

        if remaining:
            logger.error(
                "Shutdown completed with %s outstanding messages",
                remaining,
            )

        return (
            remaining == 0
            and self.metrics["failed"] == 0
            and self.metrics["serialization_failed"] == 0
            and self.metrics["enqueue_failed"] == 0
        )


def main():
    parser = argparse.ArgumentParser(
        description="OrbiNet live Kafka producer"
    )

    parser.add_argument(
        "--max-events",
        type=int,
        default=0,
        help="Maximum events to generate; 0 means unlimited",
    )

    args = parser.parse_args()

    if args.max_events < 0:
        parser.error("--max-events must be >= 0")

    simulator = NetworkSimulator()
    publisher = OrbiNetProducer()

    logger.info(
        "OrbiNet live Kafka producer started | MaxEvents=%s",
        args.max_events or "unlimited",
    )

    published_count = 0
    processing_failed = False
    shutdown_successful = False

    try:
        for event_type, event in simulator.run():
            success = publisher.publish(event_type, event)

            if not success:
                processing_failed = True

                logger.error(
                    "Stopping after publishing failure | EventID=%s",
                    event["EventID"],
                )
                break

            published_count += 1
            publisher.log_metrics()

            if args.max_events and published_count >= args.max_events:
                logger.info(
                    "Reached max-events limit: %s",
                    args.max_events,
                )
                break

    except KeyboardInterrupt:
        logger.info("Shutdown requested by user")

    except Exception:
        processing_failed = True
        logger.exception("Unexpected producer failure")

    finally:
        shutdown_successful = publisher.close()

    if processing_failed or not shutdown_successful:
        raise SystemExit(1)

    logger.info(
        "OrbiNet producer finished successfully | Queued=%s",
        published_count,
    )


if __name__ == "__main__":
    main()
