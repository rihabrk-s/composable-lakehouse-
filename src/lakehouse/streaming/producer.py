"""Service that publishes simulated events to Kafka at a configurable rate."""

from __future__ import annotations

import argparse
import logging
import signal
import threading
import time
from collections import Counter
from collections.abc import Callable
from datetime import datetime, timezone

from confluent_kafka import KafkaError, Producer
from confluent_kafka import Message as KafkaMessage

from lakehouse.common.config import Config
from lakehouse.common.logging import configure_logging
from lakehouse.ingestion.generator import master_data
from lakehouse.streaming.event_generator import EventSimulator, Imperfections, Message

logger = logging.getLogger(__name__)


class EventPublisher:
    """Publishes messages and keeps count of confirmed and failed deliveries."""

    def __init__(self, bootstrap_servers: str, topics: dict[str, str]) -> None:
        self._topics = topics
        self.delivered: Counter[str] = Counter()
        self.failed = 0
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                # Broker-side deduplication of client retries, with ordering.
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 50,
                "compression.type": "lz4",
            }
        )

    def publish(
        self, message: Message, on_stored: Callable[[str, int, int], None] | None = None
    ) -> None:
        """Queue one message. The key keeps the events of an order in sequence.

        ``on_stored`` receives the topic, partition and offset once Kafka has it.
        """
        topic = self._topics["payments" if message.event_type.startswith("payment") else "orders"]

        def on_delivery(error: KafkaError | None, stored: KafkaMessage) -> None:
            if error is None:
                self.delivered[message.kind] += 1
                if on_stored:
                    on_stored(stored.topic(), stored.partition(), stored.offset())
            else:
                self.failed += 1
                logger.error("Delivery failed", extra={"key": message.key, "error": str(error)})

        while True:
            try:
                self._producer.produce(
                    topic, key=message.key, value=message.value, on_delivery=on_delivery
                )
                break
            except BufferError:  # the local queue is full: wait for deliveries
                self._producer.poll(0.5)
        self._producer.poll(0)

    def flush(self, timeout: float = 30) -> int:
        """Wait for queued messages; return how many are still undelivered."""
        return self._producer.flush(timeout)


def run(
    config: Config,
    *,
    rate: float,
    max_events: int | None,
    seed: int,
    stop: threading.Event,
) -> EventPublisher:
    """Publish until ``stop`` is set or ``max_events`` events were simulated."""
    master = master_data(
        config.get("generator.seed"),
        config.get("generator.customers"),
        config.get("generator.products"),
    )
    simulator = EventSimulator(
        seed,
        master,
        Imperfections(
            duplicate_rate=config.get("producer.duplicate_rate"),
            late_rate=config.get("producer.late_rate"),
            malformed_rate=config.get("producer.malformed_rate"),
        ),
    )
    publisher = EventPublisher(config.get("kafka.bootstrap_servers"), config.get("kafka.topics"))
    logger.info("Producer started", extra={"rate": rate, "seed": seed, "max_events": max_events})
    started = time.monotonic()
    count = 0
    while not stop.is_set() and (max_events is None or count < max_events):
        for message in simulator.messages(datetime.now(timezone.utc)):
            publisher.publish(message)
        count += 1
        if count % 500 == 0:
            logger.info("Progress", extra={"delivered": dict(publisher.delivered)})
        if rate > 0:  # keep to the schedule, whatever publishing costs
            stop.wait(max(0.0, started + count / rate - time.monotonic()))
    undelivered = publisher.flush()
    logger.info(
        "Producer stopped",
        extra={
            "events": count, "delivered": dict(publisher.delivered),
            "failed": publisher.failed, "undelivered": undelivered,
        },
    )  # fmt: skip
    if undelivered or publisher.failed:
        raise RuntimeError(f"{undelivered + publisher.failed} messages were not delivered")
    return publisher


def main() -> None:
    """Command-line entry point."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rate", type=float, help="events per second, 0 for no limit")
    parser.add_argument("--max-events", type=int, help="stop after this many events")
    parser.add_argument(
        "--seed", type=int, help="fix the sequence; by default each start gives new orders"
    )
    args = parser.parse_args()
    configure_logging()
    config = Config.load()
    stop = threading.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    run(
        config,
        rate=args.rate if args.rate is not None else config.get("producer.events_per_second"),
        max_events=args.max_events,
        seed=args.seed if args.seed is not None else time.time_ns(),
        stop=stop,
    )


if __name__ == "__main__":
    main()
