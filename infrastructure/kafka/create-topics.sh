#!/bin/bash
# Creates the platform's topics. Safe to run repeatedly.
#
# Events are keyed by order_id, so all events of an order stay in sequence
# within one partition. Three partitions allow three parallel readers.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:19092}"
DAY_MS=86400000

create() { # name partitions retention_ms
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1 --config "retention.ms=$3"
}

create orders.events 3 $((7 * DAY_MS))
create payments.events 3 $((7 * DAY_MS))
create lakehouse.dlq 1 $((30 * DAY_MS))
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe
