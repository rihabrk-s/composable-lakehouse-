"""Parsing of raw event messages into typed columns."""

from __future__ import annotations

from typing import TYPE_CHECKING

from pyspark.sql import functions as F

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

_CORRUPT = "_corrupt_record"
# Everything is read as text first: one bad number must not hide the others.
_EVENT_SCHEMA = (
    "event_id string, event_type string, event_version string, event_time string, "
    "order_id string, customer_id string, payload struct<channel:string, currency:string, "
    "total_amount:string, items:array<struct<order_item_id:string, product_id:string, "
    "quantity:string, unit_price:string>>, status:string, reason:string, payment_id:string, "
    f"method:string, amount:string, failure_reason:string>, {_CORRUPT} string"
)
_TYPED_ITEMS = (
    "transform(e.payload.items, i -> named_struct('order_item_id', i.order_item_id, "
    "'product_id', i.product_id, 'quantity', try_cast(i.quantity AS int), "
    "'unit_price', try_cast(i.unit_price AS decimal(12,2))))"
)
SILVER_EVENT_COLUMNS = (
    "event_id", "event_type", "event_version", "event_time", "event_date", "order_id",
    "customer_id", "status", "channel", "currency", "total_amount", "items", "payment_id",
    "method", "amount", "failure_reason", "cancel_reason", "is_late",
    "topic", "partition", "offset", "ingested_at",
)  # fmt: skip


def parse_events(bronze: DataFrame, late_after: str) -> DataFrame:
    """Parse the JSON in ``value``.

    ``is_malformed`` marks messages that are not a JSON object. ``is_late``
    marks events that reached Kafka more than ``late_after`` after they
    happened; downtime of this platform does not make an event late.
    """
    parsed = bronze.withColumn(
        "e",
        F.from_json(
            "value", _EVENT_SCHEMA, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": _CORRUPT}
        ),
    )
    event_time = F.col("e.event_time").try_cast("timestamp")
    return parsed.select(
        "e.event_id",
        "e.event_type",
        F.col("e.event_version").try_cast("int").alias("event_version"),
        F.col("e.event_time").alias("event_time_raw"),
        event_time.alias("event_time"),
        F.to_date(event_time).alias("event_date"),
        "e.order_id",
        "e.customer_id",
        "e.payload.status",
        "e.payload.channel",
        "e.payload.currency",
        F.col("e.payload.total_amount").try_cast("decimal(12,2)").alias("total_amount"),
        F.expr(_TYPED_ITEMS).alias("items"),
        "e.payload.payment_id",
        "e.payload.method",
        F.col("e.payload.amount").try_cast("decimal(12,2)").alias("amount"),
        "e.payload.failure_reason",
        F.col("e.payload.reason").alias("cancel_reason"),
        (F.col("e").isNull() | F.col(f"e.{_CORRUPT}").isNotNull()).alias("is_malformed"),
        F.coalesce(
            event_time < F.col("kafka_timestamp") - F.expr(f"INTERVAL {late_after}"), F.lit(False)
        ).alias("is_late"),
        "value",
        "topic",
        "partition",
        "offset",
        "ingested_at",
    )
