"""Current state of live orders, derived from their complete event history.

The state is recomputed from all stored events of an order instead of being
updated event by event. The result therefore does not depend on arrival order,
and processing the same events twice gives the same rows.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from pyspark.sql import functions as F

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def orders_from_events(events: DataFrame) -> DataFrame:
    """One row per order whose ``order_created`` event has arrived.

    Cancellation is final. Otherwise the status is that of the latest
    ``order_updated`` event by event time.
    """
    is_type = {
        name: F.col("event_type") == name
        for name in ("order_created", "order_updated", "order_cancelled")
    }
    created = events.where(is_type["order_created"]).select(
        "order_id",
        "customer_id",
        F.col("event_time").alias("order_ts"),
        F.coalesce("currency", F.lit("EUR")).alias("currency"),
        F.coalesce("channel", F.lit("unknown")).alias("channel"),
        "total_amount",
    )
    progress = (
        events.where(F.col("event_type").startswith("order_"))
        .groupBy("order_id")
        .agg(
            F.max("event_time").alias("updated_at"),
            F.bool_or(is_type["order_cancelled"]).alias("is_cancelled"),
            F.max_by(
                F.when(is_type["order_updated"], F.col("status")),
                F.when(is_type["order_updated"], F.col("event_time")),
            ).alias("last_status"),
        )
    )
    return (
        # An order has one creation event; this guards the merge if a producer
        # ever sends two with different event ids.
        created.dropDuplicates(["order_id"])
        .join(progress, "order_id")
        .select(
            "order_id",
            "customer_id",
            "order_ts",
            F.when(F.col("is_cancelled"), F.lit("cancelled"))
            .otherwise(F.coalesce("last_status", F.lit("created")))
            .alias("status"),
            "currency",
            "channel",
            "total_amount",
            "updated_at",
        )
    )


def order_items_from_events(events: DataFrame) -> DataFrame:
    """Lines listed in ``order_created`` events."""
    return (
        events.where(F.col("event_type") == "order_created")
        .select("order_id", F.explode("items").alias("item"))
        .select(
            "item.order_item_id",
            "order_id",
            "item.product_id",
            "item.quantity",
            "item.unit_price",
        )
        .dropDuplicates(["order_item_id"])
    )


def payments_from_events(events: DataFrame) -> DataFrame:
    """One row per payment attempt."""
    outcome = F.when(F.col("event_type") == "payment_completed", "completed").otherwise("failed")
    return (
        events.where(F.col("event_type").startswith("payment_"))
        .groupBy("payment_id")
        .agg(
            F.max_by(
                F.struct(
                    "order_id",
                    F.col("event_time").alias("payment_ts"),
                    "method",
                    "amount",
                    outcome.alias("status"),
                    "failure_reason",
                ),
                "event_time",
            ).alias("latest")
        )
        .select("payment_id", "latest.*")
    )
