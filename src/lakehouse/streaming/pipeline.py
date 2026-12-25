"""The streaming application: Kafka to Bronze to Silver to Gold.

Three independent queries, each with its own checkpoint:

* ``stream_bronze`` appends every message, valid or not, to Bronze.
* ``stream_silver`` validates and deduplicates events, sends invalid ones to
  the dead letter topic, and updates the Silver tables shared with batch.
* ``stream_orders_per_minute`` maintains an event-time aggregate in Gold.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING

from pyspark.sql import functions as F

from lakehouse.common.context import JobContext
from lakehouse.governance.contracts import CONTRACTS
from lakehouse.processing.silver import ENRICH, UPDATE_CONDITION
from lakehouse.quality.engine import store_results, validate
from lakehouse.quality.rulesets import event_ruleset
from lakehouse.storage.tables import (
    BRONZE_EVENTS,
    ORDERS_PER_MINUTE,
    REJECTED_RECORDS,
    SILVER_EVENTS,
    silver,
)
from lakehouse.streaming.events import SILVER_EVENT_COLUMNS, parse_events
from lakehouse.streaming.order_state import (
    order_items_from_events,
    orders_from_events,
    payments_from_events,
)

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame
    from pyspark.sql.streaming import StreamingQuery

logger = logging.getLogger(__name__)

_BRONZE_SCHEMA = (
    "key string, value string, topic string, partition int, offset bigint, "
    "kafka_timestamp timestamp, ingested_at timestamp, ingest_date date"
)
_DUPLICATE_RULES = ("event_id_unique", "event_id_not_seen_before")

STATE_BUILDERS: dict[str, Callable[[DataFrame], DataFrame]] = {
    "orders": orders_from_events,
    "order_items": order_items_from_events,
    "payments": payments_from_events,
}


class StreamingPipeline:
    """Builds and starts the streaming queries."""

    def __init__(self, context: JobContext) -> None:
        self._context = context
        self._spark = context.spark
        self._storage = context.storage
        self._config = context.config
        self._ruleset = event_ruleset()

    def start(self, available_now: bool = False) -> list[StreamingQuery]:
        """Start all queries.

        With ``available_now`` each query processes what exists and stops, one
        after the other, which tests and backfills use.
        """
        self._ensure_event_tables()
        queries = []
        for starter in (self._start_bronze, self._start_silver, self._start_orders_per_minute):
            query = starter(available_now)
            if available_now:
                query.awaitTermination()
            queries.append(query)
        return queries

    def _ensure_event_tables(self) -> None:
        """Create empty event tables, because a stream needs its source to exist."""
        if not self._storage.table_exists(BRONZE_EVENTS):
            empty = self._spark.createDataFrame([], _BRONZE_SCHEMA)
            self._storage.write(empty, BRONZE_EVENTS, partition_by=["ingest_date"])
        if not self._storage.table_exists(SILVER_EVENTS):
            empty = parse_events(self._spark.createDataFrame([], _BRONZE_SCHEMA), self._watermark)
            self._storage.write(empty.select(*SILVER_EVENT_COLUMNS), SILVER_EVENTS)

    @property
    def _watermark(self) -> str:
        return self._config.get("streaming.watermark")

    def _trigger(self, available_now: bool) -> dict[str, str | bool]:
        if available_now:
            return {"availableNow": True}
        return {"processingTime": self._config.get("streaming.trigger_interval")}

    def _checkpoint(self, query: str) -> str:
        return f"{self._config.get('streaming.checkpoint_root')}/{query}"

    # --- Kafka to Bronze -------------------------------------------------

    def _start_bronze(self, available_now: bool) -> StreamingQuery:
        topics = self._config.get("kafka.topics")
        messages = (
            self._spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self._config.get("kafka.bootstrap_servers"))
            .option("subscribe", f"{topics['orders']},{topics['payments']}")
            .option("startingOffsets", self._config.get("streaming.starting_offsets"))
            .option("maxOffsetsPerTrigger", self._config.get("streaming.max_offsets_per_trigger"))
            # Stop, rather than skip silently, if Kafka deleted unread messages.
            .option("failOnDataLoss", "true")
            .load()
        )
        rows = messages.select(
            F.col("key").cast("string"),
            F.col("value").cast("string"),
            "topic",
            "partition",
            "offset",
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingested_at"),
            F.current_date().alias("ingest_date"),
        )
        return (
            self._storage.append_stream(
                rows, BRONZE_EVENTS, self._checkpoint("bronze"), partition_by=["ingest_date"]
            )
            .queryName("stream_bronze")
            .trigger(**self._trigger(available_now))
            .start()
        )

    # --- Bronze to Silver ------------------------------------------------

    def _start_silver(self, available_now: bool) -> StreamingQuery:
        return (
            self._storage.read_stream(BRONZE_EVENTS)
            .writeStream.queryName("stream_silver")
            .option("checkpointLocation", self._checkpoint("silver"))
            .foreachBatch(self.process_silver_batch)
            .trigger(**self._trigger(available_now))
            .start()
        )

    def process_silver_batch(self, batch: DataFrame, batch_number: int) -> None:
        """Process one micro-batch.

        Spark repeats a micro-batch after a crash. Table writes here are keyed
        merges, so a repeat changes nothing; the dead letter topic and the
        governance logs may receive the same entries again.
        """
        batch_id = f"stream-{batch_number}"
        with self._context.recorder.record("stream_silver", batch_id, self._context.run_id) as run:
            events = self._mark_seen(parse_events(batch, self._watermark))
            result = validate(events, self._ruleset, {"customers": self._known_customers()})
            try:
                run.rows_read, run.rows_rejected = result.rows_checked, result.rows_rejected
                if result.rows_checked == 0:
                    return
                if result.rows_rejected:
                    self._publish_dead_letters(result.rejected)
                    self._store_rejected(result.rejected, batch_id)
                self._storage.merge(
                    result.valid.select(*SILVER_EVENT_COLUMNS),
                    SILVER_EVENTS,
                    ["event_id"],
                    update=False,
                )
                self._update_state(result.valid.select("order_id").distinct(), batch_id)
                store_results(
                    self._spark, self._storage, result.results,
                    run_id=self._context.run_id, pipeline="streaming",
                    entity=self._ruleset.entity, batch_id=batch_id,
                )  # fmt: skip
                run.rows_written = result.rows_checked - result.rows_rejected
            finally:
                result.release()

    def _mark_seen(self, events: DataFrame) -> DataFrame:
        """Flag events stored earlier from another Kafka position.

        The same position means that this micro-batch is being repeated, which
        is not a duplicate.
        """
        stored = self._storage.read(SILVER_EVENTS).select(
            F.col("event_id").alias("_seen_id"),
            F.struct("topic", "partition", "offset").alias("_seen_at"),
        )
        position = F.struct("topic", "partition", "offset")
        return events.join(stored, F.col("event_id") == F.col("_seen_id"), "left").select(
            *events.columns,
            F.coalesce(F.col("_seen_at") != position, F.lit(False)).alias("already_seen"),
        )

    def _known_customers(self) -> DataFrame:
        if self._storage.table_exists(silver("customers")):
            return self._storage.read(silver("customers")).select("customer_id")
        return self._spark.createDataFrame([], "customer_id string")

    def _publish_dead_letters(self, rejected: DataFrame) -> None:
        """Send invalid messages, but not mere duplicates, to the dead letter topic."""
        duplicate = F.array(*[F.lit(name) for name in _DUPLICATE_RULES])
        letters = rejected.where(F.size(F.array_except("_errors", duplicate)) > 0)
        (
            letters.select(
                F.concat_ws("/", "topic", "partition", "offset").alias("key"),
                F.to_json(
                    F.struct(
                        F.col("_errors").alias("reasons"),
                        F.col("value").alias("original_value"),
                        F.col("topic").alias("source_topic"),
                        F.col("partition").alias("source_partition"),
                        F.col("offset").alias("source_offset"),
                        F.current_timestamp().alias("rejected_at"),
                    )
                ).alias("value"),
            )
            .write.format("kafka")
            .option("kafka.bootstrap.servers", self._config.get("kafka.bootstrap_servers"))
            .option("topic", self._config.get("kafka.topics.dead_letter"))
            .save()
        )

    def _store_rejected(self, rejected: DataFrame, batch_id: str) -> None:
        rows = rejected.select(
            F.lit(self._ruleset.entity).alias("entity"),
            F.lit("stream").alias("source"),
            F.lit(batch_id).alias("batch_id"),
            F.col("event_id").alias("record_key"),
            F.col("_errors").alias("reasons"),
            F.col("value").alias("raw_record"),
            F.concat_ws("/", "topic", "partition", "offset").alias("origin"),
            F.lit(self._context.run_id).alias("run_id"),
            F.current_timestamp().alias("rejected_at"),
        )
        if not self._storage.table_exists(REJECTED_RECORDS):
            self._storage.write(rows.limit(0), REJECTED_RECORDS, partition_by=["entity"])
        self._storage.merge(rows, REJECTED_RECORDS, ["entity", "origin"], update=False)

    def _update_state(self, order_ids: DataFrame, batch_id: str) -> None:
        """Recompute and upsert the orders touched by this micro-batch."""
        history = self._storage.read(SILVER_EVENTS).join(order_ids, "order_id", "semi").persist()
        try:
            for entity, build in STATE_BUILDERS.items():
                rows = ENRICH[entity](build(history)).withColumns(
                    {
                        "_source": F.lit("stream"),
                        "_batch_id": F.lit(batch_id),
                        "_run_id": F.lit(self._context.run_id),
                        "_processed_at": F.current_timestamp(),
                    }
                )
                self._storage.merge(
                    rows, silver(entity), [CONTRACTS[entity].primary_key], UPDATE_CONDITION[entity]
                )
        finally:
            history.unpersist()

    # --- Silver to Gold --------------------------------------------------

    def _start_orders_per_minute(self, available_now: bool) -> StreamingQuery:
        events = self._storage.read_stream(SILVER_EVENTS).withWatermark(
            "event_time", self._watermark
        )
        return (
            events_per_minute(events)
            .writeStream.queryName("stream_orders_per_minute")
            .outputMode("update")
            .option("checkpointLocation", self._checkpoint("orders_per_minute"))
            .foreachBatch(self._merge_minutes)
            .trigger(**self._trigger(available_now))
            .start()
        )

    def _merge_minutes(self, minutes: DataFrame, _: int) -> None:
        # Update mode emits complete counts of changed windows, not differences,
        # so repeating a micro-batch writes the same values.
        self._storage.merge(minutes, ORDERS_PER_MINUTE, ["minute_start"])


def events_per_minute(events: DataFrame) -> DataFrame:
    """Count events by the minute in which they happened (event time)."""

    def count(event_type: str, name: str) -> Column:
        return F.count_if(F.col("event_type") == event_type).alias(name)

    return (
        events.groupBy(F.window("event_time", "1 minute"))
        .agg(
            count("order_created", "orders_created"),
            count("order_cancelled", "orders_cancelled"),
            count("payment_completed", "payments_completed"),
            count("payment_failed", "payments_failed"),
            F.coalesce(F.sum("total_amount"), F.lit(0)).cast("decimal(18,2)").alias("order_value"),
        )
        .select(
            F.col("window.start").alias("minute_start"),
            F.col("window.end").alias("minute_end"),
            "orders_created",
            "orders_cancelled",
            "payments_completed",
            "payments_failed",
            "order_value",
            F.current_timestamp().alias("updated_at"),
        )
    )


def reconcile_minutes(context: JobContext) -> int:
    """Correct closed minutes that events reached after the watermark.

    Those events are in Silver but the stream leaves them out of its counts.
    Only minutes that the stream no longer updates are recomputed. Returns the
    number of minutes checked.
    """
    events = context.storage.read(SILVER_EVENTS)
    # Twice the watermark leaves a margin for a stream that is catching up.
    delay = context.config.get("streaming.watermark")
    newest = events.agg(F.max("event_time").alias("newest"))
    closed = (
        events_per_minute(events)
        .crossJoin(newest)
        .where(F.expr(f"minute_end < newest - 2 * INTERVAL {delay}"))
        .drop("newest")
    )
    context.storage.merge(closed, ORDERS_PER_MINUTE, ["minute_start"])
    return closed.count()
