"""Batch transformation: Silver to Gold.

Every table is a pure function of Silver and is rebuilt in full, so Gold can
always be recreated. Revenue counts the lines of orders that are not cancelled,
whether or not a payment has completed.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING

from pyspark.sql import functions as F

from lakehouse.common.context import JobContext
from lakehouse.governance import lineage
from lakehouse.quality.engine import QualityGateError, RuleResult, store_results
from lakehouse.quality.rules import Severity
from lakehouse.storage.tables import gold, silver

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

Tables = dict[str, "DataFrame"]


def _is_cancelled() -> Column:
    return F.col("status") == "cancelled"


def _rate(part: Column, whole: Column) -> Column:
    return F.round(part / whole, 4)


def _money(column: Column) -> Column:
    return F.coalesce(column, F.lit(0)).cast("decimal(18,2)")


def _active_lines(tables: Tables) -> DataFrame:
    """Order lines of orders that were not cancelled."""
    active = tables["orders"].where(~_is_cancelled()).select("order_id", "order_date")
    return tables["order_items"].join(active, "order_id")


def daily_sales(tables: Tables) -> DataFrame:
    """Orders and revenue per day."""
    orders = (
        tables["orders"]
        .groupBy("order_date")
        .agg(
            F.count(F.lit(1)).alias("orders_count"),
            F.count_if(_is_cancelled()).alias("cancelled_orders"),
            F.countDistinct("customer_id").alias("unique_customers"),
        )
    )
    revenue = (
        _active_lines(tables)
        .groupBy("order_date")
        .agg(F.sum("quantity").alias("units"), F.sum("line_amount").alias("amount"))
    )
    active_orders = F.col("orders_count") - F.col("cancelled_orders")
    return orders.join(revenue, "order_date", "left").select(
        "order_date",
        "orders_count",
        "cancelled_orders",
        "unique_customers",
        F.coalesce("units", F.lit(0)).alias("units_sold"),
        _money(F.col("amount")).alias("revenue"),
        _money(F.try_divide("amount", active_orders)).alias("average_order_value"),
    )


def revenue_by_category(tables: Tables) -> DataFrame:
    """Units and revenue per day and product category."""
    products = tables["products"].select("product_id", "category")
    return (
        _active_lines(tables)
        .join(products, "product_id", "left")
        .groupBy("order_date", F.coalesce("category", F.lit("unknown")).alias("category"))
        .agg(
            F.countDistinct("order_id").alias("orders_count"),
            F.sum("quantity").alias("units_sold"),
            _money(F.sum("line_amount")).alias("revenue"),
        )
    )


def orders_by_customer(tables: Tables) -> DataFrame:
    """Lifetime activity per customer who ordered at least once."""
    activity = (
        tables["orders"]
        .groupBy("customer_id")
        .agg(
            F.count(F.lit(1)).alias("orders_count"),
            F.count_if(_is_cancelled()).alias("cancelled_orders"),
            F.min("order_ts").alias("first_order_at"),
            F.max("order_ts").alias("last_order_at"),
        )
    )
    owners = tables["orders"].select("order_id", "customer_id")
    spending = (
        _active_lines(tables)
        .join(owners, "order_id")
        .groupBy("customer_id")
        .agg(F.sum("line_amount").alias("amount"))
    )
    customers = tables["customers"].select("customer_id", "country", "segment")
    return (
        activity.join(spending, "customer_id", "left")
        .join(customers, "customer_id", "left")
        .select(
            "customer_id",
            F.coalesce("country", F.lit("unknown")).alias("country"),
            F.coalesce("segment", F.lit("unknown")).alias("segment"),
            "orders_count",
            "cancelled_orders",
            _money(F.col("amount")).alias("lifetime_revenue"),
            "first_order_at",
            "last_order_at",
        )
    )


def cancellation_metrics(tables: Tables) -> DataFrame:
    """Cancellation rate per day and sales channel."""
    return (
        tables["orders"]
        .groupBy("order_date", "channel")
        .agg(
            F.count(F.lit(1)).alias("orders_count"),
            F.count_if(_is_cancelled()).alias("cancelled_orders"),
        )
        .withColumn("cancellation_rate", _rate(F.col("cancelled_orders"), F.col("orders_count")))
    )


def payment_success_metrics(tables: Tables) -> DataFrame:
    """Payment attempts and success rate per day and method."""
    succeeded = F.col("status") == "completed"
    return (
        tables["payments"]
        .groupBy(F.to_date("payment_ts").alias("payment_date"), "method")
        .agg(
            F.count(F.lit(1)).alias("attempts"),
            F.count_if(succeeded).alias("successful"),
            F.count_if(~succeeded).alias("failed"),
            _money(F.sum(F.when(succeeded, F.col("amount")))).alias("collected_amount"),
        )
        .withColumn("success_rate", _rate(F.col("successful"), F.col("attempts")))
    )


GOLD_TABLES: dict[str, Callable[[Tables], DataFrame]] = {
    "daily_sales": daily_sales,
    "revenue_by_category": revenue_by_category,
    "orders_by_customer": orders_by_customer,
    "cancellation_metrics": cancellation_metrics,
    "payment_success_metrics": payment_success_metrics,
}


def load_silver(context: JobContext) -> Tables:
    """Read each Silver table once, so all Gold tables see the same versions."""
    entities = ("customers", "products", "orders", "order_items", "payments")
    return {entity: context.storage.read(silver(entity)).persist() for entity in entities}


def build_gold(context: JobContext, batch_id: str) -> dict[str, int]:
    """Rebuild the batch Gold tables, check them, and return their row counts."""
    tables = load_silver(context)
    rows_read = {name: df.count() for name, df in tables.items()}
    written = {}
    try:
        for name, build in GOLD_TABLES.items():
            with context.recorder.record(f"gold_{name}", batch_id, context.run_id) as run:
                result = build(tables).persist()
                run.rows_read = sum(
                    rows_read[source.removeprefix("silver.")]
                    for source in lineage.step(f"gold_{name}").inputs
                )
                run.rows_written = written[name] = result.count()
                context.storage.write(result, gold(name), mode="overwrite")
                result.unpersist()
        _check_gold(context, tables, batch_id)
    finally:
        for df in tables.values():
            df.unpersist()
    return written


def _check_gold(context: JobContext, tables: Tables, batch_id: str) -> None:
    """Reconcile Gold totals with each other and with Silver."""

    def total(df: DataFrame, column: str) -> object:
        return df.agg(F.coalesce(F.sum(column), F.lit(0))).collect()[0][0]

    storage = context.storage
    sales = storage.read(gold("daily_sales"))
    revenue = total(sales, "revenue")
    comparisons = {
        "revenue_matches_categories": (
            revenue, total(storage.read(gold("revenue_by_category")), "revenue"),
        ),
        "revenue_matches_customers": (
            revenue, total(storage.read(gold("orders_by_customer")), "lifetime_revenue"),
        ),
        "orders_match_silver": (total(sales, "orders_count"), tables["orders"].count()),
        "payments_match_silver": (
            total(storage.read(gold("payment_success_metrics")), "attempts"),
            tables["payments"].count(),
        ),
    }  # fmt: skip
    results = [
        RuleResult(name, "reconciliation", Severity.REJECT.value, 1, int(left != right))
        for name, (left, right) in comparisons.items()
    ]
    store_results(
        context.spark, storage, results,
        run_id=context.run_id, pipeline="batch", entity="gold", batch_id=batch_id,
    )  # fmt: skip
    broken = {r.rule: comparisons[r.rule] for r in results if r.rows_violating}
    if broken:
        raise QualityGateError(f"Gold totals do not reconcile: {broken}")
