"""Batch transformation: Bronze to Silver."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING

from pyspark.sql import functions as F

from lakehouse.common.context import JobContext
from lakehouse.governance.contracts import CONTRACTS, Contract
from lakehouse.quality.engine import enforce_gate, store_results, validate
from lakehouse.quality.rulesets import batch_ruleset
from lakehouse.storage.tables import REJECTED_RECORDS, bronze, silver

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def apply_contract(df: DataFrame, contract: Contract) -> DataFrame:
    """Trim, type and complete the contract's columns.

    The trimmed originals stay in the ``_raw`` struct, so that rules can tell a
    missing value from one that failed to convert. Other columns are kept.
    """
    trimmed = {
        item.name: F.nullif(F.trim(F.col(item.name)), F.lit("")) for item in contract.fields
    }
    typed = {}
    for item in contract.fields:
        value = F.col(f"_raw.{item.name}").try_cast(item.type)
        typed[item.name] = F.coalesce(value, F.lit(item.default)) if item.default else value
    return df.withColumn(
        "_raw", F.struct(*[column.alias(name) for name, column in trimmed.items()])
    ).withColumns(typed)


def _customers(df: DataFrame) -> DataFrame:
    return df.withColumn("email", F.lower("email"))


def _orders(df: DataFrame) -> DataFrame:
    return df.withColumn("order_date", F.to_date("order_ts"))


def _order_items(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "line_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(14,2)")
    )


def _unchanged(df: DataFrame) -> DataFrame:
    return df


# Derived columns, also applied to rows that arrive through streaming.
ENRICH: dict[str, Callable[[DataFrame], DataFrame]] = {
    "customers": _customers,
    "products": _unchanged,
    "orders": _orders,
    "order_items": _order_items,
    "payments": _unchanged,
}
# A stored row is replaced only by one that is at least as recent, so replaying
# an old batch cannot undo a newer state.
UPDATE_CONDITION: dict[str, str | None] = {
    "customers": "source.updated_at >= target.updated_at",
    "products": "source.updated_at >= target.updated_at",
    "orders": "source.updated_at >= target.updated_at",
    "order_items": None,
    "payments": "source.payment_ts >= target.payment_ts",
}


def transform_entity(context: JobContext, entity: str, batch_id: str) -> int:
    """Validate one batch of an entity and upsert the good rows into Silver.

    Returns the number of valid rows. Rejected rows go to
    ``governance.rejected_records`` with the names of the rules they broke.
    """
    contract = CONTRACTS[entity]
    ruleset = batch_ruleset(entity)
    storage = context.storage

    with context.recorder.record(f"silver_{entity}", batch_id, context.run_id) as run:
        raw = storage.read(bronze(entity)).where(F.col("_batch_id") == batch_id)
        references = {
            key.references: storage.read(silver(key.references)) for key in ruleset.foreign_keys
        }
        result = validate(apply_contract(raw, contract), ruleset, references)
        try:
            run.rows_read, run.rows_rejected = result.rows_checked, result.rows_rejected
            store_results(
                context.spark, storage, result.results,
                run_id=context.run_id, pipeline="batch", entity=entity, batch_id=batch_id,
            )  # fmt: skip
            storage.write(
                _rejected_rows(result.rejected, contract, batch_id, context.run_id),
                REJECTED_RECORDS,
                mode="overwrite",
                partition_by=["entity"],
                replace_where=f"entity = '{entity}' AND batch_id = '{batch_id}'",
            )
            enforce_gate(entity, result, context.config.get("batch.max_rejection_rate"))
            if result.rows_checked == 0:
                raise ValueError(f"Bronze has no {entity} rows for batch {batch_id}")
            clean = ENRICH[entity](result.valid.select(*contract.columns)).withColumns(
                {
                    "_source": F.lit("batch"),
                    "_batch_id": F.lit(batch_id),
                    "_run_id": F.lit(context.run_id),
                    "_processed_at": F.current_timestamp(),
                }
            )
            storage.merge(
                clean, silver(entity), [contract.primary_key], UPDATE_CONDITION[entity]
            )
            run.rows_written = result.rows_checked - result.rows_rejected
        finally:
            result.release()
        return run.rows_written


def _rejected_rows(df: DataFrame, contract: Contract, batch_id: str, run_id: str) -> DataFrame:
    return df.select(
        F.lit(contract.entity).alias("entity"),
        F.lit("batch").alias("source"),
        F.lit(batch_id).alias("batch_id"),
        F.col(f"_raw.{contract.primary_key}").alias("record_key"),
        F.col("_errors").alias("reasons"),
        F.coalesce("_corrupt_record", F.to_json("_raw")).alias("raw_record"),
        F.col("_source_file").alias("origin"),
        F.lit(run_id).alias("run_id"),
        F.current_timestamp().alias("rejected_at"),
    )
