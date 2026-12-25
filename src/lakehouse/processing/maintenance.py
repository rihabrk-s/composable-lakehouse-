"""Compaction of tables that receive many small commits."""

from __future__ import annotations

import logging

from lakehouse.common.context import JobContext
from lakehouse.storage.base import TableRef
from lakehouse.storage.tables import (
    BRONZE_EVENTS,
    LINEAGE,
    ORDERS_PER_MINUTE,
    PIPELINE_RUNS,
    QUALITY_RESULTS,
    REJECTED_RECORDS,
    SILVER_EVENTS,
    silver,
)

logger = logging.getLogger(__name__)

# Clustering follows the column that merges and lookups filter on.
_TABLES: dict[TableRef, tuple[str, ...]] = {
    BRONZE_EVENTS: (),
    SILVER_EVENTS: ("order_id",),
    silver("orders"): ("order_id",),
    silver("order_items"): ("order_id",),
    silver("payments"): ("order_id",),
    ORDERS_PER_MINUTE: (),
    PIPELINE_RUNS: (),
    QUALITY_RESULTS: (),
    REJECTED_RECORDS: (),
    LINEAGE: (),
}


def compact_tables(context: JobContext) -> None:
    """Compact every table that exists and log the effect.

    Old files stay available for time travel; nothing is vacuumed.
    """
    for table, cluster_by in _TABLES.items():
        if not context.storage.table_exists(table):
            continue
        before = context.storage.get_table_metadata(table).num_files
        context.storage.optimize(table, cluster_by)
        after = context.storage.get_table_metadata(table).num_files
        logger.info(
            "Table compacted",
            extra={"table": str(table), "files_before": before, "files_after": after},
        )
