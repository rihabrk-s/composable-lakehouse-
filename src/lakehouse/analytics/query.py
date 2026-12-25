"""Saved SQL queries over Gold and Silver."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING

from lakehouse.common.context import JobContext
from lakehouse.processing.gold import GOLD_TABLES
from lakehouse.storage.tables import ORDERS_PER_MINUTE, QUALITY_RESULTS, gold

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

logger = logging.getLogger(__name__)
QUERY_DIR = Path(__file__).parent / "queries"


def available_queries() -> list[str]:
    """Names of the saved queries."""
    return sorted(path.stem for path in QUERY_DIR.glob("*.sql"))


def register_views(context: JobContext) -> None:
    """Expose each existing analytical table as a temporary SQL view."""
    tables = [*(gold(name) for name in GOLD_TABLES), ORDERS_PER_MINUTE, QUALITY_RESULTS]
    for table in tables:
        if context.storage.table_exists(table):
            context.storage.read(table).createOrReplaceTempView(table.name)


def query(context: JobContext, name: str) -> DataFrame:
    """Return the result of the saved query ``name``."""
    if name not in available_queries():
        raise ValueError(f"Unknown query {name!r}. Available: {', '.join(available_queries())}")
    return context.spark.sql((QUERY_DIR / f"{name}.sql").read_text(encoding="utf-8"))


def run_query(context: JobContext, name: str) -> None:
    """Print the result of one query, or of all of them."""
    register_views(context)
    for selected in available_queries() if name == "all" else [name]:
        print(f"\n=== {selected} ===")
        query(context, selected).show(20, truncate=False)
