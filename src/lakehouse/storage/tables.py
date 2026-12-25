"""Names of every table in the platform."""

from __future__ import annotations

from lakehouse.storage.base import TableRef


def bronze(entity: str) -> TableRef:
    """Raw table of a batch entity."""
    return TableRef("bronze", entity)


def silver(entity: str) -> TableRef:
    """Clean table of an entity."""
    return TableRef("silver", entity)


def gold(name: str) -> TableRef:
    """Analytical table."""
    return TableRef("gold", name)


BRONZE_EVENTS = bronze("order_events")
SILVER_EVENTS = silver("order_events")
ORDERS_PER_MINUTE = gold("orders_per_minute")

REJECTED_RECORDS = TableRef("governance", "rejected_records")
QUALITY_RESULTS = TableRef("governance", "quality_results")
PIPELINE_RUNS = TableRef("governance", "pipeline_runs")
LINEAGE = TableRef("governance", "lineage")
