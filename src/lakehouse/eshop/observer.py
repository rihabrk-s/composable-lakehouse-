"""Follows orders through the tables, by reading the tables themselves.

Nothing here is estimated: a step is reached when the row can be read there.
"""

from __future__ import annotations

import logging
import threading
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any

from lakehouse.storage.delta_snapshot import DeltaSnapshotReader
from lakehouse.storage.tables import (
    BRONZE_EVENTS,
    ORDERS_PER_MINUTE,
    PIPELINE_RUNS,
    REJECTED_RECORDS,
    SILVER_EVENTS,
    gold,
    silver,
)

logger = logging.getLogger(__name__)

_KEPT_ORDERS = 20


@dataclass
class Journey:
    """Where one order has arrived, and when."""

    order_id: str
    customer_id: str
    total: str
    placed_at: datetime
    kafka: dict[str, Any] | None = None
    bronze_at: datetime | None = None
    silver_at: datetime | None = None
    silver_status: str | None = None
    gold_at: datetime | None = None
    rejected_at: datetime | None = None
    reasons: list[str] = field(default_factory=list)
    cancel_requested: bool = False

    @property
    def finished(self) -> bool:
        """Whether the tables can still tell something new about the order."""
        cancelled = not self.cancel_requested or self.silver_status == "cancelled"
        return self.rejected_at is not None or (self.gold_at is not None and cancelled)


def _in(values: list[str]) -> str:
    # Values are identifiers created by this service, never visitor input.
    return ", ".join(f"'{value}'" for value in values)


class LakehouseObserver(threading.Thread):
    """Refreshes layer counts and order journeys every few seconds."""

    def __init__(self, reader: DeltaSnapshotReader, interval: float) -> None:
        super().__init__(name="observer", daemon=True)
        self._reader = reader
        self._interval = interval
        self._lock = threading.Lock()
        self._journeys: OrderedDict[str, Journey] = OrderedDict()
        self._stopped = threading.Event()
        self.layers: dict[str, Any] = {}
        self.batch_days: set[date] = set()

    # --- Used by the web server ------------------------------------------

    def follow(self, journey: Journey) -> None:
        """Start following an order; the oldest ones are forgotten."""
        with self._lock:
            self._journeys[journey.order_id] = journey
            while len(self._journeys) > _KEPT_ORDERS:
                self._journeys.popitem(last=False)

    def journey(self, order_id: str) -> Journey | None:
        """Return a followed order."""
        with self._lock:
            return self._journeys.get(order_id)

    def journeys(self) -> list[Journey]:
        """Return the followed orders, newest first."""
        with self._lock:
            return list(reversed(self._journeys.values()))

    def next_batch_day(self, today: date) -> date:
        """Return the most recent past day without batch orders."""
        day = today - timedelta(days=1)
        while day in self.batch_days:
            day -= timedelta(days=1)
        return day

    def batch_result(self, run_id: str) -> dict[str, dict[str, int]]:
        """Return the rows written and rejected by each step of a batch run."""
        rows = self._reader.query(
            PIPELINE_RUNS,
            "SELECT step, run_id, rows_written, rows_rejected FROM t "
            "WHERE pipeline = 'batch' AND status = 'success'",
        )
        return {
            row["step"]: {"written": row["rows_written"], "rejected": row["rows_rejected"]}
            for row in rows
            if row["run_id"] == run_id
        }

    def stop(self) -> None:
        """End the thread."""
        self._stopped.set()

    # --- Refreshing ------------------------------------------------------

    def run(self) -> None:
        """Refresh until stopped. A failure is logged and tried again."""
        while not self._stopped.is_set():
            try:
                self.refresh()
            except Exception:  # storage may be starting
                logger.exception("Could not read the tables")
            self._stopped.wait(self._interval)

    def refresh(self) -> None:
        """Read the tables once."""
        self._refresh_journeys()
        self._refresh_layers()

    def _refresh_layers(self) -> None:
        def one(table: Any, sql: str) -> dict[str, Any]:
            rows = self._reader.query(table, sql)
            return rows[0] if rows else {"rows": 0, "updated_at": None}

        self.layers = {
            "bronze": one(
                BRONZE_EVENTS, "SELECT COUNT(*) AS rows, MAX(ingested_at) AS updated_at FROM t"
            ),
            "silver": one(
                silver("orders"), "SELECT COUNT(*) AS rows, MAX(_processed_at) AS updated_at FROM t"
            ),
            "gold": one(
                ORDERS_PER_MINUTE,
                "SELECT SUM(orders_created) AS rows, MAX(updated_at) AS updated_at FROM t",
            ),
            "gold_days": one(
                gold("daily_sales"), "SELECT COUNT(*) AS rows, NULL AS updated_at FROM t"
            ),
            "rejected": one(
                REJECTED_RECORDS, "SELECT COUNT(*) AS rows, MAX(rejected_at) AS updated_at FROM t"
            ),
        }
        days = self._reader.query(
            silver("orders"), "SELECT DISTINCT order_date FROM t WHERE _source = 'batch'"
        )
        self.batch_days = {row["order_date"] for row in days}

    def _refresh_journeys(self) -> None:
        open_orders = {j.order_id: j for j in self.journeys() if not j.finished}
        waiting = [j for j in open_orders.values() if j.bronze_at is None]
        if waiting:
            for row in self._reader.query(
                BRONZE_EVENTS,
                "SELECT key, MIN(ingested_at) AS arrived FROM t "  # noqa: S608
                f"WHERE key IN ({_in([j.order_id for j in waiting])}) GROUP BY key",
            ):
                open_orders[row["key"]].bronze_at = row["arrived"]

        in_bronze = [j for j in open_orders.values() if j.bronze_at]
        if not in_bronze:
            return
        for row in self._reader.query(
            silver("orders"),
            "SELECT order_id, status, _processed_at FROM t "  # noqa: S608
            f"WHERE order_id IN ({_in([j.order_id for j in in_bronze])})",
        ):
            journey = open_orders[row["order_id"]]
            journey.silver_at = journey.silver_at or row["_processed_at"]
            journey.silver_status = row["status"]
        self._find_rejected([j for j in in_bronze if j.silver_at is None and j.kafka])
        self._find_in_gold([j for j in in_bronze if j.silver_at and not j.gold_at])

    def _find_rejected(self, journeys: list[Journey]) -> None:
        origins = {
            f"{j.kafka['topic']}/{j.kafka['partition']}/{j.kafka['offset']}": j
            for j in journeys
            if j.kafka
        }
        if not origins:
            return
        for row in self._reader.query(
            REJECTED_RECORDS,
            "SELECT origin, reasons, rejected_at FROM t "  # noqa: S608
            f"WHERE origin IN ({_in(list(origins))})",
        ):
            journey = origins[row["origin"]]
            journey.reasons = list(row["reasons"])
            journey.rejected_at = row["rejected_at"]

    def _find_in_gold(self, journeys: list[Journey]) -> None:
        """An order is in Gold once its minute counts every order that Silver has."""
        if not journeys:
            return
        minutes = {j.placed_at.replace(second=0, microsecond=0) for j in journeys}
        since = f"TIMESTAMP '{min(minutes):%Y-%m-%dT%H:%M:%SZ}'"
        counted = {
            row["minute_start"]: row
            for row in self._reader.query(
                ORDERS_PER_MINUTE,
                "SELECT minute_start, orders_created, updated_at FROM t "  # noqa: S608
                f"WHERE minute_start >= {since}",
            )
        }
        expected = {
            row["minute"]: row["orders"]
            for row in self._reader.query(
                SILVER_EVENTS,
                "SELECT date_trunc('minute', event_time) AS minute, COUNT(*) AS orders "  # noqa: S608
                f"FROM t WHERE event_type = 'order_created' AND event_time >= {since} GROUP BY 1",
            )
        }
        for journey in journeys:
            minute = journey.placed_at.replace(second=0, microsecond=0).astimezone(timezone.utc)
            row = counted.get(minute)
            if row and row["orders_created"] >= expected.get(minute, 1):
                journey.gold_at = max(row["updated_at"], journey.silver_at or row["updated_at"])
