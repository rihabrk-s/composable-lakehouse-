"""Prometheus exporter for the governance tables.

Batch jobs are short-lived, so Prometheus cannot scrape them. This service
reads what they recorded and exposes the latest state.
"""

from __future__ import annotations

import logging
import time

from prometheus_client import Counter, Gauge, start_http_server

from lakehouse.common.config import Config
from lakehouse.common.logging import configure_logging
from lakehouse.storage.delta_snapshot import DeltaSnapshotReader
from lakehouse.storage.tables import PIPELINE_RUNS, QUALITY_RESULTS, REJECTED_RECORDS

logger = logging.getLogger(__name__)

_STEP = ["pipeline", "step"]
_SUCCESS = Gauge("lakehouse_step_success", "1 if the last execution succeeded", _STEP)
_FINISHED = Gauge("lakehouse_step_last_finished_timestamp", "End of the last execution", _STEP)
_SECONDS = Gauge("lakehouse_step_duration_seconds", "Duration of the last execution", _STEP)
_ROWS = Gauge("lakehouse_step_rows", "Rows of the last execution", [*_STEP, "kind"])
_VIOLATIONS = Gauge(
    "lakehouse_quality_violations", "Rows that broke a rule, all runs",
    ["pipeline", "entity", "rule", "severity"],
)  # fmt: skip
_REJECTED = Gauge("lakehouse_rejected_records", "Stored rejected records", ["entity", "source"])
_ERRORS = Counter("lakehouse_exporter_errors", "Failed refreshes")

_LAST_RUNS = """
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY pipeline, step ORDER BY finished_at DESC) AS position
  FROM t
) AS ranked WHERE position = 1
"""
_VIOLATION_TOTALS = """
SELECT pipeline, entity, rule, severity, SUM(rows_violating) AS violations
FROM t GROUP BY pipeline, entity, rule, severity
"""
_REJECTED_TOTALS = "SELECT entity, source, COUNT(*) AS records FROM t GROUP BY entity, source"


def refresh(reader: DeltaSnapshotReader) -> None:
    """Update every metric from the current table contents."""
    for row in reader.query(PIPELINE_RUNS, _LAST_RUNS):
        labels = (row["pipeline"], row["step"])
        _SUCCESS.labels(*labels).set(row["status"] == "success")
        _FINISHED.labels(*labels).set(row["finished_at"].timestamp())
        _SECONDS.labels(*labels).set(row["duration_seconds"])
        for kind in ("read", "written", "rejected"):
            _ROWS.labels(*labels, kind).set(row[f"rows_{kind}"])
    for row in reader.query(QUALITY_RESULTS, _VIOLATION_TOTALS):
        _VIOLATIONS.labels(row["pipeline"], row["entity"], row["rule"], row["severity"]).set(
            row["violations"]
        )
    for row in reader.query(REJECTED_RECORDS, _REJECTED_TOTALS):
        _REJECTED.labels(row["entity"], row["source"]).set(row["records"])


def main() -> None:
    """Serve metrics and refresh them until stopped."""
    configure_logging()
    config = Config.load()
    reader = DeltaSnapshotReader(config.get("storage.root"))
    start_http_server(config.get("monitoring.exporter_port"))
    while True:
        try:
            refresh(reader)
        except Exception:  # storage may be restarting; keep serving and count it
            _ERRORS.inc()
            logger.exception("Refresh failed")
        time.sleep(config.get("monitoring.refresh_seconds"))


if __name__ == "__main__":
    main()
