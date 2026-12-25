"""Prometheus metrics of the streaming application."""

from __future__ import annotations

import logging
import time

from prometheus_client import Counter, Gauge, start_http_server
from pyspark.sql.streaming.listener import (
    QueryIdleEvent,
    QueryProgressEvent,
    QueryStartedEvent,
    QueryTerminatedEvent,
    StreamingQueryListener,
)

logger = logging.getLogger(__name__)

_ROWS = Counter("lakehouse_stream_rows", "Rows read by a query", ["query"])
_BATCHES = Counter("lakehouse_stream_batches", "Completed micro-batches", ["query"])
_DROPPED = Counter(
    "lakehouse_stream_rows_after_watermark", "Rows too late for an aggregate", ["query"]
)
_DURATION = Gauge("lakehouse_stream_batch_seconds", "Duration of the last micro-batch", ["query"])
_INPUT_RATE = Gauge("lakehouse_stream_input_rows_per_second", "Arrival rate", ["query"])
_PROCESS_RATE = Gauge("lakehouse_stream_processed_rows_per_second", "Processing rate", ["query"])
_LAG = Gauge("lakehouse_stream_kafka_lag", "Messages not read yet, worst partition", ["query"])
_LAST = Gauge("lakehouse_stream_last_progress_timestamp", "Time of the last report", ["query"])


class PrometheusListener(StreamingQueryListener):
    """Translates Spark progress reports into metrics."""

    def onQueryStarted(self, event: QueryStartedEvent) -> None:
        logger.info("Query started", extra={"query": event.name, "query_id": str(event.id)})

    def onQueryProgress(self, event: QueryProgressEvent) -> None:
        progress = event.progress
        name = progress.name
        _ROWS.labels(name).inc(progress.numInputRows)
        _BATCHES.labels(name).inc()
        _DURATION.labels(name).set(progress.durationMs.get("triggerExecution", 0) / 1000)
        _INPUT_RATE.labels(name).set(_finite(progress.inputRowsPerSecond))
        _PROCESS_RATE.labels(name).set(_finite(progress.processedRowsPerSecond))
        _LAST.labels(name).set(time.time())
        _DROPPED.labels(name).inc(
            sum(operator.numRowsDroppedByWatermark for operator in progress.stateOperators)
        )
        for source in progress.sources:
            if "maxOffsetsBehindLatest" in (source.metrics or {}):
                _LAG.labels(name).set(float(source.metrics["maxOffsetsBehindLatest"]))

    def onQueryIdle(self, event: QueryIdleEvent) -> None:
        pass  # an idle query sends no progress; the lag metric shows a stuck one

    def onQueryTerminated(self, event: QueryTerminatedEvent) -> None:
        log = logger.error if event.exception else logger.info
        log("Query terminated", extra={"query_id": str(event.id), "error": event.exception})


def _finite(value: float | None) -> float:
    return value if value is not None and value == value and abs(value) != float("inf") else 0.0


def serve(port: int) -> None:
    """Expose the metrics over HTTP."""
    start_http_server(port)
