"""Entry point of the long-running streaming service."""

from __future__ import annotations

import logging
import signal
import threading
import time
from types import FrameType
from typing import TYPE_CHECKING

from lakehouse.common.config import Config
from lakehouse.common.context import build_context
from lakehouse.common.logging import configure_logging
from lakehouse.common.spark import build_session
from lakehouse.monitoring.stream_metrics import PrometheusListener, serve
from lakehouse.streaming.pipeline import StreamingPipeline

if TYPE_CHECKING:
    from pyspark.sql.streaming import StreamingQuery

logger = logging.getLogger(__name__)


def stop_gracefully(queries: list[StreamingQuery], timeout: float = 60) -> None:
    """Stop each query between two micro-batches, if one ends within ``timeout``.

    A query that is stopped in the middle repeats its micro-batch on restart.
    """
    deadline = time.monotonic() + timeout
    for query in queries:
        while query.isActive and query.status["isTriggerActive"] and time.monotonic() < deadline:
            time.sleep(0.2)
        query.stop()
        logger.info("Query stopped", extra={"query": query.name})


def main() -> None:
    """Run the pipeline until a signal arrives or a query fails."""
    configure_logging()
    config = Config.load()
    spark = build_session("streaming-pipeline")
    spark.streams.addListener(PrometheusListener())
    serve(config.get("streaming.metrics_port"))

    stop = threading.Event()

    def request_stop(signum: int, _: FrameType | None) -> None:
        logger.info("Stop requested", extra={"signal": signal.Signals(signum).name})
        stop.set()

    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, request_stop)

    queries = StreamingPipeline(build_context(spark, config)).start()
    while not stop.wait(1.0):
        for query in queries:
            if not query.isActive:
                error = query.exception()
                stop_gracefully([other for other in queries if other.isActive])
                # A non-zero exit makes Docker restart the service, which then
                # continues from the checkpoints.
                raise RuntimeError(f"Query {query.name} stopped: {error}")
    stop_gracefully(queries)
    spark.stop()


if __name__ == "__main__":
    main()
