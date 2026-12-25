"""Command line of the bounded Spark jobs.

Run inside a Spark or Airflow container, for example::

    spark-submit src/lakehouse/jobs.py silver --batch-id 2026-01-31
"""

from __future__ import annotations

import argparse
import logging
from collections.abc import Callable
from datetime import date

from lakehouse.analytics.query import run_query
from lakehouse.common.config import Config
from lakehouse.common.context import JobContext, build_context
from lakehouse.common.logging import configure_logging
from lakehouse.common.spark import build_session
from lakehouse.governance.report import report_run
from lakehouse.ingestion.bronze import ingest_entity
from lakehouse.processing.gold import build_gold
from lakehouse.processing.maintenance import compact_tables
from lakehouse.processing.silver import transform_entity
from lakehouse.streaming.pipeline import reconcile_minutes

logger = logging.getLogger(__name__)


def _bronze(context: JobContext, args: argparse.Namespace) -> None:
    for entity in context.config.get("batch.sources"):
        ingest_entity(context, entity, args.batch_id)


def _silver(context: JobContext, args: argparse.Namespace) -> None:
    for entity in context.config.get("batch.sources"):
        transform_entity(context, entity, args.batch_id)


def _gold(context: JobContext, args: argparse.Namespace) -> None:
    build_gold(context, args.batch_id)


def _report(context: JobContext, args: argparse.Namespace) -> None:
    report_run(context, args.batch_id)


def _reconcile(context: JobContext, _: argparse.Namespace) -> None:
    logger.info("Minutes reconciled", extra={"minutes": reconcile_minutes(context)})


def _maintain(context: JobContext, _: argparse.Namespace) -> None:
    compact_tables(context)


def _query(context: JobContext, args: argparse.Namespace) -> None:
    run_query(context, args.name)


_JOBS: dict[str, tuple[Callable[[JobContext, argparse.Namespace], None], str]] = {
    "bronze": (_bronze, "copy the landing files of a batch to Bronze"),
    "silver": (_silver, "validate a batch and upsert it into Silver"),
    "gold": (_gold, "rebuild the Gold tables from Silver"),
    "report": (_report, "summarise a run and fail if any step failed"),
    "reconcile-minutes": (_reconcile, "correct closed minutes after late events"),
    "maintain": (_maintain, "compact small files"),
    "query": (_query, "run a saved analytical query"),
}
_NEEDS_BATCH = {"bronze", "silver", "gold", "report"}


def _batch_id(value: str) -> str:
    """Accept only ISO dates: the value becomes part of paths and conditions."""
    return date.fromisoformat(value).isoformat()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command line."""
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="job", required=True)
    for name, (_, description) in _JOBS.items():
        command = commands.add_parser(name, help=description)
        command.add_argument("--run-id", help="identifier shared by the steps of one run")
        if name in _NEEDS_BATCH:
            command.add_argument("--batch-id", type=_batch_id, required=True, metavar="YYYY-MM-DD")
        if name == "query":
            command.add_argument("name", help="file in analytics/queries without .sql, or 'all'")
    return parser.parse_args(argv)


def main() -> None:
    """Run one job."""
    args = parse_args()
    configure_logging()
    spark = build_session(f"batch-{args.job}")
    try:
        job, _ = _JOBS[args.job]
        job(build_context(spark, Config.load(), args.run_id), args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
