"""End-of-run report built from the stored execution metadata."""

from __future__ import annotations

import logging

from pyspark.sql import Window
from pyspark.sql import functions as F

from lakehouse.common.context import JobContext
from lakehouse.governance import lineage
from lakehouse.storage.tables import PIPELINE_RUNS, QUALITY_RESULTS

logger = logging.getLogger(__name__)


class IncompleteRunError(RuntimeError):
    """A batch run has failed or missing steps."""


def report_run(context: JobContext, batch_id: str) -> None:
    """Log each step and violated rule of a run; raise if it is not complete.

    When a step was retried, its last attempt counts.
    """
    last = Window.partitionBy("step").orderBy(F.col("finished_at").desc())
    steps = (
        context.storage.read(PIPELINE_RUNS)
        .where((F.col("run_id") == context.run_id) & (F.col("batch_id") == batch_id))
        .withColumn("attempt", F.row_number().over(last))
        .where("attempt = 1")
        .orderBy("started_at")
        .collect()
    )
    fields = ("step", "status", "duration_seconds", "rows_read", "rows_written", "rows_rejected")
    for row in steps:
        logger.info("Step result", extra={name: row[name] for name in fields})

    violated = (
        context.storage.read(QUALITY_RESULTS)
        .where((F.col("run_id") == context.run_id) & (F.col("rows_violating") > 0))
        .groupBy("entity", "rule", "severity")
        .agg(F.max_by("rows_violating", "checked_at").alias("rows_violating"))
        .orderBy("entity", "rule")
        .collect()
    )
    for row in violated:
        logger.info("Rule violated", extra=row.asDict())

    succeeded = {row["step"] for row in steps if row["status"] == "success"}
    expected = {step.name for step in lineage.STEPS if step.pipeline == "batch"}
    if incomplete := sorted(expected - succeeded):
        raise IncompleteRunError(f"Batch {batch_id}: steps failed or missing: {incomplete}")
    logger.info("Batch run succeeded", extra={"batch_id": batch_id, "steps": len(succeeded)})
