"""Execution metadata: one record per pipeline step, successful or not."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from lakehouse.governance import lineage
from lakehouse.storage.base import StorageAdapter
from lakehouse.storage.tables import LINEAGE, PIPELINE_RUNS

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

_RUN_SCHEMA = (
    "run_id string, pipeline string, step string, batch_id string, status string, "
    "started_at timestamp, finished_at timestamp, duration_seconds double, "
    "rows_read bigint, rows_written bigint, rows_rejected bigint, error string"
)
_LINEAGE_SCHEMA = (
    "run_id string, pipeline string, step string, batch_id string, "
    "input string, output string, recorded_at timestamp"
)


def new_run_id() -> str:
    """Return a unique identifier for one pipeline execution."""
    return uuid.uuid4().hex


@dataclass
class StepRun:
    """Counters that a running step fills in."""

    run_id: str
    step: str
    batch_id: str
    rows_read: int = 0
    rows_written: int = 0
    rows_rejected: int = 0
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class RunRecorder:
    """Writes step outcomes and their lineage through the storage port."""

    def __init__(self, spark: SparkSession, storage: StorageAdapter) -> None:
        self._spark = spark
        self._storage = storage

    @contextmanager
    def record(self, step_name: str, batch_id: str, run_id: str) -> Iterator[StepRun]:
        """Time a step and store its result. A failure is stored, then re-raised."""
        run = StepRun(run_id, step_name, batch_id)
        logger.info("Step started", extra={"step": step_name, "batch_id": batch_id})
        try:
            yield run
        except Exception as error:
            message = f"{type(error).__name__}: {error}"[:2000]
            try:
                self._store(run, "failed", message)
            except Exception:  # the original error matters more than its record
                logger.exception("Could not store the failed run", extra={"step": step_name})
            raise
        self._store(run, "success", None)
        self._store_lineage(run)

    def _store(self, run: StepRun, status: str, error: str | None) -> None:
        finished = datetime.now(timezone.utc)
        duration = (finished - run.started_at).total_seconds()
        row = (
            run.run_id, lineage.step(run.step).pipeline, run.step, run.batch_id, status,
            run.started_at, finished, duration,
            run.rows_read, run.rows_written, run.rows_rejected, error,
        )  # fmt: skip
        self._storage.write(self._spark.createDataFrame([row], _RUN_SCHEMA), PIPELINE_RUNS)
        logger.log(
            logging.INFO if status == "success" else logging.ERROR,
            "Step finished",
            extra={
                "step": run.step, "batch_id": run.batch_id, "status": status,
                "duration_seconds": round(duration, 2), "rows_read": run.rows_read,
                "rows_written": run.rows_written, "rows_rejected": run.rows_rejected,
                "error": error,
            },
        )  # fmt: skip

    def _store_lineage(self, run: StepRun) -> None:
        declared = lineage.step(run.step)
        now = datetime.now(timezone.utc)
        rows = [
            (run.run_id, declared.pipeline, run.step, run.batch_id, source, target, now)
            for source in declared.inputs
            for target in declared.outputs
        ]
        self._storage.write(self._spark.createDataFrame(rows, _LINEAGE_SCHEMA), LINEAGE)
