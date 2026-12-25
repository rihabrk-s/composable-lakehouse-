"""Objects that every Spark job needs, built once per process."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from lakehouse.common.config import Config
from lakehouse.governance.metadata import RunRecorder, new_run_id
from lakehouse.storage import StorageAdapter, create_storage

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


@dataclass(frozen=True)
class JobContext:
    """Dependencies handed to pipeline functions."""

    spark: SparkSession
    config: Config
    storage: StorageAdapter
    recorder: RunRecorder
    run_id: str


def build_context(spark: SparkSession, config: Config, run_id: str | None = None) -> JobContext:
    """Wire a context from a session and configuration."""
    storage = create_storage(spark, config)
    return JobContext(spark, config, storage, RunRecorder(spark, storage), run_id or new_run_id())
