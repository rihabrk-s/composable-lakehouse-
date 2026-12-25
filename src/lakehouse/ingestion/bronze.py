"""Batch ingestion: landing files to Bronze."""

from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import functions as F

from lakehouse.common.context import JobContext
from lakehouse.governance.contracts import CONTRACTS
from lakehouse.ingestion.readers import CORRUPT, read_source
from lakehouse.storage.tables import bronze

logger = logging.getLogger(__name__)


def ingest_entity(context: JobContext, entity: str, batch_id: str) -> int:
    """Copy one source file to Bronze and return the number of rows.

    Rows of ``batch_id`` are replaced atomically, so running a batch again
    never duplicates it.
    """
    source = context.config.get(f"batch.sources.{entity}")
    path = Path(context.config.get("batch.landing_dir")) / batch_id / source["file"]
    contract = CONTRACTS[entity]

    with context.recorder.record(f"bronze_{entity}", batch_id, context.run_id) as run:
        raw = read_source(context.spark, path, source["format"])
        data_columns = [name for name in raw.columns if name != CORRUPT]
        check = contract.check_columns(data_columns)
        if check.unexpected:
            logger.warning(
                "Source has columns outside the contract",
                extra={"entity": entity, "columns": list(check.unexpected)},
            )
        rows = raw.withColumns(
            {
                "_source_file": F.col("_metadata.file_path"),
                "_source_format": F.lit(source["format"]),
                "_contract_version": F.lit(contract.version),
                "_batch_id": F.lit(batch_id),
                "_run_id": F.lit(context.run_id),
                "_ingested_at": F.current_timestamp(),
            }
        ).persist()
        try:
            run.rows_read = run.rows_written = rows.count()
            context.storage.write(
                rows,
                bronze(entity),
                mode="overwrite",
                partition_by=["_batch_id"],
                replace_where=f"_batch_id = '{batch_id}'",
            )
        finally:
            rows.unpersist()
        return run.rows_written
