"""Delta Lake implementation of the storage port."""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING

# Importing this module makes PySpark raise Delta's conflict errors as Python
# classes. Without it they arrive as plain Java errors and are never retried.
import delta.exceptions.captured  # noqa: F401
from delta.exceptions import (
    ConcurrentAppendException,
    ConcurrentDeleteDeleteException,
    ConcurrentDeleteReadException,
    ConcurrentWriteException,
    DeltaConcurrentModificationException,
    MetadataChangedException,
    ProtocolChangedException,
)
from delta.tables import DeltaTable

from lakehouse.storage.base import (
    StorageAdapter,
    TableMetadata,
    TableNotFoundError,
    TableRef,
    WriteMode,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.streaming import DataStreamWriter

logger = logging.getLogger(__name__)

# In Python these do not inherit from DeltaConcurrentModificationException.
_CONFLICTS = (
    ConcurrentAppendException,
    ConcurrentDeleteDeleteException,
    ConcurrentDeleteReadException,
    ConcurrentWriteException,
    DeltaConcurrentModificationException,
    MetadataChangedException,
    ProtocolChangedException,
)


class DeltaStorageAdapter(StorageAdapter):
    """Stores each table under ``<root>/<layer>/<name>`` in Delta format."""

    def __init__(
        self,
        spark: SparkSession,
        root: str,
        commit_retries: int = 5,
        commit_backoff_seconds: float = 1.0,
    ) -> None:
        self._spark = spark
        self._root = root.rstrip("/")
        self._commit_retries = commit_retries
        self._commit_backoff_seconds = commit_backoff_seconds

    def _path(self, table: TableRef) -> str:
        return f"{self._root}/{table.layer}/{table.name}"

    def _require(self, table: TableRef) -> str:
        if not self.table_exists(table):
            raise TableNotFoundError(f"Table {table} does not exist at {self._path(table)}")
        return self._path(table)

    def _commit(self, table: TableRef, action: Callable[[], None]) -> None:
        """Run ``action``, retrying when another writer committed first.

        A conflicting Delta transaction leaves no trace, so repeating it is safe.
        """
        for attempt in range(self._commit_retries + 1):
            try:
                action()
                return
            except _CONFLICTS as error:
                if attempt == self._commit_retries:
                    raise
                delay = self._commit_backoff_seconds * 2**attempt * random.uniform(0.5, 1.5)
                logger.warning(
                    "Concurrent commit, retrying",
                    extra={
                        "table": str(table),
                        "attempt": attempt + 1,
                        "delay_seconds": round(delay, 2),
                        "conflict": type(error).__name__,
                    },
                )
                time.sleep(delay)

    def read(self, table: TableRef) -> DataFrame:
        return self._spark.read.format("delta").load(self._require(table))

    def read_stream(self, table: TableRef) -> DataFrame:
        return self._spark.readStream.format("delta").load(self._require(table))

    def write(
        self,
        df: DataFrame,
        table: TableRef,
        mode: WriteMode = "append",
        partition_by: Sequence[str] = (),
        replace_where: str | None = None,
    ) -> None:
        if replace_where and mode != "overwrite":
            raise ValueError("replace_where requires mode='overwrite'")
        writer = df.write.format("delta").mode(mode).option("mergeSchema", "true")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        if replace_where:
            writer = writer.option("replaceWhere", replace_where)
        self._commit(table, lambda: writer.save(self._path(table)))

    def append_stream(
        self, df: DataFrame, table: TableRef, checkpoint: str, partition_by: Sequence[str] = ()
    ) -> DataStreamWriter:
        writer = (
            df.writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", checkpoint)
            .option("path", self._path(table))
        )
        return writer.partitionBy(*partition_by) if partition_by else writer

    def merge(
        self,
        df: DataFrame,
        table: TableRef,
        keys: Sequence[str],
        update_condition: str | None = None,
        update: bool = True,
    ) -> None:
        if not self.table_exists(table):
            # An empty table first: the merge below then handles a race where
            # two writers create the table at the same time.
            self.write(df.limit(0), table)
        on = " AND ".join(f"target.`{key}` = source.`{key}`" for key in keys)

        def run() -> None:
            target = DeltaTable.forPath(self._spark, self._path(table)).alias("target")
            merge = target.merge(df.alias("source"), on).withSchemaEvolution()
            if update:
                merge = merge.whenMatchedUpdateAll(condition=update_condition)
            merge.whenNotMatchedInsertAll().execute()

        self._commit(table, run)

    def table_exists(self, table: TableRef) -> bool:
        return DeltaTable.isDeltaTable(self._spark, self._path(table))

    def get_table_metadata(self, table: TableRef) -> TableMetadata:
        delta_table = DeltaTable.forPath(self._spark, self._require(table))
        detail = delta_table.detail().collect()[0]
        version = delta_table.history(1).collect()[0]
        return TableMetadata(
            table=table,
            format="delta",
            location=detail["location"],
            version=str(version["version"]),
            num_files=detail["numFiles"],
            size_bytes=detail["sizeInBytes"],
            partition_columns=tuple(detail["partitionColumns"]),
            columns=dict(delta_table.toDF().dtypes),
        )

    def optimize(self, table: TableRef, cluster_by: Sequence[str] = ()) -> None:
        optimizer = DeltaTable.forPath(self._spark, self._require(table)).optimize()
        self._commit(
            table,
            lambda: (
                optimizer.executeZOrderBy(*cluster_by)
                if cluster_by
                else optimizer.executeCompaction()
            ),
        )
