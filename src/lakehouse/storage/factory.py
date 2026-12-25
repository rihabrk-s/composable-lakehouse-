"""Choice of the storage adapter from configuration."""

from __future__ import annotations

from typing import TYPE_CHECKING

from lakehouse.common.config import Config, ConfigError
from lakehouse.storage.base import StorageAdapter

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def create_storage(spark: SparkSession, config: Config) -> StorageAdapter:
    """Build the adapter named by ``storage.format``.

    To add Apache Iceberg, write an ``IcebergStorageAdapter`` that passes
    ``tests/integration/test_storage_contract.py`` and add a branch here.
    """
    table_format = config.get("storage.format")
    if table_format == "delta":
        from lakehouse.storage.delta import DeltaStorageAdapter

        return DeltaStorageAdapter(
            spark,
            root=config.get("storage.root"),
            commit_retries=config.get("storage.commit_retries"),
            commit_backoff_seconds=config.get("storage.commit_backoff_seconds"),
        )
    raise ConfigError(f"Unknown storage format: {table_format!r}")
