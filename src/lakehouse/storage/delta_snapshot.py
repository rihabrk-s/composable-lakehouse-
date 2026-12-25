"""Small SQL reads of Delta tables without a Spark session.

Uses the ``deltalake`` library, so that a monitoring process does not need a
JVM. Read-only by design: all writes go through the storage port.
"""

from __future__ import annotations

import os
from typing import Any

from deltalake import DeltaTable, QueryBuilder

from lakehouse.storage.base import TableRef


class DeltaSnapshotReader:
    """Runs read-only queries on tables below ``root``."""

    def __init__(self, root: str) -> None:
        self._root = root.replace("s3a://", "s3://", 1).rstrip("/")
        self._options: dict[str, str] = {}
        if self._root.startswith("s3://"):
            self._options = {
                "AWS_ACCESS_KEY_ID": os.environ["AWS_ACCESS_KEY_ID"],
                "AWS_SECRET_ACCESS_KEY": os.environ["AWS_SECRET_ACCESS_KEY"],
                "AWS_ENDPOINT_URL": os.environ["S3_ENDPOINT"],
                "AWS_ALLOW_HTTP": "true",
                "AWS_REGION": "us-east-1",
            }

    def query(self, table: TableRef, sql: str) -> list[dict[str, Any]]:
        """Run ``sql`` with ``table`` registered as ``t``.

        Returns no rows when the table does not exist yet.
        """
        uri = f"{self._root}/{table.layer}/{table.name}"
        if not DeltaTable.is_deltatable(uri, storage_options=self._options):
            return []
        delta_table = DeltaTable(uri, storage_options=self._options)
        result = QueryBuilder().register("t", delta_table).execute(sql).read_all()
        columns = {name: result.column(name).to_pylist() for name in result.column_names}
        return [dict(zip(columns, values)) for values in zip(*columns.values())]
