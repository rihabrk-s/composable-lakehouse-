"""Readers that turn landing files into all-string DataFrames.

Values stay exactly as received; typing happens in Silver. A line that cannot
be parsed is kept whole in ``_corrupt_record``.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

from pyspark.sql.types import StringType, StructField, StructType

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

CORRUPT = "_corrupt_record"


def _all_strings(columns: list[str]) -> StructType:
    return StructType([StructField(name, StringType()) for name in (*columns, CORRUPT)])


def read_csv(spark: SparkSession, path: str) -> DataFrame:
    """Read a CSV file with a header line."""
    options = {"header": "true", "multiLine": "false", "escape": '"'}
    columns = spark.read.options(**options).csv(path).columns
    return (
        spark.read.options(**options, mode="PERMISSIVE", columnNameOfCorruptRecord=CORRUPT)
        .schema(_all_strings(columns))
        .csv(path, enforceSchema=False)
    )


def read_json(spark: SparkSession, path: str) -> DataFrame:
    """Read a JSON Lines file. The columns are the union of all object keys."""
    options = {"primitivesAsString": "true", "columnNameOfCorruptRecord": CORRUPT}
    found = spark.read.options(**options).json(path).columns
    columns = [name for name in found if name != CORRUPT]
    return spark.read.options(**options, mode="PERMISSIVE").schema(_all_strings(columns)).json(path)


READERS: dict[str, Callable[..., DataFrame]] = {"csv": read_csv, "json": read_json}


def read_source(spark: SparkSession, path: Path, file_format: str) -> DataFrame:
    """Read ``path`` with the reader registered for ``file_format``."""
    if file_format not in READERS:
        raise ValueError(f"Unsupported source format: {file_format!r}")
    if not path.is_file():
        raise FileNotFoundError(f"Source file not found: {path}")
    return READERS[file_format](spark, path.as_uri())
