"""The storage port: everything pipelines may ask of a table format."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
    from pyspark.sql.streaming import DataStreamWriter

WriteMode = Literal["append", "overwrite"]


@dataclass(frozen=True)
class TableRef:
    """Logical table name, independent of where and how it is stored."""

    layer: str
    name: str

    def __str__(self) -> str:
        return f"{self.layer}.{self.name}"


@dataclass(frozen=True)
class TableMetadata:
    """Format-neutral description of a stored table."""

    table: TableRef
    format: str
    location: str
    version: str
    num_files: int
    size_bytes: int
    partition_columns: tuple[str, ...]
    columns: dict[str, str]


class TableNotFoundError(LookupError):
    """A pipeline read a table that has not been created yet."""


class StorageAdapter(ABC):
    """Operations a table format must offer to be used by the platform.

    Nothing outside ``lakehouse.storage`` may import a table-format library.
    Conditions are SQL expressions, which every Spark table format understands.
    """

    @abstractmethod
    def read(self, table: TableRef) -> DataFrame:
        """Return the current contents of ``table``."""

    @abstractmethod
    def read_stream(self, table: TableRef) -> DataFrame:
        """Return a streaming view of rows appended to ``table``."""

    @abstractmethod
    def write(
        self,
        df: DataFrame,
        table: TableRef,
        mode: WriteMode = "append",
        partition_by: Sequence[str] = (),
        replace_where: str | None = None,
    ) -> None:
        """Write ``df``, creating the table if needed.

        ``replace_where`` limits an overwrite to the rows matching a condition,
        atomically. New columns are added to the table schema; changed column
        types are refused.
        """

    @abstractmethod
    def append_stream(
        self, df: DataFrame, table: TableRef, checkpoint: str, partition_by: Sequence[str] = ()
    ) -> DataStreamWriter:
        """Return a not-yet-started writer that appends ``df`` to ``table``."""

    @abstractmethod
    def merge(
        self,
        df: DataFrame,
        table: TableRef,
        keys: Sequence[str],
        update_condition: str | None = None,
        update: bool = True,
    ) -> None:
        """Upsert ``df`` by ``keys``, creating the table if needed.

        ``df`` must hold at most one row per key. In ``update_condition`` the
        incoming row is ``source`` and the stored row is ``target``. With
        ``update=False`` existing rows are left as they are.
        """

    @abstractmethod
    def table_exists(self, table: TableRef) -> bool:
        """Tell whether ``table`` has been created."""

    @abstractmethod
    def get_table_metadata(self, table: TableRef) -> TableMetadata:
        """Describe ``table``."""

    @abstractmethod
    def optimize(self, table: TableRef, cluster_by: Sequence[str] = ()) -> None:
        """Compact small files, optionally co-locating rows by ``cluster_by``."""
