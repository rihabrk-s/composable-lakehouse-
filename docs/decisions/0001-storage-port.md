# 0001: Pipelines reach tables only through a storage interface

**Status:** accepted

**Context.** The platform must be able to adopt Apache Iceberg later without
rewriting ingestion and transformation code.

**Decision.** `StorageAdapter` (`src/lakehouse/storage/base.py`) defines read,
streaming read, write, streaming append, merge, existence, metadata and
compaction. Pipelines name tables by layer and name (`TableRef`), never by path.
`DeltaStorageAdapter` is the only writer that imports Delta Lake.

**Consequences.**
- An Iceberg adapter is one class and one branch in `storage/factory.py`. It must
  pass `tests/integration/test_storage_contract.py`, which is written against the
  interface.
- Conditions are SQL strings, which both formats accept.
- `storage/delta_snapshot.py` reads Delta tables without Spark for the metrics
  exporter. It is read-only, and would also need an Iceberg version.
- Not tested: whether Iceberg really fits without changing the interface. Only an
  actual adapter can show that.
