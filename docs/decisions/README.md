# Architecture decisions

| No. | Decision |
|---|---|
| [0001](0001-storage-port.md) | Pipelines reach tables only through a storage interface |
| [0002](0002-version-matrix.md) | Spark 4.1 with Delta Lake 4.3, on Java 17 and Python 3.10 |
| [0003](0003-minio-from-source.md) | MinIO is compiled from source |
| [0004](0004-concurrent-commits.md) | Delta commits use conditional writes on object storage |
| [0005](0005-one-silver-layer.md) | Batch and streaming share the same Silver tables |
| [0006](0006-airflow-runs-drivers.md) | Airflow starts Spark drivers; streaming is a separate service |
| [0007](0007-own-quality-framework.md) | A small PySpark quality framework instead of Great Expectations |
| [0008](0008-trino-and-metabase.md) | Trino and Metabase serve the tables to people |
