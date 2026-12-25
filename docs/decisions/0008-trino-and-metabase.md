# 0008: Trino and Metabase serve the tables to people

**Status:** accepted, December 2026

**Context.** The tables could only be read with a Spark job started from a
terminal. People need SQL and dashboards, and the demo must show new orders
within a minute or two, on a laptop with 16 GB of memory that also runs Kafka,
Spark and Airflow.

**Decision.** Trino reads the Delta tables where they are, in MinIO. Metabase
shows them through its built-in Starburst driver, which also works with Trino.

- Trino's list of tables is a set of small files in the bucket
  (`hive.metastore=file`), so no Hive Metastore service is needed. Only the
  location of a table is registered. Trino reads the Delta log at each query and
  therefore sees every new commit.
- Trino runs as one process with a heap of 768 MB and at most three queries at a time.
- Both services are optional. They are only in `docker-compose.demo.yml`.

**Alternatives.**
- *Superset* needs its own web server, worker and cache, which is more memory for
  the same dashboard.
- *DuckDB inside Metabase* would save one process, but needs a driver that
  Metabase does not ship, and a custom image.
- *Copying Gold to PostgreSQL* is lighter still, but creates a second copy that
  can disagree with the lakehouse.
- *Spark Thrift Server* would hold a third Spark application in memory.

**Consequences.**
- Live figures are computed from Silver, because the batch Gold tables only
  change when a batch ends. `gold.orders_per_minute` is the exception.
- Trino refuses writes from everyone except the setup job, which only registers
  tables (`infrastructure/trino/access.json`). It does not use the project's log
  store ([0004](0004-concurrent-commits.md)), so its commits could conflict with Spark's.
- The dashboard is shared without a login so that the shop page can show it. This
  is acceptable only because every port listens on 127.0.0.1.
