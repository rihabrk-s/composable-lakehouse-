# 0006: Airflow starts Spark drivers; streaming is a separate service

**Status:** accepted

**Decision.** Each batch stage is one Airflow task that runs `spark-submit` in
client mode. The driver lives in the Airflow container and the work runs on the
Spark cluster. The streaming application is its own container, restarted by
Docker.

**Why.**
- Spark standalone does not support cluster mode for Python applications.
- One task per stage, rather than per table, avoids starting ten drivers on a
  laptop. Retrying a stage is safe because every write is repeatable.
- An endless streaming job would occupy an Airflow slot forever, and a scheduler
  restart would interrupt it.

**Consequences.** Airflow needs memory for one driver (1 GB). The hourly
`streaming_maintenance` DAG checks the streaming service but never runs it.
