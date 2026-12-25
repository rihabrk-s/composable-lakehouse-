# Project status

Last updated: 25 December 2026

| Phase | Status |
|---|---|
| 1. Foundation | Complete |
| 2. Batch pipeline | Complete |
| 3. Streaming pipeline | Complete |
| 4. Governance | Complete |
| 5. Analytics and monitoring | Complete |
| 6. Final validation | Complete on one Linux machine; other systems not tried yet |
| Extra: live demo | Shop page, Trino and Metabase work; not tried on Windows yet |

## Tests

Last full run: **80 passed, 0 failed**, against the real Kafka and MinIO containers.

| Group | Tests |
|---|---|
| Unit and data quality | 59 |
| Storage behaviour and concurrent commits | 12 |
| Batch, end to end | 5 |
| Streaming, end to end | 4 |

The DAG check and the linter (`ruff check .`) also pass.

## Checked on the running platform

Environment: Linux, 4 cores, 16 GB of memory, Docker 29.10, Compose 5.8.

- Starting from empty volumes, all core services were healthy in 42 seconds
  (images already built).
- Airflow processed a 30-day batch (6,000 valid orders) while the stream was
  running. Row counts in Silver equalled the generator's manifest.
- The streaming container was killed with SIGKILL and started again. After the
  whole session, all 10,029 Kafka messages were in Bronze once, with no gaps:
  9,656 accepted and 373 rejected.
- On a normal stop, the queries finish their micro-batches and exit with code 0.
- A source file with a renamed column failed the DAG run after its retries, and
  the alert `PipelineStepFailed` fired.
- Hourly maintenance reconciled closed minutes and compacted all tables.

## Checked on the live demo

Same machine, with everything started by `scripts/demo.sh start`.

- An order placed in the browser was in Kafka at once, in Bronze after 4 seconds,
  in Silver after 42 and in Gold after 44.
- A cancellation changed the order's status in Silver. An invalid order was
  rejected with the two rules that it breaks.
- The button started a one-day batch in Airflow. It succeeded in 6 minutes 30.
- The Metabase dashboard was created automatically, and its figures changed at the
  next refresh. The dashboard's user cannot write to the tables.
- All containers together used 6.4 GB, and 8.6 GB at most during the batch.
- From empty volumes, the demo was up in under two minutes, with the first batch
  running.
## Problems found and fixed

- **Lost commits.** Two Spark drivers writing to one Delta table in MinIO
  silently overwrote each other's commits
  ([decision 0004](docs/decisions/0004-concurrent-commits.md)).
- **Commit conflicts were not retried.** Delta's Python conflict errors are only
  converted after importing `delta.exceptions.captured`, and do not share a base
  class. A conflict between batch and stream therefore ended a step. A test now
  provokes real conflicts.
- **Unclean stop.** Under `spark-submit`, SIGTERM killed the streaming driver
  before its queries could stop. It now runs as the main process.

## Known issues

- With batch and streaming together on 4 cores, a Silver micro-batch takes 20 to
  40 seconds, and the first one after a start up to two minutes. The trigger
  interval is therefore 30 seconds.
- `silver_customers` is the slowest batch step (35 to 70 seconds), mostly because
  it is the first query of its job.
- A one-day batch takes six to seven minutes next to the stream. Most of it is Spark
  starting and committing many small tables, not the amount of data.
- `scripts/demo.sh start` recreates some containers. A batch that is running at that
  moment is interrupted and retried by Airflow.
- Not tried: macOS, Windows, and computers with ARM processors.
- See also the [known limitations](README.md#known-limitations).

## Next tasks

1. Run the quick start on your own computer and note any difference.
2. Add continuous integration that runs the unit and data quality tests.
3. Give each service its own MinIO account instead of the administrator's.
4. Delete old table versions after a retention period.
5. Write an Iceberg adapter against the storage contract tests.
