# Composable Lakehouse

A data platform that processes historical files and live events into the same
tables. It runs on one computer with Docker Compose and uses only open-source
software: Spark, Kafka, Airflow, Delta Lake and MinIO.

The demonstration domain is an online shop: customers, products, orders,
payments, and a live stream of order events.

![Grafana dashboard](docs/images/dashboard.png)

## The problem

Batch and streaming systems are often built separately. They then disagree on
definitions, repeat transformation code, and are hard to rerun safely. This
project shows one way to avoid that:

- Batch and streaming write to the **same Silver tables**, through the same
  quality framework.
- **Every step can be repeated** without duplicating or losing data.
- **Invalid data is never dropped silently.** It is stored with the reasons.
- The **table format is behind an interface**, so that it can be replaced.

```mermaid
flowchart LR
    files[CSV and JSON files] --> spark[Spark]
    airflow[Airflow] -. starts batch jobs .-> spark
    events[Event producer] --> kafka[(Kafka)] --> spark
    spark --> bronze[(Bronze)] --> silver[(Silver)] --> gold[(Gold)]
    spark --> rejected[(Rejected records and dead letter topic)]
    gold --> sql[SQL queries and Metabase dashboard]
```

More in [architecture](docs/architecture.md), [pipeline design](docs/pipeline_design.md),
[governance](docs/governance.md) and the [data dictionary](docs/data_dictionary.md).

## Technology

| Technology | Role | Why |
|---|---|---|
| Apache Spark 4.1 | Batch and streaming processing | One engine and one API for both |
| Apache Kafka 4.2 | Event transport | Keeps events, so consumers can stop and catch up |
| Delta Lake 4.3 | Table format | Atomic commits and merges on object storage |
| MinIO | Object storage | S3 API without a cloud account |
| Apache Airflow 3.3 | Batch orchestration | Schedules, retries and run history |
| PostgreSQL 17 | Airflow metadata | |
| Trino, Metabase | SQL and dashboard on the Delta tables (optional) | They read the tables where they are, without a copy |
| Prometheus, Grafana | Monitoring | |

Reasons and rejected alternatives are in the [decision records](docs/decisions/README.md).

## Quick start

You need Docker with Compose 2.30 or later, 8 GB of memory for Docker (12 GB with
streaming and monitoring), 15 GB of free disk space, and Bash (on Windows, use WSL).

```bash
scripts/init_env.sh             # creates .env with random passwords
docker compose build            # the first build downloads about 3 GB
docker compose up -d --wait     # starts everything and waits until it is healthy
```

| Interface | Address | Login |
|---|---|---|
| Airflow | http://localhost:8080 | `AIRFLOW_ADMIN_USER` and `AIRFLOW_ADMIN_PASSWORD` in `.env` |
| MinIO | http://localhost:9001 | `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD` in `.env` |
| Spark | http://localhost:8081 | none |
| Grafana | http://localhost:3000 | `admin` and `GRAFANA_ADMIN_PASSWORD` in `.env` |

### Run the batch pipeline

```bash
docker compose exec airflow-scheduler airflow dags unpause batch_pipeline
docker compose exec airflow-scheduler airflow dags trigger batch_pipeline \
  --conf '{"batch_date": "2026-01-31", "days": 30}'
```

This generates 30 days of orders, including about 2% defective rows, and
processes them. Follow it in Airflow. Unpausing also starts the latest scheduled
run, which goes first.

### Query the results

```bash
docker compose exec airflow-scheduler \
  spark-submit /opt/lakehouse/src/lakehouse/jobs.py query all
```

The queries are in [`src/lakehouse/analytics/queries`](src/lakehouse/analytics/queries).

### Run the streaming pipeline

```bash
docker compose --profile streaming up -d
docker compose logs -f streaming
docker compose --profile streaming stop producer streaming
```

The producer sends five events per second (`EVENTS_PER_SECOND` in `.env`),
including duplicates, late events and malformed messages. The hourly DAG
`streaming_maintenance` corrects late counts and compacts files once you unpause it.

### Start monitoring

```bash
docker compose --profile monitoring up -d
```

Open the dashboard *Composable Lakehouse* in Grafana. Alerts are listed at
http://localhost:9090/alerts.

### Start the live demo

```bash
scripts/demo.sh start
```

A shop page sends each order to Kafka and shows it moving through Bronze, Silver
and Gold. A button drops a batch of files, which Airflow processes. A Metabase
dashboard, fed by Trino, follows the sales. It needs 10 GB of memory for Docker:
see the [live demo](docs/live_demo.md).

![Shop page of the live demo](docs/images/shop.png)

[Demonstration scenarios](docs/demo.md) show recovery, reprocessing and invalid
data step by step.

## Tests

```bash
docker compose --profile test build tests
docker compose --profile test run --rm tests                                   # everything
docker compose --profile test run --rm tests pytest tests/unit tests/data_quality  # quick part
```

| Folder | Content |
|---|---|
| `tests/unit` | Configuration, generators, contracts, order state |
| `tests/data_quality` | Rule evaluation |
| `tests/integration` | Behaviour required of a storage adapter; concurrent commits on MinIO; DAGs |
| `tests/e2e` | Files to Gold; Kafka to Gold with restart, repeated and late events |

Tests use the real Kafka and MinIO, with their own topics and storage prefix.
The DAG check runs inside Airflow:

```bash
docker compose exec -T airflow-scheduler python - < tests/integration/check_dags.py
```

## Troubleshooting

| Problem | Solution |
|---|---|
| `run scripts/init_env.sh first` | `.env` is missing or lacks a new setting; run that script |
| Permission error in `data/` on Linux | Set `AIRFLOW_UID` in `.env` to the output of `id -u`, then `docker compose up -d` |
| A batch task waits with "Initial job has not accepted any resources" | The worker is too small for a batch job next to the stream; raise `SPARK_WORKER_MEMORY` or stop streaming |
| `Current batch is falling behind` in the streaming log | A micro-batch took longer than the trigger. It catches up; raise `STREAM_TRIGGER` if it is constant |
| Stream stops with an offset or data loss error | Kafka deleted unread messages. Read the message before resetting checkpoints |
| Start again from nothing | `docker compose --profile '*' down -v` **deletes all data** |

## Known limitations

- It is a local demonstration: one Kafka broker, one Spark worker, no encryption
  between services, and all services use the MinIO administrator account.
- MinIO no longer gets community updates ([why it is still used](docs/decisions/0003-minio-from-source.md)).
- Delivery is not exactly-once end to end ([details](docs/pipeline_design.md#delivery-guarantees)).
- Old table versions are never deleted.
- The Iceberg adapter does not exist; the interface has only been used with Delta.

## Possible extensions

- An Iceberg adapter, checked by the existing storage contract tests.
- A tool that sends dead letters back after repair.
