# Architecture

## Overview

```mermaid
flowchart LR
    subgraph sources[Sources]
        files[CSV and JSON files]
        producer[Event producer]
    end
    subgraph orchestration[Orchestration]
        airflow[Airflow]
    end
    subgraph messaging[Messaging]
        kafka[(Kafka)]
        dlq[(Dead letter topic)]
    end
    subgraph processing[Spark cluster]
        batch[Batch jobs]
        stream[Streaming application]
    end
    subgraph lakehouse[Delta tables in MinIO]
        bronze[(Bronze)] --> silver[(Silver)] --> gold[(Gold)]
        governance[(Governance)]
    end
    subgraph consumption[Consumption]
        sql[SQL queries]
        trino[Trino and Metabase]
        grafana[Prometheus and Grafana]
    end
    files --> batch
    airflow -. starts .-> batch
    producer --> kafka --> stream
    stream -- invalid events --> dlq
    batch --> lakehouse
    stream --> lakehouse
    gold --> sql
    silver --> trino
    gold --> trino
    governance --> trino
    governance --> grafana
    stream -- metrics --> grafana
```

## Components

| Component | Responsibility | Does not do |
|---|---|---|
| Airflow | Schedule, order and retry batch stages; hourly maintenance | Process data; run the stream |
| Spark | All transformations, batch and streaming | Schedule itself |
| Kafka | Receive events and keep them for 7 days | Validate them |
| MinIO | Store tables and streaming checkpoints | |
| PostgreSQL | Airflow's own metadata | Hold business data |
| Trino, Metabase | SQL and business dashboard for the live demo | Write to the tables |
| Prometheus, Grafana | Metrics, alerts and dashboard | Send notifications |

## Code structure

| Package in `src/lakehouse` | Responsibility |
|---|---|
| `storage` | Storage interface, Delta adapter, table names |
| `ingestion` | Synthetic files, CSV and JSON readers, loading into Bronze |
| `processing` | Bronze to Silver, Silver to Gold, compaction |
| `streaming` | Event simulator, producer, streaming queries |
| `quality` | Rules, rule sets, evaluation |
| `governance` | Contracts, lineage, execution metadata, run report |
| `analytics` | Saved SQL queries |
| `serving` | Registration of tables in Trino, creation of the Metabase dashboard |
| `eshop` | Shop page of the live demo |
| `monitoring` | Prometheus metrics |
| `orchestration` | Commands that Airflow runs |
| `common` | Configuration, logging, Spark session |

Two rules keep the parts replaceable:

- Only `storage` knows the table format. Pipelines receive a `StorageAdapter`.
- Quality rules and contracts are plain data without Spark or storage code.

The packages sit under `src/lakehouse/`, not directly under `src/`, so that
generic names such as `common` or `quality` cannot clash with other libraries.

## Networks and ports

All services share one Docker network. Published ports listen on 127.0.0.1 only.

| Port | Service |
|---|---|
| 8080 | Airflow |
| 8081 | Spark master |
| 4040 | Spark UI of the streaming application |
| 9000, 9001 | MinIO API and console |
| 9092 | Kafka |
| 9090, 3000 | Prometheus, Grafana |
| 8090, 3030, 8082 | Live demo: shop, Metabase, Trino |

## Resources

The Spark worker offers 4 cores and 3 GB, which is room for three executors of
1 GB. Each application asks for at most two: the stream normally holds two, and a
batch job then runs with one. When hourly maintenance coincides with a batch run,
one of them waits for the other. With more memory, raise `SPARK_WORKER_MEMORY`.

The [live demo](live_demo.md) uses smaller settings: one executor of 768 MB with two
cores per application.

Decisions and their reasons are in [decisions](decisions/README.md).
