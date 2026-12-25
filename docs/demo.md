# Demonstration scenarios

Start the platform as in the [README](../README.md). A shortcut for the commands
below:

```bash
job() { docker compose exec -T airflow-scheduler spark-submit /opt/lakehouse/src/lakehouse/jobs.py "$@"; }
```

## 1. Running a batch twice changes nothing

1. Trigger `batch_pipeline` with `{"batch_date": "2026-01-31", "days": 30}`.
2. When it has finished, run `job query all` and keep the output.
3. Trigger it again with the same settings, and compare. If streaming is off,
   the results are identical.

*Shows:* repeatable writes, from partition replacement in Bronze to merges in Silver.

## 2. Every planted error is found

1. Open `data/landing/2026-01-31/_manifest.json`. It lists how many defects were
   planted, by the rule that should catch them.
2. Look at the log of the `report` task, or the panel *Quality rules broken* in
   Grafana. The counts are at least those of the manifest: one bad row can break
   several rules.

*Shows:* the quality framework, and rejected records with reasons.

## 3. A broken source stops the pipeline

1. In `data/landing/2026-01-31/customers.csv`, rename the column `email`.
2. Trigger the DAG with `{"batch_date": "2026-01-31", "generate": false}`.
3. The `bronze` task fails with `missing columns ['email']` after its retries, and
   `report` names every step that did not run. Silver and Gold are untouched.

*Shows:* contracts and failure handling.

## 4. The stream survives a crash

```bash
docker compose --profile streaming up -d
docker compose kill -s KILL streaming        # no chance to clean up
docker compose logs producer | tail -3       # events keep arriving in Kafka
docker compose --profile streaming up -d streaming
```

In the log, the queries start with the same `query_id` as before: they continue
from their checkpoints. The next micro-batches are larger, because they contain
what arrived in the meantime.

*Shows:* checkpoints and catching up.

## 5. Live orders reach the batch tables

1. Let the stream run for a few minutes.
2. Trigger `batch_pipeline`, then run `job query sales_trend`.
3. The current day appears, with orders that only ever existed as events.

*Shows:* one Silver layer for both pipelines.

## 6. Invalid events are kept

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:19092 --topic lakehouse.dlq --from-beginning --max-messages 3
```

Each dead letter has the original message, the broken rules and its Kafka position.
