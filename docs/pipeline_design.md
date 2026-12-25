# Pipeline design

## Batch

```mermaid
flowchart LR
    prepare[prepare_landing_files] --> bronze --> silver --> gold --> report
```

| Task | Work | Why it can be repeated |
|---|---|---|
| `prepare_landing_files` | Generates synthetic files, or uses existing ones | Same seed and date give the same files |
| `bronze` | Checks the contract, copies rows as text | Atomically replaces the partition of the batch |
| `silver` | Types, validates, removes duplicates, upserts | Merge by key; an older row never replaces a newer one |
| `gold` | Rebuilds five tables, reconciles their totals | Full overwrite from Silver |
| `report` | Summarises the run; fails if a step is missing | Read-only |

A scheduled run starts at 02:00 UTC and processes the previous day. Failed tasks
are retried twice. `report` also runs after failures, so every run ends with a
summary.

**Reprocessing.** Trigger the DAG with a `batch_date`. To use your own files, put
them in `data/landing/<date>/` and set `generate` to false.

**Order of tables in Silver.** Customers and products come before orders, orders
before lines and payments, because references are checked against Silver.

## Streaming

```mermaid
flowchart LR
    kafka[(Kafka)] --> q1[stream_bronze] --> bronze[(bronze.order_events)]
    bronze --> q2[stream_silver]
    q2 --> events[(silver.order_events)]
    q2 --> state[(silver.orders, order_items, payments)]
    q2 --> dlq[(lakehouse.dlq)]
    events --> q3[stream_orders_per_minute] --> gold[(gold.orders_per_minute)]
```

The three queries have separate checkpoints. If one stops, the application exits
and Docker restarts it.

### Topics

| Topic | Partitions | Retention | Content |
|---|---|---|---|
| `orders.events` | 3 | 7 days | Order life cycle |
| `payments.events` | 3 | 7 days | Payment attempts |
| `lakehouse.dlq` | 1 | 30 days | Invalid events with reasons and origin |

Messages are keyed by `order_id`, so one order stays in sequence within a topic.
Across the two topics there is no order, which is why state is computed from
event times.

### Event time and processing time

- `event_time` is when something happened. Windows, order status and lateness use
  it.
- `ingested_at` is when Spark read the message. It is used for auditing only.
- Micro-batches start every 30 seconds of processing time (`STREAM_TRIGGER`).

### Late events

Late events are always accepted into Silver. Only the live aggregate
`gold.orders_per_minute` has a limit: it keeps a minute open until the watermark,
10 minutes behind the newest event, has passed. Later events are left out and
counted in a metric. The hourly `reconcile_minutes` task then recomputes closed
minutes from Silver, so the table becomes complete.

### Delivery guarantees

| Step | Guarantee | Reason |
|---|---|---|
| Producer to Kafka | At least once | Client retries are deduplicated by the broker, but a restarted producer may send again |
| Kafka to Bronze | Exactly once per Kafka message | Delta records the micro-batch number in the same commit as the data |
| Bronze to Silver | At-least-once processing with repeatable writes; each event appears once | Merge by `event_id`; order state is recomputed, not incremented |
| Silver to `orders_per_minute` | At-least-once processing with repeatable writes | Complete window counts are merged by minute |
| Dead letter topic | At least once | A repeated micro-batch sends its letters again; `source_offset` identifies them |
| Run and quality records | At least once | They are appended |

There is no transaction across tables. For a moment, an order can be visible in
`silver.order_events` and not yet in `silver.orders`. This is not end-to-end
exactly-once processing.

### Recovery

- **Normal stop.** On SIGTERM, each query finishes its micro-batch (up to 60
  seconds) and stops.
- **Crash.** The next start continues from the checkpoints and repeats the
  unfinished micro-batch.
- **Kafka deleted unread messages.** The query fails instead of skipping them.
- **Checkpoints lost.** Kafka is read again from the oldest retained message.
  Bronze then holds duplicates, but Silver does not.

## Storage maintenance

The hourly DAG compacts small files and clusters order tables by `order_id`. Old
file versions are kept, and nothing deletes them yet, so storage grows.
