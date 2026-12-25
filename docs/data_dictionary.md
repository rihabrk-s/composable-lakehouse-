# Data dictionary

Times are in UTC. Amounts are in euros.

**Revenue** is the sum of the lines of orders that are not cancelled, whether or
not a payment has completed.

## Bronze

`bronze.customers`, `products`, `orders`, `order_items` and `payments` hold the
source columns as text, exactly as received, plus:

| Column | Meaning |
|---|---|
| `_corrupt_record` | The whole line, when it could not be parsed |
| `_source_file`, `_source_format` | Where the row came from |
| `_contract_version` | Contract in force at ingestion |
| `_batch_id` | Date of the batch; the partition column |
| `_run_id`, `_ingested_at` | Execution and time of ingestion |

`bronze.order_events` holds every Kafka message: `key`, `value` (the original
text), `topic`, `partition`, `offset`, `kafka_timestamp`, `ingested_at` and
`ingest_date` (the partition column).

## Silver

All tables except `order_events` also have `_source` (`batch` or `stream`),
`_batch_id`, `_run_id` and `_processed_at`.

### silver.customers

Key: `customer_id`

| Column | Type | Required |
|---|---|---|
| `customer_id` | string | yes |
| `first_name` | string | no |
| `last_name` | string | no |
| `email` | string | yes |
| `country` | string | no, default `unknown` |
| `city` | string | no, default `unknown` |
| `segment` | string | no, default `unknown` |
| `signup_date` | date | yes |
| `updated_at` | timestamp | yes |

### silver.products

Key: `product_id`

| Column | Type | Required |
|---|---|---|
| `product_id` | string | yes |
| `name` | string | yes |
| `category` | string | yes |
| `brand` | string | no, default `unknown` |
| `unit_price` | decimal(12,2) | yes |
| `is_active` | boolean | yes |
| `updated_at` | timestamp | yes |

### silver.orders

Key: `order_id`

| Column | Type | Required |
|---|---|---|
| `order_id` | string | yes |
| `customer_id` | string | yes |
| `order_ts` | timestamp | yes |
| `status` | string | yes |
| `currency` | string | yes |
| `channel` | string | no, default `unknown` |
| `total_amount` | decimal(12,2) | yes |
| `updated_at` | timestamp | yes |
| `order_date` | date | derived from `order_ts` |

### silver.order_items

Key: `order_item_id`

| Column | Type | Required |
|---|---|---|
| `order_item_id` | string | yes |
| `order_id` | string | yes |
| `product_id` | string | yes |
| `quantity` | int | yes |
| `unit_price` | decimal(12,2) | yes |
| `line_amount` | decimal(14,2) | derived: quantity times unit price |

### silver.payments

Key: `payment_id`

| Column | Type | Required |
|---|---|---|
| `payment_id` | string | yes |
| `order_id` | string | yes |
| `payment_ts` | timestamp | yes |
| `method` | string | yes |
| `amount` | decimal(12,2) | yes |
| `status` | string | yes |
| `failure_reason` | string | no |

Order status is one of `created`, `processing`, `shipped`, `delivered` or
`cancelled`. Payment status is `completed` or `failed`.

### silver.order_events

One row per valid, unique event. Key: `event_id`. Fields that do not apply to an
event type are null.

| Column | Meaning |
|---|---|
| `event_id`, `event_type`, `event_version` | Identity of the event |
| `event_time`, `event_date` | When it happened at the source |
| `order_id`, `customer_id` | Business identifiers |
| `channel`, `currency`, `total_amount`, `items` | From `order_created` |
| `status` | From `order_updated` |
| `cancel_reason` | From `order_cancelled` |
| `payment_id`, `method`, `amount`, `failure_reason` | From payment events |
| `is_late` | Reached Kafka more than 10 minutes after `event_time` |
| `topic`, `partition`, `offset`, `ingested_at` | Position in Kafka and time of arrival |

## Gold

### gold.daily_sales

One row per `order_date`. Written by batch.

| Column | Type |
|---|---|
| `order_date` | date |
| `orders_count` | bigint |
| `cancelled_orders` | bigint |
| `unique_customers` | bigint |
| `units_sold` | bigint |
| `revenue` | decimal(18,2) |
| `average_order_value` | decimal(18,2) |

### gold.revenue_by_category

One row per `order_date, category`. Written by batch.

| Column | Type |
|---|---|
| `order_date` | date |
| `category` | string |
| `orders_count` | bigint |
| `units_sold` | bigint |
| `revenue` | decimal(18,2) |

### gold.orders_by_customer

One row per `customer_id`. Written by batch.

| Column | Type |
|---|---|
| `customer_id` | string |
| `country` | string |
| `segment` | string |
| `orders_count` | bigint |
| `cancelled_orders` | bigint |
| `lifetime_revenue` | decimal(18,2) |
| `first_order_at` | timestamp |
| `last_order_at` | timestamp |

### gold.cancellation_metrics

One row per `order_date, channel`. Written by batch.

| Column | Type |
|---|---|
| `order_date` | date |
| `channel` | string |
| `orders_count` | bigint |
| `cancelled_orders` | bigint |
| `cancellation_rate` | double (0 to 1) |

### gold.payment_success_metrics

One row per `payment_date, method`. Written by batch.

| Column | Type |
|---|---|
| `payment_date` | date |
| `method` | string |
| `attempts` | bigint |
| `successful` | bigint |
| `failed` | bigint |
| `collected_amount` | decimal(18,2) |
| `success_rate` | double (0 to 1) |

### gold.orders_per_minute

One row per `minute_start`. Written by streaming.

| Column | Type |
|---|---|
| `minute_start` | timestamp |
| `minute_end` | timestamp |
| `orders_created` | bigint |
| `orders_cancelled` | bigint |
| `payments_completed` | bigint |
| `payments_failed` | bigint |
| `order_value` | decimal(18,2) |
| `updated_at` | timestamp |

## Governance

| Table | One row per |
|---|---|
| `governance.pipeline_runs` | executed step |
| `governance.quality_results` | rule, dataset and execution |
| `governance.rejected_records` | rejected record |
| `governance.lineage` | input, output and execution |

## Kafka events

Events are JSON, keyed by `order_id`.

```json
{
  "event_id": "9f1c...", "event_type": "order_created", "event_version": 1,
  "event_time": "2026-01-01T10:00:00Z",
  "order_id": "LIVE-...", "customer_id": "CUST-000001",
  "payload": {
    "channel": "web", "currency": "EUR", "total_amount": "59.90",
    "items": [{"order_item_id": "LIVE-...-1", "product_id": "PROD-00001",
               "quantity": 1, "unit_price": "59.90"}]
  }
}
```

| Event | Topic | Payload |
|---|---|---|
| `order_created` | `orders.events` | `channel`, `currency`, `total_amount`, `items` |
| `order_updated` | `orders.events` | `status` |
| `order_cancelled` | `orders.events` | `reason` |
| `payment_completed` | `payments.events` | `payment_id`, `method`, `amount` |
| `payment_failed` | `payments.events` | `payment_id`, `method`, `amount`, `failure_reason` |
