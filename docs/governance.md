# Data governance

## Contracts

Each batch source has a versioned contract in
`src/lakehouse/governance/contracts.py`: column names, types, which fields are
required, and defaults for optional ones. Type and required-field rules are
derived from it, so a schema is written down once.

### Schema evolution

| Change in the source | Effect |
|---|---|
| New column | Kept in Bronze, logged as a warning, ignored by Silver until the contract includes it |
| Missing column | The batch fails before anything is written |
| Changed type | Rows that no longer convert are rejected by the `<column>_type` rule |
| New contract column | Add the field and raise `version`; Silver gains the column at the next merge |

Events carry `event_version`. Only version 1 is accepted; others go to the dead
letter queue.

## Quality rules

Rules are listed in `src/lakehouse/quality/rulesets.py`. Every rule produces a
stored result on every run, also when nothing is wrong.

| Kind | Checks |
|---|---|
| `schema` | The line or message can be parsed |
| `required`, `type` | Contract fields are present and convert to their type |
| `business` | Allowed values, positive amounts, email format, dates not in the future |
| `referential_integrity` | Customers, products and orders that a row refers to exist |
| `duplicate` | One row per key, one row per event |
| `null_monitoring` | Missing optional values (warning) |
| `timeliness` | Events that arrive late (warning) |
| `reconciliation` | Gold totals agree with each other and with Silver |

`reject` keeps a row out of Silver. `warn` only counts it. When more than 20% of
an entity's rows are rejected (`batch.max_rejection_rate`), the pipeline stops,
because the source is probably broken.

For live orders, an unknown customer is a warning, not a rejection: the next
batch may bring that customer. Products of live orders are not checked; an
unknown one appears in Gold under the category `unknown`.

## Rejected records

Nothing is dropped silently. `governance.rejected_records` stores the original
record, the names of all broken rules, and its file or Kafka position. Invalid
events are also sent to the Kafka topic `lakehouse.dlq`. Repeated events are
stored as rejected, but not sent there, because nobody needs to repair them.

A batch row rejected because its parent was missing is accepted when the batch is
run again after the parent has arrived.

## Execution metadata

`governance.pipeline_runs` has one row per step: status, duration, rows read,
written and rejected, and the error message. The last task of the batch DAG
fails when any step of the run failed or is missing.

## Lineage

Table-level lineage is declared in `src/lakehouse/governance/lineage.py`. Each
successful step also stores its edges in `governance.lineage`. There is no
column-level lineage.

```mermaid
flowchart LR
    bronze_customers["bronze.customers"] --> silver_customers["silver.customers"]
    bronze_order_events["bronze.order_events"] --> kafka_lakehouse_dlq["kafka.lakehouse.dlq"]
    bronze_order_events["bronze.order_events"] --> silver_order_events["silver.order_events"]
    bronze_order_events["bronze.order_events"] --> silver_order_items["silver.order_items"]
    bronze_order_events["bronze.order_events"] --> silver_orders["silver.orders"]
    bronze_order_events["bronze.order_events"] --> silver_payments["silver.payments"]
    bronze_order_items["bronze.order_items"] --> silver_order_items["silver.order_items"]
    bronze_orders["bronze.orders"] --> silver_orders["silver.orders"]
    bronze_payments["bronze.payments"] --> silver_payments["silver.payments"]
    bronze_products["bronze.products"] --> silver_products["silver.products"]
    kafka_orders_events["kafka.orders.events"] --> bronze_order_events["bronze.order_events"]
    kafka_payments_events["kafka.payments.events"] --> bronze_order_events["bronze.order_events"]
    landing_customers["landing.customers"] --> bronze_customers["bronze.customers"]
    landing_order_items["landing.order_items"] --> bronze_order_items["bronze.order_items"]
    landing_orders["landing.orders"] --> bronze_orders["bronze.orders"]
    landing_payments["landing.payments"] --> bronze_payments["bronze.payments"]
    landing_products["landing.products"] --> bronze_products["bronze.products"]
    silver_customers["silver.customers"] --> gold_orders_by_customer["gold.orders_by_customer"]
    silver_customers["silver.customers"] --> silver_orders["silver.orders"]
    silver_order_events["silver.order_events"] --> gold_orders_per_minute["gold.orders_per_minute"]
    silver_order_items["silver.order_items"] --> gold_daily_sales["gold.daily_sales"]
    silver_order_items["silver.order_items"] --> gold_orders_by_customer["gold.orders_by_customer"]
    silver_order_items["silver.order_items"] --> gold_revenue_by_category["gold.revenue_by_category"]
    silver_orders["silver.orders"] --> gold_cancellation_metrics["gold.cancellation_metrics"]
    silver_orders["silver.orders"] --> gold_daily_sales["gold.daily_sales"]
    silver_orders["silver.orders"] --> gold_orders_by_customer["gold.orders_by_customer"]
    silver_orders["silver.orders"] --> gold_revenue_by_category["gold.revenue_by_category"]
    silver_orders["silver.orders"] --> silver_order_items["silver.order_items"]
    silver_orders["silver.orders"] --> silver_payments["silver.payments"]
    silver_payments["silver.payments"] --> gold_payment_success_metrics["gold.payment_success_metrics"]
    silver_products["silver.products"] --> gold_revenue_by_category["gold.revenue_by_category"]
    silver_products["silver.products"] --> silver_order_items["silver.order_items"]
```
