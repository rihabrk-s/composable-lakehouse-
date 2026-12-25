from datetime import datetime
from decimal import Decimal

import pytest

from lakehouse.streaming.order_state import (
    order_items_from_events,
    orders_from_events,
    payments_from_events,
)

SCHEMA = (
    "event_id string, event_type string, event_time timestamp, order_id string, "
    "customer_id string, status string, channel string, currency string, "
    "total_amount decimal(12,2), items array<struct<order_item_id:string, product_id:string, "
    "quantity:int, unit_price:decimal(12,2)>>, payment_id string, method string, "
    "amount decimal(12,2), failure_reason string"
)
COLUMNS = [part.split()[0] for part in (
    "event_id s", "event_type s", "event_time t", "order_id s", "customer_id s", "status s",
    "channel s", "currency s", "total_amount d", "items a", "payment_id s", "method s",
    "amount d", "failure_reason s",
)]  # fmt: skip


def event(event_type, minute, order_id="o1", **values):
    row = {
        "event_id": f"{order_id}-{event_type}-{minute}",
        "event_type": event_type,
        "event_time": datetime(2026, 1, 1, 10, minute),
        "order_id": order_id,
        "customer_id": "c1",
        **values,
    }
    return tuple(row.get(name) for name in COLUMNS)


CREATED = event(
    "order_created", 0, currency="EUR", channel="web", total_amount=Decimal("20.00"),
    items=[("i1", "p1", 2, Decimal("10.00"))],
)  # fmt: skip


def status_of(spark, *events):
    rows = orders_from_events(spark.createDataFrame(list(events), SCHEMA)).collect()
    assert len(rows) == 1
    return rows[0]["status"], rows[0]["updated_at"].minute


def test_status_follows_event_time_not_arrival_order(spark):
    shipped = event("order_updated", 5, status="shipped")
    delivered = event("order_updated", 9, status="delivered")
    assert status_of(spark, CREATED, shipped, delivered) == ("delivered", 9)
    assert status_of(spark, delivered, CREATED, shipped) == ("delivered", 9)


def test_cancellation_is_final(spark):
    cancelled = event("order_cancelled", 3)
    late_update = event("order_updated", 4, status="shipped")
    assert status_of(spark, CREATED, cancelled, late_update)[0] == "cancelled"


def test_order_waits_for_its_creation_event(spark):
    events = spark.createDataFrame([event("order_updated", 5, status="shipped")], SCHEMA)
    assert orders_from_events(events).count() == 0


@pytest.mark.parametrize(
    ("event_type", "status"), [("payment_completed", "completed"), ("payment_failed", "failed")]
)
def test_payment_outcome(spark, event_type, status):
    paid = event(event_type, 2, payment_id="pay1", method="card", amount=Decimal("20.00"))
    rows = payments_from_events(spark.createDataFrame([CREATED, paid], SCHEMA)).collect()
    assert [(r["payment_id"], r["status"]) for r in rows] == [("pay1", status)]


def test_items_are_unfolded(spark):
    rows = order_items_from_events(spark.createDataFrame([CREATED], SCHEMA)).collect()
    assert [tuple(r) for r in rows] == [("i1", "o1", "p1", 2, Decimal("10.00"))]
