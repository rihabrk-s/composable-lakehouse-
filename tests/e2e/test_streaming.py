"""Kafka to Gold through the real broker, with tables and checkpoints in MinIO."""

import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.sql import functions as F

from lakehouse.eshop.orders import OrderDesk
from lakehouse.ingestion.generator import master_data
from lakehouse.storage.tables import (
    BRONZE_EVENTS,
    ORDERS_PER_MINUTE,
    REJECTED_RECORDS,
    SILVER_EVENTS,
    silver,
)
from lakehouse.streaming.event_generator import EventSimulator, Imperfections
from lakehouse.streaming.pipeline import StreamingPipeline, reconcile_minutes

pytestmark = pytest.mark.services


@pytest.fixture
def stream(make_context, s3_root):
    """A context with its own topics, and a function that publishes messages."""
    suffix = uuid.uuid4().hex[:8]
    topics = {name: f"test.{name}.{suffix}" for name in ("orders", "payments", "dead_letter")}
    context = make_context(
        kafka__topics=topics,
        storage__root=s3_root,
        streaming__checkpoint_root=f"{s3_root}/_checkpoints",
    )
    servers = {"bootstrap.servers": context.config.get("kafka.bootstrap_servers")}
    admin = AdminClient(servers)
    for future in admin.create_topics([NewTopic(t, 2, 1) for t in topics.values()]).values():
        future.result(30)

    def publish(messages):
        producer = Producer(servers)
        for key, value, event_type in messages:
            name = "payments" if event_type.startswith("payment") else "orders"
            producer.produce(topics[name], key=key, value=value)
        assert producer.flush(30) == 0

    yield context, publish
    for future in admin.delete_topics(list(topics.values())).values():
        future.result(30)


def as_messages(simulated):
    return [(m.key, m.value, m.event_type) for m in simulated]


def dead_letters(context, expected):
    consumer = Consumer(
        {
            "bootstrap.servers": context.config.get("kafka.bootstrap_servers"),
            "group.id": uuid.uuid4().hex,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([context.config.get("kafka.topics.dead_letter")])
    letters = []
    try:
        while len(letters) < expected:
            message = consumer.poll(20)
            assert message is not None, f"only {len(letters)} of {expected} dead letters arrived"
            assert message.error() is None
            letters.append(json.loads(message.value()))
        assert consumer.poll(2) is None, "more dead letters than expected"
    finally:
        consumer.close()
    return letters


def test_stream_end_to_end_with_restart(stream):
    context, publish = stream
    now = datetime.now(timezone.utc).replace(microsecond=0)
    simulator = EventSimulator(
        5, master_data(1, 20, 10),
        Imperfections(duplicate_rate=0.1, late_rate=0.1, malformed_rate=0.1),
    )  # fmt: skip
    first = [m for _ in range(80) for m in simulator.messages(now)]
    second = [m for _ in range(80) for m in simulator.messages(now + timedelta(seconds=30))]
    published = first + second
    count = {k: sum(m.kind == k for m in published) for k in ("duplicate", "late", "malformed")}
    assert all(count.values()), "the simulation must cover every imperfection"
    storage = context.storage

    publish(as_messages(first))
    StreamingPipeline(context).start(available_now=True)
    assert storage.read(BRONZE_EVENTS).count() == len(first)

    # A new application instance continues from the checkpoints. Some messages
    # of the first part arrive again, as after a producer failure.
    resent = [m for m in first if m.kind == "normal"][:10]
    publish(as_messages(second + resent))
    StreamingPipeline(context).start(available_now=True)

    assert storage.read(BRONZE_EVENTS).count() == len(published) + len(resent)
    events = storage.read(SILVER_EVENTS)
    assert events.count() == events.select("event_id").distinct().count() == 160
    assert events.where("is_late").count() == count["late"]

    rejected = storage.read(REJECTED_RECORDS)
    duplicates = rejected.where(F.exists("reasons", lambda r: r.startswith("event_id_")))
    assert duplicates.where("record_key IS NOT NULL").where(
        "NOT array_contains(reasons, 'event_id_required')"
    ).count() == count["duplicate"] + len(resent)
    assert rejected.count() == count["malformed"] + count["duplicate"] + len(resent)
    letters = dead_letters(context, count["malformed"])
    assert all(letter["reasons"] and letter["original_value"] for letter in letters)

    # Live orders are in the same Silver tables as batch orders.
    sent = [json.loads(m.value) for m in published if m.kind in ("normal", "late")]
    valid = {event["event_id"]: event for event in sent}
    created = {e["order_id"] for e in valid.values() if e["event_type"] == "order_created"}
    cancelled = {e["order_id"] for e in valid.values() if e["event_type"] == "order_cancelled"}
    orders = {row["order_id"]: row["status"] for row in storage.read(silver("orders")).collect()}
    assert set(orders) == created
    assert {o for o, status in orders.items() if status == "cancelled"} == cancelled
    payments = [e for e in valid.values() if e["event_type"].startswith("payment")]
    assert storage.read(silver("payments")).count() == len(payments)


def test_repeated_micro_batch_changes_nothing(stream, spark):
    """Spark repeats a micro-batch after a crash between its work and its commit."""
    context, publish = stream
    simulator = EventSimulator(6, master_data(1, 20, 10), Imperfections())
    now = datetime.now(timezone.utc)
    publish(as_messages(m for _ in range(40) for m in simulator.messages(now)))
    pipeline = StreamingPipeline(context)
    pipeline.start(available_now=True)
    tables = [SILVER_EVENTS, silver("orders"), silver("order_items"), silver("payments")]
    technical = ("_run_id", "_processed_at", "_batch_id")

    def contents():
        return {
            str(t): sorted(map(str, context.storage.read(t).drop(*technical).collect()))
            for t in tables
        }

    before = contents()
    pipeline.process_silver_batch(context.storage.read(BRONZE_EVENTS), 0)
    assert contents() == before
    assert not context.storage.table_exists(REJECTED_RECORDS)


def created_event(moment, total="10.00"):
    order_id = f"T-{uuid.uuid4()}"
    item = {
        "order_item_id": f"{order_id}-1", "product_id": "P1", "quantity": 1, "unit_price": total,
    }  # fmt: skip
    event = {
        "event_id": str(uuid.uuid4()), "event_type": "order_created", "event_version": 1,
        "event_time": moment.strftime("%Y-%m-%dT%H:%M:%SZ"), "order_id": order_id,
        "customer_id": "C1",
        "payload": {"channel": "web", "currency": "EUR", "total_amount": total, "items": [item]},
    }  # fmt: skip
    return (order_id, json.dumps(event), "order_created")


def test_event_after_watermark_is_reconciled(stream):
    """A very late event misses the live count and is added by reconciliation."""
    context, publish = stream
    now = datetime.now(timezone.utc).replace(second=30, microsecond=0) - timedelta(minutes=2)
    old_minute = now - timedelta(minutes=50)

    def old_count():
        minute = F.lit(old_minute.replace(second=0))
        rows = context.storage.read(ORDERS_PER_MINUTE).where(F.col("minute_start") == minute)
        return [row["orders_created"] for row in rows.collect()]

    for events in ([created_event(old_minute), created_event(now)], [created_event(now)]):
        publish(events)
        StreamingPipeline(context).start(available_now=True)
    assert old_count() == [1]

    publish([created_event(old_minute)])
    StreamingPipeline(context).start(available_now=True)
    assert context.storage.read(SILVER_EVENTS).count() == 4
    assert old_count() == [1], "the live aggregate must have dropped the late event"

    reconcile_minutes(context)
    assert old_count() == [2]


def test_orders_from_the_shop_reach_silver_and_invalid_ones_do_not(stream):
    context, publish = stream
    master = master_data(1, 20, 10)
    desk = OrderDesk(master)
    customer = master.customers[0]["customer_id"]
    product = next(p for p in master.products if p["is_active"])
    items = [{"product_id": product["product_id"], "quantity": 2}]
    kept = desk.place(customer, items, "card")
    cancelled = desk.place(customer, items, "paypal", payment_accepted=False)
    invalid = desk.invalid(customer)
    messages = [*kept.messages, *cancelled.messages, *invalid.messages]
    publish(as_messages([*messages, desk.cancel(cancelled.order_id, customer)]))

    StreamingPipeline(context).start(available_now=True)

    orders = {row["order_id"]: row for row in context.storage.read(silver("orders")).collect()}
    assert set(orders) == {kept.order_id, cancelled.order_id}
    assert orders[kept.order_id]["total_amount"] == kept.total
    assert orders[cancelled.order_id]["status"] == "cancelled"
    payments = context.storage.read(silver("payments")).collect()
    assert {row["order_id"]: row["status"] for row in payments} == {
        kept.order_id: "completed", cancelled.order_id: "failed",
    }  # fmt: skip
    (rejected,) = context.storage.read(REJECTED_RECORDS).collect()
    assert set(rejected["reasons"]) == {"order_items_valid", "total_amount_valid"}
