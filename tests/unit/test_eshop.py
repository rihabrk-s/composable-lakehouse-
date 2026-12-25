import json
import threading
import time
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from http.server import ThreadingHTTPServer

import pytest

from lakehouse.eshop.observer import Journey, LakehouseObserver
from lakehouse.eshop.orders import OrderDesk, OrderError
from lakehouse.eshop.server import UnavailableError, build_handler
from lakehouse.eshop.traffic import Traffic
from lakehouse.ingestion.generator import master_data
from lakehouse.storage.tables import (
    BRONZE_EVENTS,
    ORDERS_PER_MINUTE,
    REJECTED_RECORDS,
    SILVER_EVENTS,
    silver,
)
from lakehouse.streaming.event_generator import EventSimulator, Imperfections

NOW = datetime(2026, 1, 1, 12, 0, 30, tzinfo=timezone.utc)
MASTER = master_data(1, 5, 10)
CUSTOMER = MASTER.customers[0]["customer_id"]
ON_SALE = [p for p in MASTER.products if p["is_active"]]


@pytest.fixture
def desk():
    return OrderDesk(MASTER, clock=lambda: NOW)


def basket(quantity=2):
    return [{"product_id": ON_SALE[0]["product_id"], "quantity": quantity}]


def test_an_order_becomes_a_creation_and_a_payment(desk):
    placed = desk.place(CUSTOMER, basket(), "card")
    created, paid = (json.loads(m.value) for m in placed.messages)
    assert (created["event_type"], paid["event_type"]) == ("order_created", "payment_completed")
    assert placed.total == 2 * Decimal(ON_SALE[0]["unit_price"])
    assert created["payload"]["total_amount"] == paid["payload"]["amount"] == str(placed.total)
    assert {m.key for m in placed.messages} == {placed.order_id}


def test_prices_sent_by_the_browser_are_ignored(desk):
    items = [{**basket(1)[0], "unit_price": "0.01"}]
    assert desk.place(CUSTOMER, items, "card").total == Decimal(ON_SALE[0]["unit_price"])


def test_a_refused_payment_has_a_reason(desk):
    placed = desk.place(CUSTOMER, basket(), "card", payment_accepted=False)
    payment = json.loads(placed.messages[1].value)
    assert payment["event_type"] == "payment_failed"
    assert payment["payload"]["failure_reason"]


@pytest.mark.parametrize(
    ("customer", "items", "method"),
    [
        ("nobody", basket(), "card"),
        (CUSTOMER, [], "card"),
        (CUSTOMER, "text", "card"),
        (CUSTOMER, ["text"], "card"),
        (CUSTOMER, [{"product_id": ["x"], "quantity": 1}], "card"),
        (CUSTOMER, basket(0), "card"),
        (CUSTOMER, basket(True), "card"),
        (CUSTOMER, basket(1.5), "card"),
        (CUSTOMER, basket(21), "card"),
        (CUSTOMER, basket(), "barter"),
    ],
)
def test_impossible_orders_are_refused(desk, customer, items, method):
    with pytest.raises(OrderError):
        desk.place(customer, items, method)


class FakeReader:
    """Answers with prepared rows per table."""

    def __init__(self):
        self.rows = {}

    def query(self, table, sql):
        return self.rows.get(table, [])


def test_a_journey_advances_only_when_tables_hold_the_order():
    reader = FakeReader()
    observer = LakehouseObserver(reader, 1)
    kafka = {"topic": "orders.events", "partition": 0, "offset": 7, "at": NOW}
    journey = Journey("SHOP-1", CUSTOMER, "10.00", NOW, kafka=kafka)
    observer.follow(journey)

    observer._refresh_journeys()
    assert journey.bronze_at is None

    later = NOW + timedelta(seconds=10)
    reader.rows[BRONZE_EVENTS] = [{"key": "SHOP-1", "arrived": later}]
    observer._refresh_journeys()
    assert (journey.bronze_at, journey.silver_at) == (later, None)

    reader.rows[silver("orders")] = [
        {"order_id": "SHOP-1", "status": "created", "_processed_at": later}
    ]
    minute = NOW.replace(second=0)
    reader.rows[SILVER_EVENTS] = [{"minute": minute, "orders": 2}]
    reader.rows[ORDERS_PER_MINUTE] = [
        {"minute_start": minute, "orders_created": 1, "updated_at": later}
    ]
    observer._refresh_journeys()
    assert journey.silver_at == later
    assert journey.gold_at is None, "Gold still misses one order of that minute"

    reader.rows[ORDERS_PER_MINUTE][0]["orders_created"] = 2
    observer._refresh_journeys()
    assert journey.gold_at == later
    assert journey.finished


def test_a_rejected_order_shows_the_broken_rules():
    reader = FakeReader()
    observer = LakehouseObserver(reader, 1)
    kafka = {"topic": "orders.events", "partition": 0, "offset": 7, "at": NOW}
    journey = Journey("SHOP-1", CUSTOMER, "-1.00", NOW, kafka=kafka)
    observer.follow(journey)
    reader.rows[BRONZE_EVENTS] = [{"key": "SHOP-1", "arrived": NOW}]
    reader.rows[REJECTED_RECORDS] = [
        {"origin": "orders.events/0/7", "reasons": ["total_amount_valid"], "rejected_at": NOW}
    ]
    observer._refresh_journeys()
    assert journey.reasons == ["total_amount_valid"]
    assert journey.finished


def test_the_next_batch_is_the_latest_day_without_one():
    observer = LakehouseObserver(FakeReader(), 1)
    today = date(2026, 1, 10)
    assert observer.next_batch_day(today) == date(2026, 1, 9)
    observer.batch_days = {date(2026, 1, 9), date(2026, 1, 8), date(2026, 1, 1)}
    assert observer.next_batch_day(today) == date(2026, 1, 7)


def test_traffic_can_pause_and_resume():
    class Publisher:
        sent = 0

        def publish(self, message):
            self.sent += 1

    publisher = Publisher()
    traffic = Traffic(EventSimulator(1, MASTER, Imperfections()), publisher, 0)
    traffic.start()
    time.sleep(0.1)
    assert publisher.sent == 0
    traffic.set_rate(200)
    time.sleep(0.3)
    traffic.set_rate(0)
    time.sleep(0.05)
    sent = publisher.sent
    assert 10 < sent < 100
    time.sleep(0.1)
    assert publisher.sent == sent
    traffic.stop()
    traffic.join(1)
    assert not traffic.is_alive()


class FakeShop:
    """Stands in for the services behind the web server."""

    def __init__(self):
        self.catalog = self.state = self.batch = self.dashboard = lambda: {}
        self.cancel = self.invalid_order = self.set_traffic = lambda body: body

    def order(self, body):
        raise OrderError("Panier vide")

    def drop_batch(self, body):
        raise UnavailableError("Airflow ne répond pas")


@pytest.fixture
def send():
    server = ThreadingHTTPServer(("127.0.0.1", 0), build_handler(FakeShop()))
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def request(path, data=None, kind="application/json"):
        call = urllib.request.Request(
            f"http://127.0.0.1:{server.server_port}{path}",
            data=data,
            headers={"Content-Type": kind},
        )
        try:
            with urllib.request.urlopen(call, timeout=5) as response:  # noqa: S310
                return response.status, response.read()
        except urllib.error.HTTPError as error:
            return error.code, error.read()

    yield request
    server.shutdown()


def test_web_server_statuses(send):
    assert send("/")[0] == 200
    assert send("/fonts/figtree-latin-wght-normal.woff2")[0] == 200
    assert send("/../server.py")[0] == 404
    assert send("/api/traffic", b'{"rate": 1}') == (200, b'{"rate": 1}')
    assert send("/api/orders", b"{}")[0] == 400
    assert send("/api/batch", b"{}")[0] == 503
    assert send("/api/traffic", b"not json")[0] == 400
    assert send("/api/traffic", b"[]")[0] == 400
    assert send("/api/unknown", b"{}")[0] == 404


def test_other_sites_cannot_send_orders(send):
    """A form on another site can only use content types that are refused here."""
    assert send("/api/traffic", b'{"rate": 1}', kind="text/plain")[0] == 415
