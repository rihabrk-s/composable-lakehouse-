"""Reproducible synthetic e-commerce data.

The same seed always gives the same customers, products and orders for a given
day, whichever batch asks for that day. Defective rows are *added* to the clean
ones and counted in ``_manifest.json``, so tests know the exact expected result.
"""

from __future__ import annotations

import csv
import json
import logging
import random
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

Row = dict[str, Any]

_FIRST = ("Amina", "Lucas", "Sofia", "Youssef", "Emma", "Noah", "Ines", "Karim", "Lea", "Marco")
_LAST = ("Benali", "Martin", "Garcia", "Haddad", "Rossi", "Dubois", "Silva", "Moreau", "Weber")
_CITIES = {
    "Morocco": ("Casablanca", "Rabat", "Marrakesh"),
    "France": ("Paris", "Lyon", "Lille"),
    "Spain": ("Madrid", "Seville", "Valencia"),
    "Italy": ("Rome", "Milan", "Turin"),
}
_SEGMENTS = ("consumer", "business", "premium")
_CATEGORIES = {
    "electronics": (("Headphones", "Keyboard", "Monitor", "Webcam"), 25, 400),
    "home": (("Lamp", "Kettle", "Blanket", "Chair"), 15, 180),
    "fashion": (("Jacket", "Sneakers", "Scarf", "Backpack"), 12, 150),
    "books": (("Novel", "Atlas", "Cookbook", "Biography"), 6, 45),
    "sports": (("Yoga mat", "Football", "Dumbbells", "Racket"), 10, 120),
}
_BRANDS = ("Atlas", "Nordia", "Solena", "Kitea Lab", "Vento")
_CHANNELS = ("web", "mobile", "store")
_METHODS = ("card", "paypal", "bank_transfer", "cash_on_delivery")
_FAILURES = ("insufficient_funds", "card_expired", "gateway_timeout")
_MASTER_START = datetime(2024, 1, 1, tzinfo=timezone.utc)


def iso(moment: datetime) -> str:
    """Format a UTC instant as ISO 8601 with a ``Z`` suffix."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class MasterData:
    """Customers and products shared by the batch and streaming generators."""

    customers: list[Row]
    products: list[Row]


def master_data(seed: int, customers: int, products: int) -> MasterData:
    """Generate the customer and product reference data."""
    rng = random.Random(f"{seed}:master")
    customer_rows = []
    for number in range(1, customers + 1):
        first, last = rng.choice(_FIRST), rng.choice(_LAST)
        country = rng.choice(tuple(_CITIES))
        signup = _MASTER_START + timedelta(days=rng.randrange(365))
        customer_rows.append(
            {
                "customer_id": f"CUST-{number:06d}",
                "first_name": first,
                "last_name": last,
                "email": f"{first}.{last}.{number}@example.com".lower(),
                "country": country,
                "city": rng.choice(_CITIES[country]),
                "segment": rng.choices(_SEGMENTS, weights=(70, 20, 10))[0],
                "signup_date": signup.date().isoformat(),
                "updated_at": iso(signup),
            }
        )
    product_rows = []
    for number in range(1, products + 1):
        category = rng.choice(tuple(_CATEGORIES))
        names, low, high = _CATEGORIES[category]
        brand = rng.choice(_BRANDS)
        product_rows.append(
            {
                "product_id": f"PROD-{number:05d}",
                "name": f"{brand} {rng.choice(names)}",
                "category": category,
                "brand": brand,
                "unit_price": f"{Decimal(rng.randint(low * 100, high * 100)) / 100:.2f}",
                "is_active": rng.random() > 0.05,
                "updated_at": iso(_MASTER_START),
            }
        )
    return MasterData(customer_rows, product_rows)


def make_items(rng: random.Random, products: list[Row], order_id: str) -> tuple[list[Row], Decimal]:
    """Return one to four order lines and their total."""
    items = []
    total = Decimal(0)
    for line, product in enumerate(rng.sample(products, k=rng.randint(1, 4)), start=1):
        quantity = rng.choices((1, 2, 3), weights=(75, 18, 7))[0]
        total += quantity * Decimal(product["unit_price"])
        items.append(
            {
                "order_item_id": f"{order_id}-{line}",
                "order_id": order_id,
                "product_id": product["product_id"],
                "quantity": quantity,
                "unit_price": product["unit_price"],
            }
        )
    return items, total


def _orders_of_day(seed: int, day: date, count: int, master: MasterData) -> dict[str, list[Row]]:
    rng = random.Random(f"{seed}:orders:{day.isoformat()}")
    midnight = datetime.combine(day, time(), timezone.utc)
    orders, order_items, payments = [], [], []
    for number in range(1, count + 1):
        order_id = f"ORD-{day:%Y%m%d}-{number:05d}"
        # Triangular distribution: more orders in the evening. Payments follow
        # within minutes and everything stays inside the day.
        placed = midnight + timedelta(seconds=int(rng.triangular(0, 82_800, 68_400)))
        items, total = make_items(rng, master.products, order_id)
        status = rng.choices(
            ("created", "processing", "shipped", "delivered", "cancelled"),
            weights=(5, 10, 15, 62, 8),
        )[0]
        orders.append(
            {
                "order_id": order_id,
                "customer_id": rng.choice(master.customers)["customer_id"],
                "order_ts": iso(placed),
                "status": status,
                "currency": "EUR",
                "channel": rng.choices(_CHANNELS, weights=(50, 40, 10))[0],
                "total_amount": f"{total:.2f}",
                "updated_at": iso(placed + timedelta(minutes=rng.randint(1, 45))),
            }
        )
        order_items.extend(items)
        attempts = 2 if rng.random() < 0.08 else 1
        method = rng.choice(_METHODS)
        for attempt in range(1, attempts + 1):
            failed = attempt < attempts or rng.random() < 0.03
            payments.append(
                {
                    "payment_id": f"PAY-{order_id[4:]}-{attempt}",
                    "order_id": order_id,
                    "payment_ts": iso(placed + timedelta(minutes=3 * attempt)),
                    "method": method,
                    "amount": f"{total:.2f}",
                    "status": "failed" if failed else "completed",
                    "failure_reason": rng.choice(_FAILURES) if failed else "",
                }
            )
    return {"orders": orders, "order_items": order_items, "payments": payments}


# Each defect: the rule expected to catch it, and the change applied to a copy.
_DEFECTS: dict[str, tuple[tuple[str, Row], ...]] = {
    "customers": (
        ("email_required", {"email": ""}),
        ("signup_date_type", {"signup_date": "not-a-date"}),
        ("email_format", {"email": "missing-at-sign"}),
    ),
    "products": (
        ("unit_price_positive", {"unit_price": "-5.00"}),
        ("category_required", {"category": None}),
    ),
    "orders": (
        ("customer_id_exists_in_customers", {"customer_id": "CUST-999999"}),
        ("total_amount_not_negative", {"total_amount": "-10.00"}),
        ("status_allowed", {"status": "teleported"}),
        ("order_ts_type", {"order_ts": "31/31/2026"}),
    ),
    "order_items": (
        ("quantity_positive", {"quantity": 0}),
        ("product_id_exists_in_products", {"product_id": "PROD-99999"}),
        ("order_id_exists_in_orders", {"order_id": "ORD-00000000-00000"}),
    ),
    "payments": (
        ("amount_type", {"amount": "abc"}),
        ("order_id_exists_in_orders", {"order_id": "ORD-00000000-00000"}),
        ("method_allowed", {"method": "barter"}),
    ),
}
_KEYS = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
}
MALFORMED = object()  # stands for a line that cannot be parsed


def add_defects(
    entity: str, rows: list[Row], rate: float, rng: random.Random
) -> tuple[list[Any], dict[str, int]]:
    """Mix defective rows into ``rows``; return them with counts per broken rule."""
    planned = round(len(rows) * rate)
    if not planned:
        return list(rows), {}
    kinds = (*_DEFECTS[entity], (f"{_KEYS[entity]}_unique", {}), ("well_formed", MALFORMED))
    counts: Counter[str] = Counter()
    defective: list[Any] = []
    for number in range(planned):
        rule, change = kinds[number % len(kinds)]
        counts[rule] += 1
        if change is MALFORMED:
            defective.append(MALFORMED)
            continue
        copy = {**rng.choice(rows), **change}
        if change:  # an exact duplicate keeps its key, other defects get their own
            copy[_KEYS[entity]] = f"BAD-{rows[0][_KEYS[entity]]}-{number}"
        defective.append(copy)
    mixed = [*rows, *defective]
    rng.shuffle(mixed)
    return mixed, dict(counts)


def _write(path: Path, rows: list[Any], columns: list[str]) -> None:
    with path.open("w", encoding="utf-8", newline="") as file:
        if path.suffix == ".json":
            for row in rows:
                file.write('{"product_id": "PROD-' if row is MALFORMED else json.dumps(row))
                file.write("\n")
            return
        writer = csv.DictWriter(file, fieldnames=columns, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            if row is MALFORMED:
                file.write("truncated-line,1\n")
            else:
                writer.writerow(row)


def generate_batch(
    landing_dir: str | Path,
    batch_date: date,
    *,
    days: int = 1,
    seed: int = 42,
    customers: int = 500,
    products: int = 120,
    orders_per_day: int = 200,
    defect_rate: float = 0.02,
) -> dict[str, Any]:
    """Write the files of one batch and return its manifest.

    The batch holds the ``days`` days that end on ``batch_date``. Files appear
    under ``<landing_dir>/<batch_date>/`` and replace those of an earlier run.
    """
    master = master_data(seed, customers, products)
    data: dict[str, list[Row]] = {
        "customers": master.customers,
        "products": master.products,
        "orders": [],
        "order_items": [],
        "payments": [],
    }
    for offset in reversed(range(days)):
        day = batch_date - timedelta(days=offset)
        for entity, rows in _orders_of_day(seed, day, orders_per_day, master).items():
            data[entity].extend(rows)

    target = Path(landing_dir) / batch_date.isoformat()
    target.mkdir(parents=True, exist_ok=True)
    manifest: dict[str, Any] = {
        "batch_date": batch_date.isoformat(), "days": days, "seed": seed, "entities": {},
    }  # fmt: skip
    for entity, rows in data.items():
        rng = random.Random(f"{seed}:defects:{entity}:{batch_date.isoformat()}:{days}")
        mixed, defects = add_defects(entity, rows, defect_rate, rng)
        filename = f"{entity}.{'json' if entity == 'products' else 'csv'}"
        _write(target / filename, mixed, list(rows[0]))
        manifest["entities"][entity] = {
            "file": filename, "rows": len(mixed), "valid_rows": len(rows), "defects": defects,
        }  # fmt: skip
    (target / "_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    logger.info("Batch generated", extra={"directory": str(target), "days": days})
    return manifest
