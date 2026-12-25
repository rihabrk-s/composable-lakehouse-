"""Declared table-level lineage. The single source for docs and run records."""

from __future__ import annotations

from dataclasses import dataclass

BATCH_ENTITIES = ("customers", "products", "orders", "order_items", "payments")


@dataclass(frozen=True)
class Step:
    """A pipeline step with the datasets it reads and writes."""

    pipeline: str
    name: str
    inputs: tuple[str, ...]
    outputs: tuple[str, ...]


def _gold(name: str, *inputs: str) -> Step:
    return Step("batch", f"gold_{name}", tuple(f"silver.{i}" for i in inputs), (f"gold.{name}",))


STEPS: tuple[Step, ...] = (
    *(Step("batch", f"bronze_{e}", (f"landing.{e}",), (f"bronze.{e}",)) for e in BATCH_ENTITIES),
    Step("batch", "silver_customers", ("bronze.customers",), ("silver.customers",)),
    Step("batch", "silver_products", ("bronze.products",), ("silver.products",)),
    Step("batch", "silver_orders", ("bronze.orders", "silver.customers"), ("silver.orders",)),
    Step(
        "batch",
        "silver_order_items",
        ("bronze.order_items", "silver.orders", "silver.products"),
        ("silver.order_items",),
    ),
    Step("batch", "silver_payments", ("bronze.payments", "silver.orders"), ("silver.payments",)),
    _gold("daily_sales", "orders", "order_items"),
    _gold("revenue_by_category", "orders", "order_items", "products"),
    _gold("orders_by_customer", "orders", "order_items", "customers"),
    _gold("cancellation_metrics", "orders"),
    _gold("payment_success_metrics", "payments"),
    Step(
        "streaming",
        "stream_bronze",
        ("kafka.orders.events", "kafka.payments.events"),
        ("bronze.order_events",),
    ),
    Step(
        "streaming",
        "stream_silver",
        ("bronze.order_events",),
        (
            "silver.order_events",
            "silver.orders",
            "silver.order_items",
            "silver.payments",
            "kafka.lakehouse.dlq",
        ),
    ),
    Step(
        "streaming",
        "stream_orders_per_minute",
        ("silver.order_events",),
        ("gold.orders_per_minute",),
    ),
)


def step(name: str) -> Step:
    """Return the declared step called ``name``."""
    for candidate in STEPS:
        if candidate.name == name:
            return candidate
    raise KeyError(f"No lineage is declared for step {name!r}")


def to_mermaid() -> str:
    """Render the lineage graph as a Mermaid flowchart."""
    edges = sorted({(i, o) for s in STEPS for i in s.inputs for o in s.outputs})
    lines = ["flowchart LR"]
    lines += [
        f'    {i.replace(".", "_")}["{i}"] --> {o.replace(".", "_")}["{o}"]' for i, o in edges
    ]
    return "\n".join(lines)
