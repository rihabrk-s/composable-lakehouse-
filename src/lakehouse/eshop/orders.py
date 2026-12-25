"""Turns a shopping basket into order events. Free of Kafka and HTTP."""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from lakehouse.ingestion.generator import MasterData, iso
from lakehouse.quality.rulesets import PAYMENT_METHODS
from lakehouse.streaming.event_generator import EVENT_VERSION, Event, Message

_MAX_LINES = 20
_MAX_QUANTITY = 20


class OrderError(ValueError):
    """The request cannot become an order. The text is meant for the visitor."""


@dataclass(frozen=True)
class PlacedOrder:
    """An order and the messages that announce it, the creation first."""

    order_id: str
    customer_id: str
    total: Decimal
    placed_at: datetime
    messages: list[Message]


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class OrderDesk:
    """Creates events for orders placed by hand.

    Prices come from the catalogue, never from the browser.
    """

    def __init__(self, master: MasterData, clock: Callable[[], datetime] = _utc_now) -> None:
        self._customers = {row["customer_id"] for row in master.customers}
        self._products = {row["product_id"]: row for row in master.products if row["is_active"]}
        self._clock = clock

    def place(
        self, customer_id: Any, items: Any, method: Any, payment_accepted: bool = True
    ) -> PlacedOrder:
        """Return the order with its creation and payment events."""
        if customer_id not in self._customers:
            raise OrderError("Client inconnu")
        if method not in PAYMENT_METHODS:
            raise OrderError("Moyen de paiement inconnu")
        order_id = f"SHOP-{uuid.uuid4().hex[:12]}"
        lines, total = self._lines(order_id, items)
        now = self._clock()
        payment = {
            "payment_id": f"PAY-{order_id}-1", "method": method, "amount": f"{total:.2f}",
        }  # fmt: skip
        if not payment_accepted:
            payment["failure_reason"] = "insufficient_funds"
        created = {
            "channel": "web", "currency": "EUR", "total_amount": f"{total:.2f}", "items": lines,
        }  # fmt: skip
        outcome = "payment_completed" if payment_accepted else "payment_failed"
        messages = [
            self._message("order_created", order_id, customer_id, now, created),
            self._message(outcome, order_id, customer_id, now, payment),
        ]
        return PlacedOrder(order_id, customer_id, total, now, messages)

    def cancel(self, order_id: str, customer_id: str) -> Message:
        """Return the cancellation event of an order."""
        payload = {"reason": "customer_request"}
        return self._message("order_cancelled", order_id, customer_id, self._clock(), payload)

    def invalid(self, customer_id: str) -> PlacedOrder:
        """Return an order whose only event breaks two quality rules."""
        order_id = f"SHOP-{uuid.uuid4().hex[:12]}"
        now = self._clock()
        line = {
            "order_item_id": f"{order_id}-1", "product_id": next(iter(self._products)),
            "quantity": 0, "unit_price": "19.90",
        }  # fmt: skip
        payload = {
            "channel": "web", "currency": "EUR", "total_amount": "-19.90", "items": [line],
        }  # fmt: skip
        message = self._message("order_created", order_id, customer_id, now, payload, "malformed")
        return PlacedOrder(order_id, customer_id, Decimal("-19.90"), now, [message])

    def _lines(self, order_id: str, items: Any) -> tuple[list[Event], Decimal]:
        if not isinstance(items, list) or not 1 <= len(items) <= _MAX_LINES:
            raise OrderError("Le panier doit contenir entre 1 et 20 produits différents")
        lines = []
        total = Decimal(0)
        for number, item in enumerate(items, start=1):
            product_id = item.get("product_id") if isinstance(item, dict) else None
            product = self._products.get(product_id) if isinstance(product_id, str) else None
            if product is None:
                raise OrderError("Produit inconnu")
            quantity = item.get("quantity")
            if type(quantity) is not int or not 1 <= quantity <= _MAX_QUANTITY:
                raise OrderError("La quantité doit être comprise entre 1 et 20")
            total += quantity * Decimal(product["unit_price"])
            lines.append(
                {
                    "order_item_id": f"{order_id}-{number}",
                    "product_id": product["product_id"],
                    "quantity": quantity,
                    "unit_price": product["unit_price"],
                }
            )
        return lines, total

    @staticmethod
    def _message(
        event_type: str, order_id: str, customer_id: str, now: datetime, payload: Event,
        kind: str = "normal",
    ) -> Message:  # fmt: skip
        event = {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "event_version": EVENT_VERSION,
            "event_time": iso(now),
            "order_id": order_id,
            "customer_id": customer_id,
            "payload": payload,
        }
        return Message(order_id, json.dumps(event), event_type, kind)
