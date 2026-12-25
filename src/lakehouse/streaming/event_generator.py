"""Simulation of live order and payment events, independent of Kafka."""

from __future__ import annotations

import json
import random
import uuid
from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from lakehouse.ingestion.generator import MasterData, iso, make_items

EVENT_VERSION = 1
Event = dict[str, Any]


@dataclass(frozen=True)
class Message:
    """An event ready to publish. ``kind`` says which behaviour it simulates."""

    key: str
    value: str
    event_type: str
    kind: str  # normal, duplicate, late or malformed


@dataclass(frozen=True)
class Imperfections:
    """Shares of messages that arrive twice, late or damaged."""

    duplicate_rate: float = 0.0
    late_rate: float = 0.0
    malformed_rate: float = 0.0


class EventSimulator:
    """Moves simulated orders through their life cycle.

    With the same seed and clock it produces the same messages. A late message
    is an ``order_created`` whose event time is 15 to 40 minutes in the past.
    """

    def __init__(self, seed: int, master: MasterData, imperfections: Imperfections) -> None:
        self._rng = random.Random(f"{seed}:events")
        self._master = master
        self._imperfections = imperfections
        self._pending: deque[tuple[str, Event]] = deque()

    def _id(self) -> str:
        return str(uuid.UUID(int=self._rng.getrandbits(128), version=4))

    def _event(self, event_type: str, order: Event, now: datetime, payload: Event) -> Event:
        return {
            "event_id": self._id(),
            "event_type": event_type,
            "event_version": EVENT_VERSION,
            "event_time": iso(now),
            "order_id": order["order_id"],
            "customer_id": order["customer_id"],
            "payload": payload,
        }

    def _create_order(self, now: datetime) -> Event:
        rng = self._rng
        order_id = f"LIVE-{self._id()}"
        items, total = make_items(rng, self._master.products, order_id)
        order = {
            "order_id": order_id,
            "customer_id": rng.choice(self._master.customers)["customer_id"],
            "amount": f"{total:.2f}",
            "method": rng.choice(("card", "paypal", "bank_transfer")),
        }
        failed_first = rng.random() < 0.12
        payment = {"method": order["method"], "amount": order["amount"]}
        steps: list[tuple[str, Event]] = []
        if failed_first:
            steps.append(
                (
                    "payment_failed",
                    {
                        **payment,
                        "payment_id": f"PAY-{order_id}-1",
                        "failure_reason": "card_expired",
                    },
                )
            )
        if rng.random() < 0.1:
            steps.append(("order_cancelled", {"reason": "customer_request"}))
        else:
            steps.append(("payment_completed", {**payment, "payment_id": f"PAY-{order_id}-2"}))
            for status in ("processing", "shipped", "delivered")[: rng.randint(0, 3)]:
                steps.append(("order_updated", {"status": status}))
        self._pending.extend((event_type, {**order, "payload": p}) for event_type, p in steps)
        return self._event(
            "order_created",
            order,
            now,
            {
                "channel": rng.choice(("web", "mobile")),
                "currency": "EUR",
                "total_amount": order["amount"],
                "items": [{k: v for k, v in i.items() if k != "order_id"} for i in items],
            },
        )

    def next_event(self, now: datetime) -> Event:
        """Return the next valid event at time ``now``."""
        # Follow-ups start once a few orders are open, so lives overlap.
        if len(self._pending) > 10 and self._rng.random() < 0.75:
            event_type, order = self._pending.popleft()
            return self._event(event_type, order, now, order["payload"])
        return self._create_order(now)

    def messages(self, now: datetime) -> Iterator[Message]:
        """Yield the next event, with any simulated imperfection."""
        event = self.next_event(now)
        kind = "normal"
        is_new_order = event["event_type"] == "order_created"
        if is_new_order and self._rng.random() < self._imperfections.late_rate:
            event["event_time"] = iso(now - timedelta(minutes=self._rng.randint(15, 40)))
            kind = "late"
        message = Message(event["order_id"], json.dumps(event), event["event_type"], kind)
        yield message
        if self._rng.random() < self._imperfections.duplicate_rate:
            yield Message(message.key, message.value, message.event_type, "duplicate")
        if self._rng.random() < self._imperfections.malformed_rate:
            yield self._malformed(event)

    def _malformed(self, event: Event) -> Message:
        """Damage a copy of ``event`` in one of several ways."""
        copy = {**event, "event_id": self._id(), "order_id": f"BAD-{self._id()}"}
        damage = self._rng.choice(("truncated", "no_order", "bad_time", "bad_type"))
        if damage == "no_order":
            copy["order_id"] = None
        elif damage == "bad_time":
            copy["event_time"] = "yesterday"
        elif damage == "bad_type":
            copy["event_type"] = "order_teleported"
        value = json.dumps(copy)
        if damage == "truncated":
            value = value[: len(value) // 2]
        return Message(event["order_id"], value, event["event_type"], "malformed")
