"""Background visitors, so that the shop is never empty."""

from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timezone

from lakehouse.streaming.event_generator import EventSimulator
from lakehouse.streaming.producer import EventPublisher

logger = logging.getLogger(__name__)


class Traffic(threading.Thread):
    """Publishes simulated events at a rate that can change at any time."""

    def __init__(self, simulator: EventSimulator, publisher: EventPublisher, rate: float) -> None:
        super().__init__(name="traffic", daemon=True)
        self._simulator = simulator
        self._publisher = publisher
        self._changed = threading.Event()
        self._stopped = False
        self.rate = rate

    def set_rate(self, rate: float) -> None:
        """Change the number of events per second; 0 pauses the visitors."""
        self.rate = rate
        self._changed.set()

    def stop(self) -> None:
        """End the thread after the current event."""
        self._stopped = True
        self._changed.set()

    def run(self) -> None:
        """Publish until stopped."""
        due = time.monotonic()
        while not self._stopped:
            rate = self.rate
            wait = max(0.0, due - time.monotonic()) if rate > 0 else None
            if self._changed.wait(wait):
                self._changed.clear()
                due = time.monotonic()
                continue
            for message in self._simulator.messages(datetime.now(timezone.utc)):
                self._publisher.publish(message)
            due += 1 / rate
