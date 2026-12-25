"""Web server of the shop. Uses only the standard library.

It has no accounts, so it must only be published on 127.0.0.1.
"""

from __future__ import annotations

import json
import logging
import mimetypes
import os
import signal
import threading
import time
import urllib.error
from collections.abc import Callable
from dataclasses import asdict
from datetime import date, datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from lakehouse.common.config import Config
from lakehouse.common.logging import configure_logging
from lakehouse.eshop.airflow import AirflowClient
from lakehouse.eshop.observer import Journey, LakehouseObserver
from lakehouse.eshop.orders import OrderDesk, OrderError, PlacedOrder
from lakehouse.eshop.traffic import Traffic
from lakehouse.ingestion.generator import master_data
from lakehouse.serving.metabase import MetabaseClient
from lakehouse.storage.delta_snapshot import DeltaSnapshotReader
from lakehouse.streaming.event_generator import EventSimulator, Imperfections
from lakehouse.streaming.producer import EventPublisher

logger = logging.getLogger(__name__)

_STATIC = Path(__file__).parent / "static"
_MAX_BODY = 64 * 1024
_BATCH_DAYS = (1, 7, 30)


class UnavailableError(RuntimeError):
    """A service behind the shop did not answer."""


class Shop:
    """Everything the page can ask for, independent of HTTP."""

    def __init__(self, config: Config) -> None:
        self._config = config
        self._master = master_data(
            config.get("generator.seed"),
            config.get("generator.customers"),
            config.get("generator.products"),
        )
        self._desk = OrderDesk(self._master)
        self._publisher = EventPublisher(
            config.get("kafka.bootstrap_servers"), config.get("kafka.topics")
        )
        simulator = EventSimulator(
            time.time_ns(),
            self._master,
            Imperfections(
                duplicate_rate=config.get("producer.duplicate_rate"),
                late_rate=config.get("producer.late_rate"),
                malformed_rate=config.get("producer.malformed_rate"),
            ),
        )
        self.traffic = Traffic(
            simulator, self._publisher, float(config.get("eshop.visitors_per_second"))
        )
        self.observer = LakehouseObserver(
            DeltaSnapshotReader(config.get("storage.root")), config.get("eshop.refresh_seconds")
        )
        self._airflow = AirflowClient(
            config.get("eshop.airflow_url"),
            os.environ["AIRFLOW_ADMIN_USER"],
            os.environ["AIRFLOW_ADMIN_PASSWORD"],
        )
        self._metabase = MetabaseClient(
            config.get("serving.metabase_url"),
            os.environ["METABASE_ADMIN_EMAIL"],
            os.environ["METABASE_ADMIN_PASSWORD"],
        )
        self._trigger_lock = threading.Lock()

    def start(self) -> None:
        """Let visitors in and start watching the tables."""
        self.traffic.start()
        self.observer.start()

    def stop(self) -> None:
        """Stop the visitors and send what is still queued."""
        self.traffic.stop()
        self.observer.stop()
        self._publisher.flush(10)

    # --- Reading ---------------------------------------------------------

    def catalog(self) -> dict[str, Any]:
        """Products on sale and the customers one can order as."""
        columns = ("customer_id", "first_name", "last_name", "city", "segment")
        return {
            "products": [p for p in self._master.products if p["is_active"]],
            "customers": [{c: row[c] for c in columns} for row in self._master.customers[:60]],
        }

    def state(self) -> dict[str, Any]:
        """Traffic, layer counts and followed orders."""
        now = datetime.now(timezone.utc)
        return {
            "now": now,
            "traffic": self.traffic.rate,
            "events_sent": sum(self._publisher.delivered.values()),
            "layers": self.observer.layers,
            "orders": [asdict(journey) for journey in self.observer.journeys()],
            "next_batch_day": self.observer.next_batch_day(now.date()),
        }

    def batch(self) -> dict[str, Any] | None:
        """Progress of the current or latest batch run."""
        run = _available("Airflow", self._airflow.latest_run)
        if run is None:
            return None
        return {
            **run,
            "files": self._landing_files(run),
            "result": self.observer.batch_result(run["run_id"]),
        }

    def _landing_files(self, run: dict[str, Any]) -> dict[str, Any]:
        """Files written by the run's first task, from their manifest."""
        prepared = run["tasks"].get("prepare_landing_files", {}).get("state") == "success"
        if not prepared or not run["batch_date"]:
            return {}
        # The date came back from Airflow; parsing it keeps the path inside the folder.
        day = date.fromisoformat(run["batch_date"]).isoformat()
        manifest = Path(self._config.get("batch.landing_dir")) / day / "_manifest.json"
        if not manifest.exists():
            return {}
        return json.loads(manifest.read_text(encoding="utf-8"))["entities"]

    def dashboard(self) -> dict[str, Any]:
        """Address of the dashboard, once it has been created."""
        public_id = _available("Metabase", self._metabase.public_dashboard)
        base = self._config.get("eshop.dashboard_url")
        return {"url": public_id and f"{base}/public/dashboard/{public_id}"}

    # --- Acting ----------------------------------------------------------

    def order(self, body: dict[str, Any]) -> dict[str, Any]:
        """Publish an order that a visitor placed."""
        placed = self._desk.place(
            body.get("customer_id"),
            body.get("items"),
            body.get("method"),
            payment_accepted=body.get("payment_accepted") is not False,
        )
        return self._publish(placed)

    def invalid_order(self, _: dict[str, Any]) -> dict[str, Any]:
        """Publish an event that the quality rules must refuse."""
        return self._publish(self._desk.invalid(self._master.customers[0]["customer_id"]))

    def _publish(self, placed: PlacedOrder) -> dict[str, Any]:
        journey = Journey(
            placed.order_id, placed.customer_id, f"{placed.total:.2f}", placed.placed_at
        )

        def stored(topic: str, partition: int, offset: int) -> None:
            journey.kafka = {
                "topic": topic, "partition": partition, "offset": offset,
                "at": datetime.now(timezone.utc),
            }  # fmt: skip

        creation, *others = placed.messages
        self._publisher.publish(creation, stored)
        for message in others:
            self._publisher.publish(message)
        self._publisher.flush(5)
        if journey.kafka is None:
            raise UnavailableError("Kafka n'a pas confirmé la commande")
        self.observer.follow(journey)
        return {**asdict(journey), "event": json.loads(creation.value)}

    def cancel(self, body: dict[str, Any]) -> dict[str, Any]:
        """Publish the cancellation of a followed order."""
        journey = self.observer.journey(str(body.get("order_id")))
        if journey is None or journey.rejected_at or journey.cancel_requested:
            raise OrderError("Cette commande ne peut pas être annulée")
        self._publisher.publish(self._desk.cancel(journey.order_id, journey.customer_id))
        if self._publisher.flush(5):
            raise UnavailableError("Kafka n'a pas confirmé l'annulation")
        journey.cancel_requested = True
        return asdict(journey)

    def set_traffic(self, body: dict[str, Any]) -> dict[str, Any]:
        """Change the number of simulated events per second."""
        rate = body.get("rate")
        limit = self._config.get("eshop.max_events_per_second")
        if type(rate) not in (int, float) or not 0 <= rate <= limit:
            raise OrderError(f"L'affluence doit être comprise entre 0 et {limit}")
        self.traffic.set_rate(float(rate))
        return {"traffic": rate}

    def drop_batch(self, body: dict[str, Any]) -> dict[str, Any]:
        """Start the Airflow pipeline on the next day that has no batch yet."""
        days = body.get("days")
        if days not in _BATCH_DAYS:
            raise OrderError("Le lot doit couvrir 1, 7 ou 30 jours")
        with self._trigger_lock:
            latest = _available("Airflow", self._airflow.latest_run)
            if latest and (latest["state"] in ("running", "queued") or latest["waiting"]):
                raise OrderError("Un lot est déjà en cours de traitement")
            day = self.observer.next_batch_day(datetime.now(timezone.utc).date()).isoformat()
            run_id = _available("Airflow", lambda: self._airflow.trigger(day, days))
        logger.info("Batch triggered", extra={"batch_date": day, "days": days, "run_id": run_id})
        return {"run_id": run_id, "batch_date": day}


def _available(service: str, call: Callable[[], Any]) -> Any:
    try:
        return call()
    except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
        logger.warning("Service did not answer", extra={"service": service, "error": str(error)})
        raise UnavailableError(f"{service} ne répond pas") from error


def _json(value: Any) -> bytes:
    def convert(item: Any) -> str:
        return item.isoformat() if isinstance(item, (date, datetime)) else str(item)

    return json.dumps(value, default=convert).encode()


def build_handler(shop: Shop) -> type[BaseHTTPRequestHandler]:
    """Return a request handler bound to ``shop``."""
    reads: dict[str, Callable[[], Any]] = {
        "/api/catalog": shop.catalog,
        "/api/state": shop.state,
        "/api/batch": shop.batch,
        "/api/dashboard": shop.dashboard,
        "/api/health": lambda: {"status": "ok"},
    }
    actions: dict[str, Callable[[dict[str, Any]], Any]] = {
        "/api/orders": shop.order,
        "/api/orders/cancel": shop.cancel,
        "/api/orders/invalid": shop.invalid_order,
        "/api/traffic": shop.set_traffic,
        "/api/batch": shop.drop_batch,
    }

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            path = self.path.partition("?")[0]
            if path in reads:
                self._answer(reads[path])
            else:
                self._file("index.html" if path == "/" else path.lstrip("/"))

        def do_POST(self) -> None:
            action = actions.get(self.path)
            # Browsers ask before sending JSON to another site, and this server
            # never agrees, so other sites cannot place orders or start batches.
            if self.headers.get_content_type() != "application/json":
                self._send(415, _json({"error": "JSON attendu"}))
                return
            length = int(self.headers.get("Content-Length") or 0)
            if action is None or not 0 <= length <= _MAX_BODY:
                self._send(404, _json({"error": "Adresse inconnue"}))
                return
            try:
                body = json.loads(self.rfile.read(length) or b"{}")
            except ValueError:
                body = None
            if not isinstance(body, dict):
                self._send(400, _json({"error": "JSON illisible"}))
                return
            self._answer(lambda: action(body))

        def _answer(self, call: Callable[[], Any]) -> None:
            try:
                self._send(200, _json(call()))
            except OrderError as error:
                self._send(400, _json({"error": str(error)}))
            except UnavailableError as error:
                self._send(503, _json({"error": str(error)}))
            except Exception:
                logger.exception("Request failed", extra={"path": self.path})
                self._send(500, _json({"error": "Erreur interne, voir le journal du service"}))

        def _file(self, name: str) -> None:
            path = (_STATIC / name).resolve()
            if not path.is_relative_to(_STATIC.resolve()) or not path.is_file():
                self._send(404, b"Not found", "text/plain")
                return
            kind = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
            self._send(200, path.read_bytes(), kind)

        def _send(self, status: int, body: bytes, kind: str = "application/json") -> None:
            self.send_response(status)
            charset = "; charset=utf-8" if kind.startswith("text/") else ""
            self.send_header("Content-Type", kind + charset)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:
            logger.debug(format, *args)

    return Handler


def main() -> None:
    """Serve the shop until stopped."""
    configure_logging()
    config = Config.load()
    shop = Shop(config)
    port = config.get("eshop.port")
    server = ThreadingHTTPServer(("0.0.0.0", port), build_handler(shop))  # noqa: S104 - container
    server.daemon_threads = True

    def request_stop(*_: Any) -> None:
        # shutdown() waits for the serving loop, which this handler interrupts.
        threading.Thread(target=server.shutdown).start()

    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, request_stop)
    shop.start()
    logger.info("Shop is open", extra={"port": port})
    server.serve_forever()
    shop.stop()
    logger.info("Shop is closed")


if __name__ == "__main__":
    main()
