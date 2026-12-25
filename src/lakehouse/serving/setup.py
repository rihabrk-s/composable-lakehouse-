"""One-off job: registers the tables in Trino and creates the dashboard.

It can run again at any time. On a new platform some tables appear only after
the first batch, so it waits for them before it ends.
"""

from __future__ import annotations

import logging
import os
import time
import urllib.error
from pathlib import Path
from urllib.parse import urlsplit

import yaml

from lakehouse.common.config import Config
from lakehouse.common.logging import configure_logging
from lakehouse.processing.gold import GOLD_TABLES
from lakehouse.serving.metabase import MetabaseClient
from lakehouse.serving.trino import TrinoClient, TrinoError, register_tables
from lakehouse.storage.base import TableRef
from lakehouse.storage.tables import (
    BRONZE_EVENTS,
    ORDERS_PER_MINUTE,
    PIPELINE_RUNS,
    QUALITY_RESULTS,
    REJECTED_RECORDS,
    SILVER_EVENTS,
    bronze,
    gold,
    silver,
)

logger = logging.getLogger(__name__)

_ENTITIES = ("customers", "products", "orders", "order_items", "payments")
SERVED_TABLES: list[TableRef] = [
    BRONZE_EVENTS,
    *(bronze(entity) for entity in _ENTITIES),
    SILVER_EVENTS,
    *(silver(entity) for entity in _ENTITIES),
    ORDERS_PER_MINUTE,
    *(gold(name) for name in GOLD_TABLES),
    PIPELINE_RUNS,
    QUALITY_RESULTS,
    REJECTED_RECORDS,
]


def main() -> None:
    """Repeat the setup until every table is registered."""
    configure_logging()
    config = Config.load()
    trino_url = config.get("serving.trino_url")
    address = urlsplit(trino_url)
    trino = TrinoClient(trino_url)
    metabase = MetabaseClient(
        config.get("serving.metabase_url"),
        os.environ["METABASE_ADMIN_EMAIL"],
        os.environ["METABASE_ADMIN_PASSWORD"],
    )
    definition = yaml.safe_load(
        Path(config.get("serving.dashboard_file")).read_text(encoding="utf-8")
    )
    previous: list[TableRef] | None = None
    while True:
        try:
            missing = register_tables(trino, config.get("storage.root"), SERVED_TABLES)
            if missing != previous:
                database = metabase.prepare(address.hostname or "trino", address.port or 8080)
                metabase.read_schema(database)
                if metabase.create_dashboard(database, definition):
                    logger.info("Dashboard created", extra={"dashboard": definition["name"]})
                previous = missing
                logger.info("Tables registered", extra={"missing": [str(t) for t in missing]})
            if not missing:
                return
        except (TrinoError, urllib.error.URLError, ConnectionError, TimeoutError) as error:
            logger.warning("Will try again", extra={"error": str(error)})
        time.sleep(config.get("serving.retry_seconds"))


if __name__ == "__main__":
    main()
