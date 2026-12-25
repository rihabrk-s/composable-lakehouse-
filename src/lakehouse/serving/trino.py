"""Minimal client for Trino's HTTP protocol, and registration of Delta tables."""

from __future__ import annotations

import json
import time
import urllib.request
from typing import Any

from lakehouse.storage.base import TableRef

_TIMEOUT = 60


class TrinoError(RuntimeError):
    """Trino refused or failed a statement."""


class TrinoClient:
    """Runs statements and returns their rows."""

    def __init__(self, url: str, user: str = "lakehouse") -> None:
        self._url = url.rstrip("/")
        self._headers = {"X-Trino-User": user, "X-Trino-Catalog": "lakehouse"}

    def execute(self, sql: str) -> list[list[Any]]:
        """Run ``sql`` to its end."""
        page = self._send(f"{self._url}/v1/statement", sql.encode())
        rows: list[list[Any]] = []
        while True:
            if "error" in page:
                raise TrinoError(page["error"]["message"])
            rows.extend(page.get("data", []))
            if "nextUri" not in page:
                return rows
            time.sleep(0.05)
            page = self._send(page["nextUri"])

    def _send(self, url: str, body: bytes | None = None) -> dict[str, Any]:
        request = urllib.request.Request(url, data=body, headers=self._headers)  # noqa: S310
        with urllib.request.urlopen(request, timeout=_TIMEOUT) as response:  # noqa: S310
            return json.load(response)


def register_tables(trino: TrinoClient, root: str, tables: list[TableRef]) -> list[TableRef]:
    """Make existing Delta tables known to Trino; return those not written yet.

    Only their location is stored. Trino reads the Delta log at each query, so
    new commits are visible without registering again.
    """
    location = root.replace("s3a://", "s3://", 1).rstrip("/")
    for layer in sorted({table.layer for table in tables}):
        trino.execute(f"CREATE SCHEMA IF NOT EXISTS {layer}")
    known = {
        (schema, name)
        for schema, name in trino.execute(
            "SELECT table_schema, table_name FROM information_schema.tables"
        )
    }
    missing = []
    for table in tables:
        if (table.layer, table.name) in known:
            continue
        try:
            trino.execute(
                f"CALL system.register_table('{table.layer}', '{table.name}', "
                f"'{location}/{table.layer}/{table.name}')"
            )
        except TrinoError as error:
            if "No transaction log" not in str(error):
                raise
            missing.append(table)
    return missing
