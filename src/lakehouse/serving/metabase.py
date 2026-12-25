"""Creates the Metabase dashboard described in ``config/dashboard.yaml``."""

from __future__ import annotations

import json
import logging
import urllib.error
import urllib.request
from typing import Any

logger = logging.getLogger(__name__)

DATABASE = "Lakehouse"
_FRENCH_FORMATS = {
    "type/Number": {"number_separators": ", "},
    "type/Temporal": {"date_style": "D MMMM, YYYY", "date_abbreviate": True, "time_style": "HH:mm"},
}
_TIMEOUT = 60


class MetabaseClient:
    """The few calls to Metabase's API that the demo needs."""

    def __init__(self, url: str, email: str, password: str) -> None:
        self._url = url.rstrip("/")
        self._email = email
        self._password = password
        self._session: str | None = None

    # --- Reading ---------------------------------------------------------

    def public_dashboard(self) -> str | None:
        """Return the public id of the newest shared dashboard, if there is one."""
        self._log_in()
        shared = self._call("GET", "/api/dashboard/public")
        return max(shared, key=lambda item: item["id"])["public_uuid"] if shared else None

    # --- Creating --------------------------------------------------------

    def prepare(self, trino_host: str, trino_port: int) -> int:
        """Create the administrator and the Trino connection; return its id."""
        properties = self._call("GET", "/api/session/properties")
        if not properties["has-user-setup"]:
            self._session = self._call(
                "POST",
                "/api/setup",
                {
                    "token": properties["setup-token"],
                    "user": {
                        "first_name": "Data",
                        "last_name": "Engineer",
                        "email": self._email,
                        "password": self._password,
                    },
                    "prefs": {
                        "site_name": "Composable Lakehouse",
                        "site_locale": "fr",
                        "allow_tracking": False,
                    },
                },
            )["id"]
        self._log_in()
        self._call("PUT", "/api/setting/enable-public-sharing", {"value": True})
        self._call("PUT", "/api/setting/custom-formatting", {"value": _FRENCH_FORMATS})
        for database in self._call("GET", "/api/database")["data"]:
            if database["name"] == DATABASE:
                return database["id"]
        return self._call(
            "POST",
            "/api/database",
            {
                "engine": "starburst",  # Metabase's name for its Trino driver
                "name": DATABASE,
                "details": {
                    "host": trino_host,
                    "port": trino_port,
                    "catalog": "lakehouse",
                    "user": "metabase",
                    "ssl": False,
                },
                # Read table names and types only; scanning values costs memory.
                "is_full_sync": False,
            },
        )["id"]

    def read_schema(self, database_id: int) -> None:
        """Ask Metabase to look for new tables."""
        self._call("POST", f"/api/database/{database_id}/sync_schema")

    def create_dashboard(self, database_id: int, definition: dict[str, Any]) -> bool:
        """Create the dashboard unless it exists, so that changes made by hand stay.

        Returns whether it was created.
        """
        existing = self._call("GET", "/api/dashboard/public")
        if any(item["name"] == definition["name"] for item in existing):
            return False
        collection = self._call("POST", "/api/collection", {"name": definition["name"]})["id"]
        dashboard = self._call(
            "POST",
            "/api/dashboard",
            {
                "name": definition["name"],
                "description": definition["description"],
                "collection_id": collection,
            },
        )["id"]
        tabs, placed = [], []
        for tab_number, tab in enumerate(definition["tabs"], start=1):
            tabs.append({"id": -tab_number, "name": tab["name"]})
            for card in tab["cards"]:
                placed.append(
                    {
                        "id": -len(placed) - 1,
                        "dashboard_tab_id": -tab_number,
                        **self._place(card, database_id, collection),
                    }
                )
        self._call(
            "PUT",
            f"/api/dashboard/{dashboard}",
            {"tabs": tabs, "dashcards": placed, "width": "full"},
        )
        # Shared last: a dashboard that failed halfway is not taken for a finished one.
        self._call("POST", f"/api/dashboard/{dashboard}/public_link")
        return True

    def _place(self, card: dict[str, Any], database_id: int, collection: int) -> dict[str, Any]:
        row, column, width, height = card["at"]
        position = {"row": row, "col": column, "size_x": width, "size_y": height}
        if "text" in card:
            settings = {
                "text": card["text"],
                "virtual_card": {
                    "display": "text",
                    "visualization_settings": {},
                    "archived": False,
                },
                "dashcard.background": False,
            }
            return {**position, "card_id": None, "visualization_settings": settings}
        question = self._call(
            "POST",
            "/api/card",
            {
                "name": card["name"],
                "description": card.get("description"),
                "display": card["display"],
                "collection_id": collection,
                "dataset_query": {
                    "type": "native",
                    "database": database_id,
                    "native": {"query": card["sql"]},
                },
                "visualization_settings": card.get("settings", {}),
            },
        )
        return {**position, "card_id": question["id"], "visualization_settings": {}}

    # --- HTTP ------------------------------------------------------------

    def _log_in(self) -> None:
        if self._session is None:
            self._session = self._call(
                "POST", "/api/session", {"username": self._email, "password": self._password}
            )["id"]

    def _call(self, method: str, path: str, body: Any = None) -> Any:
        headers = {"Content-Type": "application/json"}
        if self._session:
            headers["X-Metabase-Session"] = self._session
        request = urllib.request.Request(  # noqa: S310 - the address comes from our configuration
            self._url + path,
            method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers=headers,
        )
        try:
            with urllib.request.urlopen(request, timeout=_TIMEOUT) as response:  # noqa: S310
                content = response.read()
        except urllib.error.HTTPError as error:
            self._session = None  # it may have expired; the next attempt logs in again
            # Metabase explains refusals in the body, which never repeats the password.
            logger.warning(
                "Metabase refused a call",
                extra={"path": path, "status": error.code, "answer": error.read(500).decode()},
            )
            raise
        return json.loads(content) if content else None
