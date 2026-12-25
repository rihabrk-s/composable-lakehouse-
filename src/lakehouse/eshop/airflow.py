"""The few calls to Airflow's REST API that the shop needs."""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

DAG = "batch_pipeline"
_TIMEOUT = 10


class AirflowClient:
    """Starts batch runs and reads their progress."""

    def __init__(self, url: str, username: str, password: str) -> None:
        self._url = url.rstrip("/")
        self._credentials = {"username": username, "password": password}
        self._token: str | None = None

    def trigger(self, batch_date: str, days: int) -> str:
        """Start a run that generates and processes a batch; return its id."""
        # A paused DAG accepts runs but never starts them.
        self._call("PATCH", f"/api/v2/dags/{DAG}?update_mask=is_paused", {"is_paused": False})
        conf = {"batch_date": batch_date, "days": days, "generate": True}
        run = self._call(
            "POST", f"/api/v2/dags/{DAG}/dagRuns", {"logical_date": None, "conf": conf}
        )
        return run["dag_run_id"]

    def latest_run(self) -> dict[str, Any] | None:
        """Return the active run, else the most recent one, with its tasks."""
        runs = self._call("GET", f"/api/v2/dags/{DAG}/dagRuns?order_by=-run_after&limit=10")
        candidates = runs["dag_runs"]
        if not candidates:
            return None
        run = next((r for r in candidates if r["state"] == "running"), candidates[0])
        run_id = urllib.parse.quote(run["dag_run_id"], safe="")
        tasks = self._call("GET", f"/api/v2/dags/{DAG}/dagRuns/{run_id}/taskInstances")
        return {
            "run_id": run["dag_run_id"],
            "state": run["state"],
            "waiting": sum(r["state"] == "queued" for r in candidates),
            "batch_date": (run.get("conf") or {}).get("batch_date"),
            "started_at": run["start_date"],
            "ended_at": run["end_date"],
            "tasks": {
                task["task_id"]: {"state": task["state"], "seconds": task["duration"]}
                for task in tasks["task_instances"]
            },
        }

    def _call(self, method: str, path: str, body: Any = None) -> Any:
        if self._token is None:
            self._token = self._send("POST", "/auth/token", self._credentials)["access_token"]
        try:
            return self._send(method, path, body)
        except urllib.error.HTTPError as error:
            if error.code != 401:
                raise
        self._token = None  # expired: log in again, once
        self._token = self._send("POST", "/auth/token", self._credentials)["access_token"]
        return self._send(method, path, body)

    def _send(self, method: str, path: str, body: Any) -> Any:
        headers = {"Content-Type": "application/json"}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        request = urllib.request.Request(  # noqa: S310 - the address comes from our configuration
            self._url + path,
            method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers=headers,
        )
        with urllib.request.urlopen(request, timeout=_TIMEOUT) as response:  # noqa: S310
            return json.load(response)
