"""Shell commands that Airflow tasks run. Kept free of Airflow imports."""

from __future__ import annotations

_JOBS = "/opt/lakehouse/src/lakehouse/jobs.py"


def spark_job(job: str, *arguments: str) -> str:
    """Return the ``spark-submit`` command of a job in ``lakehouse.jobs``.

    The driver runs in the Airflow container; the work runs on the cluster.
    """
    return " ".join(("exec spark-submit", _JOBS, job, *arguments))


def generate_batch(batch_date: str, days: str) -> str:
    """Return the command that writes synthetic landing files."""
    return f"exec python -m lakehouse.ingestion --batch-date '{batch_date}' --days '{days}'"
