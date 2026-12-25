"""Creation of Spark sessions.

Cluster address, Delta extensions and S3A settings live in
``config/spark/spark-defaults.conf`` so that every process shares them.
"""

from __future__ import annotations

from pyspark.sql import SparkSession


def build_session(app_name: str, extra: dict[str, str] | None = None) -> SparkSession:
    """Return a session named ``app_name`` with optional extra settings."""
    builder = SparkSession.builder.appName(app_name)
    for key, value in (extra or {}).items():
        builder = builder.config(key, value)
    return builder.getOrCreate()
