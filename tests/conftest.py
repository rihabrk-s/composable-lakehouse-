"""Shared fixtures: a local Spark session and a throwaway lakehouse."""

from __future__ import annotations

import copy
import os
import uuid

import pytest
import yaml

from lakehouse.common.config import Config
from lakehouse.common.context import build_context
from lakehouse.common.spark import build_session


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Session inside the test process; storage and Kafka settings are the real ones."""
    session = build_session(
        "tests",
        {
            "spark.master": "local[2]",
            "spark.ui.enabled": "false",
            "spark.sql.shuffle.partitions": "2",
            "spark.sql.warehouse.dir": str(tmp_path_factory.mktemp("warehouse")),
        },
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def make_context(spark, tmp_path):
    """Build a context whose tables live in ``tmp_path``; overrides are dotted paths."""

    def build(**overrides):
        values = copy.deepcopy(Config.load()._values)
        settings = {
            "storage.root": f"file://{tmp_path}/lakehouse",
            "storage.commit_backoff_seconds": 0.01,
            "batch.landing_dir": str(tmp_path / "landing"),
            "streaming.checkpoint_root": f"file://{tmp_path}/checkpoints",
            **{key.replace("__", "."): value for key, value in overrides.items()},
        }
        for dotted, value in settings.items():
            *parents, leaf = dotted.split(".")
            node = values
            for parent in parents:
                node = node[parent]
            node[leaf] = value
        return build_context(spark, Config(yaml.safe_load(yaml.safe_dump(values))))

    return build


@pytest.fixture
def context(make_context):
    return make_context()


@pytest.fixture
def s3_root():
    """A unique prefix in MinIO, deleted afterwards."""
    import boto3

    prefix = f"_tests/{uuid.uuid4().hex}"
    yield f"s3a://lakehouse/{prefix}"
    bucket = boto3.resource("s3", endpoint_url=os.environ["S3_ENDPOINT"]).Bucket("lakehouse")
    bucket.objects.filter(Prefix=f"{prefix}/").delete()
